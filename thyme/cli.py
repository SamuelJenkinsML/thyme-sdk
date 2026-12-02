import importlib.util
import json
import os
import sys
from pathlib import Path
from typing import Optional

import httpx
import typer
from httpx import HTTPStatusError

from thyme.client import ThymeClient
from thyme.config import Config, clear_credentials, load_credentials, save_credentials
from thyme.dataset import clear_registry, get_commit_payload

from rich.console import Console
from rich.table import Table

app = typer.Typer(help="Thyme feature platform CLI.")
DEFAULT_API_URL = "http://localhost:8080/api/v1/commit"
DEFAULT_API_BASE = "http://localhost:8080"
DEFAULT_QUERY_URL = "http://localhost:8081"


def _resolve_config() -> Config:
    """Load config from file + env + stored credentials."""
    return Config.load()


def _auth_headers(api_key: str | None = None) -> dict[str, str]:
    """Build auth headers from explicit key, env, or stored credentials."""
    key = api_key or os.environ.get("THYME_API_KEY", "")
    if not key:
        creds = load_credentials()
        if creds:
            key = creds.get("api_key", "")
    if key:
        return {"Authorization": f"Bearer {key}"}
    return {}


@app.command()
def version() -> None:
    """Show thyme version."""
    typer.echo("thyme 0.1.0")


_LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}


def _warn_on_unreachable_source_hosts(payload: dict, api_url: str) -> None:
    """Warn when api_url targets a remote control plane but a Postgres source's
    host is localhost — the engine pod will not be able to reach it.

    Postgres is the only built-in connector whose default host is `localhost`,
    so this is where the footgun lives. Other connectors require explicit
    configuration. See TH-123 / TH-124 for the demo regression that prompted
    this guardrail.
    """
    from urllib.parse import urlparse

    api_host = (urlparse(api_url).hostname or "").lower()
    if api_host in _LOCAL_HOSTS or api_host == "":
        return  # local dev — nothing to flag

    for source in payload.get("sources", []):
        if source.get("connector_type") != "postgres":
            continue
        cfg = source.get("config") or {}
        host = (cfg.get("host") or "").lower()
        if host in _LOCAL_HOSTS:
            table = cfg.get("table", "<unknown>")
            typer.echo(
                f"Warning: PostgresSource for table '{table}' has host='{host}' "
                f"but you are committing to a remote control plane at {api_url}.\n"
                f"  The engine will fail to ingest from this source. To fix:\n"
                f"    export THYME_POSTGRES_HOST=<your-rds-endpoint>\n"
                f"    export THYME_POSTGRES_USER=<user>\n"
                f"    export THYME_POSTGRES_PASSWORD=<password>\n"
                f"    export THYME_POSTGRES_DATABASE=<db>\n"
                f"    export THYME_POSTGRES_SSLMODE=require\n"
                f"  Then re-run `thyme commit`.",
                err=True,
            )


def _import_module_by_name(module_name: str) -> None:
    """Import module by dotted path (e.g. myproject.features)."""
    mod = importlib.import_module(module_name)
    importlib.reload(mod)  # Re-run to populate registry (handles cached modules)


def _import_module_by_path(file_path: Path) -> None:
    """Import module from file path. Adds parent dir to sys.path."""
    resolved = file_path.resolve()
    if not resolved.exists():
        raise FileNotFoundError(f"Module file not found: {file_path}")

    parent = str(resolved.parent)
    if parent not in sys.path:
        sys.path.insert(0, parent)

    module_name = resolved.stem
    spec = importlib.util.spec_from_file_location(module_name, resolved)
    if spec is None or spec.loader is None:
        raise ImportError(f"Could not load module from {file_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)


@app.command()
def commit(
    module: Optional[str] = typer.Option(None, "-m", "--module", help="Module path (e.g. myproject.features)"),
    path: Optional[Path] = typer.Argument(None, help="Path to feature module file (e.g. features.py)"),
    dry_run: bool = typer.Option(False, "--dry-run", help="Print payload instead of POSTing"),
    output: Optional[Path] = typer.Option(None, "--output", help="Write payload to file (with --dry-run)"),
    api_url: Optional[str] = typer.Option(None, "--api-url", envvar="THYME_API_URL", help="Control plane API URL"),
    no_backfill: bool = typer.Option(
        False,
        "--no-backfill",
        help=(
            "Refuse the commit if it would backfill anything. Committing a "
            "pipeline over a dataset that already has history computes that "
            "history, which can be a large job; this turns that into an error "
            "naming the jobs rather than a surprise."
        ),
    ),
    allow_retention_narrowing: bool = typer.Option(
        False,
        "--allow-retention-narrowing",
        help=(
            "Permit this commit to SHORTEN an existing topic's retention. "
            "The broker deletes every segment outside the new window on its "
            "next sweep and nothing brings them back, so commits refuse to do "
            "it unless you ask here."
        ),
    ),
) -> None:
    """Import feature module, serialize datasets, and POST to control plane (or dry-run)."""
    if module is None and path is None:
        typer.echo("Error: Provide either -m MODULE or a file path.", err=True)
        raise typer.Exit(1)
    if module is not None and path is not None:
        typer.echo("Error: Provide either -m MODULE or a file path, not both.", err=True)
        raise typer.Exit(1)

    clear_registry()

    try:
        if module is not None:
            _import_module_by_name(module)
        else:
            assert path is not None
            _import_module_by_path(path)
    except Exception as e:
        typer.echo(f"Error importing module: {e}", err=True)
        raise typer.Exit(1)

    payload = get_commit_payload()
    # Set on the payload rather than inside get_commit_payload(): this is a
    # property of *this invocation*, not of the registered definitions, and the
    # JSON path must carry it too or the fallback would silently drop the
    # opt-in and the server would refuse a narrowing the user did ask for.
    payload["allow_retention_narrowing"] = allow_retention_narrowing
    payload["backfill"] = not no_backfill
    payload_json = json.dumps(payload, indent=2)

    if dry_run:
        if output is not None:
            output.write_text(payload_json)
            n_ds = len(payload["datasets"])
            n_pl = len(payload["pipelines"])
            n_fs = len(payload["featuresets"])
            n_src = len(payload["sources"])
            typer.echo(f"Wrote commit payload ({n_ds} datasets, {n_pl} pipelines, {n_fs} featuresets, {n_src} sources) to {output}")
        else:
            typer.echo(payload_json)
        return

    config = _resolve_config()
    url = api_url or config.api_url
    _warn_on_unreachable_source_hosts(payload, url)
    headers = _auth_headers()
    try:
        proto_bytes = None
        try:
            from thyme.compiler import compile_commit_request
            from thyme.dataset import get_registered_pipelines
            from thyme.featureset import get_registered_featuresets
            # Raw pipelines and featuresets (proto Predicate/Derivation objects
            # intact) — the wired form in `payload` has had predicates flattened
            # to dicts for JSON encoding, which the proto compiler (which
            # expects real Predicate messages) can't accept.
            raw_pipelines = get_registered_pipelines()
            proto_msg = compile_commit_request(
                message="",
                datasets=payload["datasets"],
                pipelines=raw_pipelines,
                featuresets=list(get_registered_featuresets().values()),
                sources=payload["sources"],
                allow_retention_narrowing=allow_retention_narrowing,
                backfill=not no_backfill,
            )
            proto_bytes = proto_msg.SerializeToString()
        except Exception as e:
            typer.echo(f"Warning: protobuf compilation failed ({e}); falling back to JSON", err=True)

        if proto_bytes is not None:
            response = httpx.post(
                url,
                content=proto_bytes,
                headers={**headers, "Content-Type": "application/protobuf"},
                timeout=30.0,
            )
            if response.status_code == 400 and "Unsupported operator" in response.text:
                typer.echo("Warning: server does not support all proto operator types; retrying with JSON", err=True)
                proto_bytes = None
                response = httpx.post(url, json=payload, headers=headers, timeout=30.0)
        else:
            response = httpx.post(url, json=payload, headers=headers, timeout=30.0)

        response.raise_for_status()
        n_ds = len(payload["datasets"])
        n_pl = len(payload["pipelines"])
        n_fs = len(payload["featuresets"])
        n_src = len(payload["sources"])
        fmt = "protobuf" if proto_bytes is not None else "JSON"
        typer.echo(f"Committed {n_ds} dataset(s), {n_pl} pipeline(s), {n_fs} featureset(s), {n_src} source(s) to {url} [format={fmt}]")
        # A commit starts backfills on its own now (TH-382), and one can be a
        # large job. Say what started, so it is not a surprise found later in
        # `thyme status`.
        _report_started_backfills(response)
    except HTTPStatusError as e:
        typer.echo(f"Error: {e.response.status_code} {e.response.text}", err=True)
        raise typer.Exit(1)
    except httpx.ConnectError as e:
        typer.echo(f"Error: Could not connect to {url}: {e}", err=True)
        raise typer.Exit(1)


def _report_started_backfills(response: httpx.Response) -> None:
    try:
        started = response.json().get("backfills") or []
    except ValueError:
        return
    for b in started:
        typer.echo(f"Backfilling {b['job_name']} — watch it with: thyme backfill --list")


def _check_health(url: str, headers: dict[str, str] | None = None) -> bool:
    """Ping a health endpoint; return True if healthy."""
    try:
        r = httpx.get(url, headers=headers or {}, timeout=3)
        return r.status_code == 200
    except Exception:
        return False


def _backfill_progress(row: dict) -> str:
    """How far a backfill has got: the partitions handed over to live processing."""
    done = len(row.get("completed_partitions") or [])
    total = row.get("partition_count")
    return f"{done}/{total} partitions" if total is not None else f"{done} partitions"


def _fetch_autoscale(base: str, headers: dict) -> Optional[dict]:
    """The autoscaler's latest decision, or None before the leader has made one."""
    try:
        r = httpx.get(f"{base}/api/v1/autoscale", headers=headers, timeout=10)
    except httpx.HTTPError:
        return None
    return r.json() if r.status_code == 200 else None


def _describe_plan(plan: dict) -> str:
    kind = plan.get("plan")
    if kind == "grow":
        return f"grow to {plan['to']}"
    if kind == "begin_retire":
        return f"retire engine {plan['ordinal']}"
    return f"hold ({plan.get('reason', 'steady').replace('_', ' ')})"


def _print_fleet(console: "Console", autoscale: dict) -> None:
    snap = autoscale.get("snapshot") or {}
    policy = autoscale.get("policy") or {}
    engines = snap.get("spec_replicas", 0)
    state = "settled" if snap.get("settled") else "rebalancing"
    console.print(f"\nEngine fleet      {engines} engines  {state}")
    mode = autoscale.get("mode", "recommend")
    console.print(
        f"Autoscaler        {_describe_plan(autoscale.get('plan') or {})}"
        f"  ({mode} mode, {autoscale.get('decided_at', '')})"
    )
    jobs = snap.get("jobs") or []
    if not jobs:
        return
    slo = policy.get("slo_secs")
    t = Table(title=f"Write freshness (SLO {slo:g}s)" if slo else "Write freshness")
    t.add_column("Job")
    t.add_column("Partitions", justify="right")
    t.add_column("p99", justify="right")
    t.add_column("Within SLO", justify="right")
    for j in sorted(jobs, key=lambda j: j["name"]):
        t.add_row(
            j["name"],
            str(j.get("partitions", 0)),
            f"{j.get('p99_secs', 0.0):.1f}s",
            f"{j.get('good_ratio', 1.0) * 100:.0f}%",
        )
    console.print(t)


@app.command()
def status(
    json_output: bool = typer.Option(False, "--json", help="Output raw JSON"),
    api_url: Optional[str] = typer.Option(None, "--api-url", envvar="THYME_API_URL"),
    query_url: Optional[str] = typer.Option(None, "--query-url", envvar="THYME_QUERY_URL"),
) -> None:
    """Show system status: committed definitions, jobs, and service health."""
    config = _resolve_config()
    base = api_url or config.api_base
    qbase = query_url or config.query_url
    headers = _auth_headers()

    try:
        r = httpx.get(f"{base}/api/v1/status", headers=headers, timeout=10)
        r.raise_for_status()
        data = r.json()
    except httpx.ConnectError as e:
        typer.echo(f"Error: Could not connect to {base}: {e}", err=True)
        raise typer.Exit(1)

    ds_healthy = _check_health(f"{base}/health", headers)
    qs_healthy = _check_health(f"{qbase}/health", headers)
    autoscale = _fetch_autoscale(base, headers)

    if json_output:
        combined = {
            "status": data,
            "autoscale": autoscale,
            "services": {
                "definition_service": "up" if ds_healthy else "down",
                "query_server": "up" if qs_healthy else "down",
            },
        }
        typer.echo(json.dumps(combined, indent=2))
        return

    console = Console()

    # Services table
    svc_table = Table(title="Services")
    svc_table.add_column("Service")
    svc_table.add_column("Status")
    svc_table.add_row("Definition Service", "[green]UP[/green]" if ds_healthy else "[red]DOWN[/red]")
    svc_table.add_row("Query Server", "[green]UP[/green]" if qs_healthy else "[red]DOWN[/red]")
    console.print(svc_table)

    if autoscale:
        _print_fleet(console, autoscale)

    # Latest commit
    if data.get("latest_commit"):
        c = data["latest_commit"]
        console.print(f"\nLatest commit: {c['id']} ({c['status']}) at {c['created_at']}")

    # Datasets
    if data.get("datasets"):
        t = Table(title="Datasets")
        t.add_column("Name")
        t.add_column("Version")
        for ds in data["datasets"]:
            t.add_row(ds["name"], str(ds["version"]))
        console.print(t)

    # Pipelines
    if data.get("pipelines"):
        t = Table(title="Pipelines")
        t.add_column("Name")
        t.add_column("Version")
        t.add_column("Input")
        t.add_column("Output")
        for p in data["pipelines"]:
            t.add_row(p["name"], str(p["version"]), ", ".join(p.get("input_datasets", [])), p.get("output_dataset", ""))
        console.print(t)

    # Featuresets
    if data.get("featuresets"):
        t = Table(title="Featuresets")
        t.add_column("Name")
        t.add_column("Features")
        for fs in data["featuresets"]:
            t.add_row(fs["name"], str(fs.get("feature_count", 0)))
        console.print(t)

    # Sources
    if data.get("sources"):
        t = Table(title="Sources")
        t.add_column("Dataset")
        t.add_column("Connector")
        for s in data["sources"]:
            t.add_row(s["dataset"], s["connector_type"])
        console.print(t)

    # Jobs
    if data.get("jobs"):
        t = Table(title="Jobs")
        t.add_column("Name")
        t.add_column("Partitions")
        for j in data["jobs"]:
            t.add_row(j["name"], str(j["partition_count"]))
        console.print(t)

    # Backfills
    if data.get("backfills"):
        t = Table(title="Backfills")
        t.add_column("Job")
        t.add_column("Source")
        t.add_column("Status")
        t.add_column("Progress")
        for b in data["backfills"]:
            t.add_row(
                b["job_name"],
                b["source_dataset"],
                b["status"],
                _backfill_progress(b),
            )
        console.print(t)

    # Recent events
    if data.get("recent_events"):
        t = Table(title="Recent Activity")
        t.add_column("Time")
        t.add_column("Type")
        t.add_column("Severity")
        t.add_column("Message")
        for ev in data["recent_events"]:
            sev = ev["severity"]
            sev_display = f"[red]{sev}[/red]" if sev == "error" else f"[yellow]{sev}[/yellow]" if sev == "warning" else sev
            t.add_row(ev["created_at"], ev["event_type"], sev_display, ev["message"])
        console.print(t)


@app.command()
def logs(
    limit: int = typer.Option(50, "--limit", "-n", help="Number of events"),
    severity: Optional[str] = typer.Option(None, "--severity", "-s", help="Filter: info, warning, error"),
    event_type: Optional[str] = typer.Option(None, "--type", "-t", help="Filter by event type"),
    json_output: bool = typer.Option(False, "--json", help="Output raw JSON"),
    api_url: Optional[str] = typer.Option(None, "--api-url", envvar="THYME_API_URL"),
) -> None:
    """Show recent service events (commits, errors, backfills, etc.)."""
    config = _resolve_config()
    base = api_url or config.api_base
    headers = _auth_headers()

    params: dict = {"limit": limit}
    if severity:
        params["severity"] = severity
    if event_type:
        params["event_type"] = event_type

    try:
        r = httpx.get(f"{base}/api/v1/events", params=params, headers=headers, timeout=10)
        r.raise_for_status()
        events = r.json()
    except httpx.ConnectError as e:
        typer.echo(f"Error: Could not connect to {base}: {e}", err=True)
        raise typer.Exit(1)

    if json_output:
        typer.echo(json.dumps(events, indent=2))
        return

    if not events:
        typer.echo("No events found.")
        return

    console = Console()
    t = Table(title="Service Events")
    t.add_column("Time")
    t.add_column("Type")
    t.add_column("Severity")
    t.add_column("Source")
    t.add_column("Subject")
    t.add_column("Message")
    for ev in events:
        sev = ev["severity"]
        sev_display = f"[red]{sev}[/red]" if sev == "error" else f"[yellow]{sev}[/yellow]" if sev == "warning" else sev
        t.add_row(
            ev["created_at"], ev["event_type"], sev_display,
            ev.get("source", ""), ev.get("subject", ""), ev["message"],
        )
    console.print(t)


@app.command()
def login(
    url: str = typer.Option(..., "--url", help="Thyme API base URL (e.g. http://my-thyme.elb.amazonaws.com)"),
    api_key: str = typer.Option(..., "--api-key", help="API key for authentication"),
    query_url: Optional[str] = typer.Option(None, "--query-url", help="Query server URL (defaults to same as --url)"),
) -> None:
    """Authenticate with a Thyme deployment and store credentials locally.

    Credentials are stored at ~/.thyme/credentials and used automatically
    by all subsequent commands (commit, status, logs).
    """
    # Validate by hitting the health endpoint
    try:
        r = httpx.get(f"{url}/health", headers={"Authorization": f"Bearer {api_key}"}, timeout=5)
        if r.status_code != 200:
            typer.echo(f"Warning: health check returned {r.status_code}", err=True)
    except httpx.ConnectError:
        typer.echo(f"Warning: could not reach {url}/health — saving credentials anyway", err=True)
    except Exception:
        pass

    cred_path = save_credentials(
        api_key=api_key,
        api_base=url.rstrip("/"),
        query_url=(query_url or url).rstrip("/"),
    )
    typer.echo(f"Credentials saved to {cred_path}")
    typer.echo(f"  API: {url}")
    typer.echo(f"  Query: {query_url or url}")
    typer.echo("\nAll subsequent commands will use these credentials automatically.")


@app.command()
def logout() -> None:
    """Remove stored Thyme credentials."""
    if clear_credentials():
        typer.echo("Credentials removed.")
    else:
        typer.echo("No credentials found.")


@app.command()
def discover(
    source_type: str = typer.Option("iceberg", "--source-type", help="Connector type: iceberg, postgres, s3json, kafka, jsonl"),
    use_case: str = typer.Option(..., "--use-case", "-u", help="Feature engineering use case (e.g. 'fraud detection')"),
    # Iceberg options
    catalog: Optional[str] = typer.Option(None, "--catalog", help="Iceberg catalog URI"),
    database: Optional[str] = typer.Option(None, "--database", help="Iceberg database name"),
    table: Optional[str] = typer.Option(None, "--table", help="Iceberg table name"),
    # Postgres options
    pg_host: Optional[str] = typer.Option(None, "--pg-host", help="Postgres host"),
    pg_port: int = typer.Option(5432, "--pg-port", help="Postgres port"),
    pg_database: Optional[str] = typer.Option(None, "--pg-database", help="Postgres database"),
    pg_table: Optional[str] = typer.Option(None, "--pg-table", help="Postgres table"),
    pg_user: Optional[str] = typer.Option(None, "--pg-user", help="Postgres user"),
    pg_password: Optional[str] = typer.Option(None, "--pg-password", envvar="POSTGRES_PASSWORD", help="Postgres password"),
    pg_schema: str = typer.Option("public", "--pg-schema", help="Postgres schema"),
    # S3 options
    s3_bucket: Optional[str] = typer.Option(None, "--s3-bucket", help="S3 bucket name"),
    s3_prefix: str = typer.Option("", "--s3-prefix", help="S3 key prefix"),
    s3_region: str = typer.Option("us-east-1", "--s3-region", help="AWS region"),
    # Kafka options
    kafka_brokers: Optional[str] = typer.Option(None, "--kafka-brokers", help="Kafka broker addresses"),
    kafka_topic: Optional[str] = typer.Option(None, "--kafka-topic", help="Kafka topic name"),
    kafka_security_protocol: str = typer.Option("PLAINTEXT", "--kafka-security-protocol", help="Security protocol: PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL"),
    kafka_format: str = typer.Option("json", "--kafka-format", help="Message format: json, avro, protobuf"),
    # JSONL options
    path: Optional[str] = typer.Option(None, "--path", help="Local JSONL file path"),
    # Generation options
    entity_key: Optional[str] = typer.Option(None, "--entity-key", help="Entity key field name hint"),
    windows: str = typer.Option("1h,24h,7d", "--windows", help="Comma-separated aggregation windows"),
    dataset_name: Optional[str] = typer.Option(None, "--dataset-name", help="Name for the generated dataset class"),
    sample_n: int = typer.Option(5, "--sample-n", help="Number of sample rows to fetch for schema inference"),
    # Output options
    output: Optional[Path] = typer.Option(None, "--output", help="Write generated code to this file"),
    auto_commit: bool = typer.Option(False, "--auto-commit", help="Automatically commit generated features"),
    api_url: Optional[str] = typer.Option(None, "--api-url", envvar="THYME_API_URL", help="Control plane API URL"),
    api_key: Optional[str] = typer.Option(None, "--api-key", envvar="ANTHROPIC_API_KEY", help="Anthropic API key"),
) -> None:
    """Discover features from a data source using an AI agent.

    Introspects the source schema, then generates @dataset / @pipeline /
    @featureset Thyme SDK code tailored to your use case.
    """
    try:
        from thyme.agent.introspect import (
            introspect_iceberg,
            introspect_jsonl,
            introspect_kafka,
            introspect_postgres,
            introspect_s3json,
        )
        from thyme.agent.codegen import generate_thyme_code, validate_code
    except ImportError as exc:
        typer.echo(f"Error: agent dependencies not available: {exc}", err=True)
        raise typer.Exit(1)

    # --- Build connector dict and introspect schema ---
    st = source_type.lower()
    try:
        if st == "iceberg":
            if not (catalog and database and table):
                typer.echo("Error: --catalog, --database, and --table are required for iceberg source.", err=True)
                raise typer.Exit(1)
            schema = introspect_iceberg(catalog, database, table, sample_n=sample_n)
            connector_dict = {
                "connector_type": "iceberg",
                "config": {"catalog": catalog, "database": database, "table": table},
            }

        elif st == "postgres":
            missing = [n for n, v in [("--pg-host", pg_host), ("--pg-database", pg_database),
                                       ("--pg-table", pg_table), ("--pg-user", pg_user),
                                       ("--pg-password", pg_password)] if not v]
            if missing:
                typer.echo(f"Error: {', '.join(missing)} required for postgres source.", err=True)
                raise typer.Exit(1)
            schema = introspect_postgres(
                pg_host, pg_port, pg_database, pg_table,  # type: ignore[arg-type]
                pg_user, pg_password, pg_schema, sample_n=sample_n,  # type: ignore[arg-type]
            )
            connector_dict = {
                "connector_type": "postgres",
                "config": {"host": pg_host, "port": pg_port, "database": pg_database,
                           "table": pg_table, "user": pg_user, "password": pg_password,
                           "schema": pg_schema},
            }

        elif st == "s3json":
            if not s3_bucket:
                typer.echo("Error: --s3-bucket is required for s3json source.", err=True)
                raise typer.Exit(1)
            schema = introspect_s3json(s3_bucket, s3_prefix, s3_region, sample_n=sample_n)
            connector_dict = {
                "connector_type": "s3json",
                "config": {"bucket": s3_bucket, "prefix": s3_prefix, "region": s3_region},
            }

        elif st == "kafka":
            if not (kafka_brokers and kafka_topic):
                typer.echo("Error: --kafka-brokers and --kafka-topic are required for kafka source.", err=True)
                raise typer.Exit(1)
            schema = introspect_kafka(kafka_brokers, kafka_topic, kafka_format, sample_n=sample_n)
            connector_dict = {
                "connector_type": "kafka",
                "config": {
                    "brokers": kafka_brokers,
                    "topic": kafka_topic,
                    "security_protocol": kafka_security_protocol,
                    "format": kafka_format,
                },
            }

        elif st == "jsonl":
            if not path:
                typer.echo("Error: --path is required for jsonl source.", err=True)
                raise typer.Exit(1)
            schema = introspect_jsonl(path, sample_n=sample_n)
            connector_dict = {"connector_type": "jsonl", "config": {"path": path}}

        else:
            typer.echo(f"Error: unknown source type '{source_type}'. Choose: iceberg, postgres, s3json, kafka, jsonl.", err=True)
            raise typer.Exit(1)

    except typer.Exit:
        raise
    except Exception as exc:
        typer.echo(f"Error during schema introspection: {exc}", err=True)
        raise typer.Exit(1)

    typer.echo(f"Introspected {len(schema.fields)} fields from {source_type} source.", err=True)

    # --- Generate code via LLM ---
    window_list = [w.strip() for w in windows.split(",") if w.strip()]
    try:
        code = generate_thyme_code(
            schema=schema,
            connector=connector_dict,
            use_case=use_case,
            entity_key=entity_key,
            windows=window_list,
            dataset_name=dataset_name,
            api_key=api_key,
        )
    except Exception as exc:
        typer.echo(f"Error during code generation: {exc}", err=True)
        raise typer.Exit(1)

    # --- Validate generated code ---
    is_valid, error_msg = validate_code(code)
    if not is_valid:
        typer.echo(f"Warning: generated code failed validation: {error_msg}", err=True)

    # --- Output ---
    if output is not None:
        output.write_text(code)
        typer.echo(f"Generated features written to {output}")
    else:
        typer.echo(code)

    if not is_valid:
        typer.echo("Warning: the generated code has validation issues — review before committing.", err=True)
        if not auto_commit:
            raise typer.Exit(1)

    # --- Optional auto-commit ---
    if auto_commit:
        if output is None:
            typer.echo("Error: --auto-commit requires --output to specify the file to commit.", err=True)
            raise typer.Exit(1)
        clear_registry()
        try:
            _import_module_by_path(output)
        except Exception as exc:
            typer.echo(f"Error importing generated module for commit: {exc}", err=True)
            raise typer.Exit(1)
        payload = get_commit_payload()
        url = api_url or DEFAULT_API_URL
        try:
            response = httpx.post(url, json=payload, timeout=30.0)
            response.raise_for_status()
            typer.echo(f"Auto-committed generated features to {url}")
        except (HTTPStatusError, httpx.ConnectError) as exc:
            typer.echo(f"Error committing: {exc}", err=True)
            raise typer.Exit(1)


# ---------------------------------------------------------------------------
# Codegen: emit typecheck-only bindings from @featureset / @dataset classes.
# Stubs are read only by type-checkers (mypy, pyright); the query runtime
# path is unchanged.
# ---------------------------------------------------------------------------


codegen_app = typer.Typer(
    help="Generate typecheck-only bindings from featureset definitions.",
    no_args_is_help=True,
)
app.add_typer(codegen_app, name="codegen")


@codegen_app.command("python")
def codegen_python(
    path: Optional[Path] = typer.Argument(
        None, help="Path to feature module file (e.g. features.py)"
    ),
    out: Path = typer.Option(..., "--out", help="Output directory for .pyi stubs"),
    module: Optional[str] = typer.Option(
        None,
        "-m",
        "--module",
        help="[DEPRECATED] Module dotted path. Prefer the positional path argument.",
    ),
    path_flag: Optional[Path] = typer.Option(
        None,
        "--path",
        help="Path to a Python module file (alias for the positional argument).",
    ),
    force: bool = typer.Option(
        False, "--force", help="Overwrite existing files and prune stale *.pyi"
    ),
) -> None:
    """Emit .pyi stubs so ThymeClient / MockContext query methods narrow by featureset."""
    if path is not None and path_flag is not None:
        typer.echo(
            "Error: Specify the module path once (positional argument or --path, not both).",
            err=True,
        )
        raise typer.Exit(1)
    resolved_path = path or path_flag

    if module is None and resolved_path is None:
        typer.echo(
            "Error: Provide a path to the feature module (e.g. `thyme codegen python features.py --out ./client`).",
            err=True,
        )
        raise typer.Exit(1)
    if module is not None and resolved_path is not None:
        typer.echo(
            "Error: Provide either -m MODULE or a path, not both.", err=True
        )
        raise typer.Exit(1)

    if module is not None:
        typer.echo(
            "Warning: -m/--module is deprecated. Pass the file path positionally instead:\n"
            f"  thyme codegen python <file.py> --out {out}",
            err=True,
        )

    clear_registry()  # also clears featureset + source registries (dataset.py:203)

    try:
        if module is not None:
            _import_module_by_name(module)
        else:
            assert resolved_path is not None
            _import_module_by_path(resolved_path)
    except ModuleNotFoundError as exc:
        typer.echo(
            f"Error importing module: {exc}\n"
            "Hint: -m expects a dotted module name on sys.path. If your module is a local file, "
            "use the positional path form instead, e.g.:\n"
            "  thyme codegen python features.py --out ./client",
            err=True,
        )
        raise typer.Exit(1)
    except Exception as exc:
        typer.echo(f"Error importing module: {exc}", err=True)
        raise typer.Exit(1)

    from thyme.codegen.ir import build_ir
    from thyme.codegen.python import emit_python_stubs

    try:
        ir = build_ir()
    except ValueError as exc:
        typer.echo(f"Error building codegen IR: {exc}", err=True)
        raise typer.Exit(1)

    if not ir.featuresets and not ir.datasets:
        source_desc = f"module '{module}'" if module else f"file {resolved_path}"
        typer.echo(
            f"Error: no featuresets or datasets found in {source_desc}. "
            f"Did the module import succeed and register decorators?",
            err=True,
        )
        raise typer.Exit(1)

    try:
        written = emit_python_stubs(ir, out, force=force)
    except FileExistsError as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(1)

    typer.echo(f"Wrote {len(written)} file(s) to {out}:")
    for p in written:
        typer.echo(f"  {p.relative_to(out)}")


# ---------------------------------------------------------------------------
# Query commands: read path from the query-server.
# ---------------------------------------------------------------------------


_FORMATS_READ = ["table", "json", "csv", "parquet", "arrow"]
_FORMATS_LOOKUP = ["table", "json"]


def _render_dataframe(
    df,
    fmt: str,
    output: Optional[Path],
    limit: int,
) -> None:
    """Render a Polars DataFrame in the requested format."""
    import polars as pl  # local import keeps `thyme --help` fast when polars isn't used

    if not isinstance(df, pl.DataFrame):
        df = pl.DataFrame(df)

    if fmt == "parquet":
        if output is None:
            typer.echo("Error: --output is required for --format parquet.", err=True)
            raise typer.Exit(1)
        df.write_parquet(output)
        typer.echo(f"Wrote {len(df)} row(s) to {output}", err=True)
        return
    if fmt == "arrow":
        if output is None:
            typer.echo("Error: --output is required for --format arrow.", err=True)
            raise typer.Exit(1)
        df.write_ipc(output)
        typer.echo(f"Wrote {len(df)} row(s) to {output}", err=True)
        return
    if fmt == "csv":
        if output is not None:
            df.write_csv(output)
            typer.echo(f"Wrote {len(df)} row(s) to {output}", err=True)
        else:
            typer.echo(df.write_csv())
        return
    if fmt == "json":
        payload = json.dumps(df.to_dicts(), default=str, indent=2)
        if output is not None:
            output.write_text(payload)
            typer.echo(f"Wrote {len(df)} row(s) to {output}", err=True)
        else:
            typer.echo(payload)
        return

    # table (default)
    console = Console()
    if len(df) == 0:
        console.print("[dim](no rows)[/dim]")
        return
    visible = df.head(limit)
    table = Table(show_lines=False)
    for col in visible.columns:
        table.add_column(col)
    for row in visible.iter_rows(named=True):
        table.add_row(*(str(row[c]) if row[c] is not None else "—" for c in visible.columns))
    console.print(table)
    if len(df) > limit:
        console.print(
            f"[dim]… showing {limit}/{len(df)} rows. Use --output file.parquet for the full result.[/dim]"
        )


def _print_results_footer(run_id: Optional[str], config: "Config") -> None:
    """Print Chalk-style `Query run: <id>` / `Results: <url>` footer."""
    if not run_id:
        return
    typer.echo(f"Query run: {run_id}", err=True)
    url = config.query_run_url(run_id)
    if url:
        typer.echo(f"Results: {url}", err=True)


def _query_error_exit(exc: Exception, endpoint: str) -> None:
    """Uniform error handling for query commands."""
    if isinstance(exc, HTTPStatusError):
        typer.echo(f"Error: {exc.response.status_code} {exc.response.text}", err=True)
    elif isinstance(exc, httpx.ConnectError):
        typer.echo(f"Error: could not connect to {endpoint}: {exc}", err=True)
    else:
        typer.echo(f"Error: {exc}", err=True)
    raise typer.Exit(1)


@app.command()
def query(
    ref: str = typer.Argument(..., help="Featureset reference, e.g. 'pkg.mod:UserFeatures'"),
    entity: list[str] = typer.Option([], "-e", "--entity", help="Entity ID (repeatable; supports @file.txt and comma split)"),
    module_path: Optional[Path] = typer.Option(None, "-m", "--module", help="Import the module from a file path instead of dotted name"),
    fmt: str = typer.Option("table", "-f", "--format", help=f"Output format: {', '.join(_FORMATS_READ)}"),
    output: Optional[Path] = typer.Option(None, "-o", "--output", help="Write output to file (required for parquet/arrow)"),
    limit: int = typer.Option(50, "--limit", help="Display truncation (table format only)"),
    query_url: Optional[str] = typer.Option(None, "--query-url", envvar="THYME_QUERY_URL"),
    api_key: Optional[str] = typer.Option(None, "--api-key", envvar="THYME_API_KEY"),
) -> None:
    """Online feature query. Auto-batches when more than one --entity is given."""
    if fmt not in _FORMATS_READ:
        typer.echo(f"Error: invalid --format '{fmt}'. Choose: {', '.join(_FORMATS_READ)}", err=True)
        raise typer.Exit(1)

    from thyme.cli_refs import collect_entities, resolve_ref

    try:
        featureset_cls = resolve_ref(ref, module_path=module_path, expect="featureset")
    except (ValueError, AttributeError, FileNotFoundError, ImportError) as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(1)

    entities = collect_entities(entity)
    if not entities:
        typer.echo("Error: at least one --entity / -e is required.", err=True)
        raise typer.Exit(1)

    config = _resolve_config()
    if api_key:
        config.api_key = api_key
    if query_url:
        config.query_url = query_url

    client = ThymeClient(config=config)
    try:
        if len(entities) == 1:
            result = client.query(featureset_cls, entities[0])
        else:
            result = client.query_batch(featureset_cls, entities)
    except (HTTPStatusError, httpx.ConnectError, Exception) as exc:
        client.close()
        _query_error_exit(exc, config.query_url)
        return  # unreachable — typer.Exit is raised

    _render_dataframe(result.to_polars(), fmt, output, limit)
    _print_results_footer(result.query_run_id, config)
    client.close()


@app.command("query-offline")
def query_offline(
    ref: str = typer.Argument(..., help="Featureset reference, e.g. 'pkg.mod:UserFeatures'"),
    input: Optional[Path] = typer.Option(None, "-i", "--input", help=".parquet / .csv / .jsonl file with entities + timestamps"),
    entity: list[str] = typer.Option([], "-e", "--entity", help="Ad-hoc entity ID (repeatable; pairs with --at)"),
    at: list[str] = typer.Option([], "--at", help="ISO-8601 timestamp, paired 1:1 with --entity"),
    entity_column: str = typer.Option("entity_id", "--entity-column", help="Entity column name when reading from --input"),
    timestamp_column: str = typer.Option("timestamp", "--timestamp-column", help="Timestamp column name when reading from --input"),
    batch_size: int = typer.Option(5000, "--batch-size"),
    module_path: Optional[Path] = typer.Option(None, "-m", "--module", help="Import the module from a file path instead of dotted name"),
    fmt: str = typer.Option("table", "-f", "--format", help=f"Output format: {', '.join(_FORMATS_READ)}"),
    output: Optional[Path] = typer.Option(None, "-o", "--output", help="Write output to file (required for parquet/arrow)"),
    limit: int = typer.Option(20, "--limit"),
    query_url: Optional[str] = typer.Option(None, "--query-url", envvar="THYME_QUERY_URL"),
    api_key: Optional[str] = typer.Option(None, "--api-key", envvar="THYME_API_KEY"),
) -> None:
    """Historical / batch feature query with per-row timestamps."""
    if fmt not in _FORMATS_READ:
        typer.echo(f"Error: invalid --format '{fmt}'. Choose: {', '.join(_FORMATS_READ)}", err=True)
        raise typer.Exit(1)

    if input is not None and entity:
        typer.echo("Error: pass either --input OR --entity/--at pairs, not both.", err=True)
        raise typer.Exit(1)
    if input is None and not entity:
        typer.echo("Error: either --input FILE or at least one --entity/--at pair is required.", err=True)
        raise typer.Exit(1)
    if entity and len(entity) != len(at):
        typer.echo(f"Error: --entity count ({len(entity)}) must match --at count ({len(at)}).", err=True)
        raise typer.Exit(1)

    import polars as pl

    from thyme.cli_refs import read_entities_dataframe, resolve_ref

    try:
        featureset_cls = resolve_ref(ref, module_path=module_path, expect="featureset")
    except (ValueError, AttributeError, FileNotFoundError, ImportError) as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(1)

    if input is not None:
        try:
            entities_df = read_entities_dataframe(input)
        except (ValueError, FileNotFoundError) as exc:
            typer.echo(f"Error: {exc}", err=True)
            raise typer.Exit(1)
        if entity_column not in entities_df.columns:
            typer.echo(f"Error: --entity-column '{entity_column}' not found in {input}. Columns: {entities_df.columns}", err=True)
            raise typer.Exit(1)
        if timestamp_column not in entities_df.columns:
            typer.echo(f"Error: --timestamp-column '{timestamp_column}' not found in {input}. Columns: {entities_df.columns}", err=True)
            raise typer.Exit(1)
    else:
        entities_df = pl.DataFrame({entity_column: entity, timestamp_column: at})

    config = _resolve_config()
    if api_key:
        config.api_key = api_key
    if query_url:
        config.query_url = query_url

    client = ThymeClient(config=config)
    try:
        result = client.query_offline(
            featureset_cls,
            entities_df,
            entity_column=entity_column,
            timestamp_column=timestamp_column,
            batch_size=batch_size,
        )
    except (HTTPStatusError, httpx.ConnectError, Exception) as exc:
        client.close()
        _query_error_exit(exc, config.query_url)
        return

    _render_dataframe(result.to_polars(), fmt, output, limit)
    _print_results_footer(result.query_run_id, config)
    client.close()


@app.command()
def lookup(
    ref: str = typer.Argument(..., help="Dataset reference, e.g. 'pkg.mod:Purchase'"),
    entity: str = typer.Option(..., "-e", "--entity", help="Entity ID to look up"),
    at: Optional[str] = typer.Option(None, "--at", help="Optional ISO-8601 timestamp for point-in-time lookup"),
    module_path: Optional[Path] = typer.Option(None, "-m", "--module", help="Import the module from a file path instead of dotted name"),
    fmt: str = typer.Option("table", "-f", "--format", help=f"Output format: {', '.join(_FORMATS_LOOKUP)}"),
    query_url: Optional[str] = typer.Option(None, "--query-url", envvar="THYME_QUERY_URL"),
    api_key: Optional[str] = typer.Option(None, "--api-key", envvar="THYME_API_KEY"),
) -> None:
    """Direct dataset point lookup (raw row, no extractors)."""
    if fmt not in _FORMATS_LOOKUP:
        typer.echo(f"Error: invalid --format '{fmt}'. Choose: {', '.join(_FORMATS_LOOKUP)}", err=True)
        raise typer.Exit(1)

    from thyme.cli_refs import resolve_ref

    try:
        dataset_cls = resolve_ref(ref, module_path=module_path, expect="dataset")
    except (ValueError, AttributeError, FileNotFoundError, ImportError) as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(1)

    config = _resolve_config()
    if api_key:
        config.api_key = api_key
    if query_url:
        config.query_url = query_url

    client = ThymeClient(config=config)
    try:
        result = client.lookup(dataset_cls, entity, timestamp=at)
    except (HTTPStatusError, httpx.ConnectError, Exception) as exc:
        client.close()
        _query_error_exit(exc, config.query_url)
        return

    _render_dataframe(result.to_polars(), fmt, None, 1)
    _print_results_footer(result.query_run_id, config)
    client.close()


@app.command()
def inspect(
    ref: Optional[str] = typer.Argument(None, help="Optional featureset reference; omit to show full system status"),
    module_path: Optional[Path] = typer.Option(None, "-m", "--module", help="Import the module from a file path instead of dotted name"),
    json_output: bool = typer.Option(False, "--json", help="Output raw JSON"),
    api_url: Optional[str] = typer.Option(None, "--api-url", envvar="THYME_API_URL"),
) -> None:
    """Inspect system state from the definition-service.

    With no REF, prints a summary matching `thyme status`. With REF, prints
    detailed metadata for a single featureset.
    """
    from thyme.cli_refs import resolve_ref

    config = _resolve_config()
    if api_url:
        config.api_base = api_url
    client = ThymeClient(config=config)

    try:
        if ref is None:
            data = client.inspect()
        else:
            try:
                featureset_cls = resolve_ref(ref, module_path=module_path, expect="featureset")
            except (ValueError, AttributeError, FileNotFoundError, ImportError) as exc:
                typer.echo(f"Error: {exc}", err=True)
                client.close()
                raise typer.Exit(1)
            data = client.inspect(featureset_cls)
    except (HTTPStatusError, httpx.ConnectError) as exc:
        client.close()
        _query_error_exit(exc, config.api_base)
        return
    finally:
        client.close()

    if json_output:
        typer.echo(json.dumps(data, indent=2, default=str))
        return

    console = Console()
    if ref is None:
        # system-wide summary (mirrors status but via ThymeClient.inspect)
        if data.get("featuresets"):
            t = Table(title="Featuresets")
            t.add_column("Name")
            t.add_column("Features")
            for fs in data["featuresets"]:
                t.add_row(fs.get("name", ""), str(fs.get("feature_count", len(fs.get("features", [])))))
            console.print(t)
        if data.get("datasets"):
            t = Table(title="Datasets")
            t.add_column("Name")
            t.add_column("Version")
            for ds in data["datasets"]:
                t.add_row(ds.get("name", ""), str(ds.get("version", "")))
            console.print(t)
        return

    # single-featureset detail
    t = Table(title=f"Featureset: {data.get('name', '?')}")
    t.add_column("Field")
    t.add_column("Value")
    t.add_row("name", str(data.get("name", "")))
    t.add_row("version", str(data.get("version", "")))
    t.add_row("feature_count", str(data.get("feature_count", len(data.get("features", [])))))
    console.print(t)

    if data.get("features"):
        ft = Table(title="Features")
        ft.add_column("Name")
        ft.add_column("dtype")
        for f in data["features"]:
            ft.add_row(str(f.get("name", "")), str(f.get("dtype", "")))
        console.print(ft)

    if data.get("extractors"):
        et = Table(title="Extractors")
        et.add_column("Name")
        et.add_column("Inputs")
        et.add_column("Outputs")
        et.add_column("Version")
        for e in data["extractors"]:
            et.add_row(
                str(e.get("name", "")),
                ", ".join(e.get("inputs", [])),
                ", ".join(e.get("outputs", [])),
                str(e.get("version", 1)),
            )
        console.print(et)


def _as_api_base(url: str) -> str:
    """The service root, given either the root or the commit endpoint.

    `THYME_API_URL` is set to the full commit endpoint in some deployments,
    because that is what `thyme commit` wants. Every other call builds its own
    path from the root, so a value ending in the commit path would produce
    `.../api/v1/commit/api/v1/backfills`.
    """
    return url[: -len("/api/v1/commit")] if url.endswith("/api/v1/commit") else url.rstrip("/")


@app.command()
def backfill(
    job_name: Optional[str] = typer.Argument(None, help="Job to backfill, e.g. 'count_orders_job'"),
    list_only: bool = typer.Option(False, "--list", help="List backfills instead of starting one"),
    from_: Optional[str] = typer.Option(
        None, "--from", help="First event time to emit rows for (ISO-8601). Earlier events only build state."
    ),
    reset: bool = typer.Option(
        False, "--reset", help="Rebuild the job's state from its topic. Discards the state it has now."
    ),
    yes: bool = typer.Option(False, "--yes", "-y", help="Do not ask to confirm --reset"),
    wait: bool = typer.Option(False, "--wait", help="Block until the backfill completes"),
    timeout: float = typer.Option(1800.0, "--timeout", help="Seconds to wait with --wait"),
    json_output: bool = typer.Option(False, "--json", help="Output raw JSON"),
    api_url: Optional[str] = typer.Option(None, "--api-url", envvar="THYME_API_URL"),
    api_key: Optional[str] = typer.Option(None, "--api-key", envvar="THYME_API_KEY"),
) -> None:
    """Backfill a job's history, or list the backfills that have run.

    A backfill replays the job's input topic. Committing a new pipeline over a
    dataset that already has history asks for its backfill on its own. Use this
    command to run one again, or from a chosen date. For history the topic no
    longer holds, bump the source dataset's version: that re-reads the source.
    """
    config = _resolve_config()
    if api_url:
        config.api_base = _as_api_base(api_url)
    if api_key:
        config.api_key = api_key
    client = ThymeClient(config=config)

    try:
        if list_only:
            _print_backfills(client.list_backfills(job_name), json_output)
            return

        if not job_name:
            typer.echo("Error: give a job name, or use --list.", err=True)
            raise typer.Exit(1)

        # A reset deletes the job's state and rebuilds it from the topic. If the
        # topic no longer reaches as far back as the state does, the rebuilt
        # history is shorter than the one it replaced, and nothing puts the old
        # one back.
        if reset and not yes:
            typer.echo(
                f"--reset deletes every partition's state for '{job_name}' and rebuilds it\n"
                f"from {job_name}'s input topic. History the topic no longer holds is lost."
            )
            if not typer.confirm("Continue?"):
                typer.echo("Nothing was done.")
                raise typer.Exit(1)

        try:
            started = client.backfill(job_name, target_start=from_, reset=reset)
        except HTTPStatusError as exc:
            typer.echo(f"Error: {exc.response.status_code} {exc.response.text.strip()}", err=True)
            raise typer.Exit(1)

        backfill_id = started["backfill_id"]
        if json_output and not wait:
            typer.echo(json.dumps(started, indent=2))
        else:
            typer.echo(f"Started a backfill for {job_name} ({backfill_id}).")

        if not wait:
            if not json_output:
                typer.echo("Watch it with: thyme backfill --list")
            return

        seen: set[str] = set()

        def progress(row: dict) -> None:
            done = row.get("completed_partitions") or []
            total = row.get("partition_count")
            line = f"{row.get('status')} — {len(done)}/{total if total is not None else '?'} partitions"
            if line not in seen:
                seen.add(line)
                typer.echo(line)

        try:
            final = client.wait_for_backfill(
                backfill_id, timeout=timeout, on_progress=None if json_output else progress
            )
        except (RuntimeError, TimeoutError) as exc:
            typer.echo(f"Error: {exc}", err=True)
            raise typer.Exit(1)

        if json_output:
            typer.echo(json.dumps(final, indent=2))
        else:
            typer.echo(f"Completed at {final.get('completed_at')}.")
    finally:
        client.close()


def _print_backfills(rows: list[dict], json_output: bool) -> None:
    if json_output:
        typer.echo(json.dumps(rows, indent=2))
        return
    if not rows:
        typer.echo("No backfills.")
        return
    table = Table(title="Backfills")
    for column in ("Job", "Status", "Partitions", "Reset", "Started", "Finished"):
        table.add_column(column)
    for row in rows:
        done = row.get("completed_partitions") or []
        total = row.get("partition_count")
        table.add_row(
            row.get("job_name", ""),
            row.get("status", ""),
            f"{len(done)}/{total}" if total is not None else str(len(done)),
            "yes" if row.get("reset") else "",
            (row.get("created_at") or "")[:19],
            (row.get("completed_at") or "")[:19],
        )
    Console().print(table)


def main() -> None:
    app()


if __name__ == "__main__":
    main()
