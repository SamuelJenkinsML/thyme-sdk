import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import httpx
import pytest
from typer.testing import CliRunner

from thyme.cli import app
from thyme.dataset import clear_registry, get_commit_payload

runner = CliRunner()


# ---------------------------------------------------------------------------
# thyme status tests
# ---------------------------------------------------------------------------

MOCK_STATUS_RESPONSE = {
    "datasets": [{"name": "Review", "version": 1}],
    "pipelines": [{"name": "compute_stats", "version": 1, "input_datasets": ["Review"], "output_dataset": "Stats"}],
    "featuresets": [{"name": "RestaurantFeatures", "feature_count": 5}],
    "sources": [{"dataset": "Review", "connector_type": "jsonl"}],
    "jobs": [{"name": "compute_stats_job", "partition_count": 1}],
    "backfills": [],
    "latest_commit": {"id": "abc-123", "status": "committed", "created_at": "2024-01-01T00:00:00Z"},
    "recent_events": [
        {"id": "evt1", "event_type": "commit", "severity": "info", "source": "definition-service",
         "subject": "abc-123", "message": "Committed 1 dataset(s)", "detail": None, "created_at": "2024-01-01T00:00:00Z"},
    ],
}


def test_status_displays_summary():
    """thyme status displays dataset and pipeline names in a summary table."""
    # Given: a mock /api/v1/status endpoint returning definitions
    with patch("httpx.get") as mock_get:
        def side_effect(url, **kwargs):
            if "/api/v1/status" in url:
                resp = MagicMock()
                resp.status_code = 200
                resp.json.return_value = MOCK_STATUS_RESPONSE
                resp.raise_for_status = MagicMock()
                return resp
            if "/health" in url:
                resp = MagicMock()
                resp.status_code = 200
                resp.json.return_value = {"status": "ok"}
                return resp
            raise httpx.ConnectError("unexpected url")

        mock_get.side_effect = side_effect

        # When: we run thyme status
        result = runner.invoke(app, ["status"])

    # Then: output contains dataset and pipeline names
    assert result.exit_code == 0, result.output
    assert "Review" in result.output
    assert "compute_stats" in result.output


def test_status_json_flag():
    """thyme status --json produces valid JSON output."""
    # Given: a mock status endpoint
    with patch("httpx.get") as mock_get:
        def side_effect(url, **kwargs):
            if "/api/v1/status" in url:
                resp = MagicMock()
                resp.status_code = 200
                resp.json.return_value = MOCK_STATUS_RESPONSE
                resp.raise_for_status = MagicMock()
                return resp
            if "/health" in url:
                resp = MagicMock()
                resp.status_code = 200
                resp.json.return_value = {"status": "ok"}
                return resp
            raise httpx.ConnectError("unexpected url")

        mock_get.side_effect = side_effect

        # When: we run thyme status --json
        result = runner.invoke(app, ["status", "--json"])

    # Then: output is valid JSON with expected structure
    assert result.exit_code == 0, result.output
    parsed = json.loads(result.output)
    assert "status" in parsed
    assert "services" in parsed
    assert parsed["status"]["datasets"][0]["name"] == "Review"


MOCK_AUTOSCALE_RESPONSE = {
    "mode": "recommend",
    "decided_at": "2026-12-02T10:02:00Z",
    "plan": {"plan": "grow", "to": 3},
    "policy": {"slo_secs": 30.0, "target": 0.99},
    "snapshot": {
        "spec_replicas": 2,
        "ready_replicas": 2,
        "settled": True,
        "jobs": [
            {"name": "payments_job", "partitions": 16, "p99_secs": 40.2, "good_ratio": 0.6},
            {"name": "velocity_job", "partitions": 16, "p99_secs": 2.7, "good_ratio": 1.0},
        ],
        "engines": [{}, {}],
    },
}


def _serving(autoscale_status: int):
    def side_effect(url, **kwargs):
        resp = MagicMock()
        resp.raise_for_status = MagicMock()
        if "/api/v1/autoscale" in url:
            resp.status_code = autoscale_status
            resp.json.return_value = MOCK_AUTOSCALE_RESPONSE
            return resp
        if "/api/v1/status" in url:
            resp.status_code = 200
            resp.json.return_value = MOCK_STATUS_RESPONSE
            return resp
        if "/health" in url:
            resp.status_code = 200
            resp.json.return_value = {"status": "ok"}
            return resp
        raise httpx.ConnectError("unexpected url")

    return side_effect


def test_status_shows_the_engine_fleet_the_recommendation_and_each_jobs_freshness():
    # Given: the control plane has an autoscale decision
    with patch("httpx.get") as mock_get:
        mock_get.side_effect = _serving(200)

        # When: we run thyme status
        result = runner.invoke(app, ["status"])

    # Then: the fleet, what the autoscaler would do, and each job's freshness are shown
    assert result.exit_code == 0, result.output
    out = result.output
    assert "2 engines" in out
    assert "settled" in out
    assert "grow to 3" in out
    assert "payments_job" in out and "40.2s" in out and "60%" in out
    assert "SLO 30s" in out


def test_status_without_an_autoscale_decision_still_works():
    # Given: a control plane that has not decided yet (404)
    with patch("httpx.get") as mock_get:
        mock_get.side_effect = _serving(404)
        result = runner.invoke(app, ["status"])

    # Then: the rest of the status is shown, with no fleet section
    assert result.exit_code == 0, result.output
    assert "Review" in result.output
    assert "Engine fleet" not in result.output


def test_status_json_includes_the_autoscale_decision():
    with patch("httpx.get") as mock_get:
        mock_get.side_effect = _serving(200)
        result = runner.invoke(app, ["status", "--json"])
    parsed = json.loads(result.output)
    assert parsed["autoscale"]["plan"] == {"plan": "grow", "to": 3}


def test_status_connection_error():
    """thyme status shows a clean error when the service is unreachable."""
    # Given: the API is unreachable
    with patch("httpx.get", side_effect=httpx.ConnectError("Connection refused")):
        # When: we run thyme status
        result = runner.invoke(app, ["status"])

    # Then: clean error message, non-zero exit
    assert result.exit_code != 0
    assert "Could not connect" in result.output or "Connection" in result.output


def test_status_checks_service_health():
    """thyme status pings health endpoints and shows up/down status."""
    # Given: definition-service healthy, query-server unhealthy
    with patch("httpx.get") as mock_get:
        def side_effect(url, **kwargs):
            if "/api/v1/status" in url:
                resp = MagicMock()
                resp.status_code = 200
                resp.json.return_value = MOCK_STATUS_RESPONSE
                resp.raise_for_status = MagicMock()
                return resp
            if "8080/health" in url:
                resp = MagicMock()
                resp.status_code = 200
                resp.json.return_value = {"status": "ok"}
                return resp
            if "8081/health" in url:
                raise httpx.ConnectError("refused")
            raise httpx.ConnectError("unexpected url")

        mock_get.side_effect = side_effect

        # When: we run thyme status
        result = runner.invoke(app, ["status"])

    # Then: shows health status for both services
    assert result.exit_code == 0, result.output
    assert "definition-service" in result.output.lower() or "Definition" in result.output
    assert "query-server" in result.output.lower() or "Query" in result.output


# ---------------------------------------------------------------------------
# thyme logs tests
# ---------------------------------------------------------------------------

MOCK_EVENTS_RESPONSE = [
    {"id": "evt1", "event_type": "commit", "severity": "info", "source": "definition-service",
     "subject": "abc-123", "message": "Committed 1 dataset(s)", "detail": None, "created_at": "2024-01-01T00:00:00Z"},
    {"id": "evt2", "event_type": "runner_spawn", "severity": "info", "source": "engine",
     "subject": "compute_stats_job", "message": "Spawning runner", "detail": None, "created_at": "2024-01-01T00:01:00Z"},
]


def test_logs_displays_events():
    """thyme logs displays event timeline."""
    # Given: a mock /api/v1/events endpoint
    with patch("httpx.get") as mock_get:
        resp = MagicMock()
        resp.status_code = 200
        resp.json.return_value = MOCK_EVENTS_RESPONSE
        resp.raise_for_status = MagicMock()
        mock_get.return_value = resp

        # When: we run thyme logs
        result = runner.invoke(app, ["logs"])

    # Then: output contains event information
    assert result.exit_code == 0, result.output
    assert "commit" in result.output.lower()
    assert "runner_spawn" in result.output.lower() or "runner" in result.output.lower()


def test_logs_limit_flag():
    """thyme logs --limit passes the limit as a query param."""
    # Given: a mock events endpoint
    with patch("httpx.get") as mock_get:
        resp = MagicMock()
        resp.status_code = 200
        resp.json.return_value = MOCK_EVENTS_RESPONSE
        resp.raise_for_status = MagicMock()
        mock_get.return_value = resp

        # When: we run thyme logs --limit 10
        result = runner.invoke(app, ["logs", "--limit", "10"])

    # Then: the limit is passed as a query param
    assert result.exit_code == 0, result.output
    call_kwargs = mock_get.call_args
    params = call_kwargs.kwargs.get("params", {})
    assert params.get("limit") == 10


def test_logs_severity_filter():
    """thyme logs --severity passes the filter as a query param."""
    # Given: a mock events endpoint
    with patch("httpx.get") as mock_get:
        resp = MagicMock()
        resp.status_code = 200
        resp.json.return_value = []
        resp.raise_for_status = MagicMock()
        mock_get.return_value = resp

        # When: we run thyme logs --severity error
        result = runner.invoke(app, ["logs", "--severity", "error"])

    # Then: the severity is passed as a query param
    assert result.exit_code == 0, result.output
    call_kwargs = mock_get.call_args
    params = call_kwargs.kwargs.get("params", {})
    assert params.get("severity") == "error"


def test_logs_json_flag():
    """thyme logs --json produces valid JSON output."""
    # Given: a mock events endpoint
    with patch("httpx.get") as mock_get:
        resp = MagicMock()
        resp.status_code = 200
        resp.json.return_value = MOCK_EVENTS_RESPONSE
        resp.raise_for_status = MagicMock()
        mock_get.return_value = resp

        # When: we run thyme logs --json
        result = runner.invoke(app, ["logs", "--json"])

    # Then: output is valid JSON
    assert result.exit_code == 0, result.output
    parsed = json.loads(result.output)
    assert isinstance(parsed, list)
    assert len(parsed) == 2
    assert parsed[0]["event_type"] == "commit"


def test_logs_connection_error():
    """thyme logs shows a clean error when the service is unreachable."""
    # Given: the API is unreachable
    with patch("httpx.get", side_effect=httpx.ConnectError("Connection refused")):
        # When: we run thyme logs
        result = runner.invoke(app, ["logs"])

    # Then: clean error message, non-zero exit
    assert result.exit_code != 0
    assert "Could not connect" in result.output or "Connection" in result.output


def test_get_commit_payload_shape(sample_dataset):
    # Given: a registered dataset (sample_dataset fixture)
    # When: we call get_commit_payload
    payload = get_commit_payload()

    # Then: payload has all four keys (full commit request shape)
    assert "datasets" in payload
    assert isinstance(payload["datasets"], list)
    assert len(payload["datasets"]) == 1
    assert "pipelines" in payload
    assert isinstance(payload["pipelines"], list)
    assert "featuresets" in payload
    assert isinstance(payload["featuresets"], list)
    assert "sources" in payload
    assert isinstance(payload["sources"], list)
    dataset_schema = payload["datasets"][0]
    assert dataset_schema["name"] == "SampleDataset"
    assert dataset_schema["version"] == 1
    assert dataset_schema["index"] is True
    assert "fields" in dataset_schema
    assert "dependencies" in dataset_schema


def test_get_commit_payload_multiple_datasets(make_dataset):
    # Given: multiple datasets registered
    make_dataset("DatasetA", index=True, version=1)
    make_dataset("DatasetB", index=False, version=2)

    # When: we call get_commit_payload
    payload = get_commit_payload()

    # Then: both datasets are in the list; full payload shape present
    names = {d["name"] for d in payload["datasets"]}
    assert names == {"DatasetA", "DatasetB"}
    assert "pipelines" in payload and isinstance(payload["pipelines"], list)
    assert "featuresets" in payload and isinstance(payload["featuresets"], list)
    assert "sources" in payload and isinstance(payload["sources"], list)


def test_commit_dry_run_with_module_prints_json():
    # Given: a test module that registers datasets
    clear_registry()

    # When: we run thyme commit -m tests.fixtures.sample_features --dry-run
    result = runner.invoke(app, ["commit", "-m", "tests.fixtures.sample_features", "--dry-run"])

    # Then: command succeeds and stdout contains valid JSON with full commit shape
    assert result.exit_code == 0
    parsed = json.loads(result.stdout)
    assert "datasets" in parsed
    assert len(parsed["datasets"]) == 1
    assert parsed["datasets"][0]["name"] == "Purchase"
    assert "pipelines" in parsed and isinstance(parsed["pipelines"], list)
    assert "featuresets" in parsed and isinstance(parsed["featuresets"], list)
    assert "sources" in parsed and isinstance(parsed["sources"], list)


def test_commit_dry_run_with_path_prints_json(tmp_path):
    # Given: a feature module file on disk
    feature_file = tmp_path / "features.py"
    feature_file.write_text("""\
from datetime import datetime
from thyme.dataset import dataset, field

@dataset(index=True, version=1)
class Purchase:
    user_id: int = field(key=True)
    amount: float = field()
    event_time: datetime = field(timestamp=True)
""")
    clear_registry()

    # When: we run thyme commit with file path --dry-run
    result = runner.invoke(app, ["commit", str(feature_file), "--dry-run"])

    # Then: command succeeds and stdout contains valid JSON with full commit shape
    assert result.exit_code == 0
    parsed = json.loads(result.stdout)
    assert parsed["datasets"][0]["name"] == "Purchase"
    assert "pipelines" in parsed and "featuresets" in parsed and "sources" in parsed


def test_commit_dry_run_with_output_writes_file(tmp_path):
    # Given: a test module and an output path
    output_file = tmp_path / "payload.json"
    clear_registry()

    # When: we run thyme commit -m tests.fixtures.sample_features --dry-run --output <path>
    result = runner.invoke(
        app,
        ["commit", "-m", "tests.fixtures.sample_features", "--dry-run", "--output", str(output_file)],
    )

    # Then: payload is written to the file with full commit shape
    assert result.exit_code == 0
    assert output_file.exists()
    parsed = json.loads(output_file.read_text())
    assert parsed["datasets"][0]["name"] == "Purchase"
    assert "pipelines" in parsed and "featuresets" in parsed and "sources" in parsed


def test_commit_requires_module_or_path():
    # Given: no module or path provided
    # When: we run thyme commit
    result = runner.invoke(app, ["commit"])

    # Then: command fails with error
    assert result.exit_code != 0
    assert "Provide either" in result.stdout or "Provide either" in result.stderr


def test_commit_rejects_both_module_and_path():
    # Given: both -m and path provided
    # When: we run thyme commit -m x path
    result = runner.invoke(app, ["commit", "-m", "foo", "bar.py"])

    # Then: command fails with error
    assert result.exit_code != 0
    assert "not both" in result.stdout or "not both" in result.stderr


def test_commit_dry_run_full_payload_restaurant_reviews():
    """Commit with restaurant review example produces datasets, pipelines, featuresets, sources."""
    examples_dir = Path(__file__).resolve().parent.parent.parent / "examples"
    features_file = examples_dir / "restaurant_reviews" / "features.py"
    if not features_file.exists():
        pytest.skip("examples/restaurant_reviews/features.py not found")
    clear_registry()

    result = runner.invoke(app, ["commit", str(features_file), "--dry-run"])

    assert result.exit_code == 0
    parsed = json.loads(result.stdout)
    assert "datasets" in parsed
    assert len(parsed["datasets"]) == 2  # Review, RestaurantRatingStats
    assert "pipelines" in parsed
    assert len(parsed["pipelines"]) == 1  # compute_stats
    assert "featuresets" in parsed
    assert len(parsed["featuresets"]) == 1  # RestaurantFeatures
    assert "sources" in parsed
    assert len(parsed["sources"]) == 1  # Review source
    assert parsed["pipelines"][0]["name"] == "compute_stats"
    assert parsed["pipelines"][0]["output_dataset"] == "RestaurantRatingStats"
    assert parsed["featuresets"][0]["name"] == "RestaurantFeatures"


def test_compile_commit_request_produces_serializable_bytes():
    """compile_commit_request returns a proto message that serializes to non-empty bytes."""
    # Given: the restaurant_reviews fixture is loaded
    examples_dir = Path(__file__).resolve().parent.parent.parent / "examples"
    features_file = examples_dir / "restaurant_reviews" / "features.py"
    if not features_file.exists():
        pytest.skip("examples/restaurant_reviews/features.py not found")
    clear_registry()

    # When: we build the commit payload and compile to protobuf
    from thyme.cli import _import_module_by_path
    _import_module_by_path(features_file)
    payload = get_commit_payload()
    from thyme.compiler import compile_commit_request
    proto_msg = compile_commit_request(
        message="test",
        datasets=payload["datasets"],
        pipelines=payload["pipelines"],
        featuresets=payload["featuresets"],
        sources=payload["sources"],
    )
    serialized = proto_msg.SerializeToString()

    # Then: serialized bytes are non-empty and re-parse correctly
    assert isinstance(serialized, bytes)
    assert len(serialized) > 0
    from thyme.gen import services_pb2
    reparsed = services_pb2.CommitRequest()
    reparsed.ParseFromString(serialized)
    assert len(reparsed.datasets) == 2
    assert len(reparsed.pipelines) == 1


def test_cli_commit_sends_protobuf_content_type():
    """CLI commit POSTs with Content-Type: application/protobuf by default."""
    # Given: a feature module and a mock HTTP transport
    examples_dir = Path(__file__).resolve().parent.parent.parent / "examples"
    features_file = examples_dir / "restaurant_reviews" / "features.py"
    if not features_file.exists():
        pytest.skip("examples/restaurant_reviews/features.py not found")
    clear_registry()

    captured_requests = []

    def mock_transport(request):
        captured_requests.append(request)
        return httpx.Response(200, json={
            "commit_id": "00000000-0000-0000-0000-000000000000",
            "datasets": 2,
            "pipelines": 1,
            "featuresets": 1,
            "sources": 1,
            "jobs_created": 1,
            "topics_created": [],
        })

    # When: we run thyme commit with a mock HTTP client
    with patch("httpx.post") as mock_post:
        mock_post.return_value = MagicMock(
            status_code=200,
            raise_for_status=MagicMock(return_value=None),
        )
        result = runner.invoke(app, ["commit", str(features_file)])

    # Then: the CLI exits successfully and posts with protobuf content type
    assert result.exit_code == 0, result.output
    assert mock_post.called
    call_kwargs = mock_post.call_args
    headers = call_kwargs.kwargs.get("headers", {})
    assert headers.get("Content-Type") == "application/protobuf"
    # protobuf send uses content=, not json=
    assert "content" in call_kwargs.kwargs
    assert "json" not in call_kwargs.kwargs


def test_cli_commit_dry_run_still_outputs_json():
    """--dry-run always prints JSON, not protobuf bytes."""
    # Given: a feature module
    clear_registry()

    # When: we run thyme commit --dry-run
    result = runner.invoke(app, ["commit", "-m", "tests.fixtures.sample_features", "--dry-run"])

    # Then: output is valid JSON (not binary protobuf)
    assert result.exit_code == 0
    parsed = json.loads(result.stdout)
    assert "datasets" in parsed


def test_commit_proto_failure_warns_and_falls_back_to_json():
    """When protobuf compilation fails, CLI warns on stderr and falls back to JSON."""
    clear_registry()

    with patch("thyme.compiler.compile_commit_request", side_effect=RuntimeError("proto not available")), \
         patch("httpx.post") as mock_post:
        mock_post.return_value = MagicMock(
            status_code=200,
            raise_for_status=MagicMock(return_value=None),
        )
        result = runner.invoke(app, ["commit", "-m", "tests.fixtures.sample_features"])

    assert result.exit_code == 0, result.output
    # Warning should appear on stderr
    assert "protobuf compilation failed" in result.output
    assert "falling back to JSON" in result.output
    # Success message should indicate JSON format
    assert "format=JSON" in result.output
    # Should have posted with json=, not content=
    call_kwargs = mock_post.call_args
    assert "json" in call_kwargs.kwargs


# ---------------------------------------------------------------------------
# TH-123: commit-time guardrail — warn when api_url is remote but a Postgres
# source's host is localhost (engine would fail to ingest from that source).
# ---------------------------------------------------------------------------

_PAYLOAD_WITH_LOCAL_POSTGRES = {
    "datasets": [],
    "pipelines": [],
    "featuresets": [],
    "sources": [
        {
            "connector_type": "postgres",
            "config": {
                "host": "localhost",
                "port": 5432,
                "user": "thyme",
                "password": "thyme",
                "database": "thyme",
                "table": "user_profiles",
            },
        }
    ],
}


def test_commit_warns_when_postgres_localhost_with_remote_api():
    """When --api-url targets a remote control plane and a PostgresSource has
    host=localhost, stderr emits a warning naming the offending table and
    pointing at the THYME_POSTGRES_HOST fix. The commit still proceeds.
    """
    clear_registry()
    with patch("thyme.cli.get_commit_payload", return_value=_PAYLOAD_WITH_LOCAL_POSTGRES), \
         patch("thyme.compiler.compile_commit_request", side_effect=RuntimeError("skip proto")), \
         patch("httpx.post") as mock_post:
        mock_post.return_value = MagicMock(
            status_code=200,
            raise_for_status=MagicMock(return_value=None),
        )
        result = runner.invoke(
            app,
            [
                "commit",
                "-m",
                "tests.fixtures.sample_features",
                "--api-url",
                "https://api.example.com/api/v1/commit",
            ],
        )

    assert result.exit_code == 0, result.output
    assert "PostgresSource for table 'user_profiles'" in result.output
    assert "host='localhost'" in result.output
    assert "https://api.example.com/api/v1/commit" in result.output
    assert "THYME_POSTGRES_HOST" in result.output


def test_commit_does_not_warn_when_both_local():
    """When the api_url is also localhost (local dev), no warning fires even if
    a PostgresSource has host=localhost — that's the expected configuration.
    """
    clear_registry()
    with patch("thyme.cli.get_commit_payload", return_value=_PAYLOAD_WITH_LOCAL_POSTGRES), \
         patch("thyme.compiler.compile_commit_request", side_effect=RuntimeError("skip proto")), \
         patch("httpx.post") as mock_post:
        mock_post.return_value = MagicMock(
            status_code=200,
            raise_for_status=MagicMock(return_value=None),
        )
        result = runner.invoke(
            app,
            [
                "commit",
                "-m",
                "tests.fixtures.sample_features",
                "--api-url",
                "http://localhost:8080/api/v1/commit",
            ],
        )

    assert result.exit_code == 0, result.output
    assert "PostgresSource for table" not in result.output
    assert "THYME_POSTGRES_HOST" not in result.output


# ---------------------------------------------------------------------------
# TH-306: --allow-retention-narrowing
# ---------------------------------------------------------------------------


def test_commit_does_not_allow_retention_narrowing_by_default():
    """Without the flag, the commit asks the server not to shorten retention."""
    clear_registry()

    with patch("thyme.compiler.compile_commit_request") as mock_compile, \
         patch("httpx.post") as mock_post:
        mock_compile.return_value = MagicMock(SerializeToString=MagicMock(return_value=b""))
        mock_post.return_value = MagicMock(
            status_code=200, raise_for_status=MagicMock(return_value=None)
        )
        result = runner.invoke(app, ["commit", "-m", "tests.fixtures.sample_features"])

    assert result.exit_code == 0, result.output
    # Given/When/Then: the default is the one that cannot destroy data. Asserting
    # on the value rather than its absence, because "the key was missing" and
    # "the key was False" are the same on the wire but not in intent.
    assert mock_compile.call_args.kwargs["allow_retention_narrowing"] is False


def test_commit_allow_retention_narrowing_flag_is_forwarded():
    """--allow-retention-narrowing reaches the commit request."""
    clear_registry()

    with patch("thyme.compiler.compile_commit_request") as mock_compile, \
         patch("httpx.post") as mock_post:
        mock_compile.return_value = MagicMock(SerializeToString=MagicMock(return_value=b""))
        mock_post.return_value = MagicMock(
            status_code=200, raise_for_status=MagicMock(return_value=None)
        )
        result = runner.invoke(
            app,
            ["commit", "-m", "tests.fixtures.sample_features", "--allow-retention-narrowing"],
        )

    assert result.exit_code == 0, result.output
    assert mock_compile.call_args.kwargs["allow_retention_narrowing"] is True


def test_commit_json_fallback_also_carries_the_narrowing_opt_in():
    """The JSON path is not a way to lose the flag."""
    clear_registry()

    # Given: protobuf compilation fails, so the CLI falls back to JSON.
    with patch("thyme.compiler.compile_commit_request", side_effect=RuntimeError("nope")), \
         patch("httpx.post") as mock_post:
        mock_post.return_value = MagicMock(
            status_code=200, raise_for_status=MagicMock(return_value=None)
        )
        result = runner.invoke(
            app,
            ["commit", "-m", "tests.fixtures.sample_features", "--allow-retention-narrowing"],
        )

    assert result.exit_code == 0, result.output
    # Then: the opt-in survives the fallback. Dropping it here would turn a
    # deliberate narrowing into a commit the server refuses, with a message
    # telling the user to pass a flag they already passed.
    posted = mock_post.call_args.kwargs["json"]
    assert posted["allow_retention_narrowing"] is True


# ---------------------------------------------------------------------------
# thyme backfill tests (TH-156)
# ---------------------------------------------------------------------------

MOCK_BACKFILL_ROWS = [
    {
        "id": "bf-1",
        "job_name": "count_orders_job",
        "source_dataset": "BfOrder",
        "status": "completed",
        "target_start": None,
        "reset": False,
        "completed_partitions": [0, 1, 2, 3],
        "partition_count": 4,
        "created_at": "2026-09-16T10:00:00+00:00",
        "completed_at": "2026-09-16T10:00:48+00:00",
        "error_message": None,
    },
    {
        "id": "bf-2",
        "job_name": "other_job",
        "source_dataset": "Other",
        "status": "running",
        "target_start": None,
        "reset": False,
        "completed_partitions": [],
        "partition_count": 1,
        "created_at": "2026-09-16T11:00:00+00:00",
        "completed_at": None,
        "error_message": None,
    },
]


def test_backfill_starts_a_replay_by_default():
    """Given a job name, when backfill runs, then it POSTs a replay request."""
    # Given: a control plane that accepts the request
    with patch("thyme.client.ThymeClient.backfill") as mock_backfill:
        mock_backfill.return_value = {
            "backfill_id": "bf-9",
            "job_name": "count_orders_job",
            "reset": False,
        }

        # When: the job is backfilled with no options
        result = runner.invoke(app, ["backfill", "count_orders_job"])

    # Then: a replay was asked for, with no target start and no reset
    assert result.exit_code == 0, result.output
    mock_backfill.assert_called_once_with(
        "count_orders_job", target_start=None, reset=False
    )
    assert "bf-9" in result.output


def test_backfill_passes_the_target_start_through():
    """Given --from, when backfill runs, then it reaches the client."""
    # Given: a control plane that accepts the request
    with patch("thyme.client.ThymeClient.backfill") as mock_backfill:
        mock_backfill.return_value = {
            "backfill_id": "bf-10",
            "job_name": "count_orders_job",
            "reset": False,
        }

        # When: a backfill from a chosen date is asked for
        result = runner.invoke(
            app, ["backfill", "count_orders_job", "--from", "2026-06-01T00:00:00Z"]
        )

    # Then: it is passed on unchanged
    assert result.exit_code == 0, result.output
    mock_backfill.assert_called_once_with(
        "count_orders_job", target_start="2026-06-01T00:00:00Z", reset=False
    )


def test_backfill_has_no_mode_option():
    """Given --mode, when backfill runs, then it is refused before any request.

    Re-reading a source into the dataset's shared topic counted every record
    again for every pipeline on it. History deeper than the topic comes from
    bumping the dataset's version instead.
    """
    # Given: nothing — the check is local
    with patch("thyme.client.ThymeClient.backfill") as mock_backfill:
        # When: a re-poll is asked for
        result = runner.invoke(app, ["backfill", "count_orders_job", "--mode", "repoll"])

    # Then: the option does not exist, and the service is never asked
    assert result.exit_code != 0
    mock_backfill.assert_not_called()


def test_backfill_asks_before_a_reset_and_does_nothing_when_refused():
    """Given --reset without --yes, when the prompt is declined, then nothing runs.

    A reset deletes the job's state and rebuilds it from the topic. History the
    topic no longer holds does not come back, so it is not a default.
    """
    # Given: a control plane that would accept the request
    with patch("thyme.client.ThymeClient.backfill") as mock_backfill:
        # When: the confirmation is declined
        result = runner.invoke(app, ["backfill", "count_orders_job", "--reset"], input="n\n")

    # Then: no request was made
    assert result.exit_code == 1
    assert "Nothing was done." in result.output
    mock_backfill.assert_not_called()


def test_backfill_reset_proceeds_with_yes():
    """Given --reset --yes, when backfill runs, then it asks nothing and resets."""
    # Given: a control plane that accepts the request
    with patch("thyme.client.ThymeClient.backfill") as mock_backfill:
        mock_backfill.return_value = {
            "backfill_id": "bf-11",
            "job_name": "count_orders_job",
            "reset": True,
        }

        # When: the reset is confirmed up front
        result = runner.invoke(app, ["backfill", "count_orders_job", "--reset", "--yes"])

    # Then: the reset was requested
    assert result.exit_code == 0, result.output
    mock_backfill.assert_called_once_with(
        "count_orders_job", target_start=None, reset=True
    )


def test_backfill_list_filters_by_job():
    """Given --list with a job name, when it runs, then only that job is shown."""
    # Given: two jobs' backfills
    with patch("thyme.client.ThymeClient.list_backfills") as mock_list:
        mock_list.return_value = [MOCK_BACKFILL_ROWS[0]]

        # When: one job is listed
        result = runner.invoke(app, ["backfill", "count_orders_job", "--list", "--json"])

    # Then: the client did the filtering, and the row comes back
    assert result.exit_code == 0, result.output
    mock_list.assert_called_once_with("count_orders_job")
    rows = json.loads(result.output)
    assert [r["job_name"] for r in rows] == ["count_orders_job"]


def test_backfill_list_shows_partition_progress():
    """Given --list, when a replay is part-done, then the table shows how far."""
    # Given: one completed backfill and one running
    with patch("thyme.client.ThymeClient.list_backfills") as mock_list:
        mock_list.return_value = MOCK_BACKFILL_ROWS

        # When: they are listed
        result = runner.invoke(app, ["backfill", "--list"])

    # Then: the partition progress is visible
    assert result.exit_code == 0, result.output
    assert "4/4" in result.output
    assert "0/1" in result.output


def test_backfill_requires_a_job_name_unless_listing():
    """Given no job name and no --list, when backfill runs, then it explains."""
    # Given: nothing
    # When: the command is run bare
    result = runner.invoke(app, ["backfill"])

    # Then: it asks for a job name
    assert result.exit_code == 1
    assert "job name" in result.output


def test_backfill_wait_polls_until_the_replay_completes():
    """Given --wait, when the replay completes, then the final row is reported."""
    # Given: a started backfill that completes on the second poll
    with (
        patch("thyme.client.ThymeClient.backfill") as mock_backfill,
        patch("thyme.client.ThymeClient.wait_for_backfill") as mock_wait,
    ):
        mock_backfill.return_value = {
            "backfill_id": "bf-1",
            "job_name": "count_orders_job",
            "reset": False,
        }
        mock_wait.return_value = MOCK_BACKFILL_ROWS[0]

        # When: the caller waits for it
        result = runner.invoke(app, ["backfill", "count_orders_job", "--wait"])

    # Then: it waited on the id it started, and reported the finish
    assert result.exit_code == 0, result.output
    assert mock_wait.call_args.args[0] == "bf-1"
    assert "2026-09-16T10:00:48" in result.output


def test_backfill_wait_reports_a_failure_as_an_error():
    """Given a backfill that fails, when --wait is used, then the CLI exits 1."""
    # Given: a wait that raises
    with (
        patch("thyme.client.ThymeClient.backfill") as mock_backfill,
        patch("thyme.client.ThymeClient.wait_for_backfill") as mock_wait,
    ):
        mock_backfill.return_value = {
            "backfill_id": "bf-1",
            "job_name": "count_orders_job",
            "reset": False,
        }
        mock_wait.side_effect = RuntimeError("Backfill bf-1 failed: the topic was deleted")

        # When: the caller waits for it
        result = runner.invoke(app, ["backfill", "count_orders_job", "--wait"])

    # Then: the reason is reported, not swallowed
    assert result.exit_code == 1
    assert "the topic was deleted" in result.output


def test_backfill_reports_a_conflict_from_the_service():
    """Given a backfill already running, when another is asked for, then 409 shows."""
    # Given: a service that refuses with 409
    with patch("thyme.client.ThymeClient.backfill") as mock_backfill:
        response = httpx.Response(
            409,
            text="Backfill bf-1 for job 'count_orders_job' is running.",
            request=httpx.Request("POST", "http://localhost:8080/api/v1/backfills"),
        )
        mock_backfill.side_effect = httpx.HTTPStatusError(
            "conflict", request=response.request, response=response
        )

        # When: a second backfill is asked for
        result = runner.invoke(app, ["backfill", "count_orders_job"])

    # Then: the service's reason reaches the operator
    assert result.exit_code == 1
    assert "409" in result.output
    assert "is running" in result.output


def test_as_api_base_strips_the_commit_endpoint():
    """Given THYME_API_URL set to the commit endpoint, then the root is derived.

    Some deployments set THYME_API_URL to the full commit URL, because that is
    what `thyme commit` wants. Every other call builds its own path.
    """
    from thyme.cli import _as_api_base

    assert _as_api_base("http://alb.example/api/v1/commit") == "http://alb.example"
    assert _as_api_base("http://alb.example/") == "http://alb.example"
    assert _as_api_base("http://alb.example") == "http://alb.example"


def test_status_reports_backfill_progress_in_partitions():
    """Given a backfill, when status runs, then it shows partitions.

    A replay ingests no records; the partitions handed over to live processing
    are the only progress it has.
    """
    # Given a status endpoint reporting one completed replay
    status = dict(MOCK_STATUS_RESPONSE)
    status["backfills"] = [MOCK_BACKFILL_ROWS[0]]
    with patch("httpx.get") as mock_get:
        def side_effect(url, **kwargs):
            resp = MagicMock()
            resp.status_code = 200
            resp.json.return_value = status if "/api/v1/status" in url else {}
            resp.raise_for_status.return_value = None
            return resp
        mock_get.side_effect = side_effect

        # When status runs
        result = runner.invoke(app, ["status"])

    # Then the progress is partitions
    assert result.exit_code == 0, result.output
    assert "4/4" in result.output


# ---------------------------------------------------------------------------
# thyme commit and backfills (TH-382)
# ---------------------------------------------------------------------------


def test_commit_dry_run_allows_a_backfill_by_default():
    """Given a plain commit, then the payload allows the backfill it may start."""
    clear_registry()

    result = runner.invoke(app, ["commit", "-m", "tests.fixtures.sample_features", "--dry-run"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["backfill"] is True


def test_commit_no_backfill_disallows_one_in_the_payload():
    """Given --no-backfill, then the payload tells the control plane to refuse
    a commit that would backfill."""
    clear_registry()

    result = runner.invoke(
        app, ["commit", "-m", "tests.fixtures.sample_features", "--dry-run", "--no-backfill"]
    )

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["backfill"] is False


def _posting(response: httpx.Response):
    """Patch httpx.post to return `response` for every attempt, proto or JSON."""
    return patch("httpx.post", return_value=response)


def test_commit_reports_the_backfills_it_started():
    """Given a commit that starts a backfill, then the CLI says so.

    A commit starts backfills on its own, and one can be a large job. Finding
    out later in `thyme status` is the surprise this line prevents.
    """
    clear_registry()
    response = httpx.Response(
        200,
        json={
            "commit_id": "c-1",
            "backfills_created": 1,
            "backfills": [{"job_name": "count_orders_job"}],
        },
        request=httpx.Request("POST", "http://localhost:8080/api/v1/commit"),
    )

    with _posting(response):
        result = runner.invoke(app, ["commit", "-m", "tests.fixtures.sample_features"])

    assert result.exit_code == 0, result.output
    assert "Backfilling count_orders_job" in result.output


def test_commit_no_backfill_surfaces_the_refusal_and_the_jobs():
    """Given --no-backfill and a commit that would backfill, then the CLI exits
    1 and names the jobs, so the author knows what to change."""
    clear_registry()
    response = httpx.Response(
        409,
        text=(
            "this commit would backfill 1 job(s): count_orders_job. It was sent with "
            "backfill disallowed, so nothing was stored."
        ),
        request=httpx.Request("POST", "http://localhost:8080/api/v1/commit"),
    )

    with _posting(response):
        result = runner.invoke(
            app, ["commit", "-m", "tests.fixtures.sample_features", "--no-backfill"]
        )

    assert result.exit_code == 1
    assert "409" in result.output
    assert "count_orders_job" in result.output
    assert "nothing was stored" in result.output
