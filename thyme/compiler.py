"""Compiler: converts SDK registry objects to protobuf CommitRequest."""
from typing import List

from thyme.decision import collect_providers
from thyme.gen import (
    connector_pb2,
    dataset_pb2,
    decision_pb2,
    expr_pb2,
    featureset_pb2,
    metadata_pb2,
    policy_pb2,
    provider_pb2,
    pycode_pb2,
    schema_pb2,
    services_pb2,
)

TYPE_MAP = {
    "int": schema_pb2.DataType(int_type=schema_pb2.IntType()),
    "float": schema_pb2.DataType(float_type=schema_pb2.FloatType()),
    "str": schema_pb2.DataType(string_type=schema_pb2.StringType()),
    "bool": schema_pb2.DataType(bool_type=schema_pb2.BoolType()),
    "datetime": schema_pb2.DataType(timestamp_type=schema_pb2.TimestampType()),
}


def _type_str_to_proto(type_str: str) -> schema_pb2.DataType:
    return TYPE_MAP.get(type_str, schema_pb2.DataType(string_type=schema_pb2.StringType()))


_SECRET_KIND_MAP = {
    "literal": connector_pb2.SecretRef.LITERAL,
    "env": connector_pb2.SecretRef.ENV,
    "arn": connector_pb2.SecretRef.ARN,
    "name": connector_pb2.SecretRef.NAME,
}


def _make_secret_ref(value: object) -> connector_pb2.SecretRef:
    """Convert a credential dict (`{"kind": ..., "value": ...}`) to a SecretRef.

    Connector `to_dict()` always emits the tagged dict shape for credential
    fields; plain strings are accepted as a courtesy for legacy callers and
    treated as literals.
    """
    if isinstance(value, dict):
        kind = value.get("kind", "literal")
        v = value.get("value", "")
    else:
        kind = "literal"
        v = value or ""
    proto_kind = _SECRET_KIND_MAP.get(kind, connector_pb2.SecretRef.LITERAL)
    return connector_pb2.SecretRef(kind=proto_kind, value=v)


def _make_metadata(meta: dict | None) -> metadata_pb2.EntityMetadata | None:
    """Build an EntityMetadata proto from the registry-shaped dict.

    Returns None when no metadata is present; callers leave the field unset
    so the wire form stays compact for entities that didn't opt in. Empty
    string fields on the proto map to "not specified" — consistent with
    proto3 default-value semantics.
    """
    if not meta:
        return None
    return metadata_pb2.EntityMetadata(
        description=meta.get("description") or "",
        owner=meta.get("owner") or "",
        tags=dict(meta.get("tags") or {}),
        project=meta.get("project") or "",
        deprecated=bool(meta.get("deprecated", False)),
        deprecation_reason=meta.get("deprecation_reason") or "",
        replacement=meta.get("replacement") or "",
    )


def _make_pycode(source_code: str, entry_point: str = "") -> pycode_pb2.PyCode:
    return pycode_pb2.PyCode(
        entry_point=entry_point,
        source_code=source_code,
        generated_code=source_code,
        imports="",
    )


def compile_expectation(spec: dict) -> dataset_pb2.Expectation:
    kwargs = {
        "type": spec["type"],
        "column": spec["column"],
        "mostly": spec.get("mostly", 1.0),
    }
    if spec.get("min_value") is not None:
        kwargs["min_value"] = spec["min_value"]
    if spec.get("max_value") is not None:
        kwargs["max_value"] = spec["max_value"]
    if spec.get("values"):
        kwargs["values"] = spec["values"]
    if spec.get("type_name") is not None:
        kwargs["type_name"] = spec["type_name"]
    return dataset_pb2.Expectation(**kwargs)


def compile_dataset(ds_meta: dict) -> dataset_pb2.Dataset:
    fields = []
    for f in ds_meta["fields"]:
        dtype = _type_str_to_proto(f["type"])
        if f.get("optional"):
            dtype = schema_pb2.DataType(
                optional_type=schema_pb2.OptionalType(inner=dtype)
            )
        fields.append(schema_pb2.Field(
            name=f["name"],
            dtype=dtype,
            is_key=f.get("key", False),
            is_timestamp=f.get("timestamp", False),
        ))

    expectations = [
        compile_expectation(e) for e in ds_meta.get("expectations", [])
    ]

    return dataset_pb2.Dataset(
        name=ds_meta["name"],
        version=ds_meta["version"],
        schema=schema_pb2.DSSchema(fields=fields),
        indexed=ds_meta.get("index", False),
        expectations=expectations,
        metadata=_make_metadata(ds_meta.get("metadata")),
        # Empty string when unspecified — the server reads that as "use the
        # deployment default" rather than "retain nothing".
        retention=ds_meta.get("retention", ""),
        # 0 when undeclared: the server keeps an existing topic's count or
        # applies its default.
        partitions=ds_meta.get("partitions", 0),
    )


def compile_pipeline(pipeline_meta: dict) -> dataset_pb2.Pipeline:
    operators = []
    for op in pipeline_meta.get("operators", []):
        if "filter" in op:
            spec = op["filter"]
            if "pycode" in spec:
                pc = spec["pycode"]
                operators.append(dataset_pb2.Operator(
                    id=f"filter:{pc.get('entry_point', '')}",
                    filter=dataset_pb2.Filter(
                        pycode=pycode_pb2.PyCode(
                            source_code=pc["source_code"],
                            entry_point=pc["entry_point"],
                            generated_code=pc["source_code"],
                            imports="",
                        ),
                    ),
                ))
            else:
                predicate = spec["predicate"]
                if not isinstance(predicate, expr_pb2.Predicate):
                    raise TypeError(
                        f"filter predicate must be a Predicate proto, got {type(predicate).__name__}"
                    )
                operators.append(dataset_pb2.Operator(
                    id="filter",
                    filter=dataset_pb2.Filter(predicate=predicate),
                ))
        elif "assign" in op:
            spec = op["assign"]
            value = spec["value"]
            if not isinstance(value, expr_pb2.Derivation):
                raise TypeError(
                    f"assign value must be a Derivation proto, got {type(value).__name__}"
                )
            assign_msg = dataset_pb2.Assign(
                column=spec["column"],
                value=value,
            )
            if "dtype" in spec:
                assign_msg.dtype.CopyFrom(spec["dtype"])
            operators.append(dataset_pb2.Operator(
                id=f"assign:{spec['column']}",
                assign=assign_msg,
            ))
        elif "transform" in op:
            spec = op["transform"]
            pc = spec.get("pycode") or {}
            source_code = pc.get("source_code", "")
            entry_point = pc.get("entry_point", "")
            if not source_code or not entry_point:
                raise ValueError(
                    "transform op requires pycode.source_code and pycode.entry_point"
                )
            operators.append(dataset_pb2.Operator(
                id=f"transform:{entry_point}",
                transform=dataset_pb2.Transform(
                    pycode=pycode_pb2.PyCode(
                        source_code=source_code,
                        entry_point=entry_point,
                        generated_code=source_code,
                        imports="",
                    ),
                ),
            ))
        elif "temporal_join" in op:
            tj = op["temporal_join"]
            operators.append(dataset_pb2.Operator(
                id="temporal_join",
                temporal_join=dataset_pb2.TemporalJoin(
                    right_dataset=tj.get("right_dataset", ""),
                    left_key_field=tj.get("left_key_field", ""),
                    right_key_field=tj.get("right_key_field", ""),
                    select_fields=tj.get("select_fields", []),
                ),
            ))
        elif "aggregate" in op:
            agg = op["aggregate"]
            specs = []
            for s in agg.get("specs", []):
                agg_spec = dataset_pb2.AggSpec(
                    agg_type=s["type"],
                    field=s["field"],
                    window=s["window"],
                    output_field=s["output_field"],
                )
                # Last/LastK retention + flags (typed optional proto fields).
                if "k" in s:
                    agg_spec.k = s["k"]
                if "dedup" in s:
                    agg_spec.dedup = s["dedup"]
                if "dropnull" in s:
                    agg_spec.dropnull = s["dropnull"]
                predicate = s.get("predicate")
                if predicate is not None:
                    if not isinstance(predicate, expr_pb2.Predicate):
                        raise TypeError(
                            f"aggregate predicate must be a Predicate proto, "
                            f"got {type(predicate).__name__}"
                        )
                    agg_spec.predicate.CopyFrom(predicate)
                specs.append(agg_spec)
            operators.append(dataset_pb2.Operator(
                id="aggregate",
                aggregate=dataset_pb2.Aggregate(
                    keys=agg.get("keys", []),
                    specs=specs,
                ),
            ))

    pycode = None
    if "source_code" in pipeline_meta:
        pycode = _make_pycode(pipeline_meta["source_code"], pipeline_meta["name"])

    # Absent means the default — every row the input topic retains. Sending no
    # Backfill message says exactly that, and is what an older SDK sends.
    bf = pipeline_meta.get("backfill")
    backfill = (
        dataset_pb2.Backfill(enabled=bf.get("enabled", True), since=bf.get("since") or "")
        if bf
        else None
    )

    return dataset_pb2.Pipeline(
        name=pipeline_meta["name"],
        version=pipeline_meta.get("version", 1),
        input_datasets=pipeline_meta.get("input_datasets", []),
        output_dataset=pipeline_meta.get("output_dataset", ""),
        operators=operators,
        pycode=pycode,
        backfill=backfill,
    )


_EXTRACTOR_KIND_MAP = {
    "PY_FUNC": featureset_pb2.PY_FUNC,
    "LOOKUP": featureset_pb2.LOOKUP,
    "DECISION": featureset_pb2.DECISION,
}


def _question_pb(question: dict) -> decision_pb2.Question:
    kind = question["type"]
    if kind == "choice":
        return decision_pb2.Question(choice=decision_pb2.Question.Choice(
            instructions=question["instructions"],
            options=[
                decision_pb2.Question.ChoiceOption(key=key, description=meaning)
                for key, meaning in question["criteria"].items()
            ],
        ))
    if kind == "score":
        return decision_pb2.Question(score=decision_pb2.Question.Score(
            instructions=question["instructions"], levels=question["criteria"],
        ))
    return decision_pb2.Question(noul=decision_pb2.Question.Noul(instructions=question["instructions"]))


def _decision_pb(spec: dict) -> decision_pb2.DecisionSpec:
    return decision_pb2.DecisionSpec(
        provider=spec["provider"],
        model=spec["model"],
        allow_alias=spec.get("allow_alias", False),
        state=spec["state"],
        question=_question_pb(spec["question"]),
        deadline_ms=spec.get("deadline_ms"),
        retries=spec.get("retries"),
    )


def _policy_pb(policy: dict) -> policy_pb2.Policy:
    return policy_pb2.Policy(
        output=policy["output"],
        version=policy["version"],
        rules=[policy_pb2.Rule(label=r["label"], when=r.get("when")) for r in policy["rules"]],
        fallback=policy["fallback"],
    )


def compile_provider(provider: dict) -> provider_pb2.Provider:
    api_key = provider.get("api_key")
    return provider_pb2.Provider(
        name=provider["name"],
        format=provider_pb2.Provider.SYSTEMONE,
        base_url=provider["base_url"],
        api_key=_make_secret_ref(api_key) if api_key is not None else None,
        rate_limit_per_s=provider.get("rate_limit_per_s"),
        samples=provider.get("samples"),
        input_price_per_mtok=provider.get("input_price_per_mtok"),
        output_price_per_mtok=provider.get("output_price_per_mtok"),
    )


def _literal_pb_for_default(value):
    """Lower a Python scalar default value into a Literal proto (the same
    union shape used by expression filters/assigns). Returns None if the
    value is None — proto-side, an absent default means "no default; return
    null on miss"."""
    from thyme.gen import expr_pb2

    if value is None:
        return None
    if isinstance(value, bool):
        return expr_pb2.Literal(bool_value=value)
    if isinstance(value, int):
        return expr_pb2.Literal(int_value=value)
    if isinstance(value, float):
        return expr_pb2.Literal(float_value=value)
    if isinstance(value, str):
        return expr_pb2.Literal(string_value=value)
    raise TypeError(
        f"feature(default=...) only supports str/int/float/bool, got "
        f"{type(value).__name__}"
    )


def compile_featureset(fs_meta: dict) -> featureset_pb2.Featureset:
    features = []
    for f in fs_meta.get("features", []):
        dtype = _type_str_to_proto(f["dtype"])
        if f.get("optional"):
            dtype = schema_pb2.DataType(
                optional_type=schema_pb2.OptionalType(inner=dtype)
            )
        feature_kwargs = {"name": f["name"], "dtype": dtype}
        # Request-time feature (TH-216): carry the marker + optional default into
        # the proto so the CLI's proto commit path doesn't silently drop them.
        if f.get("request"):
            feature_kwargs["request"] = True
            if f.get("default") is not None:
                feature_kwargs["default"] = _literal_pb_for_default(f.get("default"))
        if f.get("description") is not None:
            feature_kwargs["description"] = f["description"]
        features.append(featureset_pb2.Feature(**feature_kwargs))

    extractors = []
    for ext in fs_meta.get("extractors", []):
        pycode = None
        if "source_code" in ext:
            pycode = _make_pycode(ext["source_code"], ext["name"])
        elif ext.get("pycode") and "source_code" in ext["pycode"]:
            pc = ext["pycode"]
            pycode = _make_pycode(pc["source_code"], pc.get("entry_point", ext["name"]))

        kind_str = ext.get("kind", "PY_FUNC")
        kind = _EXTRACTOR_KIND_MAP.get(kind_str, featureset_pb2.PY_FUNC)

        lookup_info_pb = None
        if ext.get("lookup_info"):
            li = ext["lookup_info"]
            lookup_info_pb = featureset_pb2.LookupInfo(
                dataset_name=li["dataset_name"],
                field_name=li["field_name"],
                default=_literal_pb_for_default(li.get("default")),
            )

        extractors.append(featureset_pb2.Extractor(
            name=ext["name"],
            inputs=ext.get("inputs", []),
            outputs=ext.get("outputs", []),
            deps=ext.get("deps", []),
            pycode=pycode,
            version=ext.get("version", 1),
            kind=kind,
            lookup_info=lookup_info_pb,
            decision=_decision_pb(ext["decision"]) if ext.get("decision") else None,
        ))

    fs_kwargs = {
        "name": fs_meta["name"],
        "features": features,
        "extractors": extractors,
        "metadata": _make_metadata(fs_meta.get("metadata")),
        "policies": [_policy_pb(p) for p in fs_meta.get("policies", [])],
    }
    if fs_meta.get("record_mode") is not None:
        fs_kwargs["record_mode"] = fs_meta["record_mode"]
    return featureset_pb2.Featureset(**fs_kwargs)


def compile_source(src_meta: dict) -> connector_pb2.Source:
    source = connector_pb2.Source(
        dataset=src_meta["dataset"],
        cursor=src_meta.get("cursor", ""),
        every=src_meta.get("every", ""),
        max_lateness=src_meta.get("max_lateness", ""),
        cdc=src_meta.get("cdc", "append"),
        partition_key=src_meta.get("partition_key", ""),
        metadata=_make_metadata(src_meta.get("metadata")),
    )
    config = src_meta.get("config", {})
    connector_type = src_meta.get("connector_type", "")
    if connector_type == "iceberg":
        source.iceberg.CopyFrom(connector_pb2.IcebergSource(
            catalog=config.get("catalog", ""),
            database=config.get("database", ""),
            table=config.get("table", ""),
        ))
    elif connector_type == "postgres":
        # No connection defaults here. `PostgresSource.to_dict()` deliberately
        # omits anything the user did not set so the engine can inherit it from
        # DATABASE_URL (TH-311); re-adding `5432` and `"prefer"` on the way to
        # the proto would put the guess straight back. proto3 scalars have no
        # presence, so "unset" travels as the zero value — `""` and `0` — which
        # is exactly what the engine reads as absent.
        #
        # `schema` keeps its default: it names a namespace *inside* whichever
        # database is reached, so DATABASE_URL has nothing to say about it.
        source.postgres.CopyFrom(connector_pb2.PostgresSource(
            host=config.get("host", ""),
            port=config.get("port", 0),
            database=config.get("database", ""),
            table=config.get("table", ""),
            user=config.get("user", ""),
            password=_make_secret_ref(config.get("password", "")),
            schema=config.get("schema", "public"),
            sslmode=config.get("sslmode", ""),
        ))
    elif connector_type == "s3json":
        source.s3json.CopyFrom(connector_pb2.S3JsonSource(
            bucket=config.get("bucket", ""),
            prefix=config.get("prefix", ""),
            region=config.get("region", "us-east-1"),
        ))
    elif connector_type == "kafka":
        source.kafka.CopyFrom(connector_pb2.KafkaSource(
            brokers=config.get("brokers", ""),
            topic=config.get("topic", ""),
            security_protocol=config.get("security_protocol", "PLAINTEXT"),
            sasl_mechanism=config.get("sasl_mechanism", ""),
            sasl_username=config.get("sasl_username", ""),
            sasl_password=_make_secret_ref(config.get("sasl_password", "")),
            format=config.get("format", "json"),
            group_id=config.get("group_id", ""),
            schema_registry_url=config.get("schema_registry_url", ""),
        ))
    elif connector_type == "kinesis":
        source.kinesis.CopyFrom(connector_pb2.KinesisSource(
            stream_arn=config.get("stream_arn", ""),
            role_arn=_make_secret_ref(config.get("role_arn", "")),
            region=config.get("region", ""),
            init_position=config.get("init_position", "latest"),
            format=config.get("format", "json"),
            endpoint_url=config.get("endpoint_url", ""),
        ))
    elif connector_type == "snowflake":
        source.snowflake.CopyFrom(connector_pb2.SnowflakeSource(
            account=config.get("account", ""),
            database=config.get("database", ""),
            schema=config.get("schema", "PUBLIC"),
            warehouse=config.get("warehouse", ""),
            role=config.get("role", ""),
            table=config.get("table", ""),
            user=config.get("user", ""),
            password=_make_secret_ref(config.get("password", "")),
            private_key=_make_secret_ref(config.get("private_key", "")),
            private_key_passphrase=_make_secret_ref(config.get("private_key_passphrase", "")),
            endpoint_url=config.get("endpoint_url", ""),
        ))
    elif connector_type == "bigquery":
        source.bigquery.CopyFrom(connector_pb2.BigQuerySource(
            project_id=config.get("project_id", ""),
            dataset_id=config.get("dataset_id", ""),
            table=config.get("table", ""),
            credentials_json=_make_secret_ref(config.get("credentials_json", "")),
        ))
    return source


def compile_commit_request(
    message: str,
    datasets: List[dict],
    pipelines: List[dict],
    featuresets: List[dict],
    sources: List[dict],
    allow_retention_narrowing: bool = False,
    backfill: bool = True,
) -> services_pb2.CommitRequest:
    # `allow_retention_narrowing` defaults to False rather than being required:
    # shortening a topic's retention deletes history irreversibly, so a caller
    # that has not thought about it must get the harmless behaviour (TH-306).
    return services_pb2.CommitRequest(
        message=message,
        datasets=[compile_dataset(d) for d in datasets],
        pipelines=[compile_pipeline(p) for p in pipelines],
        featuresets=[compile_featureset(f) for f in featuresets],
        sources=[compile_source(s) for s in sources],
        providers=[compile_provider(p) for p in collect_providers(featuresets)],
        allow_retention_narrowing=allow_retention_narrowing,
        backfill=backfill,
    )


