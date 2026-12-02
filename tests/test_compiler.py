import pytest

from thyme.compiler import (
    compile_dataset,
    compile_pipeline,
    compile_featureset,
    compile_source,
    compile_commit_request,
)
from thyme.gen import (
    connector_pb2,
    dataset_pb2,
    featureset_pb2,
    services_pb2,
)


def test_compile_dataset():
    ds_meta = {
        "name": "Review",
        "version": 1,
        "index": True,
        "fields": [
            {"name": "restaurant_id", "type": "str", "key": True},
            {"name": "rating", "type": "float"},
            {"name": "timestamp", "type": "datetime", "timestamp": True},
        ],
        "dependencies": [],
    }
    proto = compile_dataset(ds_meta)
    assert proto.name == "Review"
    assert proto.version == 1
    assert proto.indexed is True
    assert len(proto.schema.fields) == 3
    assert proto.schema.fields[0].name == "restaurant_id"
    assert proto.schema.fields[0].is_key is True
    assert proto.schema.fields[2].is_timestamp is True


def test_compile_pipeline_with_aggregate_where_predicate_roundtrips():
    """Regression: Count(where=col(...) == ...) builds a Predicate proto on
    the agg spec; compile_pipeline must accept it directly. Previously the
    CLI passed the wire-form payload (predicate flattened to a dict) and the
    proto compiler's isinstance check tripped, surfacing as 'Warning:
    protobuf compilation failed (aggregate predicate must be a Predicate
    proto, got dict); falling back to JSON' on every commit using `where=`."""
    from datetime import datetime

    from thyme.dataset import dataset, field, get_registered_pipelines
    from thyme.expr import col
    from thyme.pipeline import Count, pipeline

    @dataset(version=1, index=True)
    class Activity:
        user_id: str = field(key=True)
        event_type: str = field()
        timestamp: datetime = field(timestamp=True)

    @dataset(version=1, index=True)
    class UserStats:
        user_id: str = field(key=True)
        book_count_24h: int = field()
        timestamp: datetime = field(timestamp=True)

        @pipeline(version=1)
        def compute_stats(cls, activity):
            return (
                activity.groupby("user_id")
                .aggregate(
                    book_count_24h=Count(
                        where=col("event_type") == "book", window="24h"
                    ),
                )
            )

    raw_pipelines = get_registered_pipelines()
    # The proto path is the raw registry; no warnings or TypeErrors expected.
    proto = compile_pipeline(raw_pipelines[0])
    agg = proto.operators[-1].aggregate
    assert len(agg.specs) == 1
    spec = agg.specs[0]
    assert spec.agg_type == "count"
    assert spec.window == "24h"
    # Predicate field must be populated (not the empty default).
    assert spec.HasField("predicate"), "predicate field must round-trip into the proto"


def test_compile_pipeline_last_lastk_threads_k_dedup_dropnull():
    """LastK k/dedup/dropnull must ride the typed proto fields; a plain agg leaves them unset."""
    from datetime import datetime

    from thyme.dataset import dataset, field, get_registered_pipelines
    from thyme.pipeline import Last, LastK, pipeline

    @dataset(version=1, index=True)
    class Events:
        user_id: str = field(key=True)
        product: str = field()
        geo: str = field()
        timestamp: datetime = field(timestamp=True)

    @dataset(version=1, index=True)
    class UserSignals:
        user_id: str = field(key=True)
        last_geo: str = field()
        recent: str = field()
        timestamp: datetime = field(timestamp=True)

        @pipeline(version=1)
        def compute(cls, events):
            return events.groupby("user_id").aggregate(
                last_geo=Last(of="geo", window="180d", dropnull=True),
                recent=LastK(of="product", window="3h", k=50, dedup=True),
            )

    proto = compile_pipeline(get_registered_pipelines()[0])
    specs = {s.output_field: s for s in proto.operators[-1].aggregate.specs}

    last = specs["last_geo"]
    assert last.agg_type == "last"
    assert last.k == 1
    assert last.dropnull is True

    lastk = specs["recent"]
    assert lastk.agg_type == "last_k"
    assert lastk.k == 50
    assert lastk.dedup is True
    assert lastk.dropnull is False


def test_compile_pipeline_with_aggregate():
    pipe_meta = {
        "name": "compute_stats",
        "version": 1,
        "input_datasets": ["Review"],
        "output_dataset": "RestaurantRatingStats",
        "source_code": "def compute_stats(cls, reviews): pass",
        "operators": [{
            "aggregate": {
                "keys": ["restaurant_id"],
                "specs": [
                    {"type": "avg", "field": "rating", "window": "30d", "output_field": "avg_rating_30d"},
                    {"type": "count", "field": "", "window": "30d", "output_field": "review_count_30d"},
                ],
            }
        }],
    }
    proto = compile_pipeline(pipe_meta)
    assert proto.name == "compute_stats"
    assert proto.input_datasets == ["Review"]
    assert proto.output_dataset == "RestaurantRatingStats"
    assert len(proto.operators) == 1
    agg = proto.operators[0].aggregate
    assert agg.keys == ["restaurant_id"]
    assert len(agg.specs) == 2
    assert agg.specs[0].agg_type == "avg"
    assert agg.specs[0].field == "rating"
    assert agg.specs[0].window == "30d"
    assert proto.pycode.entry_point == "compute_stats"


def test_compile_featureset():
    fs_meta = {
        "name": "RestaurantFeatures",
        "features": [
            {"name": "restaurant_id", "dtype": "str"},
            {"name": "avg_rating_30d", "dtype": "float"},
            {"name": "is_highly_rated", "dtype": "bool"},
        ],
        "extractors": [{
            "name": "compute_highly_rated",
            "inputs": ["avg_rating_30d"],
            "outputs": ["is_highly_rated"],
            "deps": [],
            "source_code": "def compute_highly_rated(cls, ts, ratings): return ratings > 4.0",
            "version": 1,
            "kind": "PY_FUNC",
        }],
    }
    proto = compile_featureset(fs_meta)
    assert proto.name == "RestaurantFeatures"
    assert len(proto.features) == 3
    assert proto.features[0].name == "restaurant_id"
    assert len(proto.extractors) == 1
    assert proto.extractors[0].name == "compute_highly_rated"
    assert proto.extractors[0].pycode.entry_point == "compute_highly_rated"


def test_compile_featureset_request_feature_roundtrips():
    """A request=True feature (TH-216) carries its marker and optional default
    into the proto Feature so the CLI's proto commit path doesn't drop them."""
    fs_meta = {
        "name": "ScoreFeatures",
        "features": [
            {"name": "user_id", "dtype": "str"},
            {"name": "os_family", "dtype": "str", "request": True, "default": "UNKNOWN"},
            {"name": "platform", "dtype": "str", "request": True},
            {"name": "score", "dtype": "float"},
        ],
        "extractors": [],
    }
    proto = compile_featureset(fs_meta)
    by_name = {f.name: f for f in proto.features}
    # request marker survives
    assert by_name["os_family"].request is True
    assert by_name["platform"].request is True
    assert by_name["user_id"].request is False
    # default survives as a proto Literal
    assert by_name["os_family"].HasField("default")
    assert by_name["os_family"].default.string_value == "UNKNOWN"
    assert not by_name["platform"].HasField("default")


def test_compile_featureset_preserves_cross_featureset_fqn_input():
    """A fully-qualified cross-featureset input (TH-157 / A2a) serializes
    through the existing `repeated string inputs` proto field unchanged — proves
    no proto change is needed for cross-featureset references."""
    fs_meta = {
        "name": "RankingFeatures",
        "features": [
            {"name": "user_id", "dtype": "str"},
            {"name": "rank_score", "dtype": "float"},
        ],
        "extractors": [{
            "name": "rank",
            "inputs": ["SessionFeatures.intent_score"],
            "outputs": ["rank_score"],
            "deps": ["SessionFeatures"],
            "source_code": "def rank(cls, ts, intent_score): return intent_score * 2",
            "version": 1,
            "kind": "PY_FUNC",
        }],
    }
    proto = compile_featureset(fs_meta)
    assert list(proto.extractors[0].inputs) == ["SessionFeatures.intent_score"]


def test_compile_featureset_lookup_kind():
    """LOOKUP-kind extractors carry lookup_info on the proto."""
    fs_meta = {
        "name": "Signals",
        "features": [
            {"name": "user_id", "dtype": "str"},
            {"name": "loyalty_tier", "dtype": "str"},
        ],
        "extractors": [{
            "name": "_thyme_lookup_loyalty_tier",
            "inputs": [],
            "outputs": ["loyalty_tier"],
            "deps": ["UserProfile"],
            "version": 1,
            "kind": "LOOKUP",
            "lookup_info": {
                "dataset_name": "UserProfile",
                "field_name": "loyalty_tier",
                "default": "none",
            },
        }],
    }
    proto = compile_featureset(fs_meta)
    ext = proto.extractors[0]
    assert ext.HasField("lookup_info")
    assert ext.lookup_info.dataset_name == "UserProfile"
    assert ext.lookup_info.field_name == "loyalty_tier"
    assert ext.lookup_info.default.string_value == "none"


def test_compile_source():
    src_meta = {
        "dataset": "Review",
        "connector_type": "iceberg",
        "config": {
            "catalog": "local",
            "database": "restaurant_reviews",
            "table": "reviews",
        },
        "cursor": "timestamp",
        "every": "1m",
    }
    proto = compile_source(src_meta)
    assert proto.dataset == "Review"
    assert proto.cursor == "timestamp"
    assert proto.every == "1m"
    assert proto.iceberg.catalog == "local"
    assert proto.iceberg.database == "restaurant_reviews"
    assert proto.iceberg.table == "reviews"


def test_compile_commit_request():
    req = compile_commit_request(
        message="initial commit",
        datasets=[{
            "name": "Review",
            "version": 1,
            "index": False,
            "fields": [
                {"name": "id", "type": "str", "key": True},
                {"name": "ts", "type": "datetime", "timestamp": True},
            ],
        }],
        pipelines=[],
        featuresets=[],
        sources=[],
    )
    assert isinstance(req, services_pb2.CommitRequest)
    assert req.message == "initial commit"
    assert len(req.datasets) == 1
    assert req.datasets[0].name == "Review"


def test_compile_source_cdc_field_included():
    src_meta = {
        "dataset": "Review",
        "connector_type": "iceberg",
        "config": {"catalog": "local", "database": "db", "table": "reviews"},
        "cursor": "timestamp",
        "every": "1m",
        "cdc": "upsert",
    }
    proto = compile_source(src_meta)
    assert proto.cdc == "upsert"


def test_compile_source_carries_the_partition_key():
    # Given a stream partitioned by a nested visitor id
    src_meta = {
        "dataset": "ViatorEvent",
        "connector_type": "iceberg",
        "config": {"catalog": "local", "database": "db", "table": "events"},
        "partition_key": "visitor_data.visitor_id",
    }

    # When
    proto = compile_source(src_meta)

    # Then
    assert proto.partition_key == "visitor_data.visitor_id"


def test_compile_source_leaves_an_unset_partition_key_empty():
    # Given a source with no partition key, which the engine reads as the dataset key
    src_meta = {
        "dataset": "Review",
        "connector_type": "iceberg",
        "config": {"catalog": "local", "database": "db", "table": "reviews"},
    }

    # When / then
    assert compile_source(src_meta).partition_key == ""


def test_compile_source_cdc_defaults_to_append():
    src_meta = {
        "dataset": "Review",
        "connector_type": "iceberg",
        "config": {"catalog": "local", "database": "db", "table": "reviews"},
        "cursor": "timestamp",
        "every": "1m",
    }
    proto = compile_source(src_meta)
    assert proto.cdc == "append"


def test_compile_source_kafka():
    # Given: a Kafka source metadata dict
    src_meta = {
        "dataset": "RawEvents",
        "connector_type": "kafka",
        "config": {
            "brokers": "kafka:9092,kafka:9093",
            "topic": "raw-events",
            "security_protocol": "SASL_SSL",
            "sasl_mechanism": "PLAIN",
            "sasl_username": "user",
            "sasl_password": "pass",
            "format": "json",
            "group_id": "my-group",
            "schema_registry_url": "http://registry:8081",
        },
        "cursor": "event_time",
        "every": "1m",
        "max_lateness": "5m",
        "cdc": "append",
    }

    # When: compiling to proto
    proto = compile_source(src_meta)

    # Then: proto fields are populated correctly
    assert proto.dataset == "RawEvents"
    assert proto.cursor == "event_time"
    assert proto.every == "1m"
    assert proto.max_lateness == "5m"
    assert proto.cdc == "append"
    assert proto.kafka.brokers == "kafka:9092,kafka:9093"
    assert proto.kafka.topic == "raw-events"
    assert proto.kafka.security_protocol == "SASL_SSL"
    assert proto.kafka.sasl_mechanism == "PLAIN"
    assert proto.kafka.sasl_username == "user"
    assert proto.kafka.sasl_password.value == "pass"
    assert proto.kafka.format == "json"
    assert proto.kafka.group_id == "my-group"
    assert proto.kafka.schema_registry_url == "http://registry:8081"


def test_compile_source_kinesis():
    # Given: a Kinesis source metadata dict
    src_meta = {
        "dataset": "ClickEvents",
        "connector_type": "kinesis",
        "config": {
            "stream_arn": "arn:aws:kinesis:us-east-1:123456789:stream/clicks",
            "role_arn": "arn:aws:iam::123456789:role/kinesis-reader",
            "region": "us-east-1",
            "init_position": "trim_horizon",
            "format": "json",
        },
        "cursor": "",
        "every": "",
        "max_lateness": "5m",
        "cdc": "append",
    }

    # When: compiling to proto
    proto = compile_source(src_meta)

    # Then: proto fields are populated correctly
    assert proto.dataset == "ClickEvents"
    assert proto.cursor == ""
    assert proto.every == ""
    assert proto.max_lateness == "5m"
    assert proto.cdc == "append"
    assert proto.kinesis.stream_arn == "arn:aws:kinesis:us-east-1:123456789:stream/clicks"
    assert proto.kinesis.role_arn.value == "arn:aws:iam::123456789:role/kinesis-reader"
    assert proto.kinesis.region == "us-east-1"
    assert proto.kinesis.init_position == "trim_horizon"
    assert proto.kinesis.format == "json"


def test_compile_source_kinesis_defaults():
    # Given: a minimal Kinesis source metadata dict
    src_meta = {
        "dataset": "Events",
        "connector_type": "kinesis",
        "config": {
            "stream_arn": "arn:aws:kinesis:us-east-1:123:stream/s",
        },
    }

    # When: compiling to proto
    proto = compile_source(src_meta)

    # Then: per-stream defaults are applied, and the region is left to the engine
    assert proto.kinesis.region == ""
    assert proto.kinesis.init_position == "latest"
    assert proto.kinesis.format == "json"
    assert proto.kinesis.role_arn.value == ""


def test_compile_source_snowflake():
    # Given: a Snowflake source metadata dict
    src_meta = {
        "dataset": "Orders",
        "connector_type": "snowflake",
        "config": {
            "account": "xy12345.us-east-1",
            "database": "analytics",
            "schema": "RAW",
            "warehouse": "etl_wh",
            "role": "loader",
            "table": "orders",
            "user": "etl_user",
            "password": "secret",
        },
        "cursor": "updated_at",
        "every": "5m",
        "max_lateness": "1h",
        "cdc": "append",
    }

    # When: compiling to proto
    proto = compile_source(src_meta)

    # Then: proto fields are populated correctly
    assert proto.dataset == "Orders"
    assert proto.cursor == "updated_at"
    assert proto.every == "5m"
    assert proto.max_lateness == "1h"
    assert proto.cdc == "append"
    assert proto.snowflake.account == "xy12345.us-east-1"
    assert proto.snowflake.database == "analytics"
    assert proto.snowflake.schema == "RAW"
    assert proto.snowflake.warehouse == "etl_wh"
    assert proto.snowflake.role == "loader"
    assert proto.snowflake.table == "orders"
    assert proto.snowflake.user == "etl_user"
    assert proto.snowflake.password.value == "secret"


def test_compile_source_bigquery():
    # Given: a BigQuery source metadata dict
    src_meta = {
        "dataset": "ClickEvents",
        "connector_type": "bigquery",
        "config": {
            "project_id": "my-project",
            "dataset_id": "raw",
            "table": "clicks",
            "credentials_json": '{"type": "service_account"}',
        },
        "cursor": "event_time",
        "every": "10m",
        "max_lateness": "",
        "cdc": "append",
    }

    # When: compiling to proto
    proto = compile_source(src_meta)

    # Then: proto fields are populated correctly
    assert proto.dataset == "ClickEvents"
    assert proto.cursor == "event_time"
    assert proto.every == "10m"
    assert proto.cdc == "append"
    assert proto.bigquery.project_id == "my-project"
    assert proto.bigquery.dataset_id == "raw"
    assert proto.bigquery.table == "clicks"
    assert proto.bigquery.credentials_json.value == '{"type": "service_account"}'


def test_compile_dataset_with_expectations():
    ds_meta = {
        "name": "Review",
        "version": 1,
        "index": True,
        "fields": [
            {"name": "restaurant_id", "type": "str", "key": True},
            {"name": "rating", "type": "float"},
            {"name": "timestamp", "type": "datetime", "timestamp": True},
        ],
        "dependencies": [],
        "expectations": [
            {
                "type": "column_values_between",
                "column": "rating",
                "min_value": 1.0,
                "max_value": 5.0,
                "mostly": 0.95,
            },
            {
                "type": "column_values_not_null",
                "column": "restaurant_id",
                "mostly": 1.0,
            },
        ],
    }
    proto = compile_dataset(ds_meta)
    assert len(proto.expectations) == 2
    exp0 = proto.expectations[0]
    assert exp0.type == "column_values_between"
    assert exp0.column == "rating"
    assert exp0.min_value == pytest.approx(1.0)
    assert exp0.max_value == pytest.approx(5.0)
    assert exp0.mostly == pytest.approx(0.95)
    exp1 = proto.expectations[1]
    assert exp1.type == "column_values_not_null"
    assert exp1.column == "restaurant_id"
    assert exp1.mostly == pytest.approx(1.0)


def test_compile_dataset_no_expectations():
    ds_meta = {
        "name": "Review",
        "version": 1,
        "index": False,
        "fields": [
            {"name": "id", "type": "str", "key": True},
            {"name": "ts", "type": "datetime", "timestamp": True},
        ],
        "dependencies": [],
        "expectations": [],
    }
    proto = compile_dataset(ds_meta)
    assert len(proto.expectations) == 0


def test_compile_roundtrip_serialization():
    req = compile_commit_request(
        message="test",
        datasets=[{
            "name": "Test",
            "version": 1,
            "fields": [
                {"name": "k", "type": "int", "key": True},
                {"name": "t", "type": "datetime", "timestamp": True},
            ],
        }],
        pipelines=[],
        featuresets=[],
        sources=[],
    )
    serialized = req.SerializeToString()
    deserialized = services_pb2.CommitRequest()
    deserialized.ParseFromString(serialized)
    assert deserialized.message == "test"
    assert deserialized.datasets[0].name == "Test"


def test_compile_extractor_preserves_nested_pycode():
    """Given an extractor with pycode nested under ext["pycode"]["source_code"]
    (the actual SDK format), compile_commit_request should preserve it."""
    featuresets = [{
        "name": "TestFS",
        "features": [{"name": "x", "dtype": "float", "id": 1}],
        "extractors": [{
            "name": "compute_x",
            "inputs": ["raw_x"],
            "outputs": ["x"],
            "deps": [],
            "version": 1,
            "pycode": {
                "entry_point": "compute_x",
                "source_code": "def compute_x(cls, ts, raw_x): return raw_x * 2",
                "generated_code": "",
                "imports": "",
            },
        }],
    }]
    msg = compile_commit_request(
        "", datasets=[], pipelines=[], featuresets=featuresets, sources=[],
    )
    ext = msg.featuresets[0].extractors[0]
    assert ext.pycode is not None
    assert "compute_x" in ext.pycode.source_code


# --- Catalog metadata round-trip (TH-CAT-A2) ---------------------------------

_FULL_METADATA = {
    "description": "User-level fraud signals.",
    "owner": "ml-platform@thyme.io",
    "tags": {"fraud": "", "domain": "risk"},
    "project": "risk",
    "deprecated": False,
    "deprecation_reason": None,
    "replacement": None,
}


def test_compile_featureset_round_trips_metadata():
    fs_meta = {
        "name": "UserFraudSignals",
        "features": [{"name": "user_id", "dtype": "int"}],
        "extractors": [],
        "metadata": _FULL_METADATA,
    }
    proto = compile_featureset(fs_meta)
    assert proto.metadata.description == "User-level fraud signals."
    assert proto.metadata.owner == "ml-platform@thyme.io"
    assert dict(proto.metadata.tags) == {"fraud": "", "domain": "risk"}
    assert proto.metadata.project == "risk"
    # proto3 round-trip via SerializeToString preserves the metadata block.
    rt = featureset_pb2.Featureset.FromString(proto.SerializeToString())
    assert rt.metadata.owner == "ml-platform@thyme.io"


def test_compile_dataset_round_trips_metadata():
    ds_meta = {
        "name": "Purchase",
        "version": 1,
        "index": True,
        "fields": [
            {"name": "user_id", "type": "int", "key": True},
            {"name": "ts", "type": "datetime", "timestamp": True},
        ],
        "metadata": {
            "description": "Per-user purchase events.",
            "owner": "data-eng@thyme.io",
            "tags": {"ingest": ""},
            "project": "risk",
        },
    }
    proto = compile_dataset(ds_meta)
    assert proto.metadata.description == "Per-user purchase events."
    assert proto.metadata.owner == "data-eng@thyme.io"
    assert dict(proto.metadata.tags) == {"ingest": ""}
    rt = dataset_pb2.Dataset.FromString(proto.SerializeToString())
    assert rt.metadata.project == "risk"


def test_compile_source_round_trips_metadata():
    src_meta = {
        "dataset": "Purchase",
        "cursor": "ts",
        "every": "1m",
        "max_lateness": "5m",
        "cdc": "append",
        "connector_type": "iceberg",
        "config": {"catalog": "main", "database": "db", "table": "purchases"},
        "metadata": {
            "owner": "data-eng@thyme.io",
            "tags": {"ingest": "", "iceberg": ""},
        },
    }
    proto = compile_source(src_meta)
    assert proto.metadata.owner == "data-eng@thyme.io"
    assert dict(proto.metadata.tags) == {"ingest": "", "iceberg": ""}
    rt = connector_pb2.Source.FromString(proto.SerializeToString())
    assert rt.metadata.owner == "data-eng@thyme.io"


def test_compile_featureset_omits_metadata_when_absent():
    """When the registry dict has no metadata key, the proto field is unset
    (proto3 default-valued) — keeps the wire compact for entities that haven't
    opted in."""
    fs_meta = {
        "name": "Bare",
        "features": [{"name": "user_id", "dtype": "int"}],
        "extractors": [],
    }
    proto = compile_featureset(fs_meta)
    # proto3 default-valued message field: HasField returns False until set.
    assert not proto.HasField("metadata")


def test_compile_featureset_handles_empty_metadata_dict():
    """Empty metadata dict (e.g. `__thyme_metadata__` from a bare decorator)
    serializes as an unset field too — the helper short-circuits on falsy."""
    fs_meta = {
        "name": "Bare",
        "features": [{"name": "user_id", "dtype": "int"}],
        "extractors": [],
        "metadata": {},
    }
    proto = compile_featureset(fs_meta)
    assert not proto.HasField("metadata")


def test_compile_dataset_carries_retention():
    # Given: a dataset schema with a declared retention
    ds_meta = {
        "name": "Order",
        "version": 1,
        "index": True,
        "fields": [
            {"name": "user_id", "type": "str", "key": True},
            {"name": "ts", "type": "datetime", "timestamp": True},
        ],
        "dependencies": [],
        "retention": "180d",
    }

    # When: compiled to protobuf
    proto = compile_dataset(ds_meta)

    # Then: it survives. compile_dataset names every field explicitly, so a new
    # schema key is dropped on this path unless it is added here — the JSON path
    # would carry it and the proto path would silently not.
    assert proto.retention == "180d"


def test_compile_dataset_without_retention_leaves_it_empty():
    ds_meta = {
        "name": "Order",
        "version": 1,
        "index": True,
        "fields": [{"name": "user_id", "type": "str", "key": True}],
        "dependencies": [],
    }
    proto = compile_dataset(ds_meta)
    # proto3 scalar default — the server reads empty as "not specified".
    assert proto.retention == ""


def test_compile_dataset_carries_partitions():
    ds_meta = {
        "name": "Order",
        "version": 1,
        "index": True,
        "fields": [{"name": "user_id", "type": "str", "key": True}],
        "dependencies": [],
        "partitions": 16,
    }
    assert compile_dataset(ds_meta).partitions == 16


def test_compile_dataset_without_partitions_leaves_zero():
    # proto3 scalar default: the server reads 0 as "not declared".
    ds_meta = {
        "name": "Order",
        "version": 1,
        "index": True,
        "fields": [{"name": "user_id", "type": "str", "key": True}],
        "dependencies": [],
    }
    assert compile_dataset(ds_meta).partitions == 0


# ---------------------------------------------------------------------------
# TH-306: opting in to a destructive retention change
# ---------------------------------------------------------------------------


def test_compile_commit_request_carries_allow_retention_narrowing():
    # Given/When: a commit that opts in to shortening a topic's retention
    proto = compile_commit_request(
        message="",
        datasets=[],
        pipelines=[],
        featuresets=[],
        sources=[],
        allow_retention_narrowing=True,
    )

    # Then: it reaches the wire. compile_commit_request names every field
    # explicitly, so a flag added to the CLI but not here is silently dropped —
    # and the failure mode is a commit that quietly does not narrow, which looks
    # exactly like the bug TH-306 exists to fix.
    assert proto.allow_retention_narrowing is True


def test_compile_commit_request_defaults_to_not_narrowing():
    # Given/When: a commit that says nothing about retention
    proto = compile_commit_request(
        message="",
        datasets=[],
        pipelines=[],
        featuresets=[],
        sources=[],
    )

    # Then: the safe direction. Callers that predate the flag, and anyone who
    # simply did not think about it, cannot delete history by omission.
    assert proto.allow_retention_narrowing is False
