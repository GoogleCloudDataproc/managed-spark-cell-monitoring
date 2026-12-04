# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Unit tests for Spark Connect ExecutePlanRequest query/plan summarization."""

import types
from unittest import mock

import pytest

from managed_spark_cell_monitoring import _plan_query
from managed_spark_cell_monitoring._plan_query import extract_operation_query


class _CapturedPlan(Exception):
    """Sentinel raised by `_OfflineConnectClient` to return the compiled request."""

    def __init__(self, request):
        self.request = request


def _make_offline_spark(*, capture_sql_command: bool = False):
    """Creates a real PySpark Connect SparkSession backed by a pure-Python stub client.

    No JVM, local Spark, or network connection is started: calling any action
    (e.g. `.show()`, `.count()`, `.collect()`, `.write.saveAsTable(...)`)
    compiles the real PySpark logical plan into a genuine `ExecutePlanRequest`
    protobuf and raises `_CapturedPlan` with that request.
    """
    pytest.importorskip("pyspark.sql.connect.session")
    from pyspark.sql.connect.proto import base_pb2
    from pyspark.sql.connect.session import SparkSession
    from pyspark.sql.types import StructType

    class _OfflineConnectClient:
        def __init__(self) -> None:
            self._user_id = "test-user"
            self._session_id = "test-session"

        def _execute_plan_request_with_metadata(self):
            return base_pb2.ExecutePlanRequest()

        def schema(self, _plan):
            return StructType()

        def _analyze(self, method=None, **_kwargs):
            return types.SimpleNamespace(is_local=True)

        def get_config(self, _key: str) -> str:
            return "false"

        def get_configs(self, *keys: str) -> dict[str, str | None]:
            return dict.fromkeys(keys)

        def get_config_dict(self, *_keys: str) -> dict[str, str | None]:
            return {}

        def to_table(self, plan, observations=None):
            raise _CapturedPlan(base_pb2.ExecutePlanRequest(plan=plan))

        def to_pandas(self, plan, observations=None):
            raise _CapturedPlan(base_pb2.ExecutePlanRequest(plan=plan))

        def execute_command(self, command, observations=None):
            if capture_sql_command or command.WhichOneof("command_type") != "sql_command":
                raise _CapturedPlan(
                    base_pb2.ExecutePlanRequest(plan=base_pb2.Plan(command=command))
                )
            # Emulate server returning the SQL relation handle for lazy SELECT queries.
            return (None, {"sql_command_result": command.sql_command.input}, None)

    spark = object.__new__(SparkSession)
    spark._client = _OfflineConnectClient()
    spark._session_id = "test-session"
    return spark


def _capture_request(build_operation, *, capture_sql_command: bool = False):
    spark = _make_offline_spark(capture_sql_command=capture_sql_command)
    try:
        result = build_operation(spark)
    except _CapturedPlan as captured:
        return captured.request
    raise AssertionError(f"Expected ExecutePlanRequest capture; snippet returned {result!r}")


def _col(name: str):
    from pyspark.sql.connect import functions as F

    return F.col(name)


def _lit(val):
    from pyspark.sql.connect import functions as F

    return F.lit(val)


def _sum(name: str):
    from pyspark.sql.connect import functions as F

    return F.sum(name)


@pytest.mark.parametrize(
    ("build_operation", "expected"),
    [
        pytest.param(
            lambda spark: spark.sql("SELECT * FROM orders").show(),
            "SELECT * FROM orders",
            id="sql-show",
        ),
        pytest.param(
            lambda spark: spark.sql("SELECT * FROM orders").limit(10).collect(),
            "SELECT * FROM orders",
            id="sql-limit-collect",
        ),
        pytest.param(
            lambda spark: spark.sql(
                """
                SELECT customer_id,
                       SUM(amount) AS total
                FROM sales.orders
                GROUP BY customer_id
                """
            ).show(),
            "SELECT customer_id,\n       SUM(amount) AS total\n"
            "FROM sales.orders\nGROUP BY customer_id",
            id="sql-multiline-dedent",
        ),
        pytest.param(
            # Matches %%sparksql's internal HTML display projection.
            lambda spark: spark.sql("SELECT a, b FROM t")
            .toDF("_c0", "_c1")
            .selectExpr("CAST(_c0 AS STRING) AS _c0", "CAST(_c1 AS STRING) AS _c1")
            .limit(21)
            .collect(),
            "SELECT a, b FROM t",
            id="sparksql-html-display-wrapper",
        ),
        pytest.param(
            lambda spark: spark.sql("SELECT * FROM orders").filter("amount > 100").count(),
            "sql(SELECT * FROM orders).filter().count()",
            id="sql-then-filter-count",
        ),
        pytest.param(
            lambda spark: spark.sql("SELECT * FROM orders").select("id").show(),
            "sql(SELECT * FROM orders).select().show()",
            id="sql-then-select-show",
        ),
        pytest.param(
            lambda spark: spark.sql("SELECT * FROM orders").agg(_sum("amount")).collect(),
            "sql(SELECT * FROM orders).agg()",
            id="sql-then-agg",
        ),
        pytest.param(
            lambda spark: spark.table("db.orders")
            .filter(_col("amount") > 100)
            .groupBy("region")
            .agg(_sum("amount"))
            .show(),
            "table(db.orders).filter().groupBy().show()",
            id="table-filter-groupby-show",
        ),
        pytest.param(
            lambda spark: spark.read.parquet("gs://spark-demo/events")
            .join(spark.table("analytics.users"), "user_id")
            .groupBy("country")
            .count()
            .show(),
            "read.parquet(gs://spark-demo/events).join(table(analytics.users)).groupBy().show()",
            id="parquet-join-table-groupby-show",
        ),
        pytest.param(
            lambda spark: spark.range(0, 1000).count(),
            "range(0, 1000).count()",
            id="range-count",
        ),
        pytest.param(
            lambda spark: spark.range(0, 1000).agg(_sum("id")).collect(),
            "range(0, 1000).agg()",
            id="range-agg",
        ),
        pytest.param(
            lambda spark: spark.table("db.orders")
            .withColumn("a", _lit(1))
            .withColumn("b", _lit(2))
            .show(),
            "table(db.orders).withColumn().show()",
            id="consecutive-withcolumn-collapses",
        ),
        pytest.param(
            lambda spark: spark.table("db.orders").distinct().show(),
            "table(db.orders).dropDuplicates().show()",
            id="distinct-show",
        ),
        pytest.param(
            lambda spark: spark.table("db.a").union(spark.table("db.b")).collect(),
            "table(db.a).union(table(db.b))",
            id="union",
        ),
        pytest.param(
            lambda spark: spark.table("db.a").intersect(spark.table("db.b")).collect(),
            "table(db.a).intersect(table(db.b))",
            id="intersect",
        ),
        pytest.param(
            lambda spark: spark.table("db.a").subtract(spark.table("db.b")).collect(),
            "table(db.a).except(table(db.b))",
            id="subtract-except",
        ),
        pytest.param(
            lambda spark: spark.table("db.orders").filter("x > 1").write.saveAsTable("db.out"),
            "table(db.orders).filter().saveAsTable(db.out)",
            id="df-write-save-as-table",
        ),
        pytest.param(
            lambda spark: spark.sql(
                "SELECT region, COUNT(*) FROM orders GROUP BY region"
            ).write.saveAsTable("analytics.regional_totals"),
            "saveAsTable(analytics.regional_totals): "
            "SELECT region, COUNT(*) FROM orders GROUP BY region",
            id="sql-write-save-as-table",
        ),
        pytest.param(
            lambda spark: spark.table("db.orders").write.parquet("gs://spark-demo/out"),
            "table(db.orders).write.parquet(gs://spark-demo/out)",
            id="df-write-parquet",
        ),
        pytest.param(
            lambda spark: spark.table("db.orders").writeTo("db.out").append(),
            "table(db.orders).writeTo(db.out)",
            id="df-write-v2",
        ),
        pytest.param(
            lambda spark: spark.table("db.orders").createOrReplaceTempView("v_orders"),
            "createTempView(v_orders)",
            id="create-temp-view",
        ),
        pytest.param(
            lambda spark: spark.table("db.orders").createOrReplaceGlobalTempView("gv_orders"),
            "createGlobalTempView(gv_orders)",
            id="create-global-temp-view",
        ),
        pytest.param(
            lambda spark: spark.table("db.orders").localCheckpoint(),
            "localCheckpoint",
            id="local-checkpoint",
        ),
        pytest.param(
            lambda spark: spark.table("db.orders").checkpoint(),
            "checkpoint",
            id="checkpoint",
        ),
        pytest.param(
            lambda spark: spark.catalog.listTables(),
            "catalog.list_tables()",
            id="catalog-list-tables",
        ),
    ],
)
def test_pyspark_snippets_extract_expected_query(build_operation, expected):
    """Maps real PySpark Connect SQL/DataFrame snippets to their Query column text."""
    req = _capture_request(build_operation)
    assert extract_operation_query(req) == expected


@pytest.mark.parametrize(
    ("sql_text", "expected"),
    [
        ("CREATE TABLE dst AS SELECT 1", "CREATE TABLE dst AS SELECT 1"),
        ("INSERT INTO dst VALUES (1)", "INSERT INTO dst VALUES (1)"),
    ],
)
def test_pyspark_eager_sql_command_extracts_query(sql_text, expected):
    req = _capture_request(lambda spark: spark.sql(sql_text), capture_sql_command=True)
    assert extract_operation_query(req) == expected


# --- Pure-Python edge-case & cross-version compatibility tests (no pyspark required) ---


def _oneof(group: str, active: str, **attrs):
    return types.SimpleNamespace(
        WhichOneof=lambda name: active if name == group else None,
        **attrs,
    )


def test_legacy_pyspark35_sql_command_field():
    sql_cmd = types.SimpleNamespace(input=None, sql="CREATE TABLE legacy_t AS SELECT 1")
    cmd = _oneof("command_type", "sql_command", sql_command=sql_cmd)
    req = types.SimpleNamespace(plan=_oneof("op_type", "command", command=cmd))
    assert extract_operation_query(req) == "CREATE TABLE legacy_t AS SELECT 1"


def test_local_relation_and_additional_commands():
    # LocalRelation (createDataFrame) -> filter -> select -> orderBy -> show
    local_rel = _oneof("rel_type", "local_relation")
    filtered = _oneof("rel_type", "filter", filter=types.SimpleNamespace(input=local_rel))
    selected = _oneof("rel_type", "project", project=types.SimpleNamespace(input=filtered))
    sorted_rel = _oneof("rel_type", "sort", sort=types.SimpleNamespace(input=selected))
    shown = _oneof("rel_type", "show_string", show_string=types.SimpleNamespace(input=sorted_rel))
    req_df = types.SimpleNamespace(plan=_oneof("op_type", "root", root=shown))
    assert (
        extract_operation_query(req_df)
        == "createDataFrame().filter().select().orderBy().show()"
    )

    # WriteStreamOperationStart
    ws = types.SimpleNamespace(table_name="stream_out", path="", format="delta")
    ws_cmd = _oneof(
        "command_type",
        "write_stream_operation_start",
        write_stream_operation_start=ws,
    )
    req_ws = types.SimpleNamespace(plan=_oneof("op_type", "command", command=ws_cmd))
    assert extract_operation_query(req_ws) == "writeStream(stream_out)"

    # MergeIntoTableCommand
    merge = types.SimpleNamespace(target_table_name="db.target")
    merge_cmd = _oneof(
        "command_type",
        "merge_into_table_command",
        merge_into_table_command=merge,
    )
    req_merge = types.SimpleNamespace(plan=_oneof("op_type", "command", command=merge_cmd))
    assert extract_operation_query(req_merge) == "MERGE INTO db.target"

    # MlCommand
    ml = _oneof("command", "fit")
    req_ml = types.SimpleNamespace(
        plan=_oneof(
            "op_type",
            "command",
            command=_oneof("command_type", "ml_command", ml_command=ml),
        )
    )
    assert extract_operation_query(req_ml) == "ml.fit"

    # CoGroupMap
    left = _oneof(
        "rel_type",
        "read",
        read=_oneof(
            "read_type",
            "named_table",
            named_table=types.SimpleNamespace(unparsed_identifier="t1"),
        ),
    )
    right = _oneof(
        "rel_type",
        "read",
        read=_oneof(
            "read_type",
            "named_table",
            named_table=types.SimpleNamespace(unparsed_identifier="t2"),
        ),
    )
    cogroup = _oneof(
        "rel_type",
        "co_group_map",
        co_group_map=types.SimpleNamespace(input=left, other=right),
    )
    req_cg = types.SimpleNamespace(plan=_oneof("op_type", "root", root=cogroup))
    assert extract_operation_query(req_cg) == "table(t1).cogroup(table(t2))"


def test_long_query_capped_with_ellipsis():
    long_sql = "SELECT " + "a" * 2500
    sql_rel = _oneof("rel_type", "sql", sql=types.SimpleNamespace(query=long_sql))
    req = types.SimpleNamespace(plan=_oneof("op_type", "root", root=sql_rel))
    extracted = extract_operation_query(req)
    assert extracted is not None
    assert len(extracted) <= 2000
    assert extracted.endswith("...")
    assert extracted.startswith("SELECT aaa")


def test_which_oneof_invalid_oneof_name_returns_none():
    def _raise_value_error(_name: str):
        raise ValueError("Protocol message has no oneof.")

    bad_msg = types.SimpleNamespace(WhichOneof=_raise_value_error)
    assert _plan_query._which_oneof(bad_msg, "nonexistent_oneof") is None
    assert _plan_query._format_read_relation(bad_msg) == "read()"


def test_empty_none_mock_malformed_and_cyclic_plans():
    assert extract_operation_query(None) is None
    assert extract_operation_query(mock.MagicMock()) is None
    assert extract_operation_query(types.SimpleNamespace(plan=types.SimpleNamespace())) is None

    class _ExplodingReq:
        @property
        def plan(self):
            raise RuntimeError("boom")

    assert extract_operation_query(_ExplodingReq()) is None

    # Cyclic relation (>64 depth) terminates cleanly.
    cyclic_rel = _oneof("rel_type", "filter")
    cyclic_rel.filter = types.SimpleNamespace(input=cyclic_rel)
    cyclic_req = types.SimpleNamespace(plan=_oneof("op_type", "root", root=cyclic_rel))
    assert extract_operation_query(cyclic_req) == "filter()"
