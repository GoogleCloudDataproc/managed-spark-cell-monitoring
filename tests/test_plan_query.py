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
    def __init__(self, request):
        self.request = request


def _capture_request(build_operation, *, capture_sql_command: bool = False):
    """Compiles a real PySpark Connect snippet offline (no JVM / local Spark)."""
    pytest.importorskip("pyspark.sql.connect.session")
    from pyspark.sql.connect.proto import base_pb2
    from pyspark.sql.connect.session import SparkSession
    from pyspark.sql.types import StructType

    class _OfflineClient:
        _user_id = "test-user"
        _session_id = "test-session"

        def _execute_plan_request_with_metadata(self):
            return base_pb2.ExecutePlanRequest()

        def schema(self, _plan):
            return StructType()

        def _analyze(self, method=None, **_kwargs):
            return types.SimpleNamespace(is_local=True)

        def to_table(self, plan, observations=None):
            raise _CapturedPlan(base_pb2.ExecutePlanRequest(plan=plan))

        def to_pandas(self, plan, observations=None):
            raise _CapturedPlan(base_pb2.ExecutePlanRequest(plan=plan))

        def execute_command(self, command, observations=None):
            if capture_sql_command or command.WhichOneof("command_type") != "sql_command":
                raise _CapturedPlan(
                    base_pb2.ExecutePlanRequest(plan=base_pb2.Plan(command=command))
                )
            return (None, {"sql_command_result": command.sql_command.input}, None)

    spark = object.__new__(SparkSession)
    spark._client = _OfflineClient()
    spark._session_id = "test-session"
    try:
        result = build_operation(spark)
    except _CapturedPlan as captured:
        return captured.request
    raise AssertionError(f"Expected ExecutePlanRequest capture; snippet returned {result!r}")


def _F():
    from pyspark.sql.connect import functions as F

    return F


@pytest.mark.parametrize(
    ("build_operation", "expected"),
    [
        # Pure SQL & display/materialization wrappers
        (lambda s: s.sql("SELECT * FROM orders").show(), "SELECT * FROM orders"),
        (lambda s: s.sql("SELECT * FROM orders").limit(10).collect(), "SELECT * FROM orders"),
        (
            lambda s: s.sql(
                """
                SELECT customer_id,
                       SUM(amount) AS total
                FROM sales.orders
                GROUP BY customer_id
                """
            ).show(),
            "SELECT customer_id,\n       SUM(amount) AS total\n"
            "FROM sales.orders\nGROUP BY customer_id",
        ),
        (
            # %%sparksql internal HTML display wrapper:
            # https://github.com/GoogleCloudDataproc/managed-spark-connect-python/blob/ee5353a78f01ac0b4718600d9d3b25271e76c3de/google/cloud/managed_spark_magics/sparksql.py#L826-L839  # noqa: E501
            lambda s: s.sql("SELECT a, b FROM t")
            .toDF("_c0", "_c1")
            .selectExpr("CAST(_c0 AS STRING) AS _c0", "CAST(_c1 AS STRING) AS _c1")
            .limit(21)
            .collect(),
            "SELECT a, b FROM t",
        ),
        # SQL + PySpark transforms stay visually distinct from bare SQL
        (
            lambda s: s.sql("SELECT * FROM orders").filter("amount > 100").count(),
            "sql(SELECT * FROM orders).filter().count()",
        ),
        (
            lambda s: s.sql("SELECT * FROM orders").select("id").show(),
            "sql(SELECT * FROM orders).select().show()",
        ),
        (
            lambda s: s.sql("SELECT * FROM orders").agg(_F().sum("amount")).collect(),
            "sql(SELECT * FROM orders).agg()",
        ),
        # Pure DataFrame plans
        (
            lambda s: s.table("db.orders")
            .filter(_F().col("amount") > 100)
            .groupBy("region")
            .agg(_F().sum("amount"))
            .show(),
            "table(db.orders).filter().groupBy().show()",
        ),
        (
            lambda s: s.read.parquet("gs://spark-demo/events")
            .join(s.table("analytics.users"), "user_id")
            .groupBy("country")
            .count()
            .show(),
            "read.parquet(gs://spark-demo/events).join(table(analytics.users)).groupBy().show()",
        ),
        (lambda s: s.range(0, 1000).count(), "range(0, 1000).count()"),
        (lambda s: s.range(0, 1000).agg(_F().sum("id")).collect(), "range(0, 1000).agg()"),
        (
            lambda s: s.table("db.orders")
            .withColumn("a", _F().lit(1))
            .withColumn("b", _F().lit(2))
            .show(),
            "table(db.orders).withColumn().show()",
        ),
        (
            lambda s: s.table("db.orders").distinct().show(),
            "table(db.orders).dropDuplicates().show()",
        ),
        (
            lambda s: s.table("db.a").union(s.table("db.b")).collect(),
            "table(db.a).union(table(db.b))",
        ),
        (
            lambda s: s.table("db.a").intersect(s.table("db.b")).collect(),
            "table(db.a).intersect(table(db.b))",
        ),
        (
            lambda s: s.table("db.a").subtract(s.table("db.b")).collect(),
            "table(db.a).except(table(db.b))",
        ),
        # Writes, views, checkpoints, catalog
        (
            lambda s: s.table("db.orders").filter("x > 1").write.saveAsTable("db.out"),
            "table(db.orders).filter().saveAsTable(db.out)",
        ),
        (
            lambda s: s.sql(
                "SELECT region, COUNT(*) FROM orders GROUP BY region"
            ).write.saveAsTable("analytics.regional_totals"),
            "saveAsTable(analytics.regional_totals): "
            "SELECT region, COUNT(*) FROM orders GROUP BY region",
        ),
        (
            lambda s: s.table("db.orders").write.parquet("gs://spark-demo/out"),
            "table(db.orders).write.parquet(gs://spark-demo/out)",
        ),
        (
            lambda s: s.table("db.orders").writeTo("db.out").append(),
            "table(db.orders).writeTo(db.out)",
        ),
        (
            lambda s: s.table("db.orders").createOrReplaceTempView("v_orders"),
            "createTempView(v_orders)",
        ),
        (
            lambda s: s.table("db.orders").createOrReplaceGlobalTempView("gv_orders"),
            "createGlobalTempView(gv_orders)",
        ),
        (lambda s: s.table("db.orders").localCheckpoint(), "localCheckpoint"),
        (lambda s: s.table("db.orders").checkpoint(), "checkpoint"),
        (lambda s: s.catalog.listTables(), "catalog.list_tables()"),
    ],
)
def test_pyspark_snippets_extract_expected_query(build_operation, expected):
    assert extract_operation_query(_capture_request(build_operation)) == expected


@pytest.mark.parametrize(
    "sql_text",
    ["CREATE TABLE dst AS SELECT 1", "INSERT INTO dst VALUES (1)"],
)
def test_pyspark_eager_sql_command_extracts_query(sql_text):
    req = _capture_request(lambda s: s.sql(sql_text), capture_sql_command=True)
    assert extract_operation_query(req) == sql_text


# --- Pure-Python edge-case & cross-version compatibility tests (no pyspark required) ---


def _oneof(group: str, active: str, **attrs):
    return types.SimpleNamespace(
        WhichOneof=lambda name: active if name == group else None,
        **attrs,
    )


def test_legacy_pyspark35_and_additional_plan_types():
    # PySpark 3.5 SqlCommand.sql fallback
    sql_cmd = types.SimpleNamespace(input=None, sql="CREATE TABLE legacy_t AS SELECT 1")
    cmd_v35 = _oneof("command_type", "sql_command", sql_command=sql_cmd)
    req_v35 = types.SimpleNamespace(plan=_oneof("op_type", "command", command=cmd_v35))
    assert extract_operation_query(req_v35) == "CREATE TABLE legacy_t AS SELECT 1"

    # LocalRelation (createDataFrame) pipeline
    local = _oneof("rel_type", "local_relation")
    shown = _oneof(
        "rel_type",
        "show_string",
        show_string=types.SimpleNamespace(
            input=_oneof("rel_type", "filter", filter=types.SimpleNamespace(input=local))
        ),
    )
    assert (
        extract_operation_query(types.SimpleNamespace(plan=_oneof("op_type", "root", root=shown)))
        == "createDataFrame().filter().show()"
    )

    # WriteStream, MergeInto, MlCommand
    for cmd_type, payload, expected in [
        (
            "write_stream_operation_start",
            types.SimpleNamespace(table_name="out", path="", format=""),
            "writeStream(out)",
        ),
        (
            "merge_into_table_command",
            types.SimpleNamespace(target_table_name="db.target"),
            "MERGE INTO db.target",
        ),
        ("ml_command", _oneof("command", "fit"), "ml.fit"),
    ]:
        cmd = _oneof("command_type", cmd_type, **{cmd_type: payload})
        req = types.SimpleNamespace(plan=_oneof("op_type", "command", command=cmd))
        assert extract_operation_query(req) == expected


def test_long_query_truncation_invalid_oneof_and_malformed_plans():
    # Length cap
    long_sql = "SELECT " + "a" * 2500
    sql_rel = _oneof("rel_type", "sql", sql=types.SimpleNamespace(query=long_sql))
    long_req = types.SimpleNamespace(plan=_oneof("op_type", "root", root=sql_rel))
    extracted = extract_operation_query(long_req)
    assert extracted is not None and len(extracted) <= 2000 and extracted.endswith("...")

    # ValueError from protobuf WhichOneof on unknown oneof name
    def _raise_val(_name: str):
        raise ValueError("Protocol message has no oneof.")

    bad_msg = types.SimpleNamespace(WhichOneof=_raise_val)
    assert _plan_query._which_oneof(bad_msg, "nonexistent_oneof") is None
    assert _plan_query._format_read_relation(bad_msg) == "read()"

    # None, mock, empty, exploding, cyclic
    assert extract_operation_query(None) is None
    assert extract_operation_query(mock.MagicMock()) is None
    assert extract_operation_query(types.SimpleNamespace(plan=types.SimpleNamespace())) is None

    class _ExplodingReq:
        @property
        def plan(self):
            raise RuntimeError("boom")

    assert extract_operation_query(_ExplodingReq()) is None

    cyclic = _oneof("rel_type", "filter")
    cyclic.filter = types.SimpleNamespace(input=cyclic)
    assert (
        extract_operation_query(types.SimpleNamespace(plan=_oneof("op_type", "root", root=cyclic)))
        == "filter()"
    )
