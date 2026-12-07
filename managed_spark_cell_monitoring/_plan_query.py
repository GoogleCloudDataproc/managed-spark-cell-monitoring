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
"""Duck-typed Spark Connect `ExecutePlanRequest` query and plan summarizer.

Extracts a concise, human-readable SQL query or DataFrame pipeline summary from
an `ExecutePlanRequest` protobuf without importing `pyspark` or `protobuf`
types at runtime.
"""

import re
import textwrap
from collections.abc import Sequence
from typing import Any

_MAX_QUERY_CHARS = 2000
_MAX_PLAN_DEPTH = 64

# Display/materialization wrappers peeled off a SQL-rooted plan without hiding
# user-authored DataFrame transformations.
_SQL_UNWRAP_RELATIONS = frozenset(
    {
        "show_string",
        "html_string",
        "limit",
        "tail",
        "offset",
        "subquery_alias",
        "to_df",
        "hint",
        "collect_metrics",
    }
)
_SPARKSQL_POS_COL_RE = re.compile(r"^_c\d+$")

_UNARY_RELATION_OPS = {
    "filter": "filter",
    "project": "select",
    "aggregate": "groupBy",
    "sort": "orderBy",
    "limit": "limit",
    "offset": "offset",
    "tail": "tail",
    "show_string": "show",
    "html_string": "show",
    "with_columns": "withColumn",
    "with_columns_renamed": "withColumnRenamed",
    "drop": "drop",
    "deduplicate": "dropDuplicates",
    "sample": "sample",
    "repartition": "repartition",
    "repartition_by_expression": "repartition",
    "subquery_alias": "alias",
    "to_df": "toDF",
    "hint": "hint",
    "unpivot": "unpivot",
    "map_partitions": "mapInPandas",
    "group_map": "applyInPandas",
    "fill_na": "fillna",
    "drop_na": "dropna",
    "replace": "replace",
    "summary": "summary",
    "describe": "describe",
}
_SET_OP_NAMES = {1: "intersect", 2: "union", 3: "except"}


def _attr(obj: Any, *names: str) -> Any:
    for name in names:
        obj = getattr(obj, name, None)
    return obj


def _str(val: Any) -> str | None:
    return stripped if isinstance(val, str) and (stripped := val.strip()) else None


def _seq(val: Any) -> Sequence[Any]:
    return val if isinstance(val, Sequence) and not isinstance(val, (str, bytes)) else ()


def _which_oneof(msg: Any, oneof_name: str) -> str | None:
    fn = getattr(msg, "WhichOneof", None)
    if not callable(fn):
        return None
    try:
        val = fn(oneof_name)
    except ValueError:
        return None
    return val if isinstance(val, str) and val else None


def _finalize_query(raw: str | None) -> str | None:
    if not isinstance(raw, str):
        return None
    cleaned = textwrap.dedent(raw).strip()
    if not cleaned:
        return None
    if len(cleaned) > _MAX_QUERY_CHARS:
        return cleaned[: _MAX_QUERY_CHARS - 3].rstrip() + "..."
    return cleaned


def _is_sparksql_display_project(project_msg: Any) -> bool:
    """Matches %%sparksql's internal `df.toDF('_c0', ...).selectExpr(...)` wrapper."""
    # Source: https://github.com/GoogleCloudDataproc/managed-spark-connect-python/blob/ee5353a78f01ac0b4718600d9d3b25271e76c3de/google/cloud/managed_spark_magics/sparksql.py#L826-L839  # noqa: E501
    child = getattr(project_msg, "input", None)
    if _which_oneof(child, "rel_type") != "to_df":
        return False
    cols = _seq(_attr(child, "to_df", "column_names"))
    return bool(cols) and all(isinstance(c, str) and _SPARKSQL_POS_COL_RE.match(c) for c in cols)


def _format_aggregate_op(agg_msg: Any) -> str:
    """Distinguishes `.count()`, `.agg()`, and `.groupBy()` on an Aggregate proto."""
    # ROLLUP=2, CUBE=3, PIVOT=4, GROUPING_SETS=5 always represent grouped ops.
    if getattr(agg_msg, "group_type", 0) in (2, 3, 4, 5) or _seq(
        getattr(agg_msg, "grouping_expressions", None)
    ):
        return "groupBy"
    aggs = _seq(getattr(agg_msg, "aggregate_expressions", None))
    if not aggs:
        return "groupBy"
    if len(aggs) == 1 and _which_oneof(aggs[0], "expr_type") == "unresolved_function":
        fn = _str(_attr(aggs[0], "unresolved_function", "function_name"))
        if fn and fn.lower() == "count":
            return "count"
    return "agg"


def _extract_sql_from_relation(rel: Any, depth: int = 0) -> str | None:
    if rel is None or depth >= _MAX_PLAN_DEPTH:
        return None
    rel_type = _which_oneof(rel, "rel_type")
    if rel_type == "sql":
        raw = _attr(rel, "sql", "query")
        return raw if isinstance(raw, str) and raw.strip() else None
    if rel_type == "with_relations":
        return _extract_sql_from_relation(_attr(rel, "with_relations", "root"), depth + 1)
    if rel_type == "project":
        proj = getattr(rel, "project", None)
        if _is_sparksql_display_project(proj):
            return _extract_sql_from_relation(getattr(proj, "input", None), depth + 1)
        return None
    if rel_type in _SQL_UNWRAP_RELATIONS:
        return _extract_sql_from_relation(_attr(rel, rel_type, "input"), depth + 1)
    return None


def _format_read_relation(read_msg: Any) -> str:
    read_type = _which_oneof(read_msg, "read_type")
    if read_type == "named_table":
        name = _str(_attr(read_msg, "named_table", "unparsed_identifier"))
        return f"table({name})" if name else "table()"
    if read_type == "data_source":
        ds = getattr(read_msg, "data_source", None)
        fmt = _str(getattr(ds, "format", None))
        paths = [p for raw in _seq(getattr(ds, "paths", None)) if (p := _str(raw))]
        if paths:
            arg = paths[0] if len(paths) == 1 else f"{paths[0]}, ..."
            return f"read.{fmt}({arg})" if fmt else f"read({arg})"
        if fmt:
            return f"read.{fmt}()"
    return "read()"


def _is_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _format_range_relation(range_msg: Any) -> str:
    start = getattr(range_msg, "start", 0)
    end = getattr(range_msg, "end", None)
    step = getattr(range_msg, "step", 1)
    if _is_int(start) and _is_int(end):
        if _is_int(step) and step not in (0, 1):
            return f"range({start}, {end}, {step})"
        return f"range({start}, {end})"
    return "range()"


def _format_binary(op: str, left: str | None, right: str | None) -> str:
    if left and right:
        return f"{left}.{op}({right})"
    if left:
        return f"{left}.{op}()"
    return f"{op}({right})" if right else f"{op}()"


def _format_relation_df(rel: Any, depth: int = 0) -> str | None:
    if rel is None or depth >= _MAX_PLAN_DEPTH:
        return None
    steps: list[str] = []
    cur, cur_depth, base = rel, depth, None

    while cur is not None and cur_depth < _MAX_PLAN_DEPTH:
        rel_type = _which_oneof(cur, "rel_type")
        if rel_type is None:
            break
        if rel_type == "with_relations":
            cur, cur_depth = _attr(cur, "with_relations", "root"), cur_depth + 1
            continue
        if (op_name := _UNARY_RELATION_OPS.get(rel_type)) is not None:
            if rel_type == "aggregate":
                op_name = _format_aggregate_op(getattr(cur, "aggregate", None))
            steps.append(op_name)
            cur, cur_depth = _attr(cur, rel_type, "input"), cur_depth + 1
            continue

        sub = getattr(cur, rel_type, None)
        if rel_type == "read":
            base = _format_read_relation(sub)
        elif rel_type == "range":
            base = _format_range_relation(sub)
        elif rel_type in ("local_relation", "cached_local_relation"):
            base = "createDataFrame()"
        elif rel_type == "cached_remote_relation":
            base = "cachedRelation()"
        elif rel_type == "catalog":
            cat = _which_oneof(sub, "cat_type")
            base = f"catalog.{cat}()" if cat else "catalog()"
        elif rel_type == "sql":
            if raw_sql := _str(getattr(sub, "query", None)):
                base = f"sql({' '.join(raw_sql.split())})"
        elif rel_type in ("join", "as_of_join", "lateral_join"):
            base = _format_binary(
                "join",
                _format_relation_df(getattr(sub, "left", None), cur_depth + 1),
                _format_relation_df(getattr(sub, "right", None), cur_depth + 1),
            )
        elif rel_type == "set_op":
            op = _SET_OP_NAMES.get(getattr(sub, "set_op_type", 0), "setOp")
            base = _format_binary(
                op,
                _format_relation_df(getattr(sub, "left_input", None), cur_depth + 1),
                _format_relation_df(getattr(sub, "right_input", None), cur_depth + 1),
            )
        elif rel_type == "co_group_map":
            base = _format_binary(
                "cogroup",
                _format_relation_df(getattr(sub, "input", None), cur_depth + 1),
                _format_relation_df(getattr(sub, "other", None), cur_depth + 1),
            )
        elif rel_type == "ml_relation":
            base = "ml()"
        break

    collapsed: list[str] = []
    for step in reversed(steps):
        if not collapsed or collapsed[-1] != step:
            collapsed.append(step)

    chain = ".".join(f"{s}()" for s in collapsed)
    if base and chain:
        return f"{base}.{chain}"
    return base or chain or None


def _compose_write(target: str, input_rel: Any) -> str:
    if sql_q := _extract_sql_from_relation(input_rel):
        return f"{target}: {textwrap.dedent(sql_q).strip()}"
    if df_s := _format_relation_df(input_rel):
        return f"{df_s}.{target}"
    return target


def _extract_command_query(cmd: Any) -> str | None:
    cmd_type = _which_oneof(cmd, "command_type")
    if cmd_type is None:
        return None
    sub = getattr(cmd, cmd_type, None)
    if cmd_type == "sql_command":
        for candidate in (_attr(sub, "input", "sql", "query"), getattr(sub, "sql", None)):
            if isinstance(candidate, str) and candidate.strip():
                return candidate
        return None
    if cmd_type == "write_operation":
        save_type = _which_oneof(sub, "save_type")
        source = _str(getattr(sub, "source", None))
        if save_type == "table":
            table = _str(_attr(sub, "table", "table_name"))
            target = f"saveAsTable({table})" if table else "saveAsTable()"
        elif save_type == "path" and (path := _str(getattr(sub, "path", None))):
            target = f"write.{source}({path})" if source else f"write({path})"
        else:
            target = f"write.{source}" if source else "write"
        return _compose_write(target, getattr(sub, "input", None))
    if cmd_type == "write_operation_v2":
        table = _str(getattr(sub, "table_name", None))
        target = f"writeTo({table})" if table else "writeTo()"
        return _compose_write(target, getattr(sub, "input", None))
    if cmd_type == "create_dataframe_view":
        fn = "createGlobalTempView" if getattr(sub, "is_global", False) else "createTempView"
        return f"{fn}({_str(getattr(sub, 'name', None)) or ''})"
    if cmd_type == "write_stream_operation_start":
        dest = (
            _str(getattr(sub, "table_name", None))
            or _str(getattr(sub, "path", None))
            or _str(getattr(sub, "format", None))
        )
        return f"writeStream({dest})" if dest else "writeStream()"
    if cmd_type == "merge_into_table_command":
        target = _str(getattr(sub, "target_table_name", None))
        return f"MERGE INTO {target}" if target else "MERGE INTO"
    if cmd_type == "checkpoint_command":
        return "localCheckpoint" if getattr(sub, "local", False) else "checkpoint"
    if cmd_type == "ml_command":
        op = _which_oneof(sub, "command")
        return f"ml.{op}" if op else "ml"
    return None


def extract_operation_query(req: Any) -> str | None:
    """Extracts a concise query or operation description from an ExecutePlanRequest."""
    try:
        plan = getattr(req, "plan", None)
        op_type = _which_oneof(plan, "op_type")
        if op_type == "command":
            return _finalize_query(_extract_command_query(getattr(plan, "command", None)))
        if op_type == "root":
            root = getattr(plan, "root", None)
            return _finalize_query(_extract_sql_from_relation(root) or _format_relation_df(root))
        return None
    except Exception:
        return None
