"""q9r5 trap generator: free, Spark type-strict SQL -> PySpark pairs targeting q9r3w24-q4's recurring failure clusters.

Targets (all on the 30 TRAINING domains of schema_v15/synth_catalog.py — never the 5 held-out domains, never the 13
suite tables, and strictly excluding every eval SQL):
  1. concat_pipe       SQL `||` concatenation -> F.concat(...) (19/40 of dev_long failures)
  2. sql_literals_null 0L/1L bigint literals, CAST(NULL AS ...), DATE '...' + INTERVAL / SEQUENCE -> F.lit / F.sequence
  3. try_cast_tsdiff   TRY_CAST -> F.expr("try_cast(...)"), TIMESTAMPDIFF -> clean F.expr("timestampdiff(...)"),
                       NULLIF(a, b) -> F.nullif(a, b) (holdout_v4_023, realstyle, dev_long)
  4. hof_aggregate     AGGREGATE(arr, init, lambda) with bigint & DECIMAL(12,2) accumulators (harness_v2 Q12/Q25b)
  5. pivot_gsets       PIVOT (... IN ('a' AS a_tot, ...)) -> .pivot(col, [vals]) list form + rename;
                       GROUPING SETS + GROUPING()/GROUPING_ID() -> .groupingSets(...) (harness_v2 Q03/Q04a/Q24a)
  6. json_multiline    Wide 6-field FROM_JSON schema + GET_JSON_OBJECT + DECIMAL cast with parenthesized multiline strings
  7. long_col_names    3-4 word unseen column names across CTE + join + window (schema-shift / complex-shift name slips)
  8. long_cte_traps    Fresh long_v21 multi-CTE chains (seed 2095, distinct from dev_long 777 & long_v21 21)

Usage:
  .venv/bin/python qwen35_pilot/q9r5/gen_traps.py --out qwen35_pilot/q9r5/raw_cands.jsonl
"""
from __future__ import annotations

import argparse
import json
import random
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
P = HERE.parent
MLX = P.parent
sys.path.insert(0, str(MLX / "nested_v20"))

import generate as nv  # noqa: E402
import importlib.util  # noqa: E402

# Load long_v21/generate.py under its own module name so it does not collide with nested_v20/generate.py
_lv_spec = importlib.util.spec_from_file_location("long_v21_gen", MLX / "long_v21" / "generate.py")
assert _lv_spec and _lv_spec.loader
lv = importlib.util.module_from_spec(_lv_spec)
_lv_spec.loader.exec_module(lv)

IMP = "from pyspark.sql import functions as F\n"
IMPW = "from pyspark.sql import functions as F\nfrom pyspark.sql.window import Window\n"


def q(s: str) -> str:
    return json.dumps(s)


def sq(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def maybe_low(c: nv.Ctx, sql: str) -> str:
    return sql if c.up else nv.low_kw(sql)


# ---------------------------------------------------------------------------------------------------------------
# 1. concat_pipe: SQL `||` -> F.concat(...)
# ---------------------------------------------------------------------------------------------------------------
def fam_concat_pipe(c: nv.Ctx):
    r, T = c.rng, c.T
    sep1 = r.choice(["-", ":", "/", "|", "_"])
    sep2 = r.choice([" | ", "::", " - ", "#"])
    variant = r.choice(["cte_concat", "agg_concat", "join_concat"])
    if variant == "cte_concat":
        cte = f"{nv.singular(T.name)}_tagged"
        sql = (
            f"WITH {cte} AS (\n"
            f"    SELECT id,\n"
            f"           {c.cat1},\n"
            f"           CAST({c.i1} AS STRING) || {sq(sep1)} || {c.cat1} AS item_key,\n"
            f"           {c.cat1} || {sq(sep2)} || COALESCE({c.cat2}, 'UNKNOWN') AS composite_label,\n"
            f"           {c.amt}\n"
            f"    FROM {T.name}\n"
            f"    WHERE {c.i1} IS NOT NULL\n"
            f")\n"
            f"SELECT id, item_key, composite_label,\n"
            f"       item_key || {sq(sep1)} || CAST(COALESCE({c.amt}, CAST(0 AS DECIMAL(12,2))) AS STRING) AS full_tag\n"
            f"FROM {cte}\n"
            f"ORDER BY id"
        )
        code = (
            IMP + "\n"
            f"{cte} = (\n"
            f"    df_{T.name}\n"
            f"    .filter(F.col({q(c.i1)}).isNotNull())\n"
            f"    .select(\n"
            f"        {q('id')},\n"
            f"        {q(c.cat1)},\n"
            f"        F.concat(F.col({q(c.i1)}).cast(\"string\"), F.lit({q(sep1)}), F.col({q(c.cat1)})).alias(\"item_key\"),\n"
            f"        F.concat(F.col({q(c.cat1)}), F.lit({q(sep2)}), F.coalesce(F.col({q(c.cat2)}), F.lit(\"UNKNOWN\"))).alias(\"composite_label\"),\n"
            f"        {q(c.amt)},\n"
            f"    )\n"
            f")\n\n"
            f"result = (\n"
            f"    {cte}\n"
            f"    .select(\n"
            f"        \"id\",\n"
            f"        \"item_key\",\n"
            f"        \"composite_label\",\n"
            f"        F.concat(\n"
            f"            F.col(\"item_key\"),\n"
            f"            F.lit({q(sep1)}),\n"
            f"            F.coalesce(F.col({q(c.amt)}), F.lit(0).cast(\"decimal(12,2)\")).cast(\"string\"),\n"
            f"        ).alias(\"full_tag\"),\n"
            f"    )\n"
            f"    .orderBy(\"id\")\n"
            f")"
        )
        order = ["id"]
    elif variant == "agg_concat":
        sql = (
            f"SELECT {c.cat1} || {sq(sep1)} || COALESCE({c.cat2}, 'NONE') AS bucket_key,\n"
            f"       COUNT(*) AS row_cnt,\n"
            f"       SUM(COALESCE({c.amt}, CAST(0 AS DECIMAL(12,2)))) AS total_amt\n"
            f"FROM {T.name}\n"
            f"GROUP BY {c.cat1} || {sq(sep1)} || COALESCE({c.cat2}, 'NONE')\n"
            f"ORDER BY bucket_key"
        )
        code = (
            IMP + "\n"
            f"result = (\n"
            f"    df_{T.name}\n"
            f"    .withColumn(\n"
            f"        \"bucket_key\",\n"
            f"        F.concat(F.col({q(c.cat1)}), F.lit({q(sep1)}), F.coalesce(F.col({q(c.cat2)}), F.lit(\"NONE\"))),\n"
            f"    )\n"
            f"    .groupBy(\"bucket_key\")\n"
            f"    .agg(\n"
            f"        F.count(\"*\").alias(\"row_cnt\"),\n"
            f"        F.sum(F.coalesce(F.col({q(c.amt)}), F.lit(0).cast(\"decimal(12,2)\"))).alias(\"total_amt\"),\n"
            f"    )\n"
            f"    .orderBy(\"bucket_key\")\n"
            f")"
        )
        order = ["bucket_key"]
    else:
        C = c.C
        sql = (
            f"SELECT a.id,\n"
            f"       b.id AS child_id,\n"
            f"       a.{c.cat1} || {sq(sep1)} || b.{c.ccat} || {sq(sep2)} || CAST(b.{c.cnum} AS STRING) AS pair_desc\n"
            f"FROM {T.name} a\n"
            f"JOIN {C.name} b ON a.id = b.{c.fk}\n"
            f"WHERE b.{c.cnum} IS NOT NULL\n"
            f"ORDER BY a.id, child_id"
        )
        code = (
            IMP + "\n"
            f"result = (\n"
            f"    df_{T.name}.alias(\"a\")\n"
            f"    .join(df_{C.name}.alias(\"b\"), F.col(\"a.id\") == F.col({q('b.' + c.fk)}), \"inner\")\n"
            f"    .filter(F.col({q('b.' + c.cnum)}).isNotNull())\n"
            f"    .select(\n"
            f"        F.col(\"a.id\"),\n"
            f"        F.col(\"b.id\").alias(\"child_id\"),\n"
            f"        F.concat(\n"
            f"            F.col({q('a.' + c.cat1)}),\n"
            f"            F.lit({q(sep1)}),\n"
            f"            F.col({q('b.' + c.ccat)}),\n"
            f"            F.lit({q(sep2)}),\n"
            f"            F.col({q('b.' + c.cnum)}).cast(\"string\"),\n"
            f"        ).alias(\"pair_desc\"),\n"
            f"    )\n"
            f"    .orderBy(\"id\", \"child_id\")\n"
            f")"
        )
        order = ["id", "child_id"]
    return sql, code, order, {T.name: T.sql(), c.C.name: c.C.sql()}


# ---------------------------------------------------------------------------------------------------------------
# 2. sql_literals_null: 0L/1L bigint, CAST(NULL AS ...), DATE '...' + SEQUENCE / INTERVAL
# ---------------------------------------------------------------------------------------------------------------
def fam_sql_literals_null(c: nv.Ctx):
    r, T = c.rng, c.T
    variant = r.choice(["bigint_null", "date_seq", "case_null_lit"])
    if variant == "bigint_null":
        sql = (
            f"SELECT {c.cat1},\n"
            f"       SUM(CASE WHEN {c.flag} THEN 1L ELSE 0L END) AS active_cnt,\n"
            f"       COALESCE(SUM(CAST({c.i1} AS BIGINT)), 0L) AS total_units,\n"
            f"       CASE WHEN COUNT(*) > 2L THEN MAX({c.amt}) ELSE CAST(NULL AS DECIMAL(12,2)) END AS gated_max_amt,\n"
            f"       CASE WHEN SUM(CASE WHEN {c.flag} THEN 1L ELSE 0L END) > 0L THEN 'HAS_ACTIVE' ELSE CAST(NULL AS STRING) END AS status_note\n"
            f"FROM {T.name}\n"
            f"GROUP BY {c.cat1}\n"
            f"ORDER BY {c.cat1}"
        )
        code = (
            IMP + "\n"
            f"result = (\n"
            f"    df_{T.name}\n"
            f"    .groupBy({q(c.cat1)})\n"
            f"    .agg(\n"
            f"        F.sum(F.when(F.col({q(c.flag)}), F.lit(1).cast(\"bigint\")).otherwise(F.lit(0).cast(\"bigint\"))).alias(\"active_cnt\"),\n"
            f"        F.coalesce(F.sum(F.col({q(c.i1)}).cast(\"bigint\")), F.lit(0).cast(\"bigint\")).alias(\"total_units\"),\n"
            f"        F.when(F.count(\"*\") > F.lit(2).cast(\"bigint\"), F.max({q(c.amt)})).otherwise(F.lit(None).cast(\"decimal(12,2)\")).alias(\"gated_max_amt\"),\n"
            f"        F.when(\n"
            f"            F.sum(F.when(F.col({q(c.flag)}), F.lit(1).cast(\"bigint\")).otherwise(F.lit(0).cast(\"bigint\"))) > F.lit(0).cast(\"bigint\"),\n"
            f"            F.lit(\"HAS_ACTIVE\"),\n"
            f"        ).otherwise(F.lit(None).cast(\"string\")).alias(\"status_note\"),\n"
            f"    )\n"
            f"    .orderBy({q(c.cat1)})\n"
            f")"
        )
        order = [c.cat1]
    elif variant == "date_seq":
        # Pick min/max date range from table T so the join always produces rows
        dts = sorted([row[c.dt] for row in T.rows if row[c.dt] is not None])
        d_start = dts[0].replace(day=1)
        d_end = (dts[-1] + timedelta(days=32)).replace(day=1)
        s0, s1 = d_start.isoformat(), d_end.isoformat()
        sql = (
            f"WITH months AS (\n"
            f"    SELECT EXPLODE(SEQUENCE(DATE {sq(s0)}, DATE {sq(s1)}, INTERVAL 1 MONTH)) AS month_start\n"
            f"),\n"
            f"monthly_agg AS (\n"
            f"    SELECT CAST(DATE_TRUNC('MONTH', {c.dt}) AS DATE) AS month_start,\n"
            f"           COUNT(*) AS rec_cnt,\n"
            f"           SUM(COALESCE({c.amt}, CAST(0 AS DECIMAL(12,2)))) AS month_amt\n"
            f"    FROM {T.name}\n"
            f"    WHERE {c.dt} IS NOT NULL\n"
            f"    GROUP BY CAST(DATE_TRUNC('MONTH', {c.dt}) AS DATE)\n"
            f")\n"
            f"SELECT m.month_start,\n"
            f"       COALESCE(a.rec_cnt, 0L) AS rec_cnt,\n"
            f"       COALESCE(a.month_amt, CAST(0 AS DECIMAL(22,2))) AS month_amt\n"
            f"FROM months m\n"
            f"LEFT JOIN monthly_agg a ON m.month_start = a.month_start\n"
            f"ORDER BY m.month_start"
        )
        code = (
            IMP + "\n"
            f"months = (\n"
            f"    spark.range(1)\n"
            f"    .select(\n"
            f"        F.explode(\n"
            f"            F.sequence(F.to_date(F.lit({q(s0)})), F.to_date(F.lit({q(s1)})), F.expr(\"INTERVAL 1 MONTH\"))\n"
            f"        ).alias(\"month_start\")\n"
            f"    )\n"
            f")\n\n"
            f"monthly_agg = (\n"
            f"    df_{T.name}\n"
            f"    .filter(F.col({q(c.dt)}).isNotNull())\n"
            f"    .groupBy(F.date_trunc(\"MONTH\", F.col({q(c.dt)})).cast(\"date\").alias(\"month_start\"))\n"
            f"    .agg(\n"
            f"        F.count(\"*\").alias(\"rec_cnt\"),\n"
            f"        F.sum(F.coalesce(F.col({q(c.amt)}), F.lit(0).cast(\"decimal(12,2)\"))).alias(\"month_amt\"),\n"
            f"    )\n"
            f")\n\n"
            f"result = (\n"
            f"    months.alias(\"m\")\n"
            f"    .join(monthly_agg.alias(\"a\"), F.col(\"m.month_start\") == F.col(\"a.month_start\"), \"left\")\n"
            f"    .select(\n"
            f"        F.col(\"m.month_start\"),\n"
            f"        F.coalesce(F.col(\"a.rec_cnt\"), F.lit(0).cast(\"bigint\")).alias(\"rec_cnt\"),\n"
            f"        F.coalesce(F.col(\"a.month_amt\"), F.lit(0).cast(\"decimal(22,2)\")).alias(\"month_amt\"),\n"
            f"    )\n"
            f"    .orderBy(\"month_start\")\n"
            f")"
        )
        order = ["month_start"]
    else:
        cutoff = sorted([row[c.dt] for row in T.rows if row[c.dt] is not None])[len(T.rows) // 3].isoformat()
        sql = (
            f"SELECT id,\n"
            f"       {c.cat1},\n"
            f"       CASE WHEN {c.dt} >= DATE {sq(cutoff)} THEN {c.dt} + INTERVAL 7 DAYS ELSE CAST(NULL AS DATE) END AS followup_dt,\n"
            f"       CASE WHEN {c.flag} THEN CAST({c.i1} AS BIGINT) ELSE 0L END AS adj_units,\n"
            f"       CASE WHEN {c.cat2} IS NULL THEN NULL ELSE UPPER({c.cat2}) END AS upper_cat2\n"
            f"FROM {T.name}\n"
            f"ORDER BY id"
        )
        code = (
            IMP + "\n"
            f"result = (\n"
            f"    df_{T.name}\n"
            f"    .select(\n"
            f"        \"id\",\n"
            f"        {q(c.cat1)},\n"
            f"        F.when(F.col({q(c.dt)}) >= F.to_date(F.lit({q(cutoff)})), F.col({q(c.dt)}) + F.expr(\"INTERVAL 7 DAYS\"))\n"
            f"        .otherwise(F.lit(None).cast(\"date\"))\n"
            f"        .alias(\"followup_dt\"),\n"
            f"        F.when(F.col({q(c.flag)}), F.col({q(c.i1)}).cast(\"bigint\"))\n"
            f"        .otherwise(F.lit(0).cast(\"bigint\"))\n"
            f"        .alias(\"adj_units\"),\n"
            f"        F.when(F.col({q(c.cat2)}).isNull(), F.lit(None).cast(\"string\"))\n"
            f"        .otherwise(F.upper(F.col({q(c.cat2)})))\n"
            f"        .alias(\"upper_cat2\"),\n"
            f"    )\n"
            f"    .orderBy(\"id\")\n"
            f")"
        )
        order = ["id"]
    return sql, code, order, {T.name: T.sql(), c.C.name: c.C.sql()}


# ---------------------------------------------------------------------------------------------------------------
# 3. try_cast_tsdiff: TRY_CAST, TIMESTAMPDIFF (pure SQL inside F.expr), NULLIF(a, b)
# ---------------------------------------------------------------------------------------------------------------
def fam_try_cast_tsdiff(c: nv.Ctx):
    r, T, C = c.rng, c.T, c.C
    variant = r.choice(["try_cast_nullif", "tsdiff_join", "combined_cte"])
    if variant == "try_cast_nullif":
        # Add a raw string column with mixed valid numbers and bad strings
        T2 = nv.Tbl(T.name)
        T2.cols = list(T.cols)
        T2.add("raw_score_txt", "STRING", "raw")
        for i, row in enumerate(T.rows):
            nr = dict(row)
            nr["raw_score_txt"] = r.choice(["42", "105", "N/A", "bad", "78", "0"]) if i % 3 == 0 else str(r.randint(10, 200))
            T2.rows.append(nr)
        bad_cat = c.catv[c.cat1][0]
        sql = (
            f"SELECT id,\n"
            f"       {c.cat1},\n"
            f"       TRY_CAST(raw_score_txt AS INT) AS parsed_score,\n"
            f"       COALESCE(TRY_CAST(raw_score_txt AS DECIMAL(10,2)), CAST(0 AS DECIMAL(10,2))) AS safe_dec,\n"
            f"       NULLIF({c.cat1}, {sq(bad_cat)}) AS clean_cat,\n"
            f"       CAST({c.d1} AS DOUBLE) / NULLIF(CAST(COALESCE({c.i2}, 0) AS DOUBLE), 0.0D) AS safe_ratio\n"
            f"FROM {T2.name}\n"
            f"ORDER BY id"
        )
        code = (
            IMP + "\n"
            f"result = (\n"
            f"    df_{T2.name}\n"
            f"    .select(\n"
            f"        \"id\",\n"
            f"        {q(c.cat1)},\n"
            f"        F.expr(\"try_cast(raw_score_txt AS INT)\").alias(\"parsed_score\"),\n"
            f"        F.coalesce(F.expr(\"try_cast(raw_score_txt AS DECIMAL(10,2))\"), F.lit(0).cast(\"decimal(10,2)\")).alias(\"safe_dec\"),\n"
            f"        F.nullif(F.col({q(c.cat1)}), F.lit({q(bad_cat)})).alias(\"clean_cat\"),\n"
            f"        (F.col({q(c.d1)}).cast(\"double\") / F.nullif(F.coalesce(F.col({q(c.i2)}), F.lit(0)).cast(\"double\"), F.lit(0.0))).alias(\"safe_ratio\"),\n"
            f"    )\n"
            f"    .orderBy(\"id\")\n"
            f")"
        )
        return sql, code, ["id"], {T2.name: T2.sql(), C.name: C.sql()}
    elif variant == "tsdiff_join":
        unit = r.choice(["MINUTE", "HOUR", "DAY"])
        sql = (
            f"SELECT a.id,\n"
            f"       b.id AS child_id,\n"
            f"       TIMESTAMPDIFF({unit}, a.{c.ts}, b.{c.cts}) AS elapsed_{unit.lower()}s,\n"
            f"       NULLIF(b.{c.cnum}, 0) AS nonzero_cnum\n"
            f"FROM {T.name} a\n"
            f"JOIN {C.name} b ON a.id = b.{c.fk}\n"
            f"ORDER BY a.id, child_id"
        )
        expr_str = f"timestampdiff({unit}, a.{c.ts}, b.{c.cts})"
        code = (
            IMP + "\n"
            f"result = (\n"
            f"    df_{T.name}.alias(\"a\")\n"
            f"    .join(df_{C.name}.alias(\"b\"), F.col(\"a.id\") == F.col({q('b.' + c.fk)}), \"inner\")\n"
            f"    .select(\n"
            f"        F.col(\"a.id\"),\n"
            f"        F.col(\"b.id\").alias(\"child_id\"),\n"
            f"        F.expr({q(expr_str)}).alias({q('elapsed_' + unit.lower() + 's')}),\n"
            f"        F.nullif(F.col({q('b.' + c.cnum)}), F.lit(0)).alias(\"nonzero_cnum\"),\n"
            f"    )\n"
            f"    .orderBy(\"id\", \"child_id\")\n"
            f")"
        )
        return sql, code, ["id", "child_id"], {T.name: T.sql(), C.name: C.sql()}
    else:
        unit = r.choice(["MINUTE", "HOUR"])
        sql = (
            f"WITH paired AS (\n"
            f"    SELECT a.id,\n"
            f"           a.{c.cat1},\n"
            f"           TIMESTAMPDIFF({unit}, a.{c.ts}, b.{c.cts}) AS lag_val,\n"
            f"           TRY_CAST(GET_JSON_OBJECT(a.{c.js}, '$.{c.jf[0][0]}') AS INT) AS json_int\n"
            f"    FROM {T.name} a\n"
            f"    JOIN {C.name} b ON a.id = b.{c.fk}\n"
            f")\n"
            f"SELECT {c.cat1},\n"
            f"       COUNT(*) AS n_pairs,\n"
            f"       AVG(CAST(lag_val AS DOUBLE)) AS avg_lag,\n"
            f"       SUM(COALESCE(json_int, 0)) AS sum_json_int\n"
            f"FROM paired\n"
            f"GROUP BY {c.cat1}\n"
            f"ORDER BY {c.cat1}"
        )
        td_expr = f"timestampdiff({unit}, a.{c.ts}, b.{c.cts})"
        tc_expr = f"try_cast(get_json_object(a.{c.js}, '$.{c.jf[0][0]}') AS INT)"
        code = (
            IMP + "\n"
            f"paired = (\n"
            f"    df_{T.name}.alias(\"a\")\n"
            f"    .join(df_{C.name}.alias(\"b\"), F.col(\"a.id\") == F.col({q('b.' + c.fk)}), \"inner\")\n"
            f"    .select(\n"
            f"        F.col(\"a.id\"),\n"
            f"        F.col({q('a.' + c.cat1)}),\n"
            f"        F.expr({q(td_expr)}).alias(\"lag_val\"),\n"
            f"        F.expr({q(tc_expr)}).alias(\"json_int\"),\n"
            f"    )\n"
            f")\n\n"
            f"result = (\n"
            f"    paired\n"
            f"    .groupBy({q(c.cat1)})\n"
            f"    .agg(\n"
            f"        F.count(\"*\").alias(\"n_pairs\"),\n"
            f"        F.avg(F.col(\"lag_val\").cast(\"double\")).alias(\"avg_lag\"),\n"
            f"        F.sum(F.coalesce(F.col(\"json_int\"), F.lit(0))).alias(\"sum_json_int\"),\n"
            f"    )\n"
            f"    .orderBy({q(c.cat1)})\n"
            f")"
        )
        return sql, code, [c.cat1], {T.name: T.sql(), C.name: C.sql()}


# ---------------------------------------------------------------------------------------------------------------
# 4. hof_aggregate: AGGREGATE with bigint & DECIMAL(12,2) accumulators
# ---------------------------------------------------------------------------------------------------------------
def fam_hof_aggregate(c: nv.Ctx):
    r, T = c.rng, c.T
    num_af = [n for n, k, _ in c.af if k in ("int", "double")]
    if num_af and r.random() < 0.55:
        nf = num_af[0]
        sql = (
            f"SELECT id,\n"
            f"       {c.cat1},\n"
            f"       AGGREGATE({c.xs}, 0L, (acc, x) -> acc + CAST(x AS BIGINT)) AS series_sum,\n"
            f"       AGGREGATE({c.arr}, CAST(0 AS DECIMAL(12,2)),\n"
            f"                 (acc, el) -> CAST(acc + CAST(COALESCE(el.{nf}, 0) AS DECIMAL(12,2)) AS DECIMAL(12,2))) AS elem_dec_sum\n"
            f"FROM {T.name}\n"
            f"WHERE {c.xs} IS NOT NULL\n"
            f"ORDER BY id"
        )
        code = (
            IMP + "\n"
            f"result = (\n"
            f"    df_{T.name}\n"
            f"    .filter(F.col({q(c.xs)}).isNotNull())\n"
            f"    .select(\n"
            f"        \"id\",\n"
            f"        {q(c.cat1)},\n"
            f"        F.aggregate(\n"
            f"            F.col({q(c.xs)}),\n"
            f"            F.lit(0).cast(\"bigint\"),\n"
            f"            lambda acc, x: acc + x.cast(\"bigint\"),\n"
            f"        ).alias(\"series_sum\"),\n"
            f"        F.aggregate(\n"
            f"            F.col({q(c.arr)}),\n"
            f"            F.lit(0).cast(\"decimal(12,2)\"),\n"
            f"            lambda acc, el: (acc + F.coalesce(el.getField({q(nf)}), F.lit(0)).cast(\"decimal(12,2)\")).cast(\"decimal(12,2)\"),\n"
            f"        ).alias(\"elem_dec_sum\"),\n"
            f"    )\n"
            f"    .orderBy(\"id\")\n"
            f")"
        )
    else:
        thresh = r.choice([5, 10, 15])
        sql = (
            f"SELECT id,\n"
            f"       {c.cat1},\n"
            f"       SIZE(FILTER({c.xs}, x -> x >= {thresh})) AS high_cnt,\n"
            f"       AGGREGATE(TRANSFORM({c.xs}, x -> CAST(x AS BIGINT) * 2L), 0L, (acc, x) -> acc + x) AS doubled_sum\n"
            f"FROM {T.name}\n"
            f"WHERE {c.xs} IS NOT NULL\n"
            f"ORDER BY id"
        )
        code = (
            IMP + "\n"
            f"result = (\n"
            f"    df_{T.name}\n"
            f"    .filter(F.col({q(c.xs)}).isNotNull())\n"
            f"    .select(\n"
            f"        \"id\",\n"
            f"        {q(c.cat1)},\n"
            f"        F.size(F.filter(F.col({q(c.xs)}), lambda x: x >= F.lit({thresh}))).alias(\"high_cnt\"),\n"
            f"        F.aggregate(\n"
            f"            F.transform(F.col({q(c.xs)}), lambda x: x.cast(\"bigint\") * F.lit(2).cast(\"bigint\")),\n"
            f"            F.lit(0).cast(\"bigint\"),\n"
            f"            lambda acc, x: acc + x,\n"
            f"        ).alias(\"doubled_sum\"),\n"
            f"    )\n"
            f"    .orderBy(\"id\")\n"
            f")"
        )
    return sql, code, ["id"], {T.name: T.sql(), c.C.name: c.C.sql()}


# ---------------------------------------------------------------------------------------------------------------
# 5. pivot_gsets: PIVOT list-form + rename, and GROUPING SETS + GROUPING()/GROUPING_ID()
# ---------------------------------------------------------------------------------------------------------------
def fam_pivot_gsets(c: nv.Ctx):
    r, T = c.rng, c.T
    if r.random() < 0.55:
        # PIVOT with 3 distinct values present in T
        present = sorted({row[c.cat1] for row in T.rows if row[c.cat1] is not None})
        vals = present[:3] if len(present) >= 3 else (present + [v for v in c.catv[c.cat1] if v not in present])[:3]
        aliases = [f"v_{i + 1}_amt" for i in range(len(vals))]
        in_clause = ", ".join(f"{sq(v)} AS {a}" for v, a in zip(vals, aliases))
        renames = "\n    ".join(f".withColumnRenamed({q(v)}, {q(a)})" for v, a in zip(vals, aliases))
        sql = (
            f"SELECT COALESCE({c.cat2}, 'NONE') AS group_key, {', '.join(aliases)}\n"
            f"FROM (\n"
            f"    SELECT {c.cat2}, {c.cat1}, {c.amt}\n"
            f"    FROM {T.name}\n"
            f")\n"
            f"PIVOT (\n"
            f"    SUM({c.amt}) FOR {c.cat1} IN ({in_clause})\n"
            f")\n"
            f"ORDER BY group_key"
        )
        code = (
            IMP + "\n"
            f"result = (\n"
            f"    df_{T.name}\n"
            f"    .groupBy({q(c.cat2)})\n"
            f"    .pivot({q(c.cat1)}, {json.dumps(vals)})\n"
            f"    .agg(F.sum({q(c.amt)}))\n"
            f"    {renames}\n"
            f"    .select(\n"
            f"        F.coalesce(F.col({q(c.cat2)}), F.lit(\"NONE\")).alias(\"group_key\"),\n"
            + "".join(f"        {q(a)},\n" for a in aliases)
            + f"    )\n"
            f"    .orderBy(\"group_key\")\n"
            f")"
        )
        return sql, code, ["group_key"], {T.name: T.sql(), c.C.name: c.C.sql()}
    else:
        sql = (
            f"SELECT COALESCE({c.cat1}, 'ALL') AS grp1,\n"
            f"       COALESCE({c.cat2}, 'ALL') AS grp2,\n"
            f"       GROUPING({c.cat1}) AS is_all_1,\n"
            f"       GROUPING_ID({c.cat1}, {c.cat2}) AS grp_id,\n"
            f"       COUNT(*) AS row_cnt,\n"
            f"       SUM(COALESCE({c.amt}, CAST(0 AS DECIMAL(12,2)))) AS sum_amt\n"
            f"FROM {T.name}\n"
            f"WHERE {c.cat2} IS NOT NULL\n"
            f"GROUP BY GROUPING SETS (({c.cat1}, {c.cat2}), ({c.cat1}), ())\n"
            f"ORDER BY grp_id, grp1, grp2"
        )
        code = (
            IMP + "\n"
            f"result = (\n"
            f"    df_{T.name}\n"
            f"    .filter(F.col({q(c.cat2)}).isNotNull())\n"
            f"    .groupingSets([[{q(c.cat1)}, {q(c.cat2)}], [{q(c.cat1)}], []], {q(c.cat1)}, {q(c.cat2)})\n"
            f"    .agg(\n"
            f"        F.grouping({q(c.cat1)}).alias(\"is_all_1\"),\n"
            f"        F.grouping_id({q(c.cat1)}, {q(c.cat2)}).alias(\"grp_id\"),\n"
            f"        F.count(\"*\").alias(\"row_cnt\"),\n"
            f"        F.sum(F.coalesce(F.col({q(c.amt)}), F.lit(0).cast(\"decimal(12,2)\"))).alias(\"sum_amt\"),\n"
            f"    )\n"
            f"    .select(\n"
            f"        F.coalesce(F.col({q(c.cat1)}), F.lit(\"ALL\")).alias(\"grp1\"),\n"
            f"        F.coalesce(F.col({q(c.cat2)}), F.lit(\"ALL\")).alias(\"grp2\"),\n"
            f"        \"is_all_1\",\n"
            f"        \"grp_id\",\n"
            f"        \"row_cnt\",\n"
            f"        \"sum_amt\",\n"
            f"    )\n"
            f"    .orderBy(\"grp_id\", \"grp1\", \"grp2\")\n"
            f")"
        )
        return sql, code, ["grp_id", "grp1", "grp2"], {T.name: T.sql(), c.C.name: c.C.sql()}


# ---------------------------------------------------------------------------------------------------------------
# 6. json_multiline: wide 6-field FROM_JSON schema + GET_JSON_OBJECT + DECIMAL cast
# ---------------------------------------------------------------------------------------------------------------
def fam_json_multiline(c: nv.Ctx):
    r, T = c.rng, c.T
    T2 = nv.Tbl(T.name)
    T2.cols = [col for col in T.cols if col[0] != c.js]
    T2.add("event_payload", "STRING", "js")
    pages = ["home", "search", "checkout", "detail", "cart"]
    refs = ["organic", "email", "direct", "paid"]
    tags_pool = ["promo", "vip", "mobile", "beta", "fast"]
    for row in T.rows:
        nr = {k: v for k, v in row.items() if k != c.js}
        obj = {
            "page": r.choice(pages),
            "referrer": r.choice(refs),
            "qty": r.randint(1, 9),
            "unit_price": round(r.uniform(10.0, 250.0), 2),
            "is_express": r.random() < 0.5,
            "tags": r.sample(tags_pool, r.randint(1, 3)),
            "device": {"os": r.choice(["ios", "android", "web"]), "ver": r.randint(1, 5)},
        }
        nr["event_payload"] = None if r.random() < 0.08 else json.dumps(obj)
        T2.rows.append(nr)
    schema_p1 = "page STRING, referrer STRING, qty INT, unit_price DOUBLE, "
    schema_p2 = "is_express BOOLEAN, tags ARRAY<STRING>, device STRUCT<os:STRING, ver:INT>"
    full_schema = schema_p1 + schema_p2
    cte = f"{nv.singular(T.name)}_parsed"
    sql = (
        f"WITH {cte} AS (\n"
        f"    SELECT id,\n"
        f"           {c.cat1},\n"
        f"           FROM_JSON(event_payload, {sq(full_schema)}) AS p,\n"
        f"           CAST(GET_JSON_OBJECT(event_payload, '$.unit_price') AS DECIMAL(12,2)) AS raw_price_dec\n"
        f"    FROM {T2.name}\n"
        f"    WHERE event_payload IS NOT NULL\n"
        f")\n"
        f"SELECT id,\n"
        f"       {c.cat1},\n"
        f"       p.page,\n"
        f"       p.qty,\n"
        f"       SIZE(p.tags) AS tag_cnt,\n"
        f"       p.device.os AS device_os,\n"
        f"       raw_price_dec\n"
        f"FROM {cte}\n"
        f"ORDER BY id"
    )
    code = (
        IMP + "\n"
        f"schema_str = (\n"
        f"    {q(schema_p1)}\n"
        f"    {q(schema_p2)}\n"
        f")\n\n"
        f"{cte} = (\n"
        f"    df_{T2.name}\n"
        f"    .filter(F.col(\"event_payload\").isNotNull())\n"
        f"    .select(\n"
        f"        \"id\",\n"
        f"        {q(c.cat1)},\n"
        f"        F.from_json(F.col(\"event_payload\"), schema_str).alias(\"p\"),\n"
        f"        F.get_json_object(F.col(\"event_payload\"), \"$.unit_price\").cast(\"decimal(12,2)\").alias(\"raw_price_dec\"),\n"
        f"    )\n"
        f")\n\n"
        f"result = (\n"
        f"    {cte}\n"
        f"    .select(\n"
        f"        \"id\",\n"
        f"        {q(c.cat1)},\n"
        f"        F.col(\"p.page\").alias(\"page\"),\n"
        f"        F.col(\"p.qty\").alias(\"qty\"),\n"
        f"        F.size(F.col(\"p.tags\")).alias(\"tag_cnt\"),\n"
        f"        F.col(\"p.device.os\").alias(\"device_os\"),\n"
        f"        \"raw_price_dec\",\n"
        f"    )\n"
        f"    .orderBy(\"id\")\n"
        f")"
    )
    return sql, code, ["id"], {T2.name: T2.sql(), c.C.name: c.C.sql()}


# ---------------------------------------------------------------------------------------------------------------
# 7. long_col_names: 3-4 word unseen column names in CTE + join + window (schema/complex-shift name slips)
# ---------------------------------------------------------------------------------------------------------------
LONG_ADJ = ["primary", "verified", "settled", "active", "inbound", "regional", "scheduled", "audited", "adjusted", "net"]
LONG_MID = ["dispatch", "billing", "payload", "station", "account", "carrier", "channel", "segment", "service", "session"]
LONG_END_FLAG = ["status_flag", "used_flag", "ready_flag", "eligible_flag", "verified_flag"]
LONG_END_CAT = ["hub_code", "tier_label", "route_kind", "zone_name", "group_type"]
LONG_END_AMT = ["settled_amt", "billed_total", "gross_value", "charge_amount", "net_cost"]
LONG_END_CNT = ["event_count", "retry_mins", "dwell_secs", "batch_units", "cycle_num"]


def fam_long_col_names(c: nv.Ctx):
    r, T, C = c.rng, c.T, c.C
    c_flag = f"is_{r.choice(LONG_ADJ)}_{r.choice(LONG_MID)}_{r.choice(LONG_END_FLAG)}"
    c_cat = f"{r.choice(LONG_ADJ)}_{r.choice(LONG_MID)}_{r.choice(LONG_END_CAT)}"
    c_amt = f"{r.choice(LONG_ADJ)}_{r.choice(LONG_MID)}_{r.choice(LONG_END_AMT)}"
    c_cnt = f"{r.choice(LONG_ADJ)}_{r.choice(LONG_MID)}_{r.choice(LONG_END_CNT)}"
    child_metric = f"{r.choice(LONG_ADJ)}_{r.choice(LONG_MID)}_child_units"
    T2 = nv.Tbl(f"{T.name}_v2")
    T2.add("id", "INT", "id")
    T2.add(c_cat, "STRING", "cat")
    T2.add(c_flag, "BOOLEAN", "flag")
    T2.add(c_amt, "DECIMAL(12,2)", "amt")
    T2.add(c_cnt, "INT", "cnt")
    for row in T.rows:
        T2.rows.append({
            "id": row["id"],
            c_cat: row[c.cat1],
            c_flag: row[c.flag],
            c_amt: row[c.amt] if row[c.amt] is not None else "10.00",
            c_cnt: row[c.i1] if row[c.i1] is not None else 1,
        })
    C2 = nv.Tbl(f"{C.name}_v2")
    C2.add("id", "INT", "id")
    C2.add("parent_record_id", "INT", "fk")
    C2.add(child_metric, "INT", "cnum")
    for row in C.rows:
        C2.rows.append({
            "id": row["id"],
            "parent_record_id": row[c.fk],
            child_metric: row[c.cnum] if row[c.cnum] is not None else 1,
        })
    sql = (
        f"WITH child_totals AS (\n"
        f"    SELECT parent_record_id,\n"
        f"           SUM({child_metric}) AS total_{child_metric}\n"
        f"    FROM {C2.name}\n"
        f"    GROUP BY parent_record_id\n"
        f"),\n"
        f"enriched AS (\n"
        f"    SELECT s.id,\n"
        f"           s.{c_cat},\n"
        f"           s.{c_flag},\n"
        f"           s.{c_amt},\n"
        f"           s.{c_cnt},\n"
        f"           COALESCE(ct.total_{child_metric}, 0L) AS total_{child_metric},\n"
        f"           ROW_NUMBER() OVER (PARTITION BY s.{c_cat} ORDER BY s.{c_amt} DESC, s.id ASC) AS cat_rank\n"
        f"    FROM {T2.name} s\n"
        f"    LEFT JOIN child_totals ct ON s.id = ct.parent_record_id\n"
        f"    WHERE s.{c_flag} = TRUE OR s.{c_cnt} > 0\n"
        f")\n"
        f"SELECT id, {c_cat}, {c_flag}, {c_amt}, total_{child_metric}, cat_rank\n"
        f"FROM enriched\n"
        f"WHERE cat_rank <= 3\n"
        f"ORDER BY {c_cat}, cat_rank, id"
    )
    tot_col = f"total_{child_metric}"
    code = (
        IMPW + "\n"
        f"child_totals = (\n"
        f"    df_{C2.name}\n"
        f"    .groupBy(\"parent_record_id\")\n"
        f"    .agg(F.sum({q(child_metric)}).alias({q(tot_col)}))\n"
        f")\n\n"
        f"enriched = (\n"
        f"    df_{T2.name}.alias(\"s\")\n"
        f"    .join(child_totals.alias(\"ct\"), F.col(\"s.id\") == F.col(\"ct.parent_record_id\"), \"left\")\n"
        f"    .filter((F.col({q('s.' + c_flag)}) == F.lit(True)) | (F.col({q('s.' + c_cnt)}) > 0))\n"
        f"    .select(\n"
        f"        F.col(\"s.id\"),\n"
        f"        F.col({q('s.' + c_cat)}),\n"
        f"        F.col({q('s.' + c_flag)}),\n"
        f"        F.col({q('s.' + c_amt)}),\n"
        f"        F.col({q('s.' + c_cnt)}),\n"
        f"        F.coalesce(F.col({q('ct.' + tot_col)}), F.lit(0).cast(\"bigint\")).alias({q(tot_col)}),\n"
        f"        F.row_number().over(Window.partitionBy(F.col({q('s.' + c_cat)})).orderBy(F.col({q('s.' + c_amt)}).desc(), F.col(\"s.id\").asc())).alias(\"cat_rank\"),\n"
        f"    )\n"
        f")\n\n"
        f"result = (\n"
        f"    enriched\n"
        f"    .filter(F.col(\"cat_rank\") <= 3)\n"
        f"    .select(\"id\", {q(c_cat)}, {q(c_flag)}, {q(c_amt)}, {q(tot_col)}, \"cat_rank\")\n"
        f"    .orderBy({q(c_cat)}, \"cat_rank\", \"id\")\n"
        f")"
    )
    return sql, code, [c_cat, "cat_rank", "id"], {T2.name: T2.sql(), C2.name: C2.sql()}


CUSTOM_FAMS = {
    "concat_pipe": (fam_concat_pipe, 70),
    "sql_literals_null": (fam_sql_literals_null, 60),
    "try_cast_tsdiff": (fam_try_cast_tsdiff, 70),
    "hof_aggregate": (fam_hof_aggregate, 50),
    "pivot_gsets": (fam_pivot_gsets, 60),
    "json_multiline": (fam_json_multiline, 50),
    "long_col_names": (fam_long_col_names, 60),
}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=2095)
    ap.add_argument("--long-n", type=int, default=80, help="fresh long_v21 multi-CTE pairs")
    ap.add_argument("--out", default=str(HERE / "raw_cands.jsonl"))
    a = ap.parse_args()
    rng = random.Random(a.seed)
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    rows = []
    idx = 0
    for fam, (fn, count) in CUSTOM_FAMS.items():
        got, tries = 0, 0
        while got < count and tries < count * 5:
            tries += 1
            dom = rng.choice(nv.TRAIN_DOMAINS)
            c = nv.Ctx(random.Random(f"{a.seed}-{fam}-{tries}"), dom)
            try:
                sql, code, order, tables = fn(c)
                sql = maybe_low(c, sql)
                compile(code, "<pyspark>", "exec")
            except Exception as e:  # noqa: BLE001
                if tries <= 3:
                    print(f"gen warn {fam}: {e}")
                continue
            idx += 1
            got += 1
            rows.append({"id": f"r5t{idx:05d}", "family": fam, "domain": dom,
                         "sql": sql, "code": code, "order_cols": order, "tables": tables})
        print(f"  {fam:20s}: {got}/{count}")

    # Fresh long_v21 multi-CTE chains (distinct seed 2095; never dev_long seed 777)
    got, tries = 0, 0
    while got < a.long_n and tries < a.long_n * 3:
        tries += 1
        fam_lv = "longpipe" if tries % 3 != 0 else "literals"
        dom = rng.choice(nv.TRAIN_DOMAINS)
        try:
            rec = lv.make(f"r5-{a.seed}-{tries}", fam_lv, dom)
        except Exception:  # noqa: BLE001
            continue
        idx += 1
        got += 1
        rows.append({"id": f"r5l{idx:05d}", **rec, "family": f"long_{fam_lv}"})
    print(f"  {'long_cte_traps':20s}: {got}/{a.long_n}")

    rng.shuffle(rows)
    out.write_text("".join(json.dumps(x) + "\n" for x in rows))
    print(f"TOTAL {len(rows)} candidates -> {out}")


if __name__ == "__main__":
    main()
