"""Collect greedy self-play answers from an Ollama model on a per-case-tables pool (q9r5).

Each pool item carries its own `tables` (table_name -> Spark SQL VALUES query). Each model reply is checked against
those tables using BOTH type-strict compare_harness.compare_one AND verify_pairs.compare (ORDER BY sequence).
Resumable: skips ids already recorded in --out.

  .venv/bin/python qwen35_pilot/q9r5/collect_traps.py --model sql2pyspark:q9r3w24-q4 \
      --pool qwen35_pilot/q9r5/pool.jsonl --out qwen35_pilot/q9r5/raw_q9r3w24.jsonl
"""
from __future__ import annotations

import argparse
import ast
import json
import logging
import os
import sys
import time
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
P = HERE.parent
MLX = P.parent
ROOT = MLX.parent
sys.path.insert(0, str(ROOT / "eval"))
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "sql2pyspark_harness"))

import compare_harness as ch  # noqa: E402
import evaluate as ev  # noqa: E402
import kimi_repair as kr  # noqa: E402
from verify_pairs import compare, rows_of  # noqa: E402


def make_spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from pyspark.sql import SparkSession
    spark = (
        SparkSession.builder.master("local[2]").appName("q9r5-collect")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("OFF")
    for name in ("py4j", "pyspark", "SQLQueryContextLogger", "DataFrameQueryContextLogger"):
        logging.getLogger(name).setLevel(logging.CRITICAL + 1)
    return spark


def check_reply(base_spark, item: dict, code: str) -> tuple[bool, str, str]:
    try:
        ast.parse(code)
    except SyntaxError as e:
        return False, "syntax", f"SyntaxError: {e.msg} (line {e.lineno})"
    if kr.SQL_CALL.search(code):
        return False, "py_error", "called .sql(...)"
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    spark = base_spark.newSession()
    ns = {"F": F, "Window": Window, "spark": spark}
    for name, tsql in item["tables"].items():
        df = spark.sql(tsql)
        df.createOrReplaceTempView(name)
        ns[f"df_{name}"] = df
    sdf = spark.sql(item["sql"])
    s_cols, s_rows = sdf.columns, rows_of(sdf)

    try:
        res = kr.exec_code(code, dict(ns))
        p_cols, p_rows = res.columns, rows_of(res)
    except LookupError as e:
        return False, "no_result", kr.short_error(e)[:300]
    except Exception as e:  # noqa: BLE001
        return False, "py_error", kr.short_error(e)[:300]

    lr = compare(s_cols, s_rows, p_cols, p_rows, item.get("order_cols") or ())
    if not lr.ok:
        return False, lr.status, lr.detail[:300]

    r = ch.compare_one(spark, ch.Statement(item["id"], item["sql"]), lambda _s: kr.exec_code(code, dict(ns)), ch.Options())
    if r.status != ch.PASS:
        return False, r.status.lower(), (r.message or "")[:300]
    return True, "ok", ""


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", required=True)
    ap.add_argument("--pool", default=str(HERE / "pool.jsonl"))
    ap.add_argument("--out", default=str(HERE / "raw_q9r3w24.jsonl"))
    ap.add_argument("--num-predict", type=int, default=2560)
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()

    pool = [json.loads(x) for x in Path(a.pool).read_text().splitlines() if x.strip()]
    if a.limit:
        pool = pool[: a.limit]
    out = Path(a.out)
    done = set()
    if out.exists():
        for x in out.read_text().splitlines():
            if x.strip():
                d = json.loads(x)
                done.add(d["id"])

    spark = make_spark()
    stats = Counter()
    fam_fail = Counter()
    fam_tot = Counter()
    t0, n = time.time(), 0
    with out.open("a") as f:
        for item in pool:
            if item["id"] in done:
                continue
            qt0 = time.time()
            try:
                reply, _ = ev.ask(a.model, item["sql"], 600, a.num_predict, None, think=False)
            except Exception as e:  # noqa: BLE001
                reply = f"__ERROR__ {e}"
            code = ev.extract_code(reply)
            if reply.startswith("__ERROR__"):
                ok, status, detail = False, "api_error", reply[:300]
            else:
                ok, status, detail = check_reply(spark, item, code)
            rec = {
                "id": item["id"],
                "family": item.get("family", ""),
                "seed": 0,
                "temperature": 0,
                "reply": reply,
                "ok": ok,
                "status": status,
                "detail": detail,
                "secs": round(time.time() - qt0, 1),
            }
            f.write(json.dumps(rec) + "\n")
            f.flush()
            n += 1
            stats[status] += 1
            fam_tot[item["family"]] += 1
            if not ok:
                fam_fail[item["family"]] += 1
            if n % 25 == 0 or n == len(pool) - len(done):
                fails = sum(v for k, v in stats.items() if k != "ok")
                print(
                    f"[{time.strftime('%H:%M:%S')}] {len(done) + n}/{len(pool)} fails={fails} "
                    f"({(time.time() - t0) / n:.1f}s/q) {dict(stats)}",
                    flush=True,
                )
    print("by_family fails/total:", {k: f"{fam_fail[k]}/{fam_tot[k]}" for k in sorted(fam_tot)}, flush=True)
    print("COLLECT DONE", flush=True)


if __name__ == "__main__":
    main()
