"""Collect on-policy greedy answers from q9r5w30-q4 on q9r6's schema_v15 + complex_v16 + targeted_v13 pool.

Loads the 30 synthetic TRAINING domains (synth_catalog.py, never HELDOUT_DOMAINS) and classic schemas.py tables
in local Spark, and checks every reply via verify_pairs.compare. Resumable.

  .venv/bin/python qwen35_pilot/q9r6/collect_shift.py --model sql2pyspark:q9r5w30-q4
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
sys.path.insert(0, str(MLX))
sys.path.insert(0, str(MLX / "schema_v15"))

import evaluate as ev  # noqa: E402
import kimi_repair as kr  # noqa: E402
import schemas as classic_schemas  # noqa: E402
import synth_catalog as sc  # noqa: E402
from verify_pairs import compare, rows_of  # noqa: E402


def make_spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from pyspark.sql import SparkSession
    spark = (
        SparkSession.builder.master("local[2]").appName("q9r6-collect")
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


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", default="sql2pyspark:q9r5w30-q4")
    ap.add_argument("--pool", default=str(HERE / "pool.jsonl"))
    ap.add_argument("--out", default=str(HERE / "raw_q9r5w30.jsonl"))
    ap.add_argument("--num-predict", type=int, default=2048)
    a = ap.parse_args()

    pool = [json.loads(x) for x in Path(a.pool).read_text().splitlines() if x.strip()]
    out = Path(a.out)
    done = set()
    if out.exists():
        for x in out.read_text().splitlines():
            if x.strip():
                done.add(json.loads(x)["id"])

    spark = make_spark()
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    # Load classic tables + all 30 synthetic TRAINING domains once
    classic_frames = {k: v.cache() for k, v in classic_schemas.make_dataframes(spark, seed=7).items()}
    doms = [v for d, v in sc.CATALOG.items() if d not in sc.HELDOUT_DOMAINS]
    synth_tables = [t for v in doms for t in v["tables"] + [v["nested"]]]
    synth_frames = {k: v.cache() for k, v in sc.make_dataframes(spark, tables=synth_tables).items()}
    print(f"Loaded {len(classic_frames)} classic + {len(synth_frames)} synth training-domain tables", flush=True)

    base_ns = {"F": F, "Window": Window, "spark": spark}
    stats = Counter()
    src_fail, src_tot = Counter(), Counter()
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
            frames = synth_frames if item["catalog"] == "synth" else classic_frames
            if reply.startswith("__ERROR__"):
                ok, status, detail = False, "api_error", reply[:300]
            else:
                try:
                    ast.parse(code)
                    syn_ok = True
                except SyntaxError as e:
                    syn_ok = False
                    ok, status, detail = False, "syntax", f"SyntaxError: {e.msg} (line {e.lineno})"
                if syn_ok:
                    if kr.SQL_CALL.search(code):
                        ok, status, detail = False, "py_error", "called .sql(...)"
                    else:
                        try:
                            sdf = spark.sql(item["sql"].strip().rstrip(";"))
                            s_cols, s_rows = sdf.columns, rows_of(sdf)
                        except Exception as e:  # noqa: BLE001
                            ok, status, detail = True, "sql_skip", kr.short_error(e)[:200]
                        else:
                            ns = dict(base_ns)
                            ns.update(frames)
                            try:
                                res = kr.exec_code(code, ns)
                                p_cols, p_rows = res.columns, rows_of(res)
                                lr = compare(s_cols, s_rows, p_cols, p_rows, ())
                                ok, status, detail = lr.ok, lr.status, lr.detail[:300]
                            except LookupError as e:
                                ok, status, detail = False, "no_result", kr.short_error(e)[:300]
                            except Exception as e:  # noqa: BLE001
                                ok, status, detail = False, "py_error", kr.short_error(e)[:300]
            rec = {
                "id": item["id"],
                "family": item["family"],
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
            src_tot[item["family"]] += 1
            if not ok:
                src_fail[item["family"]] += 1
            if n % 25 == 0 or n == len(pool) - len(done):
                fails = sum(v for k, v in stats.items() if k not in ("ok", "sql_skip"))
                print(
                    f"[{time.strftime('%H:%M:%S')}] {len(done) + n}/{len(pool)} fails={fails} "
                    f"({(time.time() - t0) / n:.1f}s/q) {dict(stats)}",
                    flush=True,
                )
    print("by_source fails/total:", {k: f"{src_fail[k]}/{src_tot[k]}" for k in sorted(src_tot)}, flush=True)
    print("COLLECT DONE", flush=True)


if __name__ == "__main__":
    main()
