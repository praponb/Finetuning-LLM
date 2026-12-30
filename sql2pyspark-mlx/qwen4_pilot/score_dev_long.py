"""Score dev_long.jsonl predictions (per-case tables) using exact compare_harness + verify_pairs.compare.

Usage (from repo root):
  JAVA_HOME=/opt/homebrew/opt/openjdk@17 sql2pyspark-mlx/.venv/bin/python \
    sql2pyspark-mlx/qwen4_pilot/score_dev_long.py \
    --set sql2pyspark-mlx/long_v21/dev_long.jsonl \
    --preds sql2pyspark-mlx/qwen4_pilot/preds_v3_orpo_dev_long.jsonl
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter
from pathlib import Path

os.environ.setdefault("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

ROOT = Path(__file__).resolve().parents[2]
MLX = ROOT / "sql2pyspark-mlx"
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "eval"))
sys.path.insert(0, str(ROOT / "sql2pyspark_harness"))
sys.path.insert(0, str(MLX))
sys.path.insert(0, str(MLX / "qwen35_pilot/q9r5"))

import collect_traps as ct  # noqa: E402
import evaluate as ev  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--set", dest="eval_set", required=True)
    ap.add_argument("--preds", required=True)
    args = ap.parse_args()

    cases = {}
    for line in Path(args.eval_set).read_text().splitlines():
        if line.strip():
            d = json.loads(line)
            c = d.get("case") or d
            cases[d["id"]] = {
                "id": d["id"],
                "sql": c["sql"],
                "tables": c["tables"],
                "order_cols": c.get("order_cols") or (),
            }
    preds = [json.loads(l) for l in Path(args.preds).read_text().splitlines() if l.strip()]

    spark = ct.make_spark()
    ok_n = 0
    statuses = Counter()
    fails = []
    for p in preds:
        item = cases[p["id"]]
        code = ev.extract_code(p["reply"])
        ok, status, detail = ct.check_reply(spark, item, code)
        ok_n += int(ok)
        statuses[status] += 1
        if not ok:
            fails.append((p["id"], status, detail))

    n = len(preds)
    print(f"Scored {n} dev_long cases from {args.preds}:")
    print(f"  strict type-match : {ok_n}/{n} ({100*ok_n/n:.1f}%)")
    print(f"  statuses          : {dict(statuses)}")
    for cid, status, detail in fails[:10]:
        print(f"  FAIL {cid} [{status}]: {detail[:150]}")


if __name__ == "__main__":
    main()
