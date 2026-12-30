"""Spark-verify v2_4bit self-play predictions on q9r5 (382 traps) + q9r6 (360 schema/complex train)
and build the Qwen4 Round 3 schema-anchored ORPO dataset + 5,000-line leak-free replay.

Writes:
  qwen4_pilot/data_orpo/pref_train.jsonl
  qwen4_pilot/data_orpo/pref_valid.jsonl
  qwen4_pilot/data_orpo/replay.jsonl
  qwen4_pilot/data_orpo/stats.json

Usage (from repo root, using main .venv which has PySpark):
  JAVA_HOME=/opt/homebrew/opt/openjdk@17 HF_HUB_OFFLINE=1 \
    sql2pyspark-mlx/.venv/bin/python sql2pyspark-mlx/qwen4_pilot/build_orpo_data.py
"""
from __future__ import annotations

import argparse
import ast
import json
import logging
import os
import random
import sys
from collections import Counter
from pathlib import Path

os.environ.setdefault("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

HERE = Path(__file__).resolve().parent
MLX = HERE.parent
ROOT = MLX.parent
P35 = MLX / "qwen35_pilot"

sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "eval"))
sys.path.insert(0, str(ROOT / "sql2pyspark_harness"))
sys.path.insert(0, str(MLX))
sys.path.insert(0, str(MLX / "schema_v15"))
sys.path.insert(0, str(P35 / "polishmix"))
sys.path.insert(0, str(P35 / "q9r5"))

import build_q9g as b9g  # noqa: E402
import collect_traps as ct  # noqa: E402
import evaluate as ev  # noqa: E402
import kimi_repair as kr  # noqa: E402
import schemas as classic_schemas  # noqa: E402
import synth_catalog as sc  # noqa: E402
from verify_pairs import compare, rows_of  # noqa: E402

SYSTEM = (
    "You are an expert data engineer specializing in SQL and Apache Spark. "
    "Convert the provided SQL query into clean, idiomatic PySpark DataFrame code."
)


def make_spark():
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("q4-orpo-verify")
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


def fmt_code_fence(code: str) -> str:
    c = code.strip()
    if not c.startswith("```"):
        c = f"```python\n{c}\n```"
    return c


def rd_sql(p: Path) -> set[str]:
    out = set()
    if not p.exists():
        return out
    for line in p.read_text().splitlines():
        if not line.strip():
            continue
        d = json.loads(line)
        s = d.get("sql") or (d.get("messages") or [{}, {}])[1].get("content", "")
        if "```sql" in s:
            s = s.split("```sql", 1)[1].split("```", 1)[0]
        out.add(b9g.norm(s))
    return out


def verify_r6_item(spark, item: dict, code: str, synth_frames: dict, classic_frames: dict, base_ns: dict):
    try:
        ast.parse(code)
    except SyntaxError as e:
        return False, "syntax", f"SyntaxError: {e.msg}"
    if kr.SQL_CALL.search(code):
        return False, "py_error", "called .sql(...)"
    frames = synth_frames if item["catalog"] == "synth" else classic_frames
    try:
        sdf = spark.sql(item["sql"].strip().rstrip(";"))
        s_cols, s_rows = sdf.columns, rows_of(sdf)
    except Exception as e:  # noqa: BLE001
        return True, "sql_skip", kr.short_error(e)[:200]
    ns = dict(base_ns)
    ns.update(frames)
    try:
        res = kr.exec_code(code, ns)
        p_cols, p_rows = res.columns, rows_of(res)
    except LookupError as e:
        return False, "no_result", kr.short_error(e)[:200]
    except Exception as e:  # noqa: BLE001
        return False, "py_error", kr.short_error(e)[:200]
    lr = compare(s_cols, s_rows, p_cols, p_rows, item.get("order_cols") or ())
    return lr.ok, lr.status, lr.detail[:200]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--r5-pool", default="")
    ap.add_argument("--r5-preds", default="")
    ap.add_argument("--r6-pool", default="")
    ap.add_argument("--r6-preds", default="")
    ap.add_argument("--classic-pool", action="append", default=[],
                    help="repeatable pool.jsonl:preds.jsonl using classic schemas.py tables")
    ap.add_argument("--synth-pool", action="append", default=[],
                    help="repeatable pool.jsonl:preds.jsonl using synth_catalog.py training domains")
    ap.add_argument("--v8-pool", action="append", default=[],
                    help="repeatable pool.jsonl:preds.jsonl using complex_v8/catalog.py tables")
    ap.add_argument("--out", default=str(HERE / "data_orpo"))
    ap.add_argument("--max-per-fam", type=int, default=45)
    ap.add_argument("--max-tok", type=int, default=2400)
    ap.add_argument("--seed", type=int, default=2097)
    a = ap.parse_args()

    from transformers import AutoTokenizer

    tok = AutoTokenizer.from_pretrained("mlx-community/Qwen4-35B-A3B-4bit-text", local_files_only=True)

    def ntok_pair(msgs, ans):
        return len(
            tok.apply_chat_template(
                msgs + [{"role": "assistant", "content": ans}],
                tokenize=True,
                enable_thinking=False,
                return_dict=False,
            )
        )

    def ntok_line(line: str):
        return len(
            tok.apply_chat_template(
                json.loads(line)["messages"],
                tokenize=True,
                enable_thinking=False,
                return_dict=False,
            )
        )

    rng = random.Random(a.seed)
    spark = make_spark()
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    # 1. Verify q9r5 trap pool predictions (optional)
    r5_stats = Counter()
    raw_pairs: list[dict] = []
    if a.r5_pool and a.r5_preds:
        r5_pool = {d["id"]: d for d in (json.loads(x) for x in Path(a.r5_pool).read_text().splitlines() if x.strip())}
        r5_preds = [json.loads(x) for x in Path(a.r5_preds).read_text().splitlines() if x.strip()]
        print(f"Verifying {len(r5_preds)} q9r5 trap predictions...", flush=True)
        for idx, pr in enumerate(r5_preds, 1):
            item = r5_pool[pr["id"]]
            code = ev.extract_code(pr["reply"])
            ok, status, detail = ct.check_reply(spark, item, code)
            r5_stats[status] += 1
            if not ok:
                chosen = fmt_code_fence(item["reference"])
                rejected = fmt_code_fence(code) if code.strip() else pr["reply"].strip()
                if chosen != rejected and rejected:
                    msgs = [
                        {"role": "system", "content": SYSTEM},
                        {"role": "user", "content": f"Convert SQL to PySpark:\n```sql\n{item['sql'].strip()}\n```"},
                    ]
                    if ntok_pair(msgs, chosen) <= a.max_tok and ntok_pair(msgs, rejected) <= a.max_tok:
                        raw_pairs.append(
                            {
                                "id": item["id"],
                                "source": "q9r5_trap",
                                "family": item.get("family", "trap"),
                                "status": status,
                                "messages": msgs,
                                "chosen": chosen,
                                "rejected": rejected,
                            }
                        )
                    else:
                        r5_stats["dropped_too_long"] += 1
            if idx % 50 == 0 or idx == len(r5_preds):
                print(f"  r5 [{idx}/{len(r5_preds)}] statuses={dict(r5_stats)}", flush=True)

    # 2. Verify q9r6 training-domain schema/complex pool + optional classic/synth/v8 pools
    classic_frames = {k: v.cache() for k, v in classic_schemas.make_dataframes(spark, seed=7).items()}
    base_ns = {"F": F, "Window": Window, "spark": spark}
    r6_stats = Counter()
    synth_frames: dict = {}

    def ensure_synth_frames() -> dict:
        if not synth_frames:
            doms = [v for d, v in sc.CATALOG.items() if d not in sc.HELDOUT_DOMAINS]
            synth_tables = [t for v in doms for t in list(v["tables"]) + [v["nested"]]]
            synth_frames.update({k: v.cache() for k, v in sc.make_dataframes(spark, tables=synth_tables).items()})
        return synth_frames

    if a.r6_pool and a.r6_preds:
        ensure_synth_frames()
        r6_pool = {d["id"]: d for d in (json.loads(x) for x in Path(a.r6_pool).read_text().splitlines() if x.strip())}
        r6_preds = [json.loads(x) for x in Path(a.r6_preds).read_text().splitlines() if x.strip()]
        print(f"Verifying {len(r6_preds)} q9r6 shift-train predictions...", flush=True)
        for idx, pr in enumerate(r6_preds, 1):
            item = r6_pool[pr["id"]]
            code = ev.extract_code(pr["reply"])
            ok, status, detail = verify_r6_item(spark, item, code, synth_frames, classic_frames, base_ns)
            r6_stats[status] += 1
            if not ok:
                chosen = fmt_code_fence(item["reference"])
                rejected = fmt_code_fence(code) if code.strip() else pr["reply"].strip()
                if chosen != rejected and rejected:
                    msgs = [
                        {"role": "system", "content": SYSTEM},
                        {"role": "user", "content": f"Convert SQL to PySpark:\n```sql\n{item['sql'].strip()}\n```"},
                    ]
                    if ntok_pair(msgs, chosen) <= a.max_tok and ntok_pair(msgs, rejected) <= a.max_tok:
                        raw_pairs.append(
                            {
                                "id": item["id"],
                                "source": "q9r6_shift",
                                "family": item.get("family", "shift"),
                                "status": status,
                                "messages": msgs,
                                "chosen": chosen,
                                "rejected": rejected,
                            }
                        )
                    else:
                        r6_stats["dropped_too_long"] += 1
            if idx % 60 == 0 or idx == len(r6_preds):
                print(f"  r6 [{idx}/{len(r6_preds)}] statuses={dict(r6_stats)}", flush=True)

    synth_stats = Counter()
    for spec in a.synth_pool:
        ensure_synth_frames()
        ppath, rpath = spec.split(":", 1)
        spool = {d["id"]: d for d in (json.loads(x) for x in Path(ppath).read_text().splitlines() if x.strip())}
        spreds = [json.loads(x) for x in Path(rpath).read_text().splitlines() if x.strip()]
        print(f"Verifying {len(spreds)} synth-domain predictions from {Path(ppath).parent.name}/{Path(ppath).name}...", flush=True)
        for idx, pr in enumerate(spreds, 1):
            item = dict(spool[pr["id"]])
            item["catalog"] = "synth"
            code = ev.extract_code(pr["reply"])
            ok, status, detail = verify_r6_item(spark, item, code, synth_frames, classic_frames, base_ns)
            synth_stats[status] += 1
            if not ok:
                chosen = fmt_code_fence(item["reference"])
                rejected = fmt_code_fence(code) if code.strip() else pr["reply"].strip()
                if chosen != rejected and rejected:
                    msgs = [
                        {"role": "system", "content": SYSTEM},
                        {"role": "user", "content": f"Convert SQL to PySpark:\n```sql\n{item['sql'].strip()}\n```"},
                    ]
                    if ntok_pair(msgs, chosen) <= a.max_tok and ntok_pair(msgs, rejected) <= a.max_tok:
                        raw_pairs.append(
                            {
                                "id": item["id"],
                                "source": item.get("source", "synth"),
                                "family": item.get("family") or item.get("source", "synth"),
                                "status": status,
                                "messages": msgs,
                                "chosen": chosen,
                                "rejected": rejected,
                            }
                        )
                    else:
                        synth_stats["dropped_too_long"] += 1
            if idx % 100 == 0 or idx == len(spreds):
                print(f"  synth [{idx}/{len(spreds)}] statuses={dict(synth_stats)}", flush=True)

    v8_stats = Counter()
    v8_frames: dict = {}
    for spec in a.v8_pool:
        if not v8_frames:
            sys.path.insert(0, str(MLX / "complex_v8"))
            import catalog as v8_catalog  # noqa: E402
            v8_frames.update({k: v.cache() for k, v in v8_catalog.make_dataframes(spark).items()})
        ppath, rpath = spec.split(":", 1)
        vpool = {d["id"]: d for d in (json.loads(x) for x in Path(ppath).read_text().splitlines() if x.strip())}
        vpreds = [json.loads(x) for x in Path(rpath).read_text().splitlines() if x.strip()]
        print(f"Verifying {len(vpreds)} complex_v8 predictions from {Path(ppath).parent.name}/{Path(ppath).name}...", flush=True)
        for idx, pr in enumerate(vpreds, 1):
            item = dict(vpool[pr["id"]])
            item["catalog"] = "synth"  # route to passed-in v8_frames slot
            code = ev.extract_code(pr["reply"])
            ok, status, detail = verify_r6_item(spark, item, code, v8_frames, classic_frames, base_ns)
            v8_stats[status] += 1
            if not ok:
                chosen = fmt_code_fence(item["reference"])
                rejected = fmt_code_fence(code) if code.strip() else pr["reply"].strip()
                if chosen != rejected and rejected:
                    msgs = [
                        {"role": "system", "content": SYSTEM},
                        {"role": "user", "content": f"Convert SQL to PySpark:\n```sql\n{item['sql'].strip()}\n```"},
                    ]
                    if ntok_pair(msgs, chosen) <= a.max_tok and ntok_pair(msgs, rejected) <= a.max_tok:
                        raw_pairs.append(
                            {
                                "id": item["id"],
                                "source": item.get("source", "complex_v8"),
                                "family": item.get("family") or item.get("source", "complex_v8"),
                                "status": status,
                                "messages": msgs,
                                "chosen": chosen,
                                "rejected": rejected,
                            }
                        )
                    else:
                        v8_stats["dropped_too_long"] += 1
            if idx % 100 == 0 or idx == len(vpreds):
                print(f"  v8 [{idx}/{len(vpreds)}] statuses={dict(v8_stats)}", flush=True)

    classic_stats = Counter()
    for spec in a.classic_pool:
        ppath, rpath = spec.split(":", 1)
        cpool = {d["id"]: d for d in (json.loads(x) for x in Path(ppath).read_text().splitlines() if x.strip())}
        cpreds = [json.loads(x) for x in Path(rpath).read_text().splitlines() if x.strip()]
        print(f"Verifying {len(cpreds)} classic predictions from {Path(ppath).name}...", flush=True)
        for idx, pr in enumerate(cpreds, 1):
            item = dict(cpool[pr["id"]])
            item.setdefault("catalog", "classic")
            code = ev.extract_code(pr["reply"])
            ok, status, detail = verify_r6_item(spark, item, code, {}, classic_frames, base_ns)
            classic_stats[status] += 1
            if not ok:
                chosen = fmt_code_fence(item["reference"])
                rejected = fmt_code_fence(code) if code.strip() else pr["reply"].strip()
                if chosen != rejected and rejected:
                    msgs = [
                        {"role": "system", "content": SYSTEM},
                        {"role": "user", "content": f"Convert SQL to PySpark:\n```sql\n{item['sql'].strip()}\n```"},
                    ]
                    if ntok_pair(msgs, chosen) <= a.max_tok and ntok_pair(msgs, rejected) <= a.max_tok:
                        raw_pairs.append(
                            {
                                "id": item["id"],
                                "source": item.get("source", "classic"),
                                "family": item.get("family") or item.get("source", "classic"),
                                "status": status,
                                "messages": msgs,
                                "chosen": chosen,
                                "rejected": rejected,
                            }
                        )
                    else:
                        classic_stats["dropped_too_long"] += 1
            if idx % 100 == 0 or idx == len(cpreds):
                print(f"  classic [{idx}/{len(cpreds)}] statuses={dict(classic_stats)}", flush=True)

    # 3. Balance per family and split 90/10 train/valid
    by_fam: dict[str, list[dict]] = {}
    for r in raw_pairs:
        by_fam.setdefault(r["family"], []).append(r)

    pref_tr: list[dict] = []
    pref_va: list[dict] = []
    fam_counts = {}
    for fam, rs in sorted(by_fam.items()):
        rng.shuffle(rs)
        n_va = max(1, round(len(rs) * 0.1)) if len(rs) >= 5 else 0
        va_part = rs[:n_va]
        tr_part = rs[n_va : n_va + a.max_per_fam]
        pref_va.extend(va_part)
        pref_tr.extend(tr_part)
        fam_counts[fam] = {"raw": len(rs), "train": len(tr_part), "valid": len(va_part)}
    rng.shuffle(pref_tr)
    rng.shuffle(pref_va)

    # 4. Build strictly eval-excluded, schema-anchored replay (<= 2400 Qwen4 tokens)
    ev_map = b9g.eval_sqls()
    ev_norm = {b9g.norm(s) for v in ev_map.values() for s in v}
    for p in (
        ROOT / "eval/star_probe.jsonl",
        ROOT / "eval/harness_suite_v2.jsonl",
        MLX / "targeted_v12/data/heldout_meta.jsonl",
        MLX / "targeted_v13/data/heldout_meta.jsonl",
        MLX / "targeted_v14/data/heldout_meta.jsonl",
        MLX / "schema_v15/data/schema_shift_meta.jsonl",
        MLX / "complex_v16/data/complex_shift_meta.jsonl",
        MLX / "long_v21/dev_long.jsonl",
        MLX / "long_v21/dev_long_v21b.jsonl",
        MLX / "realstyle_v19/pilot/cases.jsonl",
    ):
        ev_norm |= rd_sql(p)

    heldout_tables = {
        getattr(t, "name", str(t))
        for d, v in sc.CATALOG.items()
        if d in sc.HELDOUT_DOMAINS
        for t in (list(v["tables"]) + [v["nested"]])
    }

    seen: set[str] = set()
    rep_stats = Counter()
    rep_lines: list[str] = []

    def take(path: Path, target: int, label: str, check_heldout_tables: bool = False):
        pool = [x.strip() for x in path.read_text().splitlines() if x.strip()]
        rng.shuffle(pool)
        got = 0
        for line in pool:
            if got >= target:
                break
            sql = b9g.sql_of(line)
            k = b9g.norm(sql)
            if k in seen:
                continue
            if k in ev_norm:
                rep_stats[f"{label}_eval_leak"] += 1
                continue
            if check_heldout_tables and (set(b9g.toks(sql)) & heldout_tables):
                rep_stats[f"{label}_heldout_tbl"] += 1
                continue
            if ntok_line(line) > a.max_tok:
                rep_stats[f"{label}_too_long"] += 1
                continue
            seen.add(k)
            rep_lines.append(line)
            got += 1
        rep_stats[f"ok_{label}"] = got

    take(P35 / "q9i/replay.jsonl", 1800, "q9i")
    take(MLX / "schema_v15/data/train.jsonl", 1000, "v15", check_heldout_tables=True)
    take(MLX / "complex_v16/data/train.jsonl", 1000, "v16", check_heldout_tables=True)
    take(MLX / "complex_v8/data/train.jsonl", 800, "v8")
    take(MLX / "targeted_v13/data/train.jsonl", 400, "v13")
    rng.shuffle(rep_lines)

    out_dir = Path(a.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "pref_train.jsonl").write_text("".join(json.dumps(x, ensure_ascii=False) + "\n" for x in pref_tr))
    (out_dir / "pref_valid.jsonl").write_text("".join(json.dumps(x, ensure_ascii=False) + "\n" for x in pref_va))
    (out_dir / "replay.jsonl").write_text("".join(x + "\n" for x in rep_lines))

    stats = {
        "r5_verify": dict(r5_stats),
        "r6_verify": dict(r6_stats),
        "classic_verify": dict(classic_stats),
        "synth_verify": dict(synth_stats),
        "v8_verify": dict(v8_stats),
        "pref_raw_pairs": len(raw_pairs),
        "pref_train": len(pref_tr),
        "pref_valid": len(pref_va),
        "pref_by_family": fam_counts,
        "replay": dict(rep_stats),
        "replay_total": len(rep_lines),
    }
    (out_dir / "stats.json").write_text(json.dumps(stats, indent=2) + "\n")
    print("\n=== ORPO DATA SUMMARY ===")
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
