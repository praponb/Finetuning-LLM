"""Qwen3.5-9B run q9h2 data (data_q9h2): the q9h fallback round with the FIXED long_v21 union data (2026-12-05).

Same recipe as build_q9h.py; the long_v21 portion now comes from the regenerated raw (stg_union emits .union,
0 unionByName). The dev_long set is written to long_v21/dev_long_v21b.jsonl to keep the q9h-comparable
long_v21/dev_long.jsonl untouched.

Train (~12.5k lines, shuffled):
  - long_v21 `longpipe`: 3,000 long multi-CTE pairs (4-9 named CTEs, each a PySpark DataFrame of the same name)
  - long_v21 `literals`: 1,500 literal-dense pairs (decimal casts, JSON schemas / paths, quotes, regexes)
    (if fewer than 3,000 longpipe pairs pass but >= 2,000 do: the rest is filled with replay; owner 11-27)
  - nested_v20: 1,500 verified pairs NOT used in data_q9g (keeps the q9g gain)
  - harness_v20 pilot x3 (Kimi, 37 pairs) + star_pool 400 (keeps the loop fix)
  - replay: 4,500 lines of data_q9e + 1,500 lines of data_q9g
Valid: data_q9g/valid.jsonl (837) + 100 long_v21 pairs not in train.
Dev (selection only, never trained): long_v21/dev_long.jsonl = 100 verified longpipe pairs from their own seed,
in the realstyle_v19 cases layout (scored by realstyle_v19/eval_realstyle.py --set).
Checks: eval SQL inside train = 0 (every eval set of build_q9g + dev_long); no new pair is a near-duplicate (token
Jaccard >= 0.5) of a harness v1/v2 query or a real-style test query; valid / train overlap 0; every line <= 4,000
Qwen tokens; Spark spot-check: 200 long_v21 pairs re-verified type-strict + 200 replay pairs.
  .venv/bin/python qwen35_pilot/polishmix/build_q9h.py            (from sql2pyspark-mlx)
"""
from __future__ import annotations

import argparse
import json
import random
import sys
from collections import Counter, defaultdict
from pathlib import Path

MLX = Path(__file__).resolve().parents[2]
P = MLX / "qwen35_pilot"
sys.path.insert(0, str(MLX))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_q9e as b9e  # noqa: E402
import build_q9g as b9g  # noqa: E402

OUT = P / "data_q9h2"
LV = MLX / "long_v21"
SEED = 2049
MAX_TOK = 4000
lines, norm, sql_of, msg, toks, jaccard = b9e.lines, b9e.norm, b9e.sql_of, b9g.msg, b9g.toks, b9g.jaccard


def ok_records(path: Path) -> list[dict]:
    return [r for r in (json.loads(x) for x in lines(path)) if r.get("status") == "ok"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n-long", type=int, default=3000)
    ap.add_argument("--min-long", type=int, default=2000)
    ap.add_argument("--n-lit", type=int, default=1500)
    ap.add_argument("--n-nested", type=int, default=1500)
    ap.add_argument("--n-replay-e", type=int, default=4500)
    ap.add_argument("--n-replay-g", type=int, default=1500)
    ap.add_argument("--spot", type=int, default=200)
    a = ap.parse_args()
    rng = random.Random(SEED)
    from transformers import AutoTokenizer
    tok = AutoTokenizer.from_pretrained("mlx-community/Qwen3.5-9B-4bit")
    ntok = lambda line: len(tok.apply_chat_template(json.loads(line)["messages"], tokenize=True, return_dict=False))

    # dev_long (selection set): 100 verified longpipe pairs of seed 777, realstyle_v19 cases layout
    dev = ok_records(LV / "raw/dev_verified.jsonl")
    rng.shuffle(dev)
    dev = dev[:100]
    (LV / "dev_long_v21b.jsonl").write_text("".join(json.dumps({
        "id": r["id"], "domain": r["domain"], "ok": True,
        "case": {"tables": r["tables"], "sql": r["sql"], "code": r["code"], "order_cols": r["order_cols"]}}) + "\n"
        for r in dev))

    ev = b9g.eval_sqls()
    ev["dev_long"] = [r["sql"] for r in dev]
    ev_norm = {norm(s) for v in ev.values() for s in v}
    ev_big = [e for e in ev_norm if len(e) > 40]
    near = [toks(s) for k in ("harness_suite.jsonl", "harness_suite_v2.jsonl", "realstyle_v19") for s in ev[k]]
    q9g_sql = {norm(sql_of(x)) for x in lines(P / "data_q9g/train.jsonl")} | \
              {norm(sql_of(x)) for x in lines(P / "data_q9g/valid.jsonl")}

    drop = Counter()
    seen = set()

    def accept(r: dict, tag: str) -> str | None:
        if set(r["tables"]) & b9g.SUITE_TABLES:
            drop[f"{tag}_suite_table"] += 1
            return None
        k = norm(r["sql"])
        if k in seen or norm(sql_of(msg(r["sql"], r["code"]))) in q9g_sql:   # q9g_sql holds the wrapped prompt text
            drop[f"{tag}_dup_sql"] += 1
            return None
        if k in ev_norm or any(e in k for e in ev_big):
            drop[f"{tag}_eval_sql"] += 1
            return None
        if any(jaccard(toks(r["sql"]), h) >= 0.5 for h in near):
            drop[f"{tag}_near_test"] += 1
            return None
        line = msg(r["sql"], r["code"])
        if ntok(line) > MAX_TOK:
            drop[f"{tag}_too_long"] += 1
            return None
        seen.add(k)
        return line

    fam = defaultdict(list)
    for r in ok_records(LV / "raw/verified.jsonl"):
        fam[r["family"]].append(r)
    for v in fam.values():
        rng.shuffle(v)
    long_lines, lit_lines, valid_new = [], [], []
    for r in fam["longpipe"]:
        x = accept(r, "long")
        if x is None:
            continue
        if len(valid_new) < 70:
            valid_new.append(x)
        elif len(long_lines) < a.n_long:
            long_lines.append(x)
    for r in fam["literals"]:
        x = accept(r, "lit")
        if x is None:
            continue
        if len(valid_new) < 100:
            valid_new.append(x)
        elif len(lit_lines) < a.n_lit:
            lit_lines.append(x)
    if len(long_lines) < a.min_long:
        raise SystemExit(f"only {len(long_lines)} longpipe pairs (< {a.min_long}): generate more first")
    short = (a.n_long - len(long_lines)) + max(0, a.n_lit - len(lit_lines))

    nested = [r for r in ok_records(MLX / "nested_v20/raw/verified.jsonl")]
    rng.shuffle(nested)
    nested_lines = []
    for r in nested:
        if len(nested_lines) >= a.n_nested:
            break
        x = accept(r, "nested")
        if x:
            nested_lines.append(x)

    pilot = []
    for x in lines(MLX / "harness_v20/pilot/cases.jsonl"):
        r = json.loads(x)
        if r.get("ok"):
            c = r["case"]
            if not (set(c["tables"]) & b9g.SUITE_TABLES) and not any(jaccard(toks(c["sql"]), h) >= 0.5 for h in near):
                pilot.append(msg(c["sql"], c["code"]))
    star = [msg(json.loads(x)["sql"], json.loads(x)["reference"]) for x in lines(P / "selfplay/star_pool.jsonl")]
    valid = lines(P / "data_q9g/valid.jsonl") + valid_new
    va_norm = {norm(sql_of(x)) for x in valid}
    pool_e = [x for x in lines(P / "data_q9e/train.jsonl") if norm(sql_of(x)) not in va_norm]
    pool_g = [x for x in lines(P / "data_q9g/train.jsonl") if norm(sql_of(x)) not in va_norm]
    drop["replay_pool_in_valid"] = (len(lines(P / "data_q9e/train.jsonl")) - len(pool_e)) + \
        (len(lines(P / "data_q9g/train.jsonl")) - len(pool_g))
    replay_e = rng.sample(pool_e, a.n_replay_e + short)
    replay_g = rng.sample(pool_g, a.n_replay_g)

    parts = {"long_v21_longpipe": long_lines, "long_v21_literals": lit_lines, "nested_v20_fresh": nested_lines,
             "harness_v20_pilot_x3": pilot * 3, "star_pool": star, "replay_q9e": replay_e, "replay_q9g": replay_g}
    train = [x for v in parts.values() for x in v]
    rng.shuffle(train)

    tr_norm = {norm(sql_of(x)) for x in train}
    eval_in_train = sum(1 for t in tr_norm if t in ev_norm or any(e in t for e in ev_big))
    overlap = sum(1 for x in valid if norm(sql_of(x)) in tr_norm)
    tok_new = sorted(ntok(x) for x in long_lines + lit_lines)
    tok_max_all = max(ntok(x) for x in rng.sample(train, 400))
    print(f"eval SQL strings: {len(ev_norm)}; inside train: {eval_in_train}; valid/train overlap: {overlap}")

    OUT.mkdir(exist_ok=True)
    (OUT / "train.jsonl").write_text("\n".join(train) + "\n")
    (OUT / "valid.jsonl").write_text("\n".join(valid) + "\n")
    stats = {k: len(v) for k, v in parts.items()} | {
        "train": len(train), "valid": len(valid), "dev_long": len(dev), "replay_fill_for_short": short,
        "dropped": dict(drop), "eval_sql_inside_train": eval_in_train, "valid_train_overlap": overlap,
        "new_pair_tokens": {"median": tok_new[len(tok_new) // 2], "p95": tok_new[int(len(tok_new) * .95)],
                            "max": tok_new[-1]},
        "sampled_train_max_tokens": tok_max_all}
    if a.spot:
        b9e.OUT = OUT
        tr_set = set(long_lines) | set(lit_lines)
        recs = [r for r in fam["longpipe"] + fam["literals"] if msg(r["sql"], r["code"]) in tr_set]
        stats["spot_check_long_v21"] = b9g.respot_nested(recs, a.spot, rng)
        stats["spot_check_replay"] = b9e.spot_check(replay_e + replay_g + star, a.spot, rng)
    (OUT / "stats.json").write_text(json.dumps(stats, indent=2) + "\n")
    print(json.dumps(stats, indent=2))
    if eval_in_train or overlap:
        raise SystemExit("LEAKAGE / OVERLAP — do not train on this mix")


if __name__ == "__main__":
    main()
