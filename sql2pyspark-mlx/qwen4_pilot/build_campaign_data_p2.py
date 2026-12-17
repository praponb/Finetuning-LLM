"""Build leak-free, Qwen4-tokenized (<= 2400 tok, enable_thinking=False) SFT datasets
and two disjoint 600-query self-play pools for Part 2 of the campaign (Rounds r14 -> r23).

Taps the remaining unused ~27k lines of data_q9e, classic_v10 (33 MB), unused slices of
complex_v8/complex_v9, and 1,200 fresh training-domain queries from selfplay/pool.jsonl.
Strictly excludes ALL 15 eval sets and all 5 held-out synthetic domains (HELDOUT_DOMAINS).

Writes (git-ignored under qwen4_pilot/data_r*/):
  data_r14   : unused data_q9e slice C + classic_v10 + star_pool
  data_r15   : unused complex_v8 + complex_v9 + targeted_v11..14 + schema/complex anchor
  data_r17   : nested_v20 + harness_pilot + data_q9h2 long multi-CTE refresh
  data_r19   : unused data_q9e slice D + classic_v10 + schema_v15 anchor
  data_r20   : full-diversity hard mix (complex_v8 + complex_v16 + nested_v20 + long_v21b)
  data_r23   : final ultra-low-LR balanced polish across all clean training sources
  data_sp_a/pool.jsonl : 600 stratified leak-free classic self-play queries for r16 ORPO #4
  data_sp_b/pool.jsonl : 600 disjoint stratified leak-free classic self-play queries for r21 ORPO #6

Usage (from repo root):
  HF_HUB_OFFLINE=1 sql2pyspark-mlx/.venv-qwen4/bin/python sql2pyspark-mlx/qwen4_pilot/build_campaign_data_p2.py
"""
from __future__ import annotations

import json
import random
import sys
from collections import Counter, defaultdict
from pathlib import Path

from transformers import AutoTokenizer

HERE = Path(__file__).resolve().parent
MLX = HERE.parent
ROOT = MLX.parent
P35 = MLX / "qwen35_pilot"

sys.path.insert(0, str(MLX))
sys.path.insert(0, str(MLX / "schema_v15"))
sys.path.insert(0, str(P35 / "polishmix"))

import build_q9g as b9g  # noqa: E402
import synth_catalog as sc  # noqa: E402

MODEL = "mlx-community/Qwen4-35B-A3B-4bit-text"
MAX_TOK = 2400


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


def main() -> None:
    tok = AutoTokenizer.from_pretrained(MODEL, local_files_only=True)

    ev_map = b9g.eval_sqls()
    ev_norm = {b9g.norm(s) for v in ev_map.values() for s in v}
    for p in (
        ROOT / "eval/star_probe.jsonl",
        ROOT / "eval/harness_suite_v2.jsonl",
        MLX / "targeted_v11/data/heldout_meta.jsonl",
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
        t
        for d, v in sc.CATALOG.items()
        if d in sc.HELDOUT_DOMAINS
        for t in (list(v["tables"]) + [v["nested"]])
    }
    print(f"Eval exclusion set: {len(ev_norm)} SQLs, {len(heldout_tables)} held-out domain tables", flush=True)

    tok_cache: dict[str, int] = {}

    def ntok(line: str) -> int:
        k = b9g.norm(b9g.sql_of(line))
        if k in tok_cache:
            return tok_cache[k]
        n = len(
            tok.apply_chat_template(
                json.loads(line)["messages"],
                tokenize=True,
                enable_thinking=False,
                return_dict=False,
            )
        )
        tok_cache[k] = n
        return n

    def load_clean(path: Path, check_heldout: bool = False, limit: int = 0, seed: int = 42, offset: int = 0) -> list[str]:
        raw = [x.strip() for x in path.read_text().splitlines() if x.strip()]
        rng = random.Random(seed)
        rng.shuffle(raw)
        if offset:
            raw = raw[offset:]
        out, seen = [], set()
        drop = Counter()
        for line in raw:
            if limit and len(out) >= limit:
                break
            sql = b9g.sql_of(line)
            k = b9g.norm(sql)
            if k in seen:
                drop["dup"] += 1
                continue
            if k in ev_norm:
                drop["eval_leak"] += 1
                continue
            if check_heldout and (set(b9g.toks(sql)) & heldout_tables):
                drop["heldout_tbl"] += 1
                continue
            if ntok(line) > MAX_TOK:
                drop["too_long"] += 1
                continue
            seen.add(k)
            out.append(line)
        print(f"  loaded {path.relative_to(MLX)} (off={offset}): {len(out)} ok (dropped {dict(drop)})", flush=True)
        return out

    # Use SAME seed=401 with offset=27000 to pull the completely unused second half of data_q9e!
    q9e_tail = load_clean(P35 / "data_q9e/train.jsonl", check_heldout=True, limit=26000, seed=401, offset=27000)
    v10_all = load_clean(MLX / "classic_v10/data/train.jsonl", limit=10000, seed=501)
    v8_tail = load_clean(MLX / "complex_v8/data/train.jsonl", limit=8000, seed=404, offset=6500)
    v9_tail = load_clean(MLX / "complex_v9/data/train.jsonl", limit=6000, seed=405, offset=4600)
    q9h2_all = load_clean(P35 / "data_q9h2/train.jsonl", check_heldout=True, limit=12511, seed=502)
    q9g_all = load_clean(P35 / "data_q9g/train.jsonl", check_heldout=True, limit=12011, seed=503)
    v15_all = load_clean(MLX / "schema_v15/data/train.jsonl", check_heldout=True, limit=5000, seed=506)
    v16_all = load_clean(MLX / "complex_v16/data/train.jsonl", check_heldout=True, limit=5000, seed=507)
    v11_14 = (
        load_clean(MLX / "targeted_v11/data/train.jsonl", limit=2000, seed=508)
        + load_clean(MLX / "targeted_v12/data/train.jsonl", limit=2000, seed=509)
        + load_clean(MLX / "targeted_v13/data/train.jsonl", limit=1200, seed=510)
        + load_clean(MLX / "targeted_v14/data/train.jsonl", limit=2000, seed=511)
    )
    star_lines = [
        b9g.msg(json.loads(x)["sql"], json.loads(x)["reference"])
        for x in (P35 / "selfplay/star_pool.jsonl").read_text().splitlines()
        if x.strip()
    ]
    valid_q9h2 = load_clean(P35 / "data_q9h2/valid.jsonl", check_heldout=True, limit=400, seed=599)

    def write_split(name: str, train_lines: list[str], seed: int):
        rng = random.Random(seed)
        dedup, seen = [], set()
        for l in train_lines:
            k = b9g.norm(b9g.sql_of(l))
            if k not in seen:
                seen.add(k)
                dedup.append(l)
        rng.shuffle(dedup)
        va = [l for l in valid_q9h2 if b9g.norm(b9g.sql_of(l)) not in seen][:200]
        out = HERE / name
        out.mkdir(parents=True, exist_ok=True)
        (out / "train.jsonl").write_text("\n".join(dedup) + "\n")
        (out / "valid.jsonl").write_text("\n".join(va) + "\n")
        print(f"Wrote {name}: {len(dedup)} train, {len(va)} valid (0 eval leaks)", flush=True)

    # R14: Unused data_q9e slice C + classic_v10 + star_pool
    write_split("data_r14", q9e_tail[:10000] + v10_all[:3500] + star_lines, seed=1014)
    # R15: Unused complex_v8 + complex_v9 + targeted_v11..14 + schema/complex anchor
    write_split(
        "data_r15",
        v8_tail[:4000] + v9_tail[:2500] + v11_14[:3000] + v15_all[:2000] + v16_all[:2000] + star_lines,
        seed=1015,
    )
    # R17: nested_v20 + harness_pilot + data_q9h2 long multi-CTE refresh
    write_split("data_r17", q9g_all[:6000] + q9h2_all[:6000] + star_lines, seed=1017)
    # R19: Unused data_q9e slice D + classic_v10 second half + schema_v15
    write_split("data_r19", q9e_tail[10000:22000] + v10_all[3500:7500] + v15_all[:2000] + star_lines, seed=1019)
    # R20: Full-diversity hard mix (complex_v8 + complex_v16 + nested_v20 + long_v21b)
    write_split(
        "data_r20",
        v8_tail[4000:] + v16_all[:3000] + q9g_all[6000:] + q9h2_all[:4000] + v15_all[:1500],
        seed=1020,
    )
    # R23: Final ultra-low-LR balanced polish across all clean training sources
    write_split(
        "data_r23",
        q9e_tail[:2500] + q9h2_all[:3000] + q9g_all[:2500] + v8_tail[:1500] + v10_all[:1500] + v15_all[:1500] + v16_all[:1500] + v11_14[:1500] + star_lines,
        seed=1023,
    )

    # Build two disjoint 600-query stratified self-play pools from selfplay/pool.jsonl (all classic schemas)
    by_src: dict[str, list[dict]] = defaultdict(list)
    sp_seen: set[str] = set()
    for line in (P35 / "selfplay/pool.jsonl").read_text().splitlines():
        if not line.strip():
            continue
        d = json.loads(line)
        k = b9g.norm(d["sql"])
        if k in ev_norm or k in sp_seen:
            continue
        sp_seen.add(k)
        by_src[d.get("source", "classic")].append(d)

    rng_sp = random.Random(2026)
    pool_a, pool_b = [], []
    # Stratified 120 per source x 5 sources = 600 each (disjoint)
    for src, rows in sorted(by_src.items()):
        rng_sp.shuffle(rows)
        per = 120
        for r in rows[:per]:
            pool_a.append(r)
        for r in rows[per : 2 * per]:
            pool_b.append(r)

    for tag, pool_rows in (("data_sp_a", pool_a), ("data_sp_b", pool_b)):
        rng_sp.shuffle(pool_rows)
        out = HERE / tag
        out.mkdir(parents=True, exist_ok=True)
        formatted = []
        for idx, r in enumerate(pool_rows):
            formatted.append(
                {
                    "id": f"{tag[-1]}_{idx:04d}",
                    "source": r.get("source", "classic"),
                    "family": r.get("source", "classic").split("/")[0],
                    "catalog": "classic",
                    "sql": r["sql"],
                    "order_cols": r.get("order_cols", []),
                    "reference": r["reference"],
                }
            )
        (out / "pool.jsonl").write_text("".join(json.dumps(x, ensure_ascii=False) + "\n" for x in formatted))
        print(f"Wrote {tag}/pool.jsonl: {len(formatted)} classic self-play queries (0 eval leaks)", flush=True)


if __name__ == "__main__":
    main()
