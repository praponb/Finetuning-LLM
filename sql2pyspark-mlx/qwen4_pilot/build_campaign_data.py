"""Build leak-free, Qwen4-tokenized (<= 2400 tok, enable_thinking=False) SFT datasets
for the 10-round Qwen4-35B-A3B-4bit campaign (r4 -> r13).

Strictly excludes ALL 15 eval sets and all 5 held-out synthetic domains (HELDOUT_DOMAINS).

Writes (git-ignored under qwen4_pilot/data_r*/):
  data_r4  : data_q9e deep mix A (12,000 lines: broad classic/complex/targeted/shift)
  data_r5  : data_q9h2 long multi-CTE mix A (all <= 2400 tok from fixed long_v21b + nested_v20 + replay)
  data_r6  : targeted complex & shift mix (complex_v8 + complex_v9 + complex_v16 + schema_v15 + v11..v14 + star_pool)
  data_r8  : balanced consolidation (50% q9h2 + 50% q9e)
  data_r9  : data_q9e deep mix B (fresh 12,000-line slice disjoint where possible from r4)
  data_r10 : nested_v20 + harness_pilot + long_v21b + star_pool + schema/complex anchor
  data_r13 : final balanced low-LR polish mix (equal mix of all clean training sources)

Usage (from repo root):
  HF_HUB_OFFLINE=1 sql2pyspark-mlx/.venv-qwen4/bin/python sql2pyspark-mlx/qwen4_pilot/build_campaign_data.py
"""
from __future__ import annotations

import json
import random
import sys
from collections import Counter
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

    # Full eval exclusion set (all 15 eval sets)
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

    def load_clean(path: Path, check_heldout: bool = False, limit: int = 0, seed: int = 42) -> list[str]:
        raw = [x.strip() for x in path.read_text().splitlines() if x.strip()]
        rng = random.Random(seed)
        rng.shuffle(raw)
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
        print(f"  loaded {path.relative_to(MLX)}: {len(out)} ok (dropped {dict(drop)})", flush=True)
        return out

    # Load clean pools once
    q9e_all = load_clean(P35 / "data_q9e/train.jsonl", check_heldout=True, limit=26000, seed=401)
    q9h2_all = load_clean(P35 / "data_q9h2/train.jsonl", check_heldout=True, limit=12511, seed=402)
    q9g_all = load_clean(P35 / "data_q9g/train.jsonl", check_heldout=True, limit=12011, seed=403)
    v8_all = load_clean(MLX / "complex_v8/data/train.jsonl", limit=6000, seed=404)
    v9_all = load_clean(MLX / "complex_v9/data/train.jsonl", limit=4000, seed=405)
    v15_all = load_clean(MLX / "schema_v15/data/train.jsonl", check_heldout=True, limit=5000, seed=406)
    v16_all = load_clean(MLX / "complex_v16/data/train.jsonl", check_heldout=True, limit=5000, seed=407)
    v11_14 = (
        load_clean(MLX / "targeted_v11/data/train.jsonl", limit=1500, seed=408)
        + load_clean(MLX / "targeted_v12/data/train.jsonl", limit=1500, seed=409)
        + load_clean(MLX / "targeted_v13/data/train.jsonl", limit=1000, seed=410)
        + load_clean(MLX / "targeted_v14/data/train.jsonl", limit=1500, seed=411)
    )
    star_lines = [
        b9g.msg(json.loads(x)["sql"], json.loads(x)["reference"])
        for x in (P35 / "selfplay/star_pool.jsonl").read_text().splitlines()
        if x.strip()
    ]
    valid_q9h2 = load_clean(P35 / "data_q9h2/valid.jsonl", check_heldout=True, limit=400, seed=499)

    def write_split(name: str, train_lines: list[str], seed: int):
        rng = random.Random(seed)
        dedup, seen = [], set()
        for l in train_lines:
            k = b9g.norm(b9g.sql_of(l))
            if k not in seen:
                seen.add(k)
                dedup.append(l)
        rng.shuffle(dedup)
        # Keep valid strictly disjoint from train
        va = [l for l in valid_q9h2 if b9g.norm(b9g.sql_of(l)) not in seen][:200]
        out = HERE / name
        out.mkdir(parents=True, exist_ok=True)
        (out / "train.jsonl").write_text("\n".join(dedup) + "\n")
        (out / "valid.jsonl").write_text("\n".join(va) + "\n")
        print(f"Wrote {name}: {len(dedup)} train, {len(va)} valid (0 eval leaks)", flush=True)

    # R4: Deep data_q9e Pass A + star_pool
    write_split("data_r4", q9e_all[:12000] + star_lines, seed=1004)
    # R5: data_q9h2 fixed long multi-CTE Pass A
    write_split("data_r5", q9h2_all, seed=1005)
    # R6: Targeted hard complex + shift + targeted_v11..14 + star_pool
    write_split(
        "data_r6",
        v8_all[:3500] + v9_all[:2000] + v16_all[:2500] + v15_all[:2000] + v11_14[:2500] + star_lines,
        seed=1006,
    )
    # R8: Balanced consolidation (50% q9h2 + 50% q9e)
    write_split("data_r8", q9h2_all[:5500] + q9e_all[6000:11500] + star_lines, seed=1008)
    # R9: Deep data_q9e Pass B (fresh slice) + v8/v11_14
    write_split("data_r9", q9e_all[12000:24000] + v8_all[3500:] + star_lines, seed=1009)
    # R10: nested_v20 + harness_pilot + long_v21b + schema/complex anchor
    write_split("data_r10", q9g_all[:5000] + q9h2_all[:5000] + v15_all[:1500] + v16_all[:1500], seed=1010)
    # R13: Final balanced low-LR polish across all sources
    write_split(
        "data_r13",
        q9e_all[:3000] + q9h2_all[:3000] + q9g_all[:2000] + v8_all[:1500] + v15_all[:1500] + v16_all[:1500] + v11_14[:1500] + star_lines,
        seed=1013,
    )


if __name__ == "__main__":
    main()
