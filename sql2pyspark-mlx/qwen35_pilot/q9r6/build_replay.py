"""q9r6 schema-enriched ORPO replay: mixes q9i/replay.jsonl (corrected long_v21 + data_q9g) with schema_v15,
complex_v16 (30 training domains only — never the 5 held-out domains) and targeted_v13 scalar-subquery pairs.
Every line is strictly eval-excluded and <= MAXTOK Qwen tokens.

  .venv/bin/python qwen35_pilot/q9r6/build_replay.py
"""
from __future__ import annotations

import argparse
import json
import random
import sys
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
P = HERE.parent
MLX = P.parent
ROOT = MLX.parent
sys.path.insert(0, str(P / "polishmix"))
sys.path.insert(0, str(MLX))
import build_q9g as b9g  # noqa: E402

MAXTOK = 2600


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
    ap = argparse.ArgumentParser()
    ap.add_argument("--n-q9i", type=int, default=2400)
    ap.add_argument("--n-v15", type=int, default=1200)
    ap.add_argument("--n-v16", type=int, default=1000)
    ap.add_argument("--n-v13", type=int, default=400)
    ap.add_argument("--max-tok", type=int, default=MAXTOK)
    ap.add_argument("--seed", type=int, default=2096)
    ap.add_argument("--out", default=str(HERE / "replay.jsonl"))
    a = ap.parse_args()

    rng = random.Random(a.seed)
    from transformers import AutoTokenizer
    tok = AutoTokenizer.from_pretrained("mlx-community/Qwen3.5-9B-4bit", local_files_only=True)
    ntok = lambda line: len(tok.apply_chat_template(json.loads(line)["messages"], tokenize=True, return_dict=False))

    ev = b9g.eval_sqls()
    ev_norm = {b9g.norm(s) for v in ev.values() for s in v}
    for p in (
        ROOT / "eval/star_probe.jsonl",
        ROOT / "eval/harness_suite_v2.jsonl",
        MLX / "targeted_v12/data/heldout_meta.jsonl",
        MLX / "targeted_v13/data/heldout_meta.jsonl",
        MLX / "targeted_v14/data/heldout_meta.jsonl",
        MLX / "schema_v15/data/schema_shift_meta.jsonl",
        MLX / "complex_v16/data/complex_shift_meta.jsonl",
        MLX / "long_v21/dev_long.jsonl",
        MLX / "realstyle_v19/pilot/cases.jsonl",
    ):
        ev_norm |= rd_sql(p)

    # Also verify no held-out synthetic domain table names appear
    sys.path.insert(0, str(MLX / "schema_v15"))
    import synth_catalog as sc  # noqa: E402
    heldout_tables = {
        t for d, v in sc.CATALOG.items() if d in sc.HELDOUT_DOMAINS
        for t in (list(v["tables"]) + [v["nested"]])
    }

    seen: set[str] = set()
    stats = Counter()
    out_lines: list[str] = []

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
                stats[f"{label}_eval_leak"] += 1
                continue
            if check_heldout_tables:
                toks = set(b9g.toks(sql))
                if toks & heldout_tables:
                    stats[f"{label}_heldout_tbl"] += 1
                    continue
            if ntok(line) > a.max_tok:
                stats[f"{label}_too_long"] += 1
                continue
            seen.add(k)
            out_lines.append(line)
            got += 1
        stats[f"ok_{label}"] = got

    take(P / "q9i/replay.jsonl", a.n_q9i, "q9i")
    take(MLX / "schema_v15/data/train.jsonl", a.n_v15, "v15", check_heldout_tables=True)
    take(MLX / "complex_v16/data/train.jsonl", a.n_v16, "v16", check_heldout_tables=True)
    take(MLX / "targeted_v13/data/train.jsonl", a.n_v13, "v13")

    rng.shuffle(out_lines)
    out_path = Path(a.out)
    out_path.write_text("".join(x + "\n" for x in out_lines))
    stats["total"] = len(out_lines)
    out_path.with_suffix(".stats.json").write_text(json.dumps(dict(stats), indent=2) + "\n")
    print(json.dumps(dict(stats), indent=2))


if __name__ == "__main__":
    main()
