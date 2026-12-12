"""Build q9r6 self-play pool: training-domain schema_v15 (160) + complex_v16 (160) + targeted_v13 (40) = 360 queries.
Strictly excludes every eval SQL and every held-out synthetic domain table.

  .venv/bin/python qwen35_pilot/q9r6/build_pool.py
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
sys.path.insert(0, str(MLX / "schema_v15"))
import build_q9g as b9g  # noqa: E402
import synth_catalog as sc  # noqa: E402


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


def extract_pair(line: str):
    d = json.loads(line)
    msgs = d["messages"]
    sys_msg = msgs[0]["content"]
    u = msgs[1]["content"]
    sql = u.split("```sql", 1)[1].split("```", 1)[0].strip() if "```sql" in u else u.strip()
    ref = msgs[2]["content"].strip()
    return sys_msg, sql, ref


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n-v15", type=int, default=160)
    ap.add_argument("--n-v16", type=int, default=160)
    ap.add_argument("--n-v13", type=int, default=40)
    ap.add_argument("--seed", type=int, default=2096)
    a = ap.parse_args()

    rng = random.Random(a.seed)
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

    heldout_tables = {
        t for d, v in sc.CATALOG.items() if d in sc.HELDOUT_DOMAINS
        for t in (list(v["tables"]) + [v["nested"]])
    }
    seen: set[str] = set()
    pool: list[dict] = []
    stats = Counter()

    def sample_from(path: Path, target: int, source: str, catalog: str):
        lines = [x.strip() for x in path.read_text().splitlines() if x.strip()]
        rng.shuffle(lines)
        got = 0
        for line in lines:
            if got >= target:
                break
            sys_msg, sql, ref = extract_pair(line)
            k = b9g.norm(sql)
            if k in seen or k in ev_norm:
                continue
            if catalog == "synth" and (set(b9g.toks(sql)) & heldout_tables):
                continue
            if len(sql) + len(ref) > 9000:
                continue
            seen.add(k)
            pool.append({
                "id": f"r6_{source}_{got:04d}",
                "family": source,
                "source": source,
                "catalog": catalog,
                "sql": sql,
                "order_cols": [],
                "reference": ref,
                "system": sys_msg,
                "features": [source],
            })
            got += 1
            stats[source] += 1

    sample_from(MLX / "schema_v15/data/train.jsonl", a.n_v15, "schema_v15", "synth")
    sample_from(MLX / "complex_v16/data/train.jsonl", a.n_v16, "complex_v16", "synth")
    sample_from(MLX / "targeted_v13/data/train.jsonl", a.n_v13, "targeted_v13", "classic")

    rng.shuffle(pool)
    out = HERE / "pool.jsonl"
    out.write_text("".join(json.dumps(x) + "\n" for x in pool))
    summary = {"pool": len(pool), "by_source": dict(stats)}
    (HERE / "pool.stats.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
