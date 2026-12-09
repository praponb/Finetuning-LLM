"""q9r3 self-play pool: fresh classic pairs (generate_dataset --seed 2061, 598 verified) + fresh v12-family pairs
(targeted_v11 --counts v12 --seed 2059, 695 verified), converted to the collect.py pool layout. All eval SQL is
excluded (hold-out, v4, fixed, complex, real-style, harness v1/v2, star probe, dev_long, schema/complex shift,
inlist, targeted v11-v14 held-out), including exact v12 held-out and train queries.

  .venv/bin/python qwen35_pilot/q9r3/build_pool.py
"""
from __future__ import annotations

import json
import random
import sys
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
P = HERE.parent
MLX = P.parent
ROOT = MLX.parent
sys.path.insert(0, str(MLX))
sys.path.insert(0, str(P / "polishmix"))
import build_q9g as b9g  # noqa: E402

TAKE_CLASSIC = {"pipeline": 40, "cte_chain": 40, "cte_agg_join": 40, "join_agg": 30, "derived": 30,
                "subquery": 30, "special": 30, "agg": 20, "window": 20, "join": 20}
TAKE_V12 = {"exists_corr": 40, "exists_agg": 40, "exists_multi": 30, "or_where": 20, "in_corr": 10,
            "setop_proj": 10}
MAXROWS = 60


def rd_sql(p: Path):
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


def pick(rows, take, rng):
    by = {}
    for r in rows:
        by.setdefault(r.get("family", "unknown"), []).append(r)
    out = []
    for fam, n in take.items():
        rs = by.get(fam, [])
        rng.shuffle(rs)
        out += rs[:n]
    return out


def main() -> None:
    rng = random.Random(2072)
    ev = b9g.eval_sqls()
    ev_norm = {b9g.norm(s) for v in ev.values() for s in v}
    for p in (ROOT / "eval/star_probe.jsonl", ROOT / "eval/harness_suite_v2.jsonl",
              MLX / "targeted_v12/data/heldout_meta.jsonl", MLX / "long_v21/dev_long.jsonl"):
        ev_norm |= rd_sql(p)
    system = json.loads((P / "selfplay/pool.jsonl").open().readline())["system"]

    def load(src):
        rows = [json.loads(x) for x in src.read_text().splitlines() if x.strip()]
        return [r for r in rows if 2 <= r.get("n_rows", 0) <= MAXROWS and b9g.norm(r["sql"]) not in ev_norm]

    classic = load(HERE / "raw_gen/verified.jsonl")
    v12 = load(HERE / "raw_v12/verified.jsonl")
    picks = [("gen", r) for r in pick(classic, TAKE_CLASSIC, rng)] + [("v12", r) for r in pick(v12, TAKE_V12, rng)]
    rng.shuffle(picks)
    pool, stats = [], Counter()
    for src, r in picks:
        pool.append({"id": f"r1{len(pool):04d}", "source": src, "sql": r["sql"],
                     "order_cols": r.get("order_cols") or [], "reference": f"```python\n{r['code']}```",
                     "system": system, "features": [r.get("family", "unknown")] + list(r.get("features") or [])})
        stats[f"{src}:{r.get('family', 'unknown')}"] += 1
    out = HERE / "pool.jsonl"
    out.write_text("".join(json.dumps(x) + "\n" for x in pool))
    (HERE / "pool.stats.json").write_text(json.dumps(dict(stats), indent=2) + "\n")
    print(json.dumps({"pool": len(pool)}, indent=2))
    print(json.dumps(dict(stats), indent=2))


if __name__ == "__main__":
    main()
