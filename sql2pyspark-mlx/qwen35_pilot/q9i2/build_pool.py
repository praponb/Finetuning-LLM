"""q9i2 self-play pool: fresh v12-family pairs (targeted_v11/generate.py --counts v12 --seed 2057), Spark-verified,
converted to the collect.py pool layout. Excludes every eval SQL (the v12 held-out and train sets explicitly), so no
queried prompt is ever an evaluation query.

  .venv/bin/python qwen35_pilot/q9i2/build_pool.py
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
sys.path.insert(0, str(MLX / "targeted_v12"))
sys.path.insert(0, str(P / "polishmix"))
import build_q9g as b9g  # noqa: E402

# balanced sample: the v12 misses are exists_corr (exc00480) and exists_agg (exa00065)
TAKE = {"exists_corr": 150, "exists_agg": 100, "exists_multi": 80, "or_where": 70, "in_corr": 30,
        "setop_proj": 20, "lateral_filter": 20}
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
        # strip the prompt wrapper if present
        if "```sql" in s:
            s = s.split("```sql", 1)[1].split("```", 1)[0]
        out.add(b9g.norm(s))
    return out


def main() -> None:
    rng = random.Random(2058)
    ver = [json.loads(x) for x in (MLX / "targeted_v11/raw_q9i2/verified.jsonl").read_text().splitlines() if x.strip()]
    ev = b9g.eval_sqls()
    ev_norm = {b9g.norm(s) for v in ev.values() for s in v}
    ev_norm |= rd_sql(ROOT / "eval/harness_suite_v2.jsonl")
    ev_norm |= rd_sql(MLX / "targeted_v12/data/heldout_meta.jsonl")
    ev_norm |= rd_sql(MLX / "targeted_v12/data/train.jsonl")
    system = json.loads((P / "selfplay/pool.jsonl").open().readline())["system"]
    by_fam: dict[str, list] = {}
    for r in ver:
        fam = r.get("family", "unknown")
        if fam not in TAKE:
            continue
        if b9g.norm(r["sql"]) in ev_norm:
            continue
        if not (2 <= r.get("n_rows", 0) <= MAXROWS):
            continue
        by_fam.setdefault(fam, []).append(r)
    pool, stats = [], Counter()
    for fam, n in TAKE.items():
        rs = by_fam.get(fam, [])
        rng.shuffle(rs)
        for r in rs[:n]:
            pool.append({"id": f"fx2{len(pool):04d}", "source": "v12fresh", "sql": r["sql"],
                         "order_cols": r.get("order_cols") or [], "reference": f"```python\n{r['code']}```",
                         "system": system, "features": [fam] + list(r.get("features") or [])})
            stats[fam] += 1
    rng.shuffle(pool)
    out = HERE / "pool_v12.jsonl"
    out.write_text("".join(json.dumps(x) + "\n" for x in pool))
    (HERE / "pool_v12.stats.json").write_text(json.dumps(dict(stats), indent=2) + "\n")
    print(json.dumps({"pool": len(pool), **dict(stats)}, indent=2))


if __name__ == "__main__":
    main()
