"""Build the q9r5 self-play pool from Spark-verified trap pairs, excluding every eval SQL.

  .venv/bin/python qwen35_pilot/q9r5/build_pool.py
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
sys.path.insert(0, str(MLX))
sys.path.insert(0, str(P / "polishmix"))
import build_q9g as b9g  # noqa: E402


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
    ap.add_argument("--src", default=str(HERE / "raw_verified.jsonl"))
    ap.add_argument("--cap", type=int, default=45, help="max queries per family")
    ap.add_argument("--seed", type=int, default=2095)
    a = ap.parse_args()

    rng = random.Random(a.seed)
    ev = b9g.eval_sqls()
    ev_norm = {b9g.norm(s) for v in ev.values() for s in v}
    for p in (
        ROOT / "eval/star_probe.jsonl",
        ROOT / "eval/harness_suite_v2.jsonl",
        MLX / "targeted_v12/data/heldout_meta.jsonl",
        MLX / "long_v21/dev_long.jsonl",
        MLX / "realstyle_v19/pilot/cases.jsonl",
    ):
        ev_norm |= rd_sql(p)

    system = json.loads((P / "selfplay/pool.jsonl").open().readline())["system"]
    rows = [json.loads(x) for x in Path(a.src).read_text().splitlines() if x.strip()]
    by_fam: dict[str, list[dict]] = {}
    seen_sql = set()
    dropped = Counter()
    for r in rows:
        if r.get("status") != "ok":
            dropped[f"status:{r.get('status')}"] += 1
            continue
        ns = b9g.norm(r["sql"])
        if ns in ev_norm:
            dropped["eval_overlap"] += 1
            continue
        if ns in seen_sql:
            dropped["dup_sql"] += 1
            continue
        seen_sql.add(ns)
        by_fam.setdefault(r["family"], []).append(r)

    pool = []
    stats = Counter()
    for fam in sorted(by_fam):
        rs = by_fam[fam]
        rng.shuffle(rs)
        for r in rs[: a.cap]:
            pool.append({
                "id": r["id"],
                "family": fam,
                "source": "q9r5_trap",
                "sql": r["sql"],
                "order_cols": r.get("order_cols") or [],
                "tables": r["tables"],
                "reference": f"```python\n{r['code']}\n```",
                "system": system,
                "features": [fam],
            })
            stats[fam] += 1

    rng.shuffle(pool)
    out = HERE / "pool.jsonl"
    out.write_text("".join(json.dumps(x) + "\n" for x in pool))
    summary = {"pool": len(pool), "by_family": dict(stats), "dropped": dict(dropped)}
    (HERE / "pool.stats.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
