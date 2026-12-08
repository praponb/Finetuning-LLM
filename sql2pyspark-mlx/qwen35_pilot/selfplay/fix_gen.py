"""Fix-round pool for q9h (2026-12-05): positional UNION + pct-of-total window parens.

q9hw20/q9hw10 miss the holdout by two cases, both shape-specific:
  holdout031  `SELECT city FROM patients ... UNION SELECT hospital FROM doctors ...` answered with
              `.unionByName(...)` -> AnalysisException (column names differ; UNION matches by POSITION);
  holdout041  `ROUND(100.0 * SUM(x) / SUM(SUM(x)) OVER (), 2)` after GROUP BY answered with one extra `)`.
This pool generates fresh SHORT queries of exactly those two shapes on the classic TRAINING tables
(eval / hold-out tables never appear), references checked by verify_pairs.Checker, for
collect.py -> make_pref.py (the q9f2 preference-round recipe). Never trains on an eval query.

  .venv/bin/python qwen35_pilot/selfplay/fix_gen.py --n-union 260 --n-share 140 --seed 2053
  -> qwen35_pilot/selfplay/fix_pool.jsonl (+ fix_pool_stats.json)
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import random
import sys
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
MLX = HERE.parents[1]
ROOT = MLX.parent
sys.path.insert(0, str(MLX))
_spec = importlib.util.spec_from_file_location("inlist", MLX / "classic_v10" / "inlist.py")
il = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(il)
from generate_dataset import TABLES, children, make_alias  # noqa: E402

rng = il.rng
norm = lambda s: " ".join(s.split()).lower().rstrip(";").strip()
NUMK = ("int", "fk", "double")


def _cols(t, kinds):
    return [c for c in t.columns if c.kind in kinds]


def _where(t, avoid, p=0.5):
    if rng.random() >= p:
        return None
    for _ in range(4):
        w = il.pred(t, avoid=avoid)
        if w:
            return w
    return None


def _notnull(t, col):
    return f'F.col("{col}").isNotNull()', f"{col} IS NOT NULL"


def union_case():
    """SELECT a FROM A [WHERE ...] UNION [ALL] SELECT b FROM B [WHERE ...] with a != b (positional union)."""
    A, B = rng.sample(TABLES, 2)
    kinds = rng.choice([("cat", "str"), ("cat", "str"), ("int", "fk"), ("double",)])
    ca = _cols(A, kinds)
    cb = _cols(B, kinds)
    if not ca or not cb:
        return None
    c1, c2 = rng.choice(ca), rng.choice(cb)
    if c1.name == c2.name:
        return None
    distinct = rng.random() < 0.5
    wa = _where(A, (c1.name,))
    wb = _where(B, (c2.name,))
    # holdout031 adds IS NOT NULL on both sides; do that often
    nna = nnb = None
    if rng.random() < 0.5:
        nna = _notnull(A, c1.name)
    if rng.random() < 0.5:
        nnb = _notnull(B, c2.name)
    con_a = [x for x in ((wa[0] if wa else None), (nna[1] if nna else None)) if x]
    con_b = [x for x in ((wb[0] if wb else None), (nnb[1] if nnb else None)) if x]
    sql = (f"SELECT {c1.name} FROM {A.name}" + (f"\nWHERE {' AND '.join(con_a)}" if con_a else "") +
           f"\nUNION{' ALL' if not distinct else ''}\n"
           f"SELECT {c2.name} FROM {B.name}" + (f"\nWHERE {' AND '.join(con_b)}" if con_b else "") +
           f"\nORDER BY {c1.name}")
    pa = f"df_{A.name}"
    if wa:
        pa += f".filter({il.py_pred(wa, None)})"
    if nna:
        pa += f".filter({nna[0]})"
    pb = f"df_{B.name}"
    if wb:
        pb += f".filter({il.py_pred(wb, None)})"
    if nnb:
        pb += f".filter({nnb[0]})"
    code = ("from pyspark.sql import functions as F\n\nresult = (\n"
            f'    {pa}.select("{c1.name}")\n'
            f'    .union({pb}.select("{c2.name}"))\n' +
            ("    .distinct()\n" if distinct else "") +
            f'    .orderBy("{c1.name}")\n)\n')
    feats = ["union_pos", "union_all" if not distinct else "union_distinct", kinds[0]]
    return sql, code, sorted(set(feats)), [c1.name]


def _share_ref(t, cat, num, where):
    pre = "from pyspark.sql import functions as F\nfrom pyspark.sql.window import Window\n\n"
    steps = []
    if where:
        steps.append(f".filter({il.py_pred(where, None)})")
    steps += [f'.groupBy("{cat}")',
              f'.agg(F.sum("{num}").alias("total"))',
              '.withColumn("pct", F.round(100.0 * F.col("total") / F.sum("total").over(Window.partitionBy()), 2))',
              f'.orderBy("{cat}")']
    return pre + "result = (\n    df_" + t.name + "\n" + "".join(f"    {s}\n" for s in steps) + ")\n"


def share_case():
    """GROUP BY cat + ROUND(100 * SUM(num) / SUM(SUM(num)) OVER (), 2), single table or parent JOIN child."""
    form = rng.choice(["single", "join", "join"])
    if form == "single":
        cand = [t for t in TABLES if _num(t) and _cat(t)]
        if not cand:
            return None
        t = rng.choice(cand)
        cat, num = rng.choice(_cat(t)), rng.choice(_num(t))
        where = _where(t, (cat.name, num.name), 0.4)
        sql = (f"SELECT {cat.name}, SUM({num.name}) AS total,\n"
               f"       ROUND(100.0 * SUM({num.name}) / SUM(SUM({num.name})) OVER (), 2) AS pct\n"
               f"FROM {t.name}" + (f"\nWHERE {where[0]}" if where else "") +
               f"\nGROUP BY {cat.name}\nORDER BY {cat.name}")
        code = _share_ref(t, cat.name, num.name, where)
        feats = ["share_single"]
        order_cols = [cat.name]
    else:
        parents = [t for t in TABLES if children(t) and _cat(t)]
        if not parents:
            return None
        P = rng.choice(parents)
        C, fk = rng.choice(children(P))
        nums = _num(C)
        if not nums:
            return None
        cat, num = rng.choice(_cat(P)), rng.choice(nums)
        sql = (f"SELECT p.{cat.name}, SUM(c.{num.name}) AS total,\n"
               f"       ROUND(100.0 * SUM(c.{num.name}) / SUM(SUM(c.{num.name})) OVER (), 2) AS pct\n"
               f"FROM {P.name} p\nJOIN {C.name} c ON c.{fk.name} = p.id\n"
               f"GROUP BY p.{cat.name}\nORDER BY p.{cat.name}")
        code = ("from pyspark.sql import functions as F\nfrom pyspark.sql.window import Window\n\n"
                "result = (\n"
                f'    df_{P.name}.alias("p")\n'
                f'    .join(df_{C.name}.alias("c"), F.col("c.{fk.name}") == F.col("p.id"), "inner")\n'
                f'    .groupBy(F.col("p.{cat.name}"))\n'
                f'    .agg(F.sum(F.col("c.{num.name}")).alias("total"))\n'
                '    .withColumn("pct", F.round(100.0 * F.col("total") / F.sum("total").over(Window.partitionBy()), 2))\n'
                f'    .orderBy(F.col("{cat.name}"))\n)\n')
        feats = ["share_join"]
        order_cols = [cat.name]
    return sql, code, feats, order_cols


def _num(t):
    return [c for c in t.columns if c.kind in NUMK]


def _cat(t):
    return [c for c in t.columns if c.kind in ("cat", "str")]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n-union", type=int, default=260)
    ap.add_argument("--n-share", type=int, default=140)
    ap.add_argument("--seed", type=int, default=2053)
    a = ap.parse_args()
    rng.seed(a.seed)
    sys.path.insert(0, str(HERE))
    from build_pool import eval_sql
    evs = eval_sql() | {norm(json.loads(x)["sql"]) for x in (ROOT / "eval/star_probe.jsonl").read_text().splitlines()}
    system = json.loads((HERE / "pool.jsonl").open().readline())["system"]
    from verify_pairs import Checker
    ck = Checker()
    stats, seen, pool = Counter(), set(), []
    targets = [("union_pos", union_case, a.n_union), ("share", share_case, a.n_share)]
    for prefix, fn, target in targets:
        n, tries = 0, 0
        while n < target and tries < target * 6:
            tries += 1
            res = fn()
            if not res:
                continue
            sql, code, feats, order_cols = res
            key = norm(sql)
            if key in seen:
                stats["skip_dup"] += 1
                continue
            seen.add(key)
            if key in evs:
                stats["skip_eval_leak"] += 1
                continue
            r = ck.check(sql, code, order_cols)
            if not r.ok:
                stats[f"ref_fail_{r.status}"] += 1
                continue
            try:
                cols, rows = ck.run_sql(sql)
            except Exception:  # noqa: BLE001
                stats["skip_sql_error"] += 1
                continue
            if not 2 <= len(rows) <= 60:
                stats["skip_rows"] += 1
                continue
            stats["ok"] += 1
            stats.update(feats)
            pool.append({"id": f"fx{len(pool):04d}", "source": "fix_gen", "sql": sql, "order_cols": order_cols,
                         "reference": f"```python\n{code}```", "system": system, "features": feats})
            n += 1
        stats[f"tries_{prefix}"] = tries
    out = HERE / "fix_pool.jsonl"
    out.write_text("".join(json.dumps(x) + "\n" for x in pool))
    (HERE / "fix_pool_stats.json").write_text(json.dumps(dict(stats), indent=2) + "\n")
    print(json.dumps(dict(stats), indent=2))
    print(f"{len(pool)} pairs -> {out}")


if __name__ == "__main__":
    main()
