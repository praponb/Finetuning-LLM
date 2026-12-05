"""long_v21: free, template-built LONG SQL -> PySpark pairs (q9h round, 2026-11-27).

q9gm-q4 fails the long harness v2 Part-2 queries (2/29) and every real-style pair (0/74). Two causes, from the result
files: (1) quote / bracket slips when a string ends in ")" (`.cast("decimal(12,2))`, `F.col("get_json_object(..)"))`),
schema strings split over lines; (2) long multi-CTE queries fall apart (undefined CTE DataFrames, unbalanced brackets,
lost columns). This generator composes 4-9 named CTE stages (family `longpipe`) or 2-4 literal-dense stages (family
`literals`) on the per-pair typed tables of nested_v20 (30 TRAINING domains of schema_v15/synth_catalog.py, never the
held-out domains or the 13 suite tables). Every CTE becomes a PySpark DataFrame with the SAME name; each stage tracks
its columns (name, kind) and its grain (the columns that make a row unique), so windows and the final ORDER BY are
deterministic. nested_v20/verify.py keeps only pairs whose results match type-strict and in ORDER BY order.

  .venv/bin/python long_v21/generate.py --n 7000 --seed 21 --out long_v21/raw/cands.jsonl
  .venv/bin/python nested_v20/verify.py long_v21/raw/cands.jsonl long_v21/raw/verified.jsonl --workers 3
"""
from __future__ import annotations

import argparse
import json
import random
import re
import sys
from datetime import timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
MLX = HERE.parent
sys.path.insert(0, str(MLX / "nested_v20"))
import generate as nv  # noqa: E402

singular, low_kw, Ctx = nv.singular, nv.low_kw, nv.Ctx
NUM = {"int", "dbl", "dec", "big"}
SCALAR = NUM | {"id", "cat", "date", "ts", "bool"}
COMPLEX = {"arr", "st", "map", "js", "xs", "kv"}
KIND = {"cat": "cat", "int": "int", "double": "dbl", "bool": "bool"}


def q(s: str) -> str:
    return json.dumps(s)


def sq(s: str) -> str:
    """SQL string literal"""
    return "'" + s.replace("'", "''") + "'"


def ind(s: str, n: int = 4) -> str:
    return "\n".join((" " * n + x) if x else x for x in s.split("\n"))


class Rel:
    def __init__(self, name, cols, grain):
        self.name, self.cols, self.grain = name, list(cols), list(grain)

    def names(self):
        return [n for n, _ in self.cols]

    def of(self, *kinds):
        return [n for n, k in self.cols if k in kinds]

    def kind(self, name):
        return dict(self.cols)[name]


class G:
    def __init__(self, c: Ctx, literal: bool):
        self.c, self.r, self.literal = c, c.rng, literal
        self.ctes, self.code, self.rels, self.cur = [], [], {}, None
        self.taken = {"F", "Window", "result", "spark"} | {f"df_{c.T.name}", f"df_{c.C.name}", c.T.name, c.C.name}
        self.uses_window = False

    def nm(self, *cands):
        for x in cands:
            x = re.sub(r"\W", "_", x)
            if x not in self.taken:
                self.taken.add(x)
                return x
        i = 2
        while f"{cands[0]}_{i}" in self.taken:
            i += 1
        self.taken.add(f"{cands[0]}_{i}")
        return f"{cands[0]}_{i}"

    def add(self, name, sql, code, cols, grain, pre=""):
        self.ctes.append((name, sql))
        self.code.append((pre + "\n" if pre else "") + f"{name} = {code}")
        self.rels[name] = Rel(name, cols, grain)
        self.cur = self.rels[name]
        return self.cur

    def colname(self, base, rel=None):
        rel = rel or self.cur
        n, i = base, 2
        while n in rel.names():
            n, i = f"{base}_{i}", i + 1
        return n


def pyexpr_chain(src: str, steps: list[str]) -> str:
    return "(\n    " + src + "".join("\n    " + s for s in steps) + "\n)"


def pysel(items: list[str], method="select") -> str:
    return f".{method}(\n" + "".join(f"        {x},\n" for x in items) + "    )"


# ---------------------------------------------------------------------------------------------------------------
# stages
# ---------------------------------------------------------------------------------------------------------------
def stg_base(g: G, n_derived: int, keep_complex: bool):
    c, r, T = g.c, g.r, g.c.T
    name = g.nm(r.choice([f"{singular(T.name)}_base", f"clean_{T.name}", f"filtered_{T.name}", f"{T.name}_scoped"]))
    cols = [("id", "id"), (c.cat1, "cat"), (c.cat2, "cat"), (c.label, "cat"), (c.i1, "int"), (c.i2, "int"),
            (c.d1, "dbl"), (c.amt, "dec"), (c.dt, "date"), (c.ts, "ts"), (c.flag, "bool")]
    r.shuffle(cols[1:])  # keep id first
    keep = [cols[0]] + [x for x in cols[1:] if x[0] in (c.cat1, c.i1, c.amt, c.ts) or r.random() < 0.6]
    if keep_complex:
        keep += [(c.arr, "arr"), (c.m, "map"), (c.js, "js")]
    sel_sql = [n for n, _ in keep]
    sel_py = [q(n) for n, _ in keep]
    outc = list(keep)
    vals1 = c.catv[c.cat1]
    labels = sorted({row[c.label] for row in T.rows})
    i1s = sorted(v[c.i1] for v in T.rows if v[c.i1] is not None)
    th = i1s[len(i1s) // 2] if i1s else 10
    ts0 = min(v[c.ts] for v in T.rows)
    dts = sorted(v[c.dt] for v in T.rows if v[c.dt] is not None)

    def add(sql_e, py_e, nm, kind):
        nm2 = nm
        while nm2 in [x for x, _ in outc]:
            nm2 += "_x"
        sel_sql.append(f"{sql_e} AS {nm2}")
        sel_py.append(f"{py_e}.alias({q(nm2)})")
        outc.append((nm2, kind))

    opts = []
    opts.append(lambda: add(f"COALESCE(UPPER({c.cat2}), 'N/A')", f'F.coalesce(F.upper(F.col("{c.cat2}")), F.lit("N/A"))',
                            f"{c.cat2}_code", "cat"))
    no = r.choice(["won't", "n/a (none)", "not set", "can't tell"])
    opts.append(lambda: add(f"CASE WHEN {c.flag} THEN 'yes' ELSE {sq(no)} END",
                            f'F.when(F.col("{c.flag}"), F.lit("yes")).otherwise(F.lit({q(no)}))', f"{c.flag}_text", "cat"))
    p, s = r.choice([(10, 2), (12, 2), (14, 3), (8, 1)])
    opts.append(lambda: add(f"CAST({c.d1} AS DECIMAL({p}, {s}))", f'F.col("{c.d1}").cast("decimal({p},{s})")',
                            f"{c.d1}_dec", "dec"))
    fac = r.choice(["1.10", "0.95", "1.07", "0.80"])
    fprec = 2 if fac.startswith("0.") else 3          # SQL literal 0.95 is DECIMAL(2,2), 1.10 is DECIMAL(3,2)
    opts.append(lambda: add(f"{c.amt} * {fac}", f'(F.col("{c.amt}") * F.lit({fac}).cast("decimal({fprec},2)"))',
                            f"{c.amt}_adj", "dec"))
    opts.append(lambda: add(f"DATE_FORMAT({c.ts}, 'yyyy-MM')", f'F.date_format(F.col("{c.ts}"), "yyyy-MM")',
                            f"{c.ts}_month", "cat"))
    opts.append(lambda: add(f"TO_DATE({c.ts})", f'F.to_date(F.col("{c.ts}"))', f"{c.ts}_day", "date"))
    d0 = dts[0].isoformat() if dts else "2025-01-01"
    opts.append(lambda: add(f"DATEDIFF({c.dt}, DATE '{d0}')", f'F.datediff(F.col("{c.dt}"), F.lit("{d0}").cast("date"))',
                            f"days_since_first", "int"))
    opts.append(lambda: add(f"HOUR({c.ts})", f'F.hour(F.col("{c.ts}"))', f"{c.ts}_hour", "int"))
    band = (f"CASE WHEN {c.i1} >= {th} THEN 'high' WHEN {c.i1} IS NULL THEN 'unknown' ELSE 'low' END",
            f'F.when(F.col("{c.i1}") >= {th}, F.lit("high")).when(F.col("{c.i1}").isNull(), F.lit("unknown")).otherwise(F.lit("low"))')
    opts.append(lambda: add(band[0], band[1], f"{c.i1}_band", "cat"))
    opts.append(lambda: add(f"REGEXP_EXTRACT({c.label}, '^(\\\\w+)', 1)", f'F.regexp_extract(F.col("{c.label}"), "^(\\\\w+)", 1)',
                            f"{c.label}_head", "cat"))
    sep = r.choice([" / ", " | ", ": ", " - "])
    opts.append(lambda: add(f"CONCAT_WS({sq(sep)}, {c.cat1}, {c.label})", f'F.concat_ws({q(sep)}, F.col("{c.cat1}"), F.col("{c.label}"))',
                            f"{c.cat1}_{c.label}", "cat"))
    opts.append(lambda: add(f"REGEXP_REPLACE(LOWER({c.label}), ' ', '_')", f'F.regexp_replace(F.lower(F.col("{c.label}")), " ", "_")',
                            f"{c.label}_key", "cat"))
    opts.append(lambda: add(f"SUBSTRING({c.label}, 1, 3)", f'F.substring(F.col("{c.label}"), 1, 3)', f"{c.label}_abbr", "cat"))
    opts.append(lambda: add(f"ROUND({c.d1} * 1.5, 1)", f'F.round(F.col("{c.d1}") * 1.5, 1)', f"{c.d1}_scaled", "dbl"))
    opts.append(lambda: add(f"IF({c.i2} IS NULL, -1, {c.i2})", f'F.when(F.col("{c.i2}").isNull(), F.lit(-1)).otherwise(F.col("{c.i2}"))',
                            f"{c.i2}_or_neg", "int"))
    opts.append(lambda: add(f"CAST({c.i1} AS STRING) || '-' || {c.cat1}", f'F.concat(F.col("{c.i1}").cast("string"), F.lit("-"), F.col("{c.cat1}"))',
                            f"{c.cat1}_ref", "cat"))
    opts.append(lambda: add(f"ROUND({c.amt} / 3, 2)", f'F.round(F.col("{c.amt}") / 3, 2)', f"{c.amt}_third", "dec"))
    opts.append(lambda: add(f"UNIX_TIMESTAMP({c.ts}) - UNIX_TIMESTAMP(TIMESTAMP '{ts0:%Y-%m-%d %H:%M:%S}')",
                            f'(F.unix_timestamp(F.col("{c.ts}")) - F.unix_timestamp(F.lit("{ts0:%Y-%m-%d %H:%M:%S}").cast("timestamp")))',
                            "secs_from_start", "big"))
    if g.literal:
        opts.append(lambda: add(f"STR_TO_MAP(CONCAT('src=', {c.cat1}, ';lbl=', {c.label}), ';', '=')['lbl']",
                                f'F.str_to_map(F.concat(F.lit("src="), F.col("{c.cat1}"), F.lit(";lbl="), F.col("{c.label}")), F.lit(";"), F.lit("="))["lbl"]',
                                f"{c.label}_from_kv", "cat"))
        opts.append(lambda: add(f"CAST(ROUND({c.d1}, 0) AS DECIMAL(8, 0))", f'F.round(F.col("{c.d1}"), 0).cast("decimal(8,0)")',
                                f"{c.d1}_whole", "dec"))
    for f in r.sample(opts, min(len(opts), n_derived)):
        f()
    conds_sql, conds_py = [], []
    copts = []
    drop = r.choice(vals1)
    copts.append((f"{c.cat1} <> {sq(drop)}", f'(F.col("{c.cat1}") != {q(drop)})'))
    copts.append((f"{c.i1} IS NOT NULL", f'F.col("{c.i1}").isNotNull()'))
    if labels:
        ch = labels[-1][0]
        copts.append((f"{c.label} NOT LIKE '{ch}%'", f'~F.col("{c.label}").like("{ch}%")'))
    copts.append((f"{c.ts} >= TIMESTAMP '{ts0:%Y-%m-%d %H:%M:%S}'", f'(F.col("{c.ts}") >= F.lit("{ts0:%Y-%m-%d %H:%M:%S}").cast("timestamp"))'))
    if dts:
        dq = dts[len(dts) // 4].isoformat()
        copts.append((f"({c.dt} IS NULL OR {c.dt} >= DATE '{dq}')",
                      f'(F.col("{c.dt}").isNull() | (F.col("{c.dt}") >= F.to_date(F.lit("{dq}"))))'))
    keepv = r.sample(vals1, min(len(vals1), max(2, len(vals1) - 1)))
    copts.append((f"{c.cat1} IN ({', '.join(sq(v) for v in keepv)})", f'F.col("{c.cat1}").isin({", ".join(q(v) for v in keepv)})'))
    for s_, p_ in r.sample(copts, r.choice([0, 1, 1, 2])):
        conds_sql.append(s_)
        conds_py.append(p_)
    where = ("\nWHERE " + "\n  AND ".join(conds_sql)) if conds_sql else ""
    sql = "SELECT " + ",\n       ".join(sel_sql) + f"\nFROM {T.name}{where}"
    steps = []
    if conds_py:
        steps.append(".filter(" + (" & ".join(conds_py) if len(conds_py) > 1 else conds_py[0]) + ")")
    steps.append(pysel(sel_py))
    return g.add(name, sql, pyexpr_chain(f"df_{T.name}", steps), outc, ["id"])


def stg_json(g: G, base: Rel):
    """two CTEs: parse the JSON column (FROM_JSON with a DDL schema + GET_JSON_OBJECT), then flatten -> side rel (grain id)"""
    c, r = g.c, g.r
    schema = ", ".join(f"{n} {nv.FTYPE[k]}" for n, k, _ in c.jf)
    schema += f", {c.jn} STRUCT<" + ", ".join(f"{n}: {nv.FTYPE[k]}" for n, k, _ in c.jnf) + ">"
    nf, nk = c.jnf[0][0], c.jnf[0][1]
    raw_t = {"int": ("INT", "int"), "double": ("DOUBLE", "double")}.get(nk, ("STRING", "string"))
    parsed = g.nm(r.choice(["parsed", f"{c.js}_parsed", "decoded", f"{singular(base.name)}_json"]))
    if len(schema) > 60:
        parts = [x + ", " for x in schema.split(", ")]
        parts[-1] = parts[-1][:-2]
        lines, cur = [], ""
        for p_ in parts:
            if len(cur) + len(p_) > 60 and cur:
                lines.append(cur)
                cur = ""
            cur += p_
        lines.append(cur)
        py_schema = "\n".join(f"            {q(x)}" for x in lines)
        py_from = f'F.from_json(\n            F.col("{c.js}"),\n{py_schema},\n        )'
    else:
        py_from = f'F.from_json(F.col("{c.js}"), {q(schema)})'
    raw_sql = f"GET_JSON_OBJECT({c.js}, '$.{c.jn}.{nf}')"
    raw_py = f'F.get_json_object(F.col("{c.js}"), "$.{c.jn}.{nf}")'
    if raw_t[0] != "STRING":
        raw_sql, raw_py = f"CAST({raw_sql} AS {raw_t[0]})", f'{raw_py}.cast("{raw_t[1]}")'
    sql1 = (f"SELECT id,\n       FROM_JSON({c.js}, '{schema}') AS p,\n       {raw_sql} AS {nf}_raw\n"
            f"FROM {base.name}\nWHERE {c.js} IS NOT NULL")
    code1 = pyexpr_chain(base.name, [f'.filter(F.col("{c.js}").isNotNull())',
                                     pysel(['"id"', f'{py_from}.alias("p")', f'{raw_py}.alias("{nf}_raw")'])])
    g.add(parsed, sql1, code1, [("id", "id"), ("p", "st"), (f"{nf}_raw", KIND.get(nk, "cat"))], ["id"])
    flat = g.nm(r.choice(["json_fields", f"{c.js}_fields", "payload_cols", "flat_json"]))
    (a, ak, _), (b, bk, _) = c.jf[0], c.jf[1]
    an, bn = g.colname(f"j_{a}", base), g.colname(f"j_{b}", base)
    jn2 = f"{c.jn}_{c.jnf[1][0]}" if len(c.jnf) > 1 else f"{c.jn}_{nf}"
    jf2 = c.jnf[1] if len(c.jnf) > 1 else c.jnf[0]
    sql2 = (f"SELECT id,\n       p.{a} AS {an},\n       p.{b} AS {bn},\n       p.{c.jn}.{jf2[0]} AS {jn2},\n       {nf}_raw\n"
            f"FROM {parsed}")
    code2 = pyexpr_chain(parsed, [pysel(['"id"', f'F.col("p.{a}").alias("{an}")', f'F.col("p.{b}").alias("{bn}")',
                                         f'F.col("p.{c.jn}.{jf2[0]}").alias("{jn2}")', f'"{nf}_raw"'])])
    side = g.add(flat, sql2, code2, [("id", "id"), (an, KIND[ak]), (bn, KIND[bk]), (jn2, KIND[jf2[1]]),
                                     (f"{nf}_raw", KIND.get(nk, "cat"))], ["id"])
    g.cur = base
    return side


def stg_map(g: G):
    c, r, cur = g.c, g.r, g.cur
    k = r.choice(c.mkeys)
    th = r.randint(3, 12)
    kk = g.colname(re.sub(r"[^a-z0-9]+", "_", k.lower()).strip("_") + "_hits")
    nb = g.colname(f"n_keys_over_{th}")
    name = g.nm(r.choice([f"{c.m}_stats", "with_map_stats", f"{singular(cur.name)}_maps"]))
    sql = (f"SELECT b.*,\n       TRY_ELEMENT_AT(b.{c.m}, {sq(k)}) AS {kk},\n"
           f"       SIZE(MAP_FILTER(b.{c.m}, (k, v) -> v >= {th})) AS {nb}\nFROM {cur.name} b")
    code = pyexpr_chain(cur.name, [pysel(['"*"', f'F.try_element_at(F.col("{c.m}"), F.lit({q(k)})).alias("{kk}")',
                                          f'F.size(F.map_filter(F.col("{c.m}"), lambda k, v: v >= {th})).alias("{nb}")'])])
    return g.add(name, sql, code, cur.cols + [(kk, "int"), (nb, "int")], cur.grain)


def stg_explode(g: G):
    c, r, cur = g.c, g.r, g.cur
    outer = r.random() < 0.4
    pos = g.colname(f"{singular(c.arr)}_pos")
    keep = ["id"] + [n for n, k in cur.cols if k in SCALAR and n != "id" and r.random() < 0.5][:4]
    if c.cat1 in cur.names() and c.cat1 not in keep:
        keep.append(c.cat1)
    fields = [(n, KIND[k]) for n, k, _ in c.af]
    fnames = []
    for n, _ in fields:
        fnames.append(g.colname(n) if n not in keep else g.colname(f"item_{n}"))
    name = g.nm(r.choice([f"{singular(c.arr)}_items", f"{c.arr}_flat", f"exploded_{c.arr}"]))
    fn = "POSEXPLODE_OUTER" if outer else "POSEXPLODE"
    sql = (f"SELECT " + ", ".join(f"b.{x}" for x in keep) + f",\n       {pos},\n       " +
           ",\n       ".join(f"e.{n} AS {a}" for (n, _), a in zip(fields, fnames)) +
           f"\nFROM {cur.name} b\nLATERAL VIEW {'OUTER ' if outer else ''}POSEXPLODE(b.{c.arr}) x AS {pos}, e")
    sql = sql.replace(f"LATERAL VIEW {'OUTER ' if outer else ''}POSEXPLODE", f"LATERAL VIEW {'OUTER ' if outer else ''}POSEXPLODE")
    del fn
    code = pyexpr_chain(cur.name, [
        pysel([q(x) for x in keep] + [f'F.{"posexplode_outer" if outer else "posexplode"}("{c.arr}").alias("{pos}", "e")']),
        pysel([q(x) for x in keep] + [q(pos)] + [f'F.col("e.{n}").alias("{a}")' for (n, _), a in zip(fields, fnames)])])
    cols = [(x, cur.kind(x)) for x in keep] + [(pos, "int")] + [(a, k) for (_, k), a in zip(fields, fnames)]
    return g.add(name, sql, code, cols, ["id", pos])


def _aggs(g: G, rel: Rel, keys: list[str], n: int):
    c, r = g.c, g.r
    out_sql, out_py, cols = [], [], []
    used = set(keys)

    def add(s, p, nm, kind):
        nm = g.colname(nm, Rel("x", [(x, "") for x in list(used)], []))
        used.add(nm)
        out_sql.append(f"{s} AS {nm}")
        out_py.append(f"{p}.alias({q(nm)})")
        cols.append((nm, kind))

    add("COUNT(*)", "F.count(F.lit(1))", r.choice(["n_rows", "row_count", "n"]), "big")
    nums = [x for x in rel.of("int", "dbl", "dec", "big") if x not in keys]
    cats = [x for x in rel.of("cat") if x not in keys]
    opts = []
    for x in nums:
        k = rel.kind(x)
        opts.append((f"SUM({x})", f'F.sum("{x}")', f"total_{x}", "big" if k in ("int", "big") else k))
        opts.append((f"MAX({x})", f'F.max("{x}")', f"max_{x}", k))
        if k == "dec":
            opts.append((f"CAST(SUM({x}) AS DECIMAL(16, 2))", f'F.sum("{x}").cast("decimal(16,2)")', f"sum_{x}", "dec"))
        else:
            opts.append((f"ROUND(AVG({x}), 2)", f'F.round(F.avg("{x}"), 2)', f"avg_{x}", "dbl"))
    if nums:
        x = r.choice(nums)
        th = r.randint(1, 30)
        opts.append((f"COUNT_IF({x} >= {th})", f'F.count_if(F.col("{x}") >= {th})', f"n_{x}_ge_{th}", "big"))
    if cats and nums and "id" in rel.names():
        cx, nx = r.choice(cats), r.choice(nums)
        opts.append((f"MAX_BY({cx}, STRUCT({nx}, id))", f'F.max_by("{cx}", F.struct("{nx}", "id"))', f"top_{cx}", "cat"))
    if cats:
        cx = r.choice(cats)
        opts.append((f"SORT_ARRAY(COLLECT_SET({cx}))", f'F.sort_array(F.collect_set("{cx}"))', f"{cx}_set", "arrc"))
        opts.append((f"COUNT(DISTINCT {cx})", f'F.countDistinct("{cx}")', f"n_distinct_{cx}", "big"))
    if "id" in rel.names() and "id" not in keys:
        opts.append(("COUNT(DISTINCT id)", 'F.countDistinct("id")', "n_ids", "big"))
    for s, p, nm, k in r.sample(opts, min(len(opts), n)):
        add(s, p, nm, k)
    return out_sql, out_py, cols


def stg_agg(g: G, keys: list[str], name_hint: str):
    c, r, cur = g.c, g.r, g.cur
    a_sql, a_py, cols = _aggs(g, cur, keys, r.randint(2, 4))
    name = g.nm(name_hint, f"by_{'_'.join(keys)}", f"{keys[-1]}_summary")
    having_sql, having_py = "", ""
    if r.random() < 0.3:
        having_sql, having_py = "\nHAVING COUNT(*) >= 1", ".filter(F.col(" + q(cols[0][0]) + ") >= 1)"
    sql = ("SELECT " + ", ".join(keys) + ",\n       " + ",\n       ".join(a_sql) + f"\nFROM {cur.name}\nGROUP BY " +
           ", ".join(keys) + having_sql)
    steps = [f".groupBy({', '.join(q(k) for k in keys)})", pysel(a_py, "agg")]
    if having_py:
        steps.append(having_py)
    kcols = [(k, cur.kind(k)) for k in keys]
    return g.add(name, sql, pyexpr_chain(cur.name, steps), kcols + cols, keys)


def stg_window(g: G):
    c, r, cur = g.c, g.r, g.cur
    g.uses_window = True
    parts = [x for x in cur.of("cat", "id") if len(cur.grain) > 1 or x not in cur.grain]
    nums = cur.of("int", "dbl", "dec", "big")
    if not nums:
        raise ValueError("no numeric column for a window")
    x = r.choice(nums)
    p = r.choice(parts) if parts and r.random() < 0.85 else None
    order_rest = [k for k in cur.grain if k != p]
    pspec_sql = f"PARTITION BY {p} " if p else ""
    pspec_py = f'.partitionBy("{p}")' if p else ""
    wname = g.nm(f"w_{p or 'all'}")
    picks = r.sample(["rank", "running", "share", "lag"], r.randint(1, 3))
    sel_sql, sel_py, newc, pre = ["b.*"], ['"*"'], [], []
    wdefs = {}

    def wdef(key, spec):
        if key not in wdefs:
            wdefs[key] = g.nm(f"{wname}_{key}") if wdefs else wname
            if "\n" in spec:
                pre.append(f"{wdefs[key]} = (\n    Window{spec}\n)")
            else:
                pre.append(f"{wdefs[key]} = Window{spec}")
        return wdefs[key]

    for kind in picks:
        if kind == "rank":
            fn = r.choice([("ROW_NUMBER", "row_number"), ("DENSE_RANK", "dense_rank"), ("RANK", "rank")])
            nm = g.colname(f"rank_in_{p}" if p else f"{x}_rank")
            ob_sql = ", ".join([f"{x} DESC"] + order_rest)
            w = wdef("rank", pspec_py + ".orderBy(" + ", ".join([f'F.col("{x}").desc()'] + [q(k) for k in order_rest]) + ")")
            sel_sql.append(f"{fn[0]}() OVER ({pspec_sql}ORDER BY {ob_sql}) AS {nm}")
            sel_py.append(f"F.{fn[1]}().over({w}).alias({q(nm)})")
            newc.append((nm, "int"))
        elif kind == "running":
            nm = g.colname(f"running_{x}")
            ob = order_rest or cur.grain
            w = wdef("run", pspec_py + ".orderBy(" + ", ".join(q(k) for k in ob) +
                     ")\n    .rowsBetween(Window.unboundedPreceding, Window.currentRow)")
            sel_sql.append(f"SUM({x}) OVER ({pspec_sql}ORDER BY {', '.join(ob)}\n           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS {nm}")
            sel_py.append(f'F.sum("{x}").over({w}).alias({q(nm)})')
            k = cur.kind(x)
            newc.append((nm, "big" if k in ("int", "big") else k))
        elif kind == "share":
            nm = g.colname(f"{x}_share")
            w = wdef("tot", pspec_py if p else ".partitionBy()")
            sel_sql.append(f"ROUND({x} / NULLIF(SUM({x}) OVER ({pspec_sql.strip()}), 0), 4) AS {nm}")
            sel_py.append(f'F.round(F.col("{x}") / F.nullif(F.sum("{x}").over({w}), F.lit(0)), 4).alias({q(nm)})')
            newc.append((nm, "dbl" if cur.kind(x) != "dec" else "dec"))
        else:
            nm = g.colname(f"{x}_change")
            ob = order_rest or cur.grain
            w = wdef("lag", pspec_py + ".orderBy(" + ", ".join(q(k) for k in ob) + ")")
            sel_sql.append(f"{x} - LAG({x}, 1) OVER ({pspec_sql}ORDER BY {', '.join(ob)}) AS {nm}")
            sel_py.append(f'(F.col("{x}") - F.lag("{x}", 1).over({w})).alias({q(nm)})')
            newc.append((nm, cur.kind(x)))
    name = g.nm(r.choice([f"{singular(cur.name)}_ranked", f"{cur.name}_windowed", "with_windows", f"scored_{cur.name}"]))
    sql = "SELECT " + ",\n       ".join(sel_sql) + f"\nFROM {cur.name} b"
    code = pyexpr_chain(cur.name, [pysel(sel_py)])
    return g.add(name, sql, code, cur.cols + newc, cur.grain, pre="\n".join(pre))


def stg_child(g: G):
    """two CTEs: per-parent child stats, then LEFT JOIN onto the current rel (needs id in the grain)"""
    c, r, cur, C = g.c, g.r, g.cur, g.c.C
    stats = g.nm(r.choice([f"{singular(C.name)}_stats", f"{C.name}_per_{singular(c.T.name)}", "child_stats"]))
    n_c, tot, last = (g.colname(f"n_{C.name}"), g.colname(f"total_{c.cnum}"), g.colname(f"last_{c.cts}"))
    sql1 = (f"SELECT {c.fk},\n       COUNT(*) AS {n_c},\n       SUM({c.cnum}) AS {tot},\n       MAX({c.cts}) AS {last}\n"
            f"FROM {C.name}\nWHERE {c.fk} IS NOT NULL\nGROUP BY {c.fk}")
    code1 = pyexpr_chain(f"df_{C.name}", [f'.filter(F.col("{c.fk}").isNotNull())', f'.groupBy("{c.fk}")',
                                          pysel([f'F.count(F.lit(1)).alias("{n_c}")', f'F.sum("{c.cnum}").alias("{tot}")',
                                                 f'F.max("{c.cts}").alias("{last}")'], "agg")])
    g.add(stats, sql1, code1, [(c.fk, "int"), (n_c, "big"), (tot, "big"), (last, "ts")], [c.fk])
    g.cur = cur
    name = g.nm(r.choice([f"{singular(cur.name)}_enriched", "with_child_stats", f"{cur.name}_joined"]))
    nn = g.colname(f"{n_c}_or_0")
    sql2 = (f"SELECT b.*,\n       COALESCE(s.{n_c}, 0) AS {nn},\n       s.{tot},\n       s.{last}\n"
            f"FROM {cur.name} b\nLEFT JOIN {stats} s\n  ON s.{c.fk} = b.id")
    code2 = pyexpr_chain(f'{cur.name}.alias("b")', [
        f'.join({stats}.alias("s"), F.col("s.{c.fk}") == F.col("b.id"), "left")',
        pysel(['"b.*"', f'F.coalesce(F.col("s.{n_c}"), F.lit(0)).alias("{nn}")', f'F.col("s.{tot}")', f'F.col("s.{last}")'])])
    return g.add(name, sql2, code2, cur.cols + [(nn, "big"), (tot, "big"), (last, "ts")], cur.grain)


def stg_semi(g: G):
    c, r, cur, C = g.c, g.r, g.cur, g.c.C
    th = r.randint(5, 40)
    anti = r.random() < 0.45
    name = g.nm(r.choice([f"{'without' if anti else 'with'}_{C.name}", f"{cur.name}_{'unmatched' if anti else 'matched'}",
                          "kept_rows"]))
    sql = (f"SELECT b.*\nFROM {cur.name} b\nWHERE {'NOT ' if anti else ''}EXISTS (\n    SELECT 1\n    FROM {C.name} c\n"
           f"    WHERE c.{c.fk} = b.id\n      AND c.{c.cnum} >= {th}\n)")
    code = pyexpr_chain(f'{cur.name}.alias("b")', [
        f'.join(\n        df_{C.name}.alias("c"),\n        (F.col("c.{c.fk}") == F.col("b.id")) & (F.col("c.{c.cnum}") >= {th}),\n'
        f'        "{"left_anti" if anti else "left_semi"}",\n    )'])
    return g.add(name, sql, code, cur.cols, cur.grain)


def stg_attach(g: G, side: Rel):
    """join a side rel (grain id) back onto the current rel by id"""
    r, cur = g.r, g.cur
    add = [n for n, k in side.cols if n != "id" and n not in cur.names()]
    if not add:
        raise ValueError("nothing to attach")
    name = g.nm(r.choice([f"{singular(cur.name)}_plus_{side.name}", f"joined_{side.name}", "combined"]))
    sql = ("SELECT a.*,\n       " + ",\n       ".join(f"j.{x}" for x in add) +
           f"\nFROM {cur.name} a\nLEFT JOIN {side.name} j\n  ON j.id = a.id")
    code = pyexpr_chain(f'{cur.name}.alias("a")', [f'.join({side.name}.alias("j"), F.col("j.id") == F.col("a.id"), "left")',
                                                   pysel(['"a.*"'] + [f'F.col("j.{x}")' for x in add])])
    return g.add(name, sql, code, cur.cols + [(x, side.kind(x)) for x in add], cur.grain)


def stg_lookback(g: G, base: Rel):
    r, cur = g.r, g.cur
    cand = [n for n, k in base.cols if k in SCALAR and n not in cur.names()]
    if not cand:
        raise ValueError("nothing to look back")
    add = r.sample(cand, min(len(cand), r.randint(1, 2)))
    name = g.nm(r.choice([f"{singular(cur.name)}_with_details", "with_details", f"{cur.name}_full"]))
    sql = ("SELECT a.*,\n       " + ",\n       ".join(f"b.{x}" for x in add) +
           f"\nFROM {cur.name} a\nJOIN {base.name} b\n  ON b.id = a.id")
    code = pyexpr_chain(f'{cur.name}.alias("a")', [f'.join({base.name}.alias("b"), F.col("b.id") == F.col("a.id"), "inner")',
                                                   pysel(['"a.*"'] + [f'F.col("b.{x}")' for x in add])])
    return g.add(name, sql, code, cur.cols + [(x, base.kind(x)) for x in add], cur.grain)


def stg_dedup(g: G):
    c, r, cur = g.c, g.r, g.cur
    g.uses_window = True
    parts = [x for x in cur.of("cat") if x not in cur.grain or len(cur.grain) > 1]
    nums = cur.of("int", "dbl", "dec", "big")
    if not parts or not nums:
        raise ValueError("no partition / order column")
    p, x = r.choice(parts), r.choice(nums)
    k = r.choice([1, 2, 3])
    rest = [y for y in cur.grain if y != p]
    w = g.nm(f"w_top_{p}")
    name = g.nm(r.choice([f"top_{k}_per_{p}", f"best_per_{p}", f"{singular(cur.name)}_top"]))
    sql = (f"SELECT {', '.join(cur.names())}\nFROM (\n    SELECT *,\n           ROW_NUMBER() OVER (PARTITION BY {p} ORDER BY "
           f"{', '.join([f'{x} DESC'] + rest)}) AS rn\n    FROM {cur.name}\n) ranked\nWHERE rn <= {k}")
    pre = f'{w} = Window.partitionBy("{p}").orderBy(' + ", ".join([f'F.col("{x}").desc()'] + [q(y) for y in rest]) + ")"
    code = pyexpr_chain(cur.name, [f'.withColumn("rn", F.row_number().over({w}))', f'.filter(F.col("rn") <= {k})',
                                   '.drop("rn")'])
    return g.add(name, sql, code, cur.cols, cur.grain, pre=pre)


def stg_union(g: G):
    """UNION ALL (or UNION) of two disjoint filters. SQL set operations match columns by POSITION, so the reference
    uses `.union(...)`; q9h learned `.unionByName(...)` here even though the names line up, and then failed holdout031
    (`SELECT city ... UNION SELECT hospital ...`) with an AnalysisException. Half the pairs rename 1-2 columns of the
    right branch: positional union is then the only correct form (unionByName errors or picks the wrong values)."""
    c, r, cur = g.c, g.r, g.cur
    nums = cur.of("int", "dbl", "big")
    if not nums:
        raise ValueError("no numeric")
    x = r.choice(nums)
    seg = g.colname(r.choice(["segment", "bucket", "tier"]))
    th = r.randint(1, 20)
    hi, lo = r.choice([("high", "low"), ("top", "rest"), ("large", "small")])
    cols = [n for n, k in cur.cols if k not in COMPLEX and k != "arrc"]
    name = g.nm(r.choice(["segmented", f"{cur.name}_segments", "split_rows"]))
    distinct = r.random() < 0.35
    right = {}
    if r.random() < 0.5:
        for y in r.sample(cols, r.randint(1, min(2, len(cols)))):
            z = f"{y}_b"
            while z in cols or z in right.values():
                z += "_x"
            right[y] = z
    sel2_items = [f'F.lit({q(lo)}).alias("{seg}")'] + [
        f'F.col({q(y)}).alias({q(right[y])})' if y in right else q(y) for y in cols]
    sql_right = [f"{y} AS {right[y]}" if y in right else y for y in cols]
    sql = (f"SELECT {sq(hi)} AS {seg}, {', '.join(cols)}\nFROM {cur.name}\nWHERE {x} >= {th}\n"
           f"{'UNION' if distinct else 'UNION ALL'}\n"
           f"SELECT {sq(lo)} AS {seg}, {', '.join(sql_right)}\nFROM {cur.name}\nWHERE {x} < {th} OR {x} IS NULL")
    sel = pysel([f'F.lit({q(hi)}).alias("{seg}")'] + [q(y) for y in cols])
    sel2 = pysel(sel2_items)
    code = (f"(\n    {cur.name}\n    .filter(F.col(\"{x}\") >= {th})\n    {sel}\n    .union(\n        {cur.name}\n"
            f"        .filter((F.col(\"{x}\") < {th}) | F.col(\"{x}\").isNull())\n        " + sel2.replace("\n", "\n    ") +
            "\n    )" + (".distinct()" if distinct else "") + "\n)")
    kinds = dict(cur.cols)
    return g.add(name, sql, code, [(seg, "cat")] + [(y, kinds[y]) for y in cols], cur.grain + [seg])


# ---------------------------------------------------------------------------------------------------------------
# chains
# ---------------------------------------------------------------------------------------------------------------
def chain_long(g: G):
    r, c = g.r, g.c
    base = stg_base(g, r.randint(2, 5), keep_complex=True)
    side = stg_json(g, base) if r.random() < 0.45 else None
    if r.random() < 0.3:
        stg_map(g)
    if r.random() < 0.6:
        stg_explode(g)
        if r.random() < 0.4:
            stg_window(g)
        keys = ["id"] + ([c.cat1] if c.cat1 in g.cur.names() else [])
        stg_agg(g, keys, r.choice([f"per_{singular(c.T.name)}", "per_id", f"{singular(c.T.name)}_totals"]))
        g.cur.grain = ["id"]
    for f in r.sample(["child", "semi", "look", "attach"], r.randint(1, 3)):
        if f == "child":
            stg_child(g)
        elif f == "semi":
            stg_semi(g)
        elif f == "look" and g.cur is not base:
            stg_lookback(g, base)
        elif f == "attach" and side is not None:
            stg_attach(g, side)
            side = None
    if side is not None:
        stg_attach(g, side)
    if r.random() < 0.55:
        cats = [x for x in g.cur.of("cat") if x != "id"]
        keys = r.sample(cats, min(len(cats), r.choice([1, 1, 2])))
        if keys:
            stg_agg(g, keys, r.choice([f"by_{keys[0]}", f"{keys[0]}_summary", "rollup"]))
    stg_window(g)
    tail = r.random()
    if tail < 0.3:
        stg_dedup(g)
    elif tail < 0.5:
        stg_union(g)


def chain_literals(g: G):
    r, c = g.r, g.c
    base = stg_base(g, r.randint(5, 8), keep_complex=r.random() < 0.6)
    if c.js in base.names() and r.random() < 0.7:
        side = stg_json(g, base)
        stg_attach(g, side)
    x = r.random()
    if x < 0.4:
        cats = [y for y in g.cur.of("cat")]
        stg_agg(g, r.sample(cats, 1), "summary")
    elif x < 0.75:
        stg_window(g)


def finish(g: G):
    cur = g.cur
    cols = [n for n, k in cur.cols if k not in COMPLEX and k != "st"]
    sql = ("WITH " + ",\n".join(f"{n} AS (\n{ind(s)}\n)" for n, s in g.ctes) + "\nSELECT " + ",\n       ".join(cols) +
           f"\nFROM {cur.name}\nORDER BY {', '.join(cur.grain)}")
    imp = nv.IMPW if (g.uses_window or any("Window" in x for x in g.code)) else nv.IMP
    code = (imp + "\n" + "\n\n".join(g.code) + "\n\nresult = (\n    " + cur.name + "\n    " +
            pysel([q(x) for x in cols]) + "\n    .orderBy(" + ", ".join(q(x) for x in cur.grain) + ")\n)")
    return sql, code, list(cur.grain)


FAMILIES = {"longpipe": (chain_long, 2), "literals": (chain_literals, 1)}


def make(seed: str, family: str, domain: str):
    c = Ctx(random.Random(seed), domain)
    g = G(c, literal=family == "literals")
    FAMILIES[family][0](g)
    sql, code, order = finish(g)
    if not c.up:
        sql = low_kw(sql)
    compile(code, "<pyspark>", "exec")
    return {"family": family, "domain": domain, "sql": sql, "code": code, "order_cols": order,
            "tables": {c.T.name: c.T.sql(), c.C.name: c.C.sql()}, "n_ctes": len(g.ctes)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=7000)
    ap.add_argument("--seed", type=int, default=21)
    ap.add_argument("--out", default=str(HERE / "raw" / "cands.jsonl"))
    ap.add_argument("--prefix", default="lv")
    ap.add_argument("--family", choices=list(FAMILIES), help="only this family (e.g. the dev_long set)")
    a = ap.parse_args()
    rng = random.Random(a.seed)
    names = [a.family] if a.family else list(FAMILIES)
    weights = [FAMILIES[n][1] for n in names]
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    n_ok, errs, i = 0, {}, 0
    with open(out, "w") as f:
        while n_ok < a.n:
            i += 1
            fam = rng.choices(names, weights)[0]
            dom = rng.choice(nv.TRAIN_DOMAINS)
            try:
                rec = make(f"{a.seed}-{i}", fam, dom)
            except Exception as e:  # noqa: BLE001
                k = f"{fam}:{type(e).__name__}"
                errs[k] = errs.get(k, 0) + 1
                if errs[k] <= 2:
                    print(f"gen error {k}: {e}")
                continue
            f.write(json.dumps({"id": f"{a.prefix}{i:06d}", **rec}) + "\n")
            n_ok += 1
    print(f"{n_ok} candidates -> {out}; generator errors {errs}")


if __name__ == "__main__":
    main()
