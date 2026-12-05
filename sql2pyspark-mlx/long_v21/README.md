# long_v21 — free long multi-CTE + literal-dense training pairs (q9h round, 2026-11-27)

The live model q9gm-q4 fails most long test queries before their results can be compared:
- **Harness v2 Part 2:** 2/29.
- **Real-style:** 0/74. These queries have 4–8 CTEs; the SQL is ~4,600 characters on average.

The q9gm failures (from the result files) are of two kinds:
1. **Long queries fall apart:** CTE DataFrames are never defined (`NameError`), brackets / indentation break after
   line ~30, and columns don't resolve.
2. **Quote / bracket slips:** the closing quote is dropped when a string ends in `)`:
   - `.cast("decimal(12,2))`
   - `F.col("get_json_object(x, '$.a'))`
   - long `from_json` schema strings

   The model also writes the wrong idiom `F.col("<sql expression>")`.

The nested_v20 template pairs of the q9g round were short single statements. This folder builds **long** training
pairs for the same forms, free of charge (no Kimi API).

- `generate.py` reuses `nested_v20/generate.py` (typed `SELECT CAST(..) .. FROM VALUES` tables, the 30 training
  domains, never the held-out domains / the 13 suite tables). It has two families:
  - **`longpipe`**: 4–9 chained CTEs. Each CTE becomes a PySpark DataFrame **of the same name** in the code. Stages:
    - base filter + derived literal columns
    - JSON (`FROM_JSON` with a long schema, written as implicit string concatenation when > 60 characters, plus
      `GET_JSON_OBJECT` + `CAST`)
    - map lookups
    - `POSEXPLODE[_OUTER]`
    - grouped aggregates
    - window ranking / running totals / share / `LAG` with named windows
    - child stats + `LEFT JOIN`
    - `EXISTS` / `NOT EXISTS` → `left_semi` / `left_anti`
    - attach / look-back joins
    - `ROW_NUMBER` dedup
    - `UNION [ALL]` → positional `.union(...)` (fixed 2026-12-05)
    - a final `SELECT` + `ORDER BY`

    About half of the SQL is lowercase.
  - **`literals`**: 2–4 CTEs with 5–8 derived columns dense in the shapes the model breaks:
    - `.cast("decimal(p,s)")` and other strings ending in `)`
    - JSON paths and schemas
    - quotes, regexes and `LIKE` patterns
- Every pair is checked twice:
  - The code must `compile()`.
  - `nested_v20/verify.py` (type-strict `compare_harness.compare_one` + the `ORDER BY` order check) must pass.
- A Spark detail the check caught: SQL types a decimal literal by its digits (`0.95` is `DECIMAL(2,2)`, `1.10` is
  `DECIMAL(3,2)`), so the PySpark side needs `F.lit(x).cast("decimal(p,2)")` to get the same result type.

```bash
cd sql2pyspark-mlx
zsh long_v21/build.sh        # 7,000 candidates (seed 21) + 180 dev candidates (seed 777), verify with 3 workers
```

## Run (2026-11-27)

| | |
| --- | --- |
| Candidates / kept | 7,000 / **5,950** (85%). `longpipe` 3,318 / 4,190, `literals` 2,632 / 2,810. Dropped: 600 result row counts outside 2–60, 447 all-NULL columns, 3 SQL errors. **0** mismatches. |
| Dev set `dev_long.jsonl` | 100 verified `longpipe` pairs from their own seed (777), never trained. They are in the `realstyle_v19` cases layout and are scored with `realstyle_v19/eval_realstyle.py --set long_v21/dev_long.jsonl`. They are used only to compare candidates. |
| Used in `data_q9h` | 3,000 `longpipe` + 1,500 `literals` train, 100 valid. Leakage 0. Spark spot re-check 200/200. Median 1,755 Qwen tokens per pair, max 3,749. |

## What it did (see [`../qwen35_pilot/q9h/README.md`](../qwen35_pilot/q9h/README.md))

- **Gain on its own form:** q9h learned this form almost completely. `dev_long` went from 22/100 (q9gm-q4) to **94/100**
  (q9h-q4).
- **Little transfer:** harness v2 reached 10/50 at best, against 8 before.
- **Hold-out dropped:** it fell to 56–59 of 62, below the promotion rule, so nothing was promoted.
- **Fixed 2026-12-05 (q9i):** every `UNION ALL` stage used to be written with `unionByName`. That raised its share of
  the union lines in the training mix from 40% to 87%, and the q9h models then wrote `unionByName` for a plain
  `UNION` whose two sides have different column names (hold-out case 31), which fails. `stg_union` now writes
  positional `.union(...)`; 35% of pairs use `UNION` (distinct) and half rename 1–2 right-branch columns, so
  `unionByName` is not even a correct answer there. Rebuild: 5,950/7,000 verified, 460 UNION pairs, **0
  `unionByName`**. Together with a self-play ORPO round this fixed both q9h hold-out misses (031 and 041); see
  [`../qwen35_pilot/q9i/`](../qwen35_pilot/q9i/README.md).

Outputs in `raw/` are git-ignored. The mix is built by `qwen35_pilot/polishmix/build_q9h.py`.
