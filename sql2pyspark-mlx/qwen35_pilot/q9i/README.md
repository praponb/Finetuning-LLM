# q9i — quick fix round for q9h's two hold-out misses (2026-12-05)

Item #2 from `PENDING_ITEMS.md`: fix the `long_v21` generator so `UNION` becomes `.union` instead of always
`unionByName`, then retrain or reblend q9h. The owner chose the **quick fix round first**, with the full q9h2 retrain
only as fallback, and pre-approved while away:
- auto-promote only if a candidate is **clean** (no set more than 1 below q9gm) **and better** (harness v2 ≥ 10/50 and
  real-style ≥ 1/74 or `dev_long` ≥ +10, failures ≤ 120);
- if the quick fix fails: other blend weights, up to 2 more targeted rounds, then the full q9h2 retrain (~24 h);
- one commit on `b_pbv_main` + PR to `main`, not merged.

**Result:** **q9iw20-q4** (0.80 q9gm + 0.20 q9i) passes the quick gate at hold-out **61/62** (only the q9gm-baseline
holdout032 miss), with v4 22/25, fixed 148/150, `dev_long` **52/100** (q9gm 22) and harness v2 **11/50** (q9gm 8).
Both target hold-out cases are fixed. The full evals are **better** than q9gm (failures 109 vs. 115, harness v1 9 vs.
6, real-style 1 vs. 0) but **not clean**: v12 held-out drops 2 (247/250 vs. 249/250), one more than the ±1 tolerance,
so **q9gm-q4 stays `latest`** (owner rule applied strictly; no promotion while the owner was away).

## Why q9h missed 031 and 041

| Hold-out query | Failure in every q9h blend | Cause |
| --- | --- | --- |
| holdout031 (`SELECT city … UNION SELECT hospital …`) | `AnalysisException: Cannot resolve column name "city" among (hospital)` | the model answered `.unionByName`; SQL `UNION` matches by **position**, and the two sides have different column names |
| holdout041 (pct of total, `SUM(SUM(x)) OVER ()`) | `TypeError / SyntaxError` from one extra `)` | deep nested expression written with `Window.partitionBy()` inline |

The generator bias was measured in `data_q9h`: 798 lines with `UNION ALL`, **721** using `.unionByName` vs **77**
using `.union` (`data_q9g`: 135 vs 205). A union-only fix reaches at most 60/62, so 041 (a bracket slip) had to be
fixed too; that is why this is an ORPO self-play round, not just regenerated data.

## Steps

1. **Generator fix** — [`long_v21/generate.py`](../../long_v21/generate.py) `stg_union`:
   - `UNION ALL` → `.union(...)`; 35% of pairs use `UNION` → `.union(...).distinct()`.
   - 50% of pairs rename 1–2 columns of the right branch, so `unionByName` errors and positional `.union` is the only
     correct form (the holdout031 shape).
   - Spot check (200 longpipe): 160 verified, 23 `UNION` pairs (20 with renamed right branch), **0 `unionByName`**.
   - Full rebuild: 5,950/7,000 verified (longpipe 3,318 / literals 2,632, same counts as q9h); 460 `UNION` pairs,
     167 distinct, 394 renamed, **0 `unionByName`**.
2. **Fix pool** — [`../selfplay/fix_gen.py`](../selfplay/fix_gen.py) → [`../selfplay/fix_pool.jsonl`](../selfplay/fix_pool.jsonl).
   400 short, Spark-verified prompts on classic **training** tables (eval tables never appear):
   - 260 positional `UNION` (155 distinct / 105 ALL, 223 different column names);
   - 140 pct-of-total windows (`SUM(SUM(x)) OVER ()`), 80 with a parent↔child join like holdout041.
3. **Self-play** — [`collect.sh`](collect.sh) rebuilt `sql2pyspark:q9h-q4` from `adapters_q9h`
   ([`export_q9h.sh`](export_q9h.sh), deleted tag) and collected greedy answers (temperature 0, seed 0):

   | Shape | Failed |
   | --- | --- |
   | union_pos | 223 / 260 |
   | union_distinct | 145 / 155 |
   | union_all | 78 / 105 |
   | share_join | 80 / 80 |
   | share_single | 60 / 60 |

   Failure types: `name` 297 (the `unionByName` AnalysisException), `py_error` 59 (the nested-quote / extra-paren
   slip), `columns` 7. → `data_q9i`: **327 train / 36 valid** preference pairs (chosen = the verified reference).
4. **ORPO round** — [`train.sh`](train.sh), [`pref.log`](pref.log), replay [`q9i/replay.jsonl`](replay.jsonl) =
   1,600 corrected long_v21 pairs (≤ 2,600 tokens) + 3,400 `data_q9g` lines.
   - From `adapters_q9h` (rank 192, scale 10, 16 layers), 1,200 micro-batches = 654 preference (327 × 2 epochs) +
     546 replay; lr 3e-6 → 3e-7, λ 0.1, 3,200 tokens.
   - Memory test peak 12.0 GB; training peak 14.06 GB, no Metal restarts, 4.6 s/it.
   - Val at start: margin −3.49, acc 0.0 (the model preferred its wrong answers). At end: **acc 36/36, margin +7.38**.
5. **Blends and gate** — [`mk.sh`](mk.sh), [`gate.sh`](gate.sh). `q9iwXX-q4` = combine_adapters of
   `adapters_q9h_init` (exact q9gm, weight 1−w) and `adapters_q9i` (w); adapter-space concatenation equals the
   `avg_weights` merge of the fused models (same base and scale).

| Candidate | Hold-out (62) | Failing cases |
| --- | --- | --- |
| q9iw10-q4 | 60 | 032, 041 |
| **q9iw20-q4** | **61** | **032 only** |
| q9iw35-q4 | 60 | 032, 058 |
| q9iw50-q4 | 60 | 032, 058 |

Quick gate for **q9iw20-q4** (thresholds: loops 0, hold-out ≥ 61, v4 ≥ 20, fixed ≥ 145):

| Model | Star probe | Loops | Hold-out | v4 | Fixed | Dev | dev_long | Harness v2 | Gate |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| q9gm-q4 (`latest`) | 28 | 0 | 61 | 20 | 149 | 95 | 22 | 8 | pass |
| **q9iw20-q4** | 28 | 0 | **61** | **22** | 148 | 95 | **52** | **11** | **PASS** |

Actual replies now correct:
- holdout031 → `.select("city").union(df_doctors…select("hospital")).distinct()`
- holdout041 → `F.round(100.0 * F.col("total_fee") / F.sum("total_fee").over(Window.partitionBy()), 2)`

## Full evals (12 sets)

`zsh qwen35_pilot/q9i/full_evals.sh q9iw20-q4`, 2026-12-05 20:07 → 2026-12-06 01:09 Bangkok

| Set | q9gm-q4 (`latest`) | q9iw20-q4 | Δ |
| --- | --- | --- | --- |
| Hold-out (62) | 61 | 61 | 0 |
| v4 hold-out (25) | 20 | **22** | +2 |
| Fixed (150) | 149 | 148 | −1 |
| Dev (100) | 95 | 95 | 0 |
| dev_long (100) | 22 | **52** | **+30** |
| Harness v2 (50) | 8 | **11** | +3 |
| Harness v1 (21) | 6 | **9** | +3 |
| complex_v8 (100) | 98 | **99** | +1 |
| complex-shift (150) | 135 | **137** | +2 |
| schema-shift (200) | 187 | **190** | +3 |
| targeted v11 / v12 (300 / 250) | 297 / 249 | 297 / **247** | 0 / **−2** |
| targeted v13 / v14 (150 / 200) | 150 / 200 | 150 / 200 | 0 |
| `IN` / `NOT IN` (50) | 50 | 50 | 0 |
| Real queries (4) / real-style (74) | 0 / 0 | 0 / **1** | +1 |
| **Failures, all sets** (name slips) | 115 (34) | **109** (37) | **−6** |

The v12 misses: `exc00480` (unresolved `oi`.`unit_price`), `exc00389` (also fails on q9gm), `exa00065` (2 rows vs.
0). `fixed` is one below q9gm (the allowed tolerance); v12 is two below, so the **clean** condition fails even though
the candidate is better everywhere that matters. **Not promoted** — and superseded by the three targeted rounds
q9i2 → q9r3, which ended in the **q9r3w24-q4 promotion** (see [`../q9r1/README.md`](../q9r1/README.md)). The q9i
adapter (`adapters_q9i/`, rank 192) is kept; the q9iw20 blend adapter, GGUF and tag were removed in the 2026-12-09
cleanup.

## Files

| File | What |
| --- | --- |
| `export_q9h.sh` | rebuild `sql2pyspark:q9h-q4` from `adapters_q9h` (tag deleted 11-29) |
| `collect.sh`, `collect.log` | self-play on the fix pool + `make_pref` → `data_q9i` |
| `build_replay.py`, `replay.jsonl` | ORPO replay mix (corrected long pairs + data_q9g) |
| `train.sh`, `pref.log` | the 1,200-iteration ORPO round |
| `mk.sh` | blend adapters → fuse → f16 → Q4_K_M → Ollama tag |
| `gate.sh` | q9h quick gate (star, hold-out, v4, fixed, dev, harness v2, dev_long) |
| `full_evals.sh` | 12-set full evals + name slips |
| `adapters_q9iw20-q4/` | rank-384 combined adapter (git-ignored; removed in the 2026-12-09 cleanup) |
| `../../selfplay/fix_gen.py`, `fix_pool.jsonl` | the 400-prompt self-play pool |
| `../../long_v21/generate.py` | fixed `stg_union` |
