# q9r5 — targeted trap self-play ORPO round (2026-12-10 → 12-11) — not promoted (`q9r3w24-q4` stays `latest`)

Free ($0 API) targeted self-play ORPO round designed directly from `q9r3w24-q4`'s recurring failure clusters on
`dev_long`, `harness_suite_v2`, `realstyle`, `holdout_v4`, and `schema/complex-shift`.

## Method

1. **Synthetic trap pool (`gen_traps.py` + `nested_v20/verify.py` + `build_pool.py`):**
   - 500 fresh candidates across 8 targeted trap families on the 30 training domains of `schema_v15/synth_catalog.py`
     (never the 5 held-out domains, never the 13 suite tables, and strictly excluding every eval SQL):
     `concat_pipe` (`||` → `F.concat`), `sql_literals_null` (`0L`/`1L`, `CAST(NULL AS ...)`, `DATE` + `SEQUENCE`),
     `try_cast_tsdiff` (`TRY_CAST`, `TIMESTAMPDIFF` inside pure SQL `F.expr`, 2-arg `NULLIF`), `hof_aggregate`
     (`AGGREGATE` with bigint / `DECIMAL(12,2)` accumulators), `pivot_gsets` (`PIVOT` list form + rename,
     `GROUPING SETS`), `json_multiline` (wide 6-field `FROM_JSON` + `GET_JSON_OBJECT`), `long_col_names` (3–4 word
     unseen column names), and fresh `long_v21` multi-CTE chains (`seed 2095`).
   - Type-strict PySpark verification (`compare_harness.compare_one` + `verify_pairs.compare` with `order_cols`):
     **484 / 500** passed with **0 mismatches** (`0 eval_overlap`) → balanced pool of **382** queries (`pool.jsonl`).
2. **Self-play failure collection (`collect_traps.py` on `sql2pyspark:q9r3w24-q4`):**
   - **273 / 382 greedy failures** (71.5%): `concat_pipe` 45/45, `hof_aggregate` 45/45, `json_multiline` 45/45,
     `try_cast_tsdiff` 45/45, `sql_literals_null` 44/45, `pivot_gsets` 22/45, `long_longpipe` 16/38, `long_literals`
     11/29, `long_col_names` 0/45.
3. **ORPO dataset (`data_q9r5/`) & training (`train.sh`):**
   - **387 train / 68 valid** preference pairs: 172 new trap pairs (capped at 25/family) + all 215 kept `data_q9r3`
     train pairs (and 41 valid pairs).
   - `pref_q35.py` continuing `adapters_q9r3` → `adapters_q9r5`: 1,500 micro-batches (`774` preference + `726` SFT
     replay from `q9i/replay.jsonl`), `lr 3e-6 → 3e-7`, `max-tokens 3400`, 3 h 0 m, 0 restarts, peak 18.03 GB.
   - Validation preference accuracy: **66.2% → 100.0%** (`nll_chosen 0.0655 → 0.0032`, `margin 3.41 → 6.67`).
4. **Blend & screen (`mk.sh`, `screen.sh`):**
   - Blended `adapters_q9r5` with `adapters_q9h_init` (exact `q9gm` base) across weights `0.22–0.30`.

## Screening results (all 5 weights passed the core gate)

| Tag | Hold-out (62) | v4 (25) | Fixed (150) | v12 (250) | dev_long (100) | harness_v2 (50) | hv2 strict |
| --- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `q9r3w24-q4` *(live)* | 61 | 21 | 149 | 249 | 60 | 10 | 10 |
| `q9r5w22-q4` | 61 | 21 | 149 | 249 | 60 | 9 | 9 |
| `q9r5w24-q4` | 61 | 21 | 148 | 248 | 70 | **13** | **13** |
| `q9r5w26-q4` | 61 | 21 | 149 | 248 | 79 | 10 | 10 |
| `q9r5w28-q4` | 61 | 21 | 149 | 248 | 90 | 10 | 10 |
| **`q9r5w30-q4`** | **61** | **21** | **149** | **249** | **94** | **10** | **10** |

## Full 12-set evaluation (`q9r5w30-q4` vs. `q9r3w24-q4` & `q9gm-q4`)

| Set | `q9gm-q4` | `q9r3w24-q4` (`latest`) | `q9r5w30-q4` |
| --- | :---: | :---: | :---: |
| Hold-out (62) | 61 | 61 | 61 |
| v4 (25) | 20 | 21 | 21 |
| Fixed (150) | 149 | 149 | 149 |
| `dev_short` (100) | 95 | 95 | **97** |
| `dev_long` (100) | 22 | 60 | **94** |
| Harness v2 (50, type-strict) | 8 | 10 | 10 (`q9r5w24`: **13**) |
| Harness v1 (21) | 6 | **8** | 7 |
| Real queries (4) | 0 | 0 | 0 |
| `complex_v8` (100) | 98 | **100** | 99 |
| `IN` / `NOT IN` (50) | 50 | 50 | 50 |
| targeted v11 / v12 / v13 / v14 | 297 / 249 / 150 / 200 | 299 / 249 / 150 / 200 | **300** / 249 / 149 / 200 |
| `schema_shift` (200) | 187 | **192** | 190 |
| `complex_shift` (150) | 135 | **136** | 135 |
| `realstyle` (74) | 0 | 1 | 1 (syntax 59.5% vs. 54.1%) |
| `star_probe` (30) | — | 29 | 29 (0 loops) |
| **Failures, all sets** | 115 | **103** | 107 |
| **Name slips** | 34 | **29** | **29** |

### Targeted trap diagnostics (`q9r3w24-q4` → `q9r5w30-q4`)

- `dev_long` `||` SQL concat failures: **21 → 0** (`dev_long` 60 → 94/100)
- `realstyle` `F.timestampdiff` hallucinations: **10 → 1** (syntax 40/74 → 44/74, runs 3/74 → 4/74)
- `harness_v2` `0L`/`1L` literal syntax errors: **2 → 0**
- `harness_v2` `GroupedData.pivot()` varargs TypeErrors: **2 → 0**

## Verdict & cleanup

**Not promoted (`q9r3w24-q4` stays `sql2pyspark:latest`).** Although `q9r5w30-q4` eliminated all four targeted
syntax/API traps (`dev_long` +34, `dev_short` +2, `v11` 300/300) and `q9r5w24-q4` reached a new all-time high of
**13/50** strict on Harness v2, `q9r5w30-q4` lost 2 on `schema_shift` (192 → 190, breaking the ±1 clean tolerance)
and increased all-set failures from 103 → 107.

Cleaned up after close-out (2026-12-11): deleted the 5 unpromoted candidate GGUFs + Ollama tags (`q9r5w22-q4` ..
`q9r5w30-q4`), intermediate blend adapters, mid-run checkpoints in `adapters_q9r5/`, and raw candidate files. Kept:
`adapters_q9r5/adapters.safetensors`, `data_q9r5/`, scripts, `pool.jsonl`, `raw_q9r3w24.jsonl`, `pref.log`, and all
`eval/results/` JSONs.
