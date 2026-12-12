# q9r6 — schema-anchored follow-up ORPO round (2026-12-11 → 12-12) — **q9r6w32-q4 promoted to `latest`**

Follow-up to [`q9r5`](../q9r5/README.md). `q9r5` eliminated all four targeted syntax/API traps (`||`, `0L`, `F.timestampdiff`,
`pivot()`) and lifted `dev_long` from 60 → 94/100, but drifted −2 on `schema_shift` (192 → 190) because `q9i/replay.jsonl`
lacked dedicated `schema_v15` / `complex_v16` / `targeted_v13` replay. `q9r6` fixes that directly.

## Method

1. **Schema-enriched replay (`build_replay.py` → `replay.jsonl`, 5,000 lines, 0 eval leaks, 0 held-out domains):**
   - `2,400` from `q9i/replay.jsonl` (corrected `long_v21` + `data_q9g`)
   - `1,200` from `schema_v15/data/train.jsonl` (30 synthetic training domains only)
   - `1,000` from `complex_v16/data/train.jsonl` (complex queries on 30 synthetic training domains)
   - `400` from `targeted_v13/data/train.jsonl` (scalar subqueries)
2. **On-policy self-play collection (`build_pool.py` + `collect_shift.py` + `collect.sh`):**
   - 360 training-domain queries (`160 schema_v15` + `160 complex_v16` + `40 targeted_v13`), evaluated on temporary
     `q9r5w30-q4` → **7 greedy failures** (6 train × 2 + 1 valid); temporary tag/GGUF deleted immediately after.
3. **ORPO dataset (`data_q9r6/`) & gentle polish (`train.sh`):**
   - **367 train / 69 valid** preference pairs: `12` upweighted `q9r6` schema/complex/scalar pairs + `140` balanced
     `q9r5` trap pairs + all `215` `data_q9r3` pairs.
   - `pref_q35.py` continuing `adapters_q9r5` → `adapters_q9r6`: 1,400 micro-batches (`734` pref + `666` schema-enriched
     replay), `lr 2e-6 → 2e-7`, `max-tokens 3400`, 2 h 33 m, 0 restarts; final val `nll_chosen 0.0031`, `margin 6.30`,
     `acc 97.1%`.
4. **Fast-fail blend screen (`screen.sh`):**
   - Weights `0.24–0.32` blended with `adapters_q9h_init`, gated on `holdout ≥ 61` → `v12 ≥ 248` → `fixed ≥ 148` →
     **`schema_shift ≥ 191`** → (`v4`, `dev_long`, `harness_v2`).

## Screening results

| Tag | Hold-out (62) | v4 (25) | Fixed (150) | v12 (250) | `schema_shift` (200) | `dev_long` (100) | Harness v2 (50, strict) |
| --- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `q9r3w24-q4` *(prev live)* | 61 | 21 | 149 | 249 | 192 | 60 | 10 |
| `q9r6w24-q4` / `w26-q4` | 60 *(dropped)* | — | — | — | — | — | — |
| `q9r6w28-q4` | 61 | 20 | 149 | 248 | **191** | 79 | **12** |
| `q9r6w30-q4` | 61 | — | **150** | **249** | 189 *(dropped)* | — | — |
| **`q9r6w32-q4`** | **61** | **21** | **150** | **249** | **191** | **95** | 9 |

## Full 12-set evaluation (`q9r6w32-q4` promoted)

| Set | `q9gm-q4` | `q9r3w24-q4` (rollback) | `q9r5w30-q4` | **`q9r6w32-q4` (`latest`)** |
| --- | :---: | :---: | :---: | :---: |
| Hold-out (62) | 61 | 61 | 61 | **61** |
| v4 (25) | 20 | 21 | 21 | **21** |
| Fixed (150) | 149 | 149 | 149 | **150** (100%) |
| `dev_short` (100) | 95 | 95 | 97 | **96** |
| `dev_long` (100) | 22 | 60 | 94 | **95** (+35, record) |
| Harness v2 (50, strict) | 8 | 10 | 10 | 9 |
| Harness v1 (21) | 6 | 8 | 7 | **8** |
| Real queries (4) | 0 | 0 | 0 | 0 |
| `complex_v8` (100) | 98 | 100 | 99 | **100** (100%) |
| `IN` / `NOT IN` (50) | 50 | 50 | 50 | **50** (100%) |
| targeted v11 / v12 / v13 / v14 | 297 / 249 / 150 / 200 | 299 / 249 / 150 / 200 | 300 / 249 / 149 / 200 | **300** / **249** / **150** / **200** |
| `schema_shift` (200) | 187 | 192 | 190 | **191** |
| `complex_shift` (150) | 135 | 136 | 135 | **136** |
| `realstyle` (74) | 0 | 1 (syn 54.1%) | 1 (syn 59.5%) | **1** (syn **63.5%**) |
| `star_probe` (30) | — | 29 | 29 | **29** (0 loops) |
| **Failures, all sets** | 115 | 103 | 107 | **102** (all-time low) |
| **Name slips** | 34 | 29 | 29 | 31 |

### Targeted trap diagnostics (`q9r3w24-q4` → `q9r6w32-q4`)

- `dev_long` `||` SQL concat errors: **21 → 0** (`dev_long` 60 → **95/100**)
- `realstyle` `F.timestampdiff` hallucinations: **10 → 1** (syntax **40/74 → 47/74**, runs 3/74 → 4/74)
- `harness_v2` `0L`/`1L` literal syntax errors: **2 → 0**
- `harness_v2` `GroupedData.pivot()` varargs TypeErrors: **2 → 0**

## Promotion & cleanup (2026-12-12)

`q9r6w32-q4` is **clean** (no eval set more than 1 below `q9r3w24-q4`; six sets at 100%: `fixed`, `complex_v8`,
`inlist`, `v11`, `v13`, `v14`; 0 loops on `star_probe`) and **better** (all-time low **102** failures vs. 103,
`dev_long` **95** vs. 60, `dev_short` **96** vs. 95, `realstyle` syntax **63.5%** vs. 54.1%).

- **Promoted 2026-12-12 ~17:48 Bangkok:**
  - `ollama cp sql2pyspark:q9r6w32-q4 sql2pyspark:latest` (id `72e267487c4b`).
  - Root `sql2pyspark-q4.gguf` updated to `q9r6w32-q4` (SHA-256 `9a0a0000303a…`); `sql2pyspark.gguf` stays `v18a` Q8_0.
  - Rollback: `ollama cp sql2pyspark:q9r3w24-q4 sql2pyspark:latest` + copy `variants/gguf/q9r3w24-q4.gguf` to root.
  - Checks: live conversion 4.3 s, `done_reason=stop`, no `<think>` leak, valid AST; app health 200; AppTest 7/7 PASS.
- **Cleanup:** deleted the 4 unpromoted Ollama tags (`q9r6w24-q4`..`q9r6w30-q4`), their GGUFs, blend adapters, and
  mid-run checkpoints in `adapters_q9r6/`. Kept `adapters_q9r6/adapters.safetensors`, promoted combined adapter
  `q9r6/adapters_q9r6w32-q4/`, `variants/gguf/q9r6w32-q4.gguf`, `data_q9r6/`, scripts, logs, and all eval results.
