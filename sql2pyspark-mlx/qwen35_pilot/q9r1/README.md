# q9i2 → q9r3 — three targeted rounds (2026-12-06 → 12-09) and the q9r3w24 promotion

After the q9i round fixed q9h's hold-out031 (`UNION`) and holdout041 (bracket slip), the last blocker was the v12
held-out set (247/250 vs. q9gm 249): the model pushed correlated predicates into the right-side `.filter()` before a
semi join and duplicated an inner `IN`-list into the join. The weight sweep (0.14–0.28), the full q9h2 retrain on the
corrected long_v21 data, and a first targeted round (q9i2) all failed the full promotion rule — q9i2 reached
hold-out 61 / v12 249 but fixed fell to 147. The owner then asked for **three targeted fix rounds**, run all three,
keep the best, and promote it.

## Method (same for each round)

1. **Fresh self-play pool**: `generate_dataset.py` (classic CTE / join / pipeline families) and
   `targeted_v11/generate.py --counts v12` (correlated EXISTS/IN, OR filters), new seeds; verified with
   `verify_pairs.py`; every eval SQL (hold-out, v4, fixed, real-style, harness, star probe, dev_long, schema/complex
   shift, inlist, targeted v11–v14 held-out, v12 held-out/train) excluded.
2. **Collect** the current best candidate's greedy answers (`selfplay/collect.py`, temperature 0), build preference
   pairs (`make_pref.py`).
3. **ORPO** (`pref_q35.py`) from the previous round's final adapter: 800 micro-batches, lr 3e-6 → 3e-7, replay =
   corrected long_v21 pairs + `data_q9g` lines (`q9i/replay.jsonl`), plus all earlier rounds' preference pairs.
4. **Blend** the new adapter with the exact q9gm adapter (`q9h_init`) at q9i weight 0.20–0.28
   (`q9g/combine_adapters.py`), fuse → Q4_K_M.
5. **Screen** hold-out → v12 → fixed (`screen.sh`); only survivors get the 5-hour full 12-set evals.

## Rounds

| Round | Base | Pool / failures | Pairs kept | Result |
| --- | --- | --- | --- | --- |
| q9i2 | adapters_q9i | 469 v12-family prompts → 23 fails | 21 new + 227 | v12 **249** ✅, fixed 147 ❌ |
| q9r1 | adapters_q9i2 | 340 classic+v12 → 17 fails | 16 new + 198 | **clean + better**: failures 108, fixed 150, dev_long 67, harness v2 12 |
| q9r2 | adapters_q9r1 | 342 classic+v12 → 12 fails | 11 new + 198 | **clean + better**: failures **105**, fixed 150, v11 300/300 |
| q9r3 | adapters_q9r2 | 346 classic+v12 → 8 fails | 7 new + 209 | **clean + better**: failures **103**, name slips **29**, v4 21, schema 192 |

Screened weights (hold-out must be 61, v12 ≥ 248, fixed ≥ 148):

| Candidate | Hold-out | v12 | Fixed |
| --- | --- | --- | --- |
| q9i2w20/w22/w24 | 61 | 249 | 147 (all → blocked) |
| q9r1w22/w24/w26/w28 | 61 | 249 | 148 / 149 / **150** / 149 |
| q9r2w20/w22/w24/w26/w28 | 61 | 249 | 148 / 149 / 149 / **150** / **150** |
| q9r3w22/w24/w26/w28 | 61 | 249 / 249 / 248 / 248 | 149 (all) |

## Final full evals (2026-12-09)

| Set | q9gm-q4 (rollback) | q9r1w26 | q9r2w26 | **q9r3w24** (`latest`) |
| --- | --- | --- | --- | --- |
| Hold-out (62) | 61 | 61 | 61 | 61 |
| v4 (25) | 20 | 20 | 20 | **21** |
| Fixed (150) | 149 | 150 | 150 | 149 |
| complex_v8 (100) | 98 | 100 | 99 | **100** |
| complex-shift (150) | 135 | 136 | 136 | 136 |
| schema-shift (200) | 187 | 191 | 191 | **192** |
| targeted v11 / v12 / v13 / v14 | 297 / 249 / 150 / 200 | 297 / 249 / 149 / 200 | **300** / 249 / 149 / 200 | 299 / 249 / 150 / 200 |
| `IN` / `NOT IN` (50) | 50 | 50 | 50 | 50 |
| dev (100) / dev_long (100) | 95 / 22 | 95 / **67** | 95 / 64 | 95 / 60 |
| Harness v1 / v2 (21 / 50) | 6 / 8 | **9 / 12** | 8 / 11 | 8 / 10 |
| Real-style (74) | 0 | 0 | **1** | **1** |
| **Failures, all sets** | 115 | 108 | 105 | **103** |
| **Name slips** | 34 | 31 | 34 | **29** |

q9r3w24 is **clean** (no set below q9gm, v13 recovered to 150) and **better** (harness v2 10 ≥ 10, real-style 1,
dev_long +38, failures 103 ≤ 120). **Promoted 2026-12-09 ~12:00 Bangkok**:
- `ollama cp sql2pyspark:q9r3w24-q4 sql2pyspark:latest` (`6d3ca07e4957`).
- `sql2pyspark-q4.gguf` = q9r3w24-q4 (SHA-256 3040f92d…); `sql2pyspark.gguf` stays v18a Q8_0.
- Rollback: `ollama cp sql2pyspark:q9gm-q4 sql2pyspark:latest` + copy `variants/gguf/q9gm-q4.gguf` back to the root.
- Checks: test conversion 3.2 s, correct code, `done_reason` stop, no think leak; app health 200; public URL 302 to
  Cloudflare Access; AppTest 7/7 PASS.

## Cleanup (2026-12-09)

Record: [`../cleanup_2026-12-09.txt`](../cleanup_2026-12-09.txt). Deleted 25 q9h2 segment dirs, every mid-run
checkpoint (q9h2/q9i/q9i2/q9r1–3), the fused HF work dirs (`hf_q9h`, `hf_q9h2-q4`, 34 GB), 31 candidate GGUFs and
31 Ollama tags, the non-promoted combined blend adapters and all raw pools. Kept: the promoted tag + GGUF, rollback
tags (`q9gm-q4`, `q9df3-q4`, `v18a-q4`, `v18a`), `q9hw35-q4`, every round's final `adapters.safetensors`, the
promoted combined adapter (`q9r3/adapters_q9r3w24-q4`), preference data and logs. Disk: 424 GB → 358 GB used.

## Files

| File | What |
| --- | --- |
| `q9i2/collect_corr.sh`, `build_pool.py`, `build_data.py`, `train.sh`, `mk.sh`, `screen.sh` | first targeted round (v12 classes) |
| `q9r1/`, `q9r2/`, `q9r3/` | the three owner rounds: `build_pool.py`, `collect.sh`, `build_data.py`, `train.sh`, `mk.sh`, `screen.sh` + logs |
| `q9h2/train.sh`, `mk.sh`, `screen.sh`, `../lora_config_q9h2.yaml`, `../polishmix/build_q9h2.py` | full retrain on the corrected long_v21 data (failed the hold-out) |
| `../selfplay/fix_gen.py`, `fix_pool.jsonl` | the q9i union/paren self-play pool |
| `../../eval/results/` | full evals of q9i2w20, q9r1w26, q9r2w26, q9r3w24 |
