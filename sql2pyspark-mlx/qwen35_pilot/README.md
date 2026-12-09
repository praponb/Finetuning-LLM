# qwen35_pilot — Qwen3.5-9B: feasibility pilot (2026-10-09), runs 2-9 (2026-11-09 → 11-12), the fresh run q9a (2026-11-17/18), the polish rounds q9b-q9d (2026-11-20 → 11-22) q9e → q9df3 (2026-11-22 → 11-25) , q9g (2026-11-26 → 11-27), q9h (2026-11-27 → 11-29, not promoted), q9i (2026-12-05 → 12-06, not promoted) and q9i2 → q9r3 (2026-12-06 → 12-09, q9r3w24-q4 = `latest`)

Qwen3.8's smallest model is 27B (4-bit MLX 16.1 GB): too big for the 16 GB M2 and the 13 GB server. The closest
newer base that fits is **Qwen3.5-9B** (`mlx-community/Qwen3.5-9B-4bit`, 6.0 GB): a hybrid model where 3 of every 4
layers are linear attention (Gated DeltaNet) and every 4th is full attention, with a 248k vocabulary. This pilot
answers "can we train, export and serve it?" before anyone spends days on a full run. It does **not** compare quality:
400 iterations are 1/12 of a v15-sized run.

**Close-out cleanup (2026-11-29, owner):** the work is closed.
- **Kept on the Mac mini (after the 2026-12-09 cleanup):**
  - Ollama tags `latest` (= **q9r3w24-q4**), `q9r3w24-q4`, `q9gm-q4` (rollback), `q9hw35-q4`, `q9df3-q4`,
    `v18a-q4`, `v18a`.
  - The GGUFs `qwen35_pilot/variants/gguf/{q9r3w24,q9gm,q9hw35,q9df3}-q4.gguf` and the two root GGUFs.
  - Every round's final adapter (`adapters_*/adapters.safetensors`).
- **Deleted (~930 GB):**
  - the restart-checkpoint folders and mid-run checkpoints
  - the fused working models (`variants/work/`), `qwen35_pilot/gguf/` and `base_r5_fused/`
  - the other candidate GGUFs and 54 Ollama tags
- Older notes that call a tag or file "kept" are superseded. The full record is [`qwen35_pilot/cleanup_2026-11-29.txt`](./cleanup_2026-11-29.txt).

**`sql2pyspark:latest` = q9r3w24-q4 from this folder since 2026-12-09 ~12:00 Bangkok time** (q9gm-q4 2026-11-27 → 12-09, the rollback; q9df3-q4 2026-11-25 → 11-27; v18a-q4 2026-11-15 → 11-25). The root `sql2pyspark-q4.gguf` = q9r3w24-q4; `sql2pyspark.gguf` stays v18a Q8_0.

## Qwen3.5-9B q9h (2026-11-27 → 11-29) — not promoted, q9gm-q4 stays `latest`

On 2026-11-27 the owner asked for one more round from q9gm-q4, with free data only, aimed at long queries and syntax
slips. Harness v2 Part 2 was 2/29 and real-style 0/74; most failures were broken brackets / quotes and undefined CTE
DataFrames in long answers. Full record: [`qwen35_pilot/q9h/`](./q9h/README.md).

1. **Exact starting point:** q9gm (0.5 q9df3 + 0.5 q9g, both rank 96) was rebuilt as one rank-192 LoRA. Its Q4 export
   scored 61 / 20 / 149, the same as q9gm-q4.
2. **Free long pairs** [`long_v21/`](../long_v21/README.md):
   - `longpipe`: 4–9 chained CTEs, each a PySpark DataFrame of the same name.
   - `literals`: dense in decimal casts, JSON schemas / paths, quotes and regexes.
   - 5,950 of 7,000 passed the type-strict Spark check.
   - `dev_long`: 100 held-out long pairs, used only to compare candidates.
3. **Training mix and run:**
   - Mix `data_q9h`: 4,500 long_v21 + 1,500 unused nested_v20 + 511 pilot / `SELECT *` + 6,000 replay = 12,511 lines.
     Leakage 0. The new pairs average 1,755 tokens.
   - Training: 9,600 micro-batches, 24 h (2026-11-27 21:53 → 11-28 21:49), no divergence.
   - The run hit Metal's resource limit 23 times. [`train_resumable.py`](../train_resumable.py) gained `--continue` and
     `--segment-save-every`, which doubled the effective speed.
4. **Candidates:** q9h-q4, plus weight merges with q9gm at q9h weight 0.65 / 0.5 / 0.35 / 0.20 / 0.10.

| Model | Hold-out (62) | v4 (25) | Fixed (150) | dev_long (100) | Harness v2 (50) | Quick gate |
| --- | --- | --- | --- | --- | --- | --- |
| **q9gm-q4** (`latest`) | **61** | 20 | **149** | 22 | 8 | pass |
| q9hw10-q4 | 59 | 20 | **149** | 33 | **10** | fail |
| q9hw20-q4 | 59 | **21** | 147 | 48 | **10** | fail |
| q9hw35-q4 | 59 | 20 | 148 | 69 | **10** | fail |
| q9hm-q4 (0.5) | 57 | 20 | 148 | 79 | 8 | fail |
| q9hw65-q4 | 57 | 18 | 146 | **94** | 7 | fail |
| q9h-q4 | 56 | 17 | 141 | **94** | 6 | fail |

**Real-style (74, record only):** q9hw35-q4 **1/74** (the first pass for any model; code parses 57%, 3 run) and q9h-q4 0/74 (parses 53%), against q9gm-q4 0/74 (parses 41%). Some transfer, but long answers still fail at run time.

**What went wrong:**
- **`unionByName` bias from the generator:** every long_v21 `UNION ALL` stage was written with `unionByName`, which
  raised its share of the union lines in the mix from 40% to 87%. Even the 10% blend then used it for a plain
  `UNION` whose two sides have different column names (hold-out case 31). This is the first thing to fix in any next
  round.
- **Bracket slips:** still the main syntax problem (harness v2 syntax errors 14–21 of 50).

After the close-out cleanup (2026-11-29), only q9hw35-q4 (Ollama tag + GGUF, kept for future retraining) and the two adapters that rebuild it (`adapters_q9h_init/`, `adapters_q9h/` final) remain from this round.

## Qwen3.5-9B q9i (2026-12-05 → 12-06) — fix round, not promoted, q9gm-q4 stays `latest`

The owner's pending item #2: fix the `long_v21` `UNION` bias, then retrain or reblend q9h. Full record:
[`q9i/`](./q9i/README.md).

- **Generator fix:** `stg_union` now writes positional `.union(...)`; 35% `UNION` distinct; half rename right-branch
  columns so `unionByName` errors. Rebuild 5,950/7,000 verified, 460 UNION pairs, **0 `unionByName`**.
- **Self-play + ORPO:** 400 fresh UNION / pct-of-total prompts (q9h fails 363) → 327 preference pairs; 1,200
  micro-batches from `adapters_q9h`, held-out preference accuracy 0.0 → **36/36**.
- **Blends:** hold-out 60 (q9i weight 0.10), **61 (0.20)**, 60 (0.35 / 0.50). **q9iw20-q4** passes the quick gate
  (v4 22, fixed 148, `dev_long` 52, harness v2 11) and the full evals are better than q9gm (failures **109** vs. 115,
  harness v1 9 vs. 6, real-style **1** vs. 0, complex 99, complex-shift 137, schema-shift 190), but **v12 247 vs. 249
  (−2)** breaks the ±1 clean tolerance → **not promoted** (q9gm-q4 stays `latest`). Both target cases are fixed.
- **Kept:** `adapters_q9i/` (final adapter); its candidate blend adapter/GGUF/tag were removed in the 2026-12-09
  cleanup.

## Qwen3.5-9B q9i2 → q9r3 (2026-12-06 → 12-09) — q9r3w24-q4 promoted

Three targeted fix rounds the owner asked for after q9i, all run with the best kept and promoted. Full record:
[`q9r1/README.md`](./q9r1/README.md).

- **Each round:** fresh self-play pool (`generate_dataset` classic CTE/join/pipeline + `targeted_v11 --counts v12`,
  new seeds, verified, eval SQL excluded) → collect the current best's greedy answers → preference pairs → ORPO (800
  iterations, lr 3e-6 → 3e-7, replay from `q9i/replay.jsonl`) from the previous round's adapter → blend with the exact
  q9gm adapter at weight 0.20–0.28 → screen hold-out/v12/fixed → full evals. The q9i2 pilot (v12 249, fixed 147) and
  the full q9h2 retrain on the corrected long_v21 data (hold-out 60 at every weight) both failed first.
- **Rounds:** q9r1 (failures 108, fixed 150, dev_long 67, harness v2 12), q9r2 (failures **105**, v11 **300/300**),
  q9r3 (failures **103**, name slips **29**, v4 21).
- **Final: q9r3w24-q4** (q9i weight 0.24) — clean + better (hold-out 61, fixed 149, complex **100**, schema **192**,
  v12 249, dev_long 60, harness v2 10, real-style **1**, failures **103** vs. 115, slips **29** vs. 34). **Promoted
  2026-12-09 ~12:00 Bangkok** (`6d3ca07e4957`; root q4 GGUF = q9r3w24; rollback q9gm-q4; AppTest 7/7).
- **Kept:** `adapters_q9r3/` and the promoted combined adapter `q9r3/adapters_q9r3w24-q4/`,
  `variants/gguf/q9r3w24-q4.gguf`, tag `sql2pyspark:q9r3w24-q4` (the other candidates were removed in the cleanup).

## Qwen3.5-9B q9g (2026-11-26 → 11-27) — q9gm-q4 promoted

On 2026-11-26 the owner asked for one more **full** Qwen3.5-9B training round with no new Kimi API spend. The aim was
to keep the promotion-rule numbers and lift **harness v2** (50 nested-type / map / JSON / higher-order-function /
semi-join / set-operation / time-window queries; q9df3-q4 6/50). Full record: [`qwen35_pilot/q9g/`](./q9g/README.md).

1. **Exact starting point:**
   - q9df3 (0.5 q9d + 0.25 q9f + 0.25 q9f2, all rank 32) is exactly one rank-96 LoRA on the 4-bit base: concatenated
     A matrices, weighted B matrices ([`combine_adapters.py`](./q9g/combine_adapters.py)).
   - Its fused weights match the q9df3 merge to bf16 rounding.
   - Its Q4 export scored 61 / 21 / 147, the same as q9df3-q4.
2. **Free template pairs** [`nested_v20/`](../nested_v20/README.md):
   - 6,000 SQL + PySpark pairs in 17 families (posexplode / inline, maps, `from_json`, higher-order functions,
     `max_by`, LEFT SEMI / ANTI, INTERSECT / EXCEPT ALL, RANGE INTERVAL frames, UNPIVOT, time buckets, date spines,
     DECIMAL, GROUP BY ALL, a 3-stage pipeline).
   - Each pair has its own typed tables from the training domains.
   - 5,797 passed the type-strict Spark check.
3. **Training mix and run:**
   - Mix `data_q9g` ([`build_q9g.py`](./polishmix/build_q9g.py)): 4,000 nested_v20 + 37 Kimi pilot pairs × 3 +
     400 `SELECT *` pairs + 7,500 replay = 12,011 lines. Leakage 0.
   - Training continued the rank-96 adapter: 9,600 micro-batches, lr 1e-5 → 5e-7, 11.7 h (2026-11-26 14:47 →
     11-27 02:30), 9 auto-resumed Metal restarts, no divergence.
4. **Candidates:**
   - q9g-q4 alone failed the quick gate (hold-out 59).
   - **q9gm-q4**, a 50/50 weight merge of the fused q9g and q9df3 models, passed the gate and the full evals.
   - Merges at q9g weight 0.35 / 0.65 passed the gate but did not beat q9gm-q4 (harness v2 5 / 7).

| Eval set | v18a-q4 | q9df3-q4 (before) | **q9gm-q4** (`latest`) | Rule |
| --- | --- | --- | --- | --- |
| Hold-out (62) | 61 | 61 | **61** | ≥ 61 |
| v4 hold-out (25) | 20 | **21** | 20 | ≥ 20 |
| Fixed test (150) | 145 | 147 | **149** | ≥ 145 |
| complex_v8 test (100) | 88 | 93 | **98** | ≥ 88 |
| Complex schema-shift (150 of 300) | 126 | 131 | **135** | ≥ 126 |
| Schema-shift (200) | 186 | 186 | **187** | no clear drop |
| targeted_v11 / v12 held-out (300 / 250) | 281 / 232 | 295 / 247 | **297** / **249** | no clear drop |
| targeted_v13 / v14 held-out (150 / 200) | 148 / 195 | **150** / **200** | **150** / **200** | no clear drop |
| `IN` / `NOT IN` (50) | 50 | 50 | 50 | |
| Failures, all sets / with a name slip | 179 / 66 | 130 / **32** | **115** / 34 | slips ≤ 53 |
| Loop probe `SELECT *` + subquery (30) | 27, 0 loops | 28, 0 loops | 28, 0 loops | |
| Harness v1 (21) / harness v2 (50), type-strict | 5 / 5 | 5 / 6 | **6** / **8** (Part 2: 2/29) | |
| Real queries (4) / real-style pairs (74) | 0 / 0 | 0 / 0 | 0 / 0 | |

**Promoted** (owner pre-approved for this round, v4 20 vs. 21 accepted; 2026-11-27 12:02 Bangkok time):
- `ollama cp sql2pyspark:q9gm-q4 sql2pyspark:latest` (`20b780359182`).
- `sql2pyspark-q4.gguf` = q9gm-q4 (same SHA-256 as `variants/gguf/q9gm-q4.gguf`). `sql2pyspark.gguf` stays v18a Q8_0.
- Checks after the switch: AppTest on the live `app.py` 7/7 (2–5 s each), the long-input test passed, health 200, and
  an anonymous request gets a 302 to Cloudflare Access.

**Rollback:**
```bash
ollama cp sql2pyspark:q9df3-q4 sql2pyspark:latest
cp sql2pyspark-mlx/qwen35_pilot/variants/gguf/q9df3-q4.gguf sql2pyspark-q4.gguf
```

Harness v2 Part 2 is still mostly unsolved: most long answers fail before the results can be compared (wrong `pivot`
calls, `Column is not callable`, indentation).

## Qwen3.5-9B q9e → q9df3 (2026-11-22 → 11-25) — q9df3-q4 promoted

On 2026-11-22 the owner asked for more Qwen3.5 training aimed at passing the promotion rule. Steps, in order (all on the
Mac mini, Qwen3.5 models scored with `--think false`; scripts in [`qwen35_pilot/`](.) and [`variants/`](variants/)):

1. **q9e**: a fresh QLoRA run from the 4-bit base on one combined mix (q9a's data + the new pairs of q9b-q9d, 53,486
   pairs, 16,800 micro-batches, ~27 h). Hold-out 58, complex 87, schema-shift 176 → fails.
2. **Export and merge variants** ([`variants/`](variants/)): Q8 / Q6 / imatrix-Q4 exports of q9e and q9d did not help
   (higher precision lost a hold-out case), and averaging q9e checkpoints changed nothing. A 50/50 weight merge of the
   fused q9d and q9e models, **q9de**, had the best quick-set sum (hold-out 59). A 100-query dev set on the hold-out
   tables (`eval/dev_short.jsonl`, selection only) was added for picking between variants.
3. **Self-play + ORPO (q9f)**: q9d answered 6,000 training-style queries ([`selfplay/`](selfplay/)); its 162
   Spark-checked mistakes plus sampled answers gave 234 preference pairs, and a short ORPO round from the q9d adapter
   ([`pref_q35.py`](pref_q35.py), 1,080 micro-batches) made **q9f**: hold-out 61, but 5 fixed-set queries looped
   (fixed 135).
4. **q9df** = 50/50 merge of fused q9d and q9f: passed every number of the rule (hold-out 61, complex 92, complex-shift
   131, name slips 31), but the local app test found it **looping** on `SELECT *` with an `[NOT] IN` / `[NOT] EXISTS`
   subquery, a shape missing from all training data. A 30-query loop probe (`eval/star_probe.jsonl`) was built:
   q9df 18/30 with 6 loops, v18a-q4 27/30 with none.
5. **Fix round q9f2**: 400 Spark-verified `SELECT *` / `t.*` subquery pairs on training tables
   ([`selfplay/star_gen.py`](selfplay/star_gen.py)); q9df failed 75 of them → a second ORPO round from q9f (272
   micro-batches). Merged at full / half strength (q9df2 / q9df2h) the loops were gone (probe 28/30, 0 loops), but
   hold-out fell to 59 / 60.
6. **q9df3 = 0.5 q9d + 0.25 q9f + 0.25 q9f2** (a quarter of the fix; no training,
   [`step_q9df3.sh`](variants/step_q9df3.sh), [`avg_weights.py`](variants/avg_weights.py)): probe 28/30 with
   0 loops **and** hold-out 61. The 1/8 mix (q9df3b) kept one loop.

| Eval set | v18a-q4 (before) | q9d-q4 | q9df-q4 | **q9df3-q4** (`latest` 11-25 → 11-27) | Rule |
| --- | --- | --- | --- | --- | --- |
| Hold-out (62) | 61 | 59 | 61 | **61** | ≥ 61 |
| v4 hold-out (25) | 20 | **22** | 21 | 21 | ≥ 20 |
| Fixed test (150) | 145 | **147** | **147** | **147** | ≥ 145 |
| complex_v8 test (100) | 88 | **95** | 92 | 93 | ≥ 88 |
| Complex schema-shift (150 of 300) | 126 | 130 | **131** | **131** | ≥ 126 |
| Schema-shift (200) | 186 | 185 | **191** | 186 | no clear drop |
| targeted_v11 / v12 held-out (300 / 250) | 281 / 232 | 294 / 245 | **295** / **248** | **295** / 247 | no clear drop |
| targeted_v13 / v14 held-out (150 / 200) | 148 / 195 | **150** / 199 | **150** / 199 | **150** / **200** | no clear drop |
| `IN` / `NOT IN` (50) | **50** | **50** | 49 | **50** | |
| Failures, all sets incl. real-style / with a name slip | 179 / 66 | 61 / 29 (no real-style) | 126 / 31 | 130 / 32 | slips ≤ 53 |
| Loop probe `SELECT *` + subquery (30) | 27, 0 loops | | 18, 6 loops | **28, 0 loops** | |
| Harness stretch set (21) | 5 | 5 | 6 | 5 | |
| Real queries (4) / real-style pairs (74) | 0 / 0 | 0 / | 0 / 0 | 0 / 0 | |

**Promoted** (owner pre-approved, 2026-11-25 19:20 Bangkok time): `ollama cp sql2pyspark:q9df3-q4 sql2pyspark:latest`
(`94c353738904`). For a Qwen3.5 model `app.py` now sends `"think": false` (without it the model "thinks" and times out)
and caps a reply at `num_predict` 4,096 tokens (a rare loop would otherwise hold the single Ollama slot for minutes);
both settings are harmless for v18a-q4. The app test (Streamlit AppTest, 7 conversions incl. 4 `SELECT *` + subquery)
passed with q9df3-q4 and with v18a-q4. The root GGUFs stay v18a. **Rollback:** `ollama cp sql2pyspark:v18a-q4
sql2pyspark:latest` (works with the new `app.py`). Kept: adapters `adapters_q9d/e/f/f2`, `data_q9f`, `data_q9f2`,
`selfplay/`, every variant GGUF in `variants/gguf/` and its Ollama tag.

## Polish rounds q9b, q9c, q9d (2026-11-20 → 11-22): close to v18a-q4, not promoted

On 2026-11-20 the owner reopened Qwen3.5 training. Three short polish rounds followed, each continuing the previous
adapter on q9a's base and adapter shape (`mlx-community/Qwen3.5-9B-4bit`, 16 layers, rank 32, scale 10), 2,400
micro-batches each (batch 1 × grad-accum 4), and each aimed at the cases only the previous round got wrong. The data
builders are in [`polishmix/`](polishmix/). Every new pair comes from pools no earlier round used (the v18a mix and the
earlier `data_q9*` are excluded), eval SQL inside train = 0, and every renamed part passed a 200-pair Spark spot-check
before training. Renames are whole-word swaps, never inside a SQL string literal, with a round-trip check.

| Round | Continues | Data (train / valid) | lr | Aimed at | Training (Bangkok time) |
| --- | --- | --- | --- | --- | --- |
| q9b | q9a | `data_q9b`, [`build.py`](polishmix/build.py) (12,000 / 637): 3,600 pairs with tables **and columns** renamed, 1,800 targeted_v14, 1,200 targeted_v11, 1,200 each complex_v16 / complex_v9, 3,000 replay | 5e-6 → 5e-7 | column-name slips on unseen schemas, v13 scalar subqueries, v11 correlated conditions | 11-20 18:03 → 23:26, 3 Metal restarts |
| q9c | q9b | `data_q9c`, [`build_q9c.py`](polishmix/build_q9c.py) (11,678 / 737): 3,600 **stem extensions** (a familiar column `X` becomes `X_w` / `w_X`), 1,200 plain renames, 504 `LATERAL VIEW`, 600 `CONCAT` literals, 374 `INTERVAL` joins, 400 each targeted v11 / v12 / v14, 600 each complex_v16 / complex_v9, 3,000 replay | 5e-6 → 5e-7 | q9b's one big slip: `is_certified_used` written as the familiar `is_certified` (20 of its 28 complex-shift failures) | 11-21 07:19 → 13:17, 6 restarts |
| q9d | q9c | `data_q9d`, [`build_q9d.py`](polishmix/build_q9d.py) (10,000 / 737): targeted v11 / v12 / v14 1,000 / 800 / 800, 600 short anti / semi joins, 600 `EXPLODE`, 600 renamed multi-condition joins, 1,000 stem extensions + 600 where derived names follow (`X_label` → `X_w_label`), 400 each complex, 3,200 replay | 3e-6 → 3e-7 | hold-out 025 loop, v4 010 / 025, v11–v14, q9c's `_used_used` over-extension | 11-21 19:04 → 22:15, 2 restarts |

Chains [`chain_q9b.sh`](chain_q9b.sh), [`chain_q9c.sh`](chain_q9c.sh), [`chain_q9d.sh`](chain_q9d.sh) (copies of
`chain_q9a.sh`; tags `sql2pyspark:q9b-q4`, `:q9c-q4`, `:q9d-q4`; real-style only for q9b). Val loss stayed at
0.004-0.006, peak memory ≤ 15.4 GB. For q9d, `train_resumable.py` got an opt-in `--segment-val-batches N`: mlx-lm
validates at a resumed segment's first iteration, so q9c re-ran the full 14-minute validation after each of its 6
restarts (~1.4 h); q9d validated resumed segments on 100 pairs (~2 min), the full set still at the start and the end.

| Eval set | q9b-q4 | q9c-q4 | **q9d-q4** | v18a-q4 (`latest` until 2026-11-25) |
| --- | --- | --- | --- | --- |
| Hold-out (62) | 60 | 60 | 59 | **61** |
| v4 hold-out (25) | 19 | 19 | **22** | 20 |
| Real queries (4) | 0 | 0 | 0 | 0 |
| Fixed test (150) | 145 | **147** | **147** | 145 |
| complex_v8 test (100) | 95 | **96** | 95 | 88 |
| `IN` / `NOT IN` (50) | 50 | 50 | 50 | 50 |
| targeted_v11 / v12 held-out (300 / 250) | 292 / 244 | 287 / 238 | **294** / **245** | 281 / 232 |
| targeted_v13 / v14 held-out (150 / 200) | 146 / **200** | 145 / 197 | **150** / 199 | 148 / 195 |
| Schema-shift (200) | 185 | **188** | 185 | 186 |
| Complex schema-shift (150 of 300) | 122 | **133** | 130 | 126 |
| Real-style pairs (74) | 0 | | | 0 |
| Failures (all sets except real queries and real-style) / with a name slip | 79 / 49 | 77 / 35 | **61** / **29** | 105 / 53 |

**Verdict: not promoted** (owner 2026-11-22: keep v18a-q4). Each round fixed its targets and flipped one or two other
cases; eval decoding is greedy, so these flips are real. q9d is the best model so far on almost every broad set (the
fewest failures and name slips, best v11-v14, complex 95), but fails the promotion rule on hold-out (59 vs. 61):
`holdout025`, a short `SELECT * … WHERE NOT EXISTS`, makes it repeat `result_2 = …` until the token limit (600 short
anti-join pairs did not fix it), and `holdout041` puts `, 2)` outside `F.round` (a new bracket slip). `holdout031` fails
for every model. q9c fails by one case each on hold-out and v4. A Qwen3.5 model in the app would also need `think: false`
in `app.py`. No more rounds are planned. Kept on the Mac mini: `adapters_q9b/`, `adapters_q9c/`, `adapters_q9d/`
(only `adapter_config.json` tracked), `gguf/q9{b,c,d}-q4.gguf`, the three tags.

**Harness stretch set (2026-11-22).** v18a-q4, q9c-q4 and q9d-q4 were also scored on the 21 queries of
[`sql2pyspark_harness/`](../../sql2pyspark_harness/README.md) (nested maps, structs, arrays, JSON strings, DECIMAL money,
timestamps): **5/21 each**, the same with our checker and with the harness's type-strict check. See
[Evaluation](../../docs/04-evaluation-and-benchmarking.md#-qwen35-9b-polish-rounds-q9b-q9d-2026-11-20--11-22--not-promoted).

## Run q9a (2026-11-17/18): fresh QLoRA from the base — best Qwen3.5 so far, not promoted

After the Qwen3.5-35B-A3B rounds (see [qwen35moe](../qwen35moe/README.md)) were discarded, the owner switched back to
Qwen3.5-9B + QLoRA (LoRA on the 4-bit base `mlx-community/Qwen3.5-9B-4bit`) and asked for a **fresh start from the
base**. Reason: runs 3-9 trained with a `train_resumable.py` bug — every resumed segment reused the same seed, so after
each Metal restart training replayed the start of the same batch order and much of the data was never seen. Fixed on
2026-11-15 (`seed + 1000 * segment`).

- Config [`lora_config_q9a.yaml`](lora_config_q9a.yaml): run 6's adapter shape (last 16 of 32 layers, rank 32,
  scale 10, dropout 0.05), batch 1 × grad-accum 4, max_seq 3200, AdamW lr 5e-5 (warmup 50 → cosine to 5e-6 over
  2,350 updates), 9,600 micro-batches = 2,400 updates, seed 43.
- Data `data_q9a/`: the whole v17 / v18a mix (29,008) with 8,000 pairs renamed (`namecopy/build.py --keep all
  --seed 2028`); valid 437.
- Chain [`chain_q9a.sh`](chain_q9a.sh) (logs `chain_q9a.log`, `train_q9a.log`): training with a divergence guard
  (stops if the latest val loss > 3× the best and > 0.05) → export (fuse `--dequantize` → `fix_norms.py` → f16 GGUF
  `--no-mtp` → Q4_K_M, `gguf/q9a-q4.gguf` 5.2 GB) → Ollama `sql2pyspark:q9a-q4` → the 12 eval sets → the 74
  real-style pairs → name slips vs. v18a-q4.
- Training 2026-11-17 14:07 → 11-18 03:52 Bangkok (~13.7 h, 13 automatic `metal::malloc` restarts, peak 15.9 GB, no
  swap); val loss 0.189 → 0.015 (it 1,200) → 0.006 (it 6,400) → **0.004** (it 9,600), the lowest of any Qwen3.5 run.
  Evals 03:53 → 09:37.

| Eval set | **q9a-q4** | v18a-q4 (`latest`) | run 8 (`q35m6g-q4`) |
| --- | --- | --- | --- |
| Hold-out (62) | 59 | **61** | 59 |
| v4 hold-out (25) | 20 | 20 | **22** |
| Real queries (4) | 0 | 0 | 0 |
| Fixed test (150) | **145** | **145** | 143 |
| complex_v8 test (100) | **93** | 88 | 82 |
| `IN` / `NOT IN` (50) | **50** | **50** | |
| targeted_v11 / v12 held-out (300 / 250) | 279 / **236** | **281** / 232 | |
| targeted_v13 / v14 held-out (150 / 200) | 143 / **197** | **148** / 195 | |
| Schema-shift (200) | 184 | **186** | |
| Complex schema-shift (150 of 300) | 122 | **126** | 111 |
| Real-style pairs (74) | 0 | 0 | |
| Failures / with a name slip (all sets) | 183 / 83 | **179** / **66** | |

**Verdict: not promoted** (owner 2026-11-18: keep v18a-q4). q9a has the best complex score of any model (93 vs. 88) and
wins v12 / v14 held-out, but is below v18a-q4 on hold-out, v11, v13, schema-shift and complex-shift, so the promotion
rule fails. Its weak spot is names on unseen schemas: 25 of its 28 complex-shift failures are name slips (v18a 10). On
v13 it collects a scalar subquery into a Python number three times (`'float' object has no attribute 'alias'`).
Hold-out misses: `holdout031` (v18a fails too), `holdout032` (drops the `-` of a `REPLACE`), `holdout058` (a join
that multiplies rows, 180 vs. 20). Kept on the Mac mini: `adapters_q9a/` (final + checkpoints, 2.4 GB; the 173 MB
final adapter is over GitHub's 100 MB limit, so only `adapter_config.json` is tracked), `gguf/q9a-q4.gguf`, the tag
`sql2pyspark:q9a-q4`.

## Mac mini M6 runs (2026-11-09 → 11-12): runs 2-9 — stopped, Qwen2.5-Coder-7B stays

On the 32 GB Mac mini the memory and speed blockers below are gone (patched peak 14-16 GB, ~80-106 tokens/s), so the
owner asked for real runs. Eight runs followed, each continuing the previous adapter; every chain script
(`chain_m6*.sh`) trains via `train_resumable.py --launcher lora_q35.py`, exports (fuse `--dequantize` → `fix_norms.py`
→ f16 GGUF `--no-mtp` → Q4_K_M) to a scratch Ollama tag and runs 5 evals with `--think false`. None of them touched
`sql2pyspark:latest` or the site.

| Run | Config | What changed | Iterations | hold-out /62 | v4 /25 | fixed /150 | complex /100 | complex-shift /150 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2 (pilot 2) | `lora_config_m6.yaml` | pilot adapters + 1,600 it on the v17 mix, max_seq 3200, lr 1e-4 | 2,000 | 51 | 13 | 111 | 38 | 51 |
| 3 | `lora_config_m6b.yaml` | + 4,800 it, lr 1e-4 → 1e-5 | 6,800 | 44 | 15 | 115 | 55 | 59 |
| 4 | `lora_config_m6c.yaml` | + 4,800 it, lr 3e-5 → 3e-6 | 11,600 | 46 | 17 | 128 | 64 | 74 |
| 5 | `lora_config_m6d.yaml` | + 2,400 it on `data_namecopy` (name copying, below), lr 3e-5 | 14,000 | 52 | 16 | 134 | 65 | 74 |
| 6 | `lora_config_m6e.yaml` | run 5 fused into the base (`base_r5_fused`); **new 16-layer rank-32 adapter** (43.3M parameters), scale 10, lr 2e-5, `data_m6e` | 4,800 | 59 | 21 | 136 | 77 | 94 |
| 7 | `lora_config_m6f.yaml` | run 6 + 4,800 it, lr 1e-5 | 9,600 | 57 | 22 | 143 | 81 | 101 |
| **8** | `lora_config_m6g.yaml` | run 7 + 2,400 it on a fresh name-copy set `data_m6g`, lr 5e-6 | 12,000 | **59** | **22** | **143** | **82** | **111** |
| 9 | `lora_config_m6h.yaml` | run 8 + 2,400 it on the complex-focused `data_m6h`, lr 5e-6 | 14,400 | 59 | 22 | 141 | 81 | 111 |
| v15-q4 (`latest`) | | Qwen2.5-Coder-7B | | 60 | 20 | 145 | 89 | 110 |
| v17-q4 | | Qwen2.5-Coder-7B | | 61 | 21 | 142 | 85 | 116 |

**Verdict (2026-11-12): stopped.** The best Qwen3.5 model, run 8 (`sql2pyspark:q35m6g-q4`), ties the Qwen2.5-Coder-7B
models on hold-out, v4 and complex-shift but stays 7 below v15-q4 on the complex test, and run 9's 5,000 unseen complex
pairs did not move it (82 → 81). Complex queries also take ~1.4× longer (~26 s vs. ~18 s). Qwen2.5-Coder-7B stays the
base; v15-q4 stays `latest`.

What the runs showed:

- **Name drift**: runs 3-4 corrupted table names on the hold-out (`df_doctors` → `df_drators`, `df_patients` →
  `df_patents`), the same with MLX inference, so it came from training, not the export. **Name copying** fixed most of
  it: [`namecopy/build.py`](namecopy/build.py) renames the base tables of 8,000 mix pairs consistently in SQL and code
  (`df_X` → `df_Y`, 6,900+ fresh names, none equal to any eval identifier). Replies with a table name not in the SQL, over the 5 eval sets: run 3 44, run 4 37, run 5
  18, runs 6-9 1-6. Options `--out`, `--keep N|all`, `--seed` (run 5: defaults; run 6: `--keep all --out data_m6e`;
  run 8: `--seed 2027 --out data_m6g`).
- **Adapter size** was the main lever for hard queries: 8 layers × rank 16 plateaued at complex 64-65; 16 layers ×
  rank 32 reached 77 in one run. Scale 20 with lr 5e-5 diverged (first attempt of run 6, val 0.014 → 0.039,
  `*_attempt1.log`); scale 10 with lr 2e-5 trained cleanly.
- **More complex data did not help**: [`complexmix/build.py`](complexmix/build.py) (run 9: 5,000 unseen complex_v9 +
  2,000 unseen complex_v16 + 2,000 renamed + 3,000 replay; 0 of the 837 eval queries inside) lowered validation loss to
  0.005 but left complex at 81.
- **Training on the M6**: ~80 tokens/s for the rank-32 adapter, peak ~15.7 GB. Every ~400-1,000 iterations MLX hit
  `[metal::malloc] Resource limit (499000) exceeded` (a Metal buffer-count limit, not memory); `train_resumable.py`
  resumed from the last checkpoint each time (up to 8 restarts per run; a restart resets the AdamW state).

Kept on the Mac mini (git-ignored): `base_r5_fused/` (4.7 GB, `mlx_lm.fuse --model mlx-community/Qwen3.5-9B-4bit
--adapter-path adapters_m6d`, no `--dequantize`; needed to export or continue runs 6-9), the rank-32 adapters of runs
6-9 (169 MB each, over GitHub's 100 MB limit), `gguf/m6g-q4.gguf` and the Ollama tag `sql2pyspark:q35m6g-q4`. The other
run tags and GGUFs were removed on 2026-11-12. Qwen3.8 (2026-11-09) only exists as 27B dense and larger: its pilot ran
out of Metal memory on long samples at ~50 tokens/s (peak 25.8 GB), so it was not pursued.

## The original pilot (2026-10-09, M2 16 GB)

### Verdict

**No-go for a full run as planned** — two of the four go/no-go checks fail. **Decision (2026-10-10): not used for now**;
this folder, the adapters, `gguf/pilot-q4.gguf` and the Ollama tags are kept for a later run on a machine with more memory.

| Check (plan) | Result | |
| --- | --- | --- |
| Peak memory ≤ 12.5 GB with max_seq ≥ 2600 and ≥ 6 layers | **12.62 GB** at max_seq 2600, 8 layers — and only with three local patches to mlx-lm (below); stock mlx-lm 0.31.3 runs out of memory even at 2600 | fail (borderline) |
| Full run (4,800 iterations) ≤ ~8 h | **~14 h** (~10.5 s / iteration, v15 on Qwen2.5-7B: 8.1 h) | fail |
| Export works, no `<think>` leak | works (fuse → norm fix → GGUF → Q4_K_M → Ollama, ~7 min), no leak — but Ollama answers in `message.thinking` unless the request sends `think: false` | pass (app change needed) |
| Predicted server speed ≥ ~3 tok/s | **3.25 tok/s** (Mac CPU-only 11.7 vs v15-q4 14.4 tok/s) | pass (narrow) |

Hold-out after 400 iterations: **41 / 62** (v15-q4: 60 / 62 after 4,800). Untuned bases on the same hold-out:
Qwen3.5-9B **0 / 62** (3 with the lenient scoring), Qwen2.5-Coder-7B **8 / 62** (the first zero-shot numbers for this
project) — so 400 iterations already take Qwen3.5 from 0 to 41.

If a Qwen3.5 run is still wanted, the realistic shapes are (a) the full 4,800 iterations over two nights with
`train_resumable.py` resuming in between, or (b) ~2,400 iterations (~7 h) and accept fewer samples per pair; either
way it depends on the local patches below until mlx-lm trains Gated DeltaNet layers efficiently itself.

## What happened, step by step

| Step | Result |
| --- | --- |
| 1. Load + template ([`step1_check.py`](step1_check.py), [`step1.log`](step1.log)) | Loads in mlx-lm 0.31.3. The training render (`apply_chat_template`, no arguments) equals the non-thinking prompt (`<\|im_start\|>assistant\n<think>\n\n</think>\n\n`) + the code; mlx_lm.lora's prompt mask ends at `<think>\n`, so the loss also covers `\n</think>\n\n`. Untuned replies: chatty, bare `patients` instead of `df_patients`, no think leak. |
| 2. Memory ([`memtest.yaml`](memtest.yaml), 64 longest samples) | Stock mlx-lm: Metal OOM at max_seq 3200 **and** 2600. With the patches below: 9.32 GB at 3200 — but steps of ~3,000 tokens trip the macOS GPU watchdog, so the run uses max_seq 2600 and drops the 246 longer samples (1.0%, [`filter_mix.py`](filter_mix.py)). |
| 3. 400 iterations ([`lora_config.yaml`](lora_config.yaml), [`train.log`](train.log)) | Fresh adapters, peak lr 1e-4, last 8 of 32 layers, rank 16. Val loss 0.299 → 0.120 (iteration 150) → 0.078 (400). 10.4 s / iteration (30 tokens/s), peak 12.62 GB. One Metal OOM after iteration 150, then two watchdog aborts on the first step of the resume, see below (plus three in the first attempt with `gd_patch.py`, [`train_attempt1_gdpatch.log`](train_attempt1_gdpatch.log)). |
| 4. Export ([`chain.sh`](chain.sh)) | `mlx_lm.fuse --dequantize` (17 GB bf16, 1 min) → [`fix_norms.py`](fix_norms.py) → `convert_hf_to_gguf.py --no-mtp` (f16, 17.9 GB) → `llama-quantize Q4_K_M` (5.63 GB; stock unsloth Q4_K_M 5.68 GB) → `ollama create sql2pyspark:q35-pilot-q4` ([`Modelfile.q35`](Modelfile.q35)). Ollama 0.35.1 loads `qwen35` (5.9 GB, 100% GPU). |
| 5. Smoke + hold-out ([`results/`](results/)) | 41 / 62 (strict = lenient), 6.0 s / query on the GPU. Failures are undertraining (invented `F.distinct`, `.over(F.groupBy(...))`, a join instead of a semi-join); v15-q4 gets 19 of the 21. |
| 6. CPU-only speed ([`speed_test.py`](speed_test.py), `num_gpu 0`) | v15-q4 14.37 tok/s, pilot 11.70 tok/s (−19%); prompt 85.9 vs 56.3 tok/s (−34%); cold load 6.9 vs 7.1 s. Server prediction 4.0 × 11.70 / 14.37 = **3.25 tok/s**. |
| + Untuned bases | Stock GGUFs (unsloth `Qwen3.5-9B-Q4_K_M`, Qwen `qwen2.5-coder-7b-instruct-q4_k_m`) with the project's system prompt: Qwen3.5-9B 0 / 62 strict, 3 lenient (28.4 s / query: long explanations, bare table names like `patients`, `F.window` for windows); Qwen2.5-Coder-7B 8 / 62 (12.6 s / query). |

## The local patches (mlx-lm 0.31.3)

Started through [`lora_q35.py`](lora_q35.py) (`train_resumable.py --launcher qwen35_pilot/lora_q35.py`):

- **[`gd_chunked.py`](gd_chunked.py)** — in training mode mlx-lm runs the gated delta rule as a Python loop over the
  tokens (`gated_delta_ops`): ~10 tiny ops per token per layer and ~8 MB of saved fp32 states per token for the
  backward pass (~20 GB at 2,600 tokens). This replaces it with the chunked (WY) form of transformers'
  `torch_chunk_gated_delta_rule` in MLX ops: 64-token chunks become matrix products, one state per chunk is carried, and
  autodiff gives a matmul backward. Outputs and gradients match mlx-lm's reference (≤ 0.5% relative, bf16 inputs).
  ([`gd_patch.py`](gd_patch.py) is the first attempt — Metal-kernel forward + chunked recompute backward via
  `mx.depends`: memory-bounded, but compiled steps tripped the watchdog and it was ~25% slower.)
- **[`chunked_loss.py`](chunked_loss.py)** — lm_head + masked cross-entropy in checkpointed 256-position chunks, so the
  248k-wide logits never exist for the whole sequence (3,200 × 248,320 = 1.6 GB in bf16, plus softmax and gradient).
  Same value as `default_loss`; no `.item()` / `.tolist()` because mlx-lm compiles the step.
- **MLX memory** — 512 MB free-buffer cache and a 12 GB memory limit. With a 1 GB cache a step ran out of Metal memory
  (active peak 12.25 GB + cache); with no cache the first step after a resume tripped the watchdog twice.

What the watchdog (`kIOGPUCommandBufferCallbackErrorImpactingInteractivity`) did during the pilot: it fired with the
display off too; small command buffers (`MLX_MAX_OPS_PER_BUFFER=2`, as the Qwen2.5 runs) made it worse with the per-token
loop; [`step_replay.py`](step_replay.py) showed compiled per-token steps abort while uncompiled ones pass. With
`gd_chunked` + default buffers + the 512 MB cache the last 250 iterations ran without an abort.

Also fixed on the way, outside this folder: `train_resumable.py` crashed with `shutil.SameFileError` when the first
segment died after a checkpoint (it copied the checkpoint onto itself), so it never resumed; and it gained
`--launcher`. `eval/evaluate.py` gained `--think true|false` (default: not sent).

## Export notes for a real run

- mlx-lm stores the Qwen3.5 RMSNorm weights shifted by +1 (its `sanitize()`), and `mlx_lm.fuse` saves them that way;
  llama.cpp's converter adds 1 itself. [`fix_norms.py`](fix_norms.py) subtracts 1 from the 81 `input_layernorm`,
  `post_attention_layernorm`, `q_norm`, `k_norm` and final norm tensors (not `linear_attn.norm`). Check: the final norm
  mean is 2.140 in the MLX weights and 2.1398 in the stock GGUF.
- The 4-bit MLX model has no MTP head: convert with `--no-mtp`.
- Ollama renders `qwen35` with its built-in Qwen3.5 template and parser; the Modelfile `TEMPLATE` is not used, and
  without `think: false` the reply lands in `message.thinking`. `app.py` would have to send `think: false` (the evals
  here do, via `--think false`).

## Files

Scripts, configs and logs are tracked; the data copies (`data_long/`, `data_mix2600/`, rebuilt by
[`make_long_set.py`](make_long_set.py) / [`filter_mix.py`](filter_mix.py)), the intermediate checkpoints and `gguf/`
are not. Kept on disk: `adapters/adapters.safetensors` (final), `gguf/pilot-q4.gguf`, Ollama tags
`sql2pyspark:q35-pilot-q4`, `sql2pyspark:base-q35-q4`, `sql2pyspark:base-coder7b-q4`.

Runs 2-9 (Mac mini): `lora_config_m6{,b,c,d,e,f,g,h}.yaml`, `chain_m6*.sh` (logs `chain_m6*.log`, `train_m6*.log`),
`Modelfile.q35m6*`, `results/q35m6*-q4__*.json`, the data builders `namecopy/build.py` and `complexmix/build.py` and
their outputs `data_namecopy/`, `data_m6e/`, `data_m6g/`, `data_m6h/` (tracked), the final adapters `adapters_m6*/`
(runs 2-5 tracked; runs 6-9's 169 MB files only on the Mac mini, with `base_r5_fused/`).

Run q9a: `lora_config_q9a.yaml`, `chain_q9a.sh` (logs `chain_q9a.log`, `train_q9a.log`, `quantize_q9a.log`),
`Modelfile.q9a`, `data_q9a/`, `adapters_q9a/adapter_config.json` (tracked); results in the repo's `eval/results/`
(`q9a-q4__*.json` and the sub-folders, like v18a).

Rounds q9b-q9d: `polishmix/build.py`, `build_q9c.py`, `build_q9d.py`, `lora_config_q9{b,c,d}.yaml`,
`chain_q9{b,c,d}.sh` (logs `chain_q9*.log`, `train_q9*.log`, `quantize_q9*.log`), `Modelfile.q9{b,c,d}`,
`data_q9{b,c,d}/` (train, valid, stats, samples), `adapters_q9{b,c,d}/adapter_config.json` (tracked),
`harness_after_q9d.sh` (the harness eval run after the q9d chain); results in `eval/results/` (`q9{b,c,d}-q4__*.json`,
the sub-folders and `harness/`).
