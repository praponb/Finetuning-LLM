# q9h — one more Qwen3.5-9B round from q9gm, long queries + syntax (2026-11-27 → 11-29) — not promoted

The owner asked on 2026-11-27 for one more training round to improve the live model **q9gm-q4**, with these terms:
- **Data:** free only (no Kimi API).
- **Goal:** long queries and syntax slips. Harness v2 Part 2 was 2/29, real-style 0/74, and dropped closing quotes
  before `)` were common.
- **Promotion:** only if a candidate is clean (the promotion rule vs. v18a-q4, no set more than 1 below q9gm) **and**
  better than q9gm (harness v2 ≥ 10/50, real-style ≥ 1/74 or `dev_long` ≥ +10, with failures ≤ 120).

**Result:** q9h learned the long multi-CTE form (`dev_long` 22 → 94 of 100), but every candidate lost 2–6 hold-out
queries. None passed the quick gate (hold-out ≥ 61), so **q9gm-q4 stays `latest`**.

## Steps

1. **Step 0: exact starting point** ([`step0.sh`](step0.sh), [`step0.log`](step0.log)).
   - q9gm = 0.5 q9df3 + 0.5 q9g, both rank-96 LoRAs on the same 16 layers. That is exactly one **rank-192 LoRA**:
     `A = concat(A_q9df3, A_q9g)` (last axis), `B = concat(0.5·B_q9df3, 0.5·B_q9g)` (first axis). It was built with
     [`../q9g/combine_adapters.py`](../q9g/combine_adapters.py) → `adapters_q9h_init/`.
   - **Check A:** fused base + init vs. the `avg_weights.py` merge `hf_q9gm`. Max abs difference 3.9e-3, mean 5.3e-6
     (bf16 rounding).
   - **Check B:** `sql2pyspark:q9h0-q4` scored hold-out 61, v4 20, fixed 149, the same as q9gm-q4.
2. **Free training pairs**, [`long_v21/`](../../long_v21/README.md).
   - 7,000 long multi-CTE (`longpipe`) and literal-dense (`literals`) template pairs, of which 5,950 passed the
     type-strict Spark check (0 mismatches).
   - Plus `dev_long`: 100 held-out long pairs, used only to compare candidates.
3. **Training mix `data_q9h`** ([`../polishmix/build_q9h.py`](../polishmix/build_q9h.py),
   [`build_q9h.log`](build_q9h.log)). Train 12,511 lines; valid 937 (`data_q9g` valid + 100 long_v21).

   | Part | Lines |
   | --- | --- |
   | long_v21 `longpipe` | 3,000 |
   | long_v21 `literals` | 1,500 |
   | nested_v20 pairs not used in `data_q9g` | 1,500 |
   | harness_v20 pilot (Kimi, 37 pairs × 3) + `star_pool` | 111 + 400 |
   | replay: `data_q9e` 4,500 + `data_q9g` 1,500 | 6,000 |

   - Checks:
     - Eval SQL inside train: 0 of 2,295 (all eval sets + `dev_long`).
     - No new pair is near a harness v1 / v2 or real-style query (token Jaccard < 0.5).
     - Valid / train overlap: 0.
     - Every line ≤ 4,000 Qwen tokens. The new pairs have a median of 1,755 and a max of 3,749, about 1.8× longer than
       `data_q9g`.
     - Spark spot check: 200/200 long_v21, 200/200 replay.
4. **Training q9h**, [`../lora_config_q9h.yaml`](../lora_config_q9h.yaml), [`chain_q9h.sh`](chain_q9h.sh).
   - **Settings:** from `adapters_q9h_init` (rank 192, scale 10, 16 layers), 9,600 micro-batches (batch 1 ×
     accumulation 4). lr 1e-5 (100-step warm-up) → cosine → 5e-7. `max_seq_length` 4,096.
   - **Memory test** ([`memtest.yaml`](memtest.yaml), [`memtest.log`](memtest.log)): peak 22.1 GB on the 60 longest
     lines.
   - **Run:** 2026-11-27 21:53 → 11-28 21:49 Bangkok time (24 h). No divergence. Peak memory 21.9 GB.
   - **Val loss:** 0.023 → 0.004. These are the segment-start validations; from segment 6 on they used 25 batches.
   - **Metal restarts:** the run hit `[metal::malloc] Resource limit (499000) exceeded` 23 times, every ~250–380 steps.
     - **Before the fix:** each segment saved only every 200 steps, so a crash lost up to 180 steps. The run netted
       ~200 steps/h, and the 40-restart limit would have run out near step 8,200.
     - **The fix (11-28 02:00, at step 1,200):** added `train_resumable.py --continue` (start from the newest global
       checkpoint) and `--segment-save-every` (50 in resumed segments). The restart limit went to 150 and segment
       validation to 25 batches. The divergence guard now needs the last two val losses > 3× the best.
     - **After the fix:** ~425 steps/h.
5. **Candidates and quick gate** (all Q4_K_M).
   - **Gate:** 0 loops on the star probe, hold-out ≥ 61, v4 ≥ 20, fixed ≥ 145. [`../variants/gate_q9h.py`](../variants/gate_q9h.py)
     also reports harness v2 and `dev_long`.
   - **Candidates:**
     - **q9h-q4:** the fused q9h model.
     - **q9hm / q9hw65 / q9hw35 / q9hw20 / q9hw10-q4:** `avg_weights.py` merges of fused q9h and fused q9gm, at q9h
       weight 0.5 / 0.65 / 0.35 / 0.20 / 0.10.
   - The 0.20 / 0.10 blends were added by the owner on 11-29, after the first four failed ([`blends.sh`](blends.sh)).

| Model | q9h weight | Star probe (30) | Loops | Hold-out (62) | v4 (25) | Fixed (150) | Dev (100) | dev_long (100) | Harness v2 (50) | Gate |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| v18a-q4 | – | 27 | 0 | 61 | 20 | 145 | 95 | – | 5 | pass |
| **q9gm-q4** (`latest`) | 0 | 28 | 0 | **61** | 20 | **149** | 95 | 22 | 8 | pass |
| q9hw10-q4 | 0.10 | 28 | 0 | 59 | 20 | **149** | 94 | 33 | **10** | fail |
| q9hw20-q4 | 0.20 | 28 | 0 | 59 | **21** | 147 | 94 | 48 | **10** | fail |
| q9hw35-q4 | 0.35 | 29 | 0 | 59 | 20 | 148 | **96** | 69 | **10** | fail |
| q9hm-q4 | 0.50 | 29 | 0 | 57 | 20 | 148 | **96** | 79 | 8 | fail |
| q9hw65-q4 | 0.65 | 27 | 0 | 57 | 18 | 146 | 94 | **94** | 7 | fail |
| q9h-q4 | 1.0 | 26 | 0 | 56 | 17 | 141 | 86 | **94** | 6 | fail |

Harness v2 in detail (type-strict):

| Model | All (50) | Part 1 (21) | Part 2 (29) | Code runs | Syntax errors | Passed |
| --- | --- | --- | --- | --- | --- | --- |
| q9gm-q4 | 8 | 6 | 2 | 9 | 15 | Q04b, Q04c, Q06b, Q09a, Q09b, Q10b, Q13b, Q18a |
| q9hw10-q4 | **10** | 7 | **3** | 11 | 15 | Q04b, Q04c, Q06b, Q09a, Q09b, Q10b, Q11a, Q13b, Q14a, Q18a |
| q9hw20-q4 | **10** | 8 | 2 | 12 | 15 | Q04b, Q04c, Q05c, Q06b, Q09a, Q09b, Q10b, Q11a, Q13b, Q18a |
| q9hw35-q4 | **10** | 8 | 2 | **14** | **14** | Q04b, Q04c, Q05b, Q05c, Q06b, Q09a, Q09b, Q10b, Q13b, Q24b |
| q9hm-q4 | 8 | **8** | 0 | 13 | 17 | Q04b, Q04c, Q05b, Q05c, Q06b, Q09a, Q09b, Q10b |
| q9hw65-q4 | 7 | 7 | 0 | 9 | 17 | Q04c, Q05c, Q06b, Q07, Q09a, Q09b, Q10b |
| q9h-q4 | 6 | 4 | 2 | 9 | 21 | Q04c, Q06b, Q09b, Q10b, Q18a, Q24c |

## Real-style test (74 queries, record only)

No q9h candidate passed the quick gate, so the full evals were skipped. The owner asked for the real-style test on
q9h-q4 (best `dev_long`) and q9hw35-q4 (best harness v2) anyway, to see whether the long-query training transferred.

| Model | Match | Code parses | Code runs |
| --- | --- | --- | --- |
| v18a-q4 | 0 | 63.5% | 0 |
| q9gm-q4 (`latest`) | 0 | 40.5% | 0 |
| q9h-q4 | 0 | 52.7% | 0 |
| q9hw35-q4 | **1** (rst00021, a 4,000-character query with 7 CTEs) | **56.8%** | **3** |

- **Some transfer:** q9hw35-q4 is the first model with any real-style pass, and its code parses more often than q9gm's.
- **Still far from solved:** the answers that parse almost all fail when Spark runs them, mostly unresolved columns
  and `NameError`s on long answers.

## Why hold-out dropped

The hold-out queries that changed, against q9gm-q4. A cell shows the result type when the query fails: `py_err` =
the PySpark code raised an error, `rows` = the code ran but the rows differ, `syntax` = the code doesn't parse.

| Query | q9gm | w10 | w20 | w35 | m (0.5) | w65 | q9h | Failure |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| holdout031 (medium, `UNION`) | ok | py_err | py_err | py_err | py_err | py_err | py_err | `unionByName` on sides with different column names |
| holdout041 (complex, share of total) | ok | py_err | py_err | ok | py_err | py_err | py_err | `F.round(..)` closed one bracket too early |
| holdout045 (complex) | ok | ok | ok | ok | syntax | syntax | syntax | bracket / quote slip |
| holdout003 (simple) | ok | ok | ok | ok | ok | py_err | py_err | `F.distinct(..)`, which doesn't exist |
| holdout042 (complex) | ok | ok | ok | ok | ok | ok | py_err | wrong table alias for a column |
| holdout058 (complex) | ok | ok | ok | rows | rows | ok | ok | `DISTINCT` lost before a `CROSS JOIN` (180 rows vs. 20) |

- **`unionByName` bias:** this comes from the generator. Every long_v21 `UNION ALL` stage was written with
  `unionByName`, which raised its share of the union lines in the mix from 40% (135 of 340 in `data_q9g`) to 87% (780 of
  894). Even the 10% blend learned to use it for a plain `UNION`, where Spark matches by position and the column names
  differ. **Fix first in any next round:** use `.union()` for `UNION [ALL]` and keep `unionByName` for the cases that
  need it.
- **Bracket slips:** these are still the main syntax problem. Harness v2 syntax errors stayed at 14–21 of 50.

## Kept after the close-out cleanup (2026-11-29)

The owner kept **q9gm-q4 as production** and **q9hw35-q4 for future retraining**, then closed the work. The cleanup
deleted:
- the segment folders `adapters_q9h_seg2…25` and the mid-run checkpoints
- the fused models `variants/work/hf_q9gm`, `hf_q9h0` and `hf_q9h`
- the GGUFs and Ollama tags of the other q9h candidates (`q9h0`, `q9h`, `q9hm`, `q9hw65`, `q9hw20`, `q9hw10`)

The record is [`../cleanup_2026-11-29.txt`](../cleanup_2026-11-29.txt). What remains:

| Item | Where |
| --- | --- |
| q9hw35-q4 | Ollama tag `sql2pyspark:q9hw35-q4` (`3f5e52c60d13`) and `variants/gguf/q9hw35-q4.gguf` |
| Start adapter (rank-192 q9gm) | `adapters_q9h_init/adapters.safetensors` (git-ignored, ~1 GB) |
| Final q9h adapter (step 9,600) | `adapters_q9h/adapters.safetensors` (git-ignored, ~1 GB) |
| Training mix | `data_q9h/` (in git) |

**To rebuild q9hw35 or train from it.** q9hw35 = 0.65·q9gm + 0.35·q9h. Both adapters are rank-192 LoRAs on the same
16 layers and scale, so q9hw35 is exactly one rank-384 LoRA:
```bash
cd sql2pyspark-mlx
.venv/bin/python qwen35_pilot/q9g/combine_adapters.py qwen35_pilot/adapters_q9hw35 \
  qwen35_pilot/adapters_q9h_init qwen35_pilot/adapters_q9h --weights 0.65 0.35
# then fuse_adapter / to_f16 / quant / tag from qwen35_pilot/variants/export_lib.sh, or use it as resume_adapter_file
```
Before training from it, fix the long_v21 `unionByName` bias (see above).

## Files

| File | What |
| --- | --- |
| `step0.sh`, `step0.log` | Step 0: exact rank-192 q9gm adapter, checks A + B |
| `memtest.yaml`, `memtest.log` | 50-step memory test (rank 192, 4,096 tokens) |
| `build_q9h.log` | Data mix build log (`polishmix/build_q9h.py`) |
| `chain_q9h.sh`, `chain_q9h.log` | Train → export → gate (cleaned of progress bars / Spark JSON lines) |
| `blends.sh`, `blends.log` | Extra blends at q9h weight 0.20 / 0.10 |
| `realstyle_extra.sh`, `realstyle_extra.log` | Record-only real-style test on q9h-q4 and q9hw35-q4 |
| `../variants/gate_q9h.py` | Quick-gate table with harness v2 + `dev_long` |
| `../lora_config_q9h.yaml` | Training config |
| `../data_q9h/` | Training mix (train / valid / stats.json) |
| `../../train_resumable.py` | Now with `--continue` and `--segment-save-every` |
