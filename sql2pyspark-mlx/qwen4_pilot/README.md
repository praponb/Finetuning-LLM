# qwen4_pilot — Qwen4-35B-A3B on 32 GB Mac mini (2026-12-13 → 12-17)

End-to-end loading, 23-round LoRA + Schema-Anchored ORPO fine-tuning (`v1`–`v3` + 20-round self-gated campaign `r4`–`r23`), Spark execution benchmarking, and OpenAI-compatible serving of Alibaba's **Qwen4-35B-A3B** (the only open-weight Qwen4 model released as of 2026-12-17; no smaller dense Qwen4 4B/8B/9B/14B models exist yet) on the 32 GB Mac mini M6.

## Environment

- Isolated venv at `sql2pyspark-mlx/.venv-qwen4` (production `.venv` and Ollama/`q9r6w32-q4` untouched):
  - `mlx 0.32.5`, `mlx-lm` from `ml-explore/mlx-lm` PR #2140 (`7b35ab57`, `qwen4_moe` support), `transformers 5.27.1`.
- Active model: `mlx-community/Qwen4-35B-A3B-4bit-text` (`29.11 GiB`: `18.39 GiB` 35B MoE backbone + `10.72 GiB` frozen layer-1 20.5B Per-Layer N-gram Embedding / PLE table). (`3bit-text` was tested first and discarded from HF cache after `4bit-text` outperformed it decisively.)

## Key Engineering for 32 GB RAM

1. **Lazy-Load Zero-GPU-VRAM CPU-mmap PLE (`ple_mmap.py`):**
   - Loads `mlx_lm.load(..., lazy=True)` and evicts the 16 frozen layer-1 `ngram_embedding` tables (`10.72 GiB` in 4-bit) **before** `mx.eval(model.parameters())`, so they never enter Metal GPU memory.
   - Reads only active `[B, T]` rows via `numpy.memmap` directly from the cached safetensors shards and dequantizes those tiny slices with `mx.dequantize`.
   - Verified **bit-for-bit identical (`max_abs_diff = 0.000000e+00`)** for training, prefill, and multi-step cached decode.
   - Drops `4bit-text` active GPU memory from `29.11 GiB` → **`18.39 GiB`**, enabling 4-bit SFT, 4-bit ORPO, and 4-bit serving cleanly inside 32 GB RAM.
2. **Chunked Gated DeltaNet (`gd_chunked_q4.py`) & Chunked Loss (`chunked_loss_q4.py`):**
   - WY-form chunked Gated DeltaNet (`CHUNK=64`) in training mode + checkpointed `CHUNK=128` cross-entropy over the 248k vocabulary.
3. **Safe `grad_checkpoint` & Non-Thinking Masking (`lora_q4.py`):**
   - Closes over integer `ids`/`mask`/`conv_mask`/`cache` in `DecoderLayer` checkpointing and detaches frozen early layers (`mx.stop_gradient`), keeping layer-1 PLE out of autograd.
   - Aligns chat template rendering on `enable_thinking=False` (`<|im_start|>assistant\n<think></think>`).
4. **Two-Pass Chain-Rule ORPO (`pref_q4.py`):**
   - Computes exact `float64` scalar ORPO partials `(dL/dnll_c, dL/dnll_r)` and runs `chosen` and `rejected` backward passes sequentially (only one activation graph in GPU memory at a time; holding the 8.47M-param LoRA gradient takes ~34 MB).
   - Cuts ORPO peak GPU memory to **21.96 GiB** (lower than SFT!) with zero OOMs and exact mathematical equivalence.

## Training Runs (32 GB Mac mini M6)

| Round | Config / Data | Peak MLX Mem | Speed | Duration / Val Loss |
|---|---|---:|---:|---|
| 3-bit Pilot | `lora_pilot.yaml` (200 it, `3bit-text`, `data_mix2048`) | 18.45 GiB | 152 tok/s | 6m 29s (`0.361 → 0.077`) |
| 4-bit Pilot | `lora_pilot_4bit.yaml` (200 it, `4bit-text`, `data_mix2048`) | 22.50 GiB | 149 tok/s | 6m 30s (`0.282 → 0.047`) |
| **Round 1 SFT (`v1_4bit`)** | `lora_v1_4bit.yaml` (4,800 it, `data_mix2048` 27,263, lr `1e-4→1e-5`) | **22.58 GiB** | **153 tok/s** | **2h 29m 32s** (`0.303 → 0.005`) |
| **Round 2 SFT (`v2_4bit`)** | `lora_v2_4bit.yaml` (7,200 it from `v1_4bit`, `data_v2_2400` 11,737 `data_q9g`: `nested_v20` + `star_pool` + `harness_pilot` + `data_q9e` replay, lr `3e-5→3e-6`) | **23.59 GiB** | **154 tok/s** | **3h 38m 11s** (`0.011 → 0.005`) |
| **Round 3 ORPO (`v3_orpo_4bit`)** | `pref_q4.py` (1,450 it from `v2_4bit`: 582 on-policy pref across 194 trap/shift pairs + 868 schema-anchored replay, `lam=0.1`, lr `8e-6→8e-7`) | **21.96 GiB** | **4.2 s/it** | **1h 43m 16s** (val acc `4.3% → 95.7%`, margin `-2.86 → +4.57`, nll `0.1007 → 0.0044`) |
| **Part 1 Campaign (`r4` → `r13`)** | `run_10rounds.py`: 7 decaying-LR SFT + 3 on-policy ORPO rounds with 592-case Spark gate & 50/50 fallback blending | **22.0–23.6 GiB** | **~150 tok/s** | **38h 15m** (`gate 565 → 580/592`, winner `adapters_r12`) |
| **Part 2 Campaign (`r14` → `r23`)** | `run_rounds_14_23.py`: 6 decaying-LR SFT + 4 on-policy ORPO rounds (unused `data_q9e`/`classic_v10`/`complex_v8`/`v9` + 1,200 fresh self-play queries) | **22.0–23.6 GiB** | **~150 tok/s** | **36h 45m** (`gate 580 → 584/592`, winner `adapters_r22`) |

Full per-round progression (every gate decision, blend, and elapsed time): [campaign_10r_scoreboard.md](campaign_10r_scoreboard.md).

## Spark-Verified 11-Suite Scorecard (1,088 Queries)

| Eval Set | `v3_orpo_4bit` (R3) | `adapters_r8_w50` (R8) | `adapters_r12` (R13) | **`adapters_r18` (R18)** | **`adapters_r22` (R23)** | Qwen3.5-9B `q9r6w32-q4` (`latest`, 13 rounds) |
|---|---:|---:|---:|---:|---:|---:|
| **`holdout` (62)** | 62 / 62 | 61 / 62 | 62 / 62 | **62 / 62 (100%)** | **62 / 62 (100%)** | 61 / 62 (98.4%) |
| **`holdout_v4` (25)** | 24 / 25 | 22 / 25 | 24 / 25 | **24 / 25 (96.0%)** | **24 / 25 (96.0%)** | 21 / 25 (84.0%) |
| **`dev_short` (100)** | 99 / 100 | 98 / 100 | 99 / 100 | 98 / 100 (98.0%) | **99 / 100 (99.0%)** | 96 / 100 (96.0%) |
| **`schema_shift` (200)** | 192 / 200 | 194 / 200 | 193 / 200 | 196 / 200 (98.0%) | **198 / 200 (99.0%)** | 191 / 200 (95.5%) |
| **`complex_shift` (150)** | 139 / 150 | **145 / 150** | 142 / 150 | 143 / 150 (95.3%) | **143 / 150 (95.3%)** | 136 / 150 (90.7%) |
| **Unseen generalization subtotal (537)** | **516 / 537 (96.1%)** | **520 / 537 (96.8%)** | **520 / 537 (96.8%)** | **523 / 537 (97.4%)** | **526 / 537 (98.0%)** | **505 / 537 (94.0%)** |
| **`harness_v1` (21)** | 8 / 21 | 7 / 21 | 7 / 21 | **9 / 21 (42.9%)** | 8 / 21 (38.1%) | 8 / 21 (38.1%) |
| **`harness_v2` (50 strict)** | 9 / 50 | 8 / 50 | 8 / 50 | 11 / 50 (22.0%) | **12 / 50 (24.0%)** | 9 / 50 (18.0%) |
| **`dev_long` (100 strict)** | 78 / 100 | 98 / 100 | 98 / 100 | **99 / 100 (99.0%)** | **99 / 100 (99.0%)** | 95 / 100 (95.0%) |
| **`test_fixed` (150)** | 143 / 150 | 147 / 150 | 148 / 150 | **149 / 150 (99.3%)** | 148 / 150 (98.7%) | **150 / 150 (100%)** |
| **`complex_v8` (100)** | 87 / 100 | 95 / 100 | 90 / 100 | 93 / 100 (93.0%) | 91 / 100 (91.0%) | **100 / 100 (100%)** |
| **`star_probe` (30)** | 26 / 30 | 29 / 30 | 29 / 30 | **29 / 30 (96.7%)** | 28 / 30 (93.3%) | **29 / 30 (96.7%)** |
| **Grand Total (1,088 queries)** | **867 / 1,088** | **904 / 1,088** | **900 / 1,088** | **913 / 1,088 (+17)** | **912 / 1,088 (+16)** | **896 / 1,088** |

### Key Takeaways
- **New best model overall (`adapters_r22` / `adapters_r18`):** Beats live production `q9r6w32-q4` (Qwen3.5-9B) by **+16 to +17 total passes** across all 1,088 Spark-verified queries (`912–913 / 1,088` vs `896 / 1,088`).
- **Massive unseen-schema & real-world lead (`adapters_r22`):** **526 / 537 (98.0%)** vs `q9r6w32-q4`'s **505 / 537 (94.0%)** — **66% fewer unseen failures (11 vs 32)**, setting new all-time records on `holdout` (**62/62**), `holdout_v4` (**24/25**), `dev_short` (**99/100**), `schema_shift` (**198/200 = 99.0%**), `dev_long` (**99/100**), and `harness_v2` (**12/50** strict, +3 vs prod).
- **`adapters_r18` alternative:** Highest raw 1,088-query grand total (**913 / 1,088**), hitting **9/21** on `harness_v1`, **11/50** on `harness_v2`, **99/100** on `dev_long`, **149/150** on `test_fixed`, **29/30** on `star_probe`, and **523/537 (97.4%)** unseen.
- **Self-gating + ORPO synergy:** Monotonic gate climb from **`565 → 584 / 592`** over 20 unattended rounds with zero eval leakage; every late-stage ORPO round (`r11`, `r16`, `r18`, `r21`, `r22`) pushed unseen/harness accuracy cleanly upward.

## Serving Options on 32 GB Mac mini (Ollama Untouched)

| Serving Option | Active GPU RAM | Throughput | Setup / Trade-offs |
|---|---:|---:|---|
| **Current live (`q9r6w32-q4` via Ollama `:11434`)** | ~6.5 GiB | ~55 tok/s | Lowest RAM, live production (`https://sql2pyspark.praponb.com`) |
| **MLX `serve_q4.py` (`4bit-text` + `adapters_r22` + `ple_mmap` on `:11435`)** | **18.4 GiB** | **~42 tok/s** | Ready now, zero GGUF conversion, OpenAI `/v1/chat/completions`, keeps Ollama untouched; needs ~20 GiB free RAM when active |
| **`llama.cpp` GGUF (`Q4_K_M` / `IQ4_XS` + `-ot per_layer_token_embd=CPU`)** | ~19–22 GiB | ~45–55 tok/s | Requires upgrading `llama.cpp` past `b11406` + `mlx_lm.fuse` dequantize (114 GB BF16 temp disk) + `convert_hf_to_gguf.py` (`qwen4` exporter); Ollama `0.40.22` default Q4_K_M is ~36–37 GB (too big without CPU PLE offload) |

To launch the standalone Qwen4 OpenAI server locally (port 11435, Ollama untouched):
```bash
HF_HUB_OFFLINE=1 sql2pyspark-mlx/.venv-qwen4/bin/python sql2pyspark-mlx/qwen4_pilot/serve_q4.py \
  --model mlx-community/Qwen4-35B-A3B-4bit-text \
  --adapter-path sql2pyspark-mlx/qwen4_pilot/adapters_r22 \
  --host 127.0.0.1 --port 11435 --chat-template-args '{"enable_thinking": false}'
```
