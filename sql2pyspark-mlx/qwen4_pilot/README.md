# qwen4_pilot — Qwen4-35B-A3B on 32 GB Mac mini (2026-12-13 → 12-14)

End-to-end loading, 3-round LoRA + Schema-Anchored ORPO fine-tuning, Spark execution benchmarking, and OpenAI-compatible serving of Alibaba's **Qwen4-35B-A3B** (the only open-weight Qwen4 model released as of 2026-12-14; no smaller dense Qwen4 4B/8B/9B/14B models exist yet) on the 32 GB Mac mini M6.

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

## Spark-Verified 11-Suite Scorecard (1,088 Queries)

| Eval Set | `v1_4bit` (R1) | `v2_4bit` (R2 SFT) | **`v3_orpo_4bit` (R3 ORPO)** | Qwen3.5-9B `q9r6w32-q4` (`latest`, 13 rounds) |
|---|---:|---:|---:|---:|
| **`holdout` (62)** | 61 / 62 | 61 / 62 | **62 / 62 (100.0%)** | 61 / 62 (98.4%) |
| **`holdout_v4` (25)** | 23 / 25 | 21 / 25 | **24 / 25 (96.0%)** | 21 / 25 (84.0%) |
| **`dev_short` (100)** | 96 / 100 | 98 / 100 | **99 / 100 (99.0%)** | 96 / 100 (96.0%) |
| **`schema_shift` (200)** | 190 / 200 | 191 / 200 | **192 / 200 (96.0%)** | 191 / 200 (95.5%) |
| **`complex_shift` (150)** | 135 / 150 | 139 / 150 | **139 / 150 (92.7%)** | 136 / 150 (90.7%) |
| **Unseen generalization subtotal (537)** | **505 / 537 (94.0%)** | **510 / 537 (95.0%)** | **516 / 537 (96.1%)** | **505 / 537 (94.0%)** |
| **`harness_v1` (21)** | 6 / 21 | 8 / 21 | **8 / 21 (38.1%)** | 8 / 21 (38.1%) |
| **`harness_v2` (50 strict)** | — | — | **9 / 50 (18.0%)** | 9 / 50 (18.0%) |
| **`dev_long` (100 strict)** | — | — | **78 / 100 (78.0%)** | **95 / 100 (95.0%)** |
| **`test_fixed` (150)** | 144 / 150 | 147 / 150 | **143 / 150 (95.3%)** | **150 / 150 (100%)** |
| **`complex_v8` (100)** | 85 / 100 | 90 / 100 | **87 / 100 (87.0%)** | **100 / 100 (100%)** |
| **`star_probe` (30)** | 25 / 30 | 28 / 30 | **26 / 30 (86.7%)**, 0 loops | **29 / 30 (96.7%)**, 0 loops |

### Key Takeaways
- **Dominates unseen generalization in 3 rounds:** `v3_orpo_4bit` beats 13-round `q9r6w32-q4` on **every single unseen-schema / holdout suite** (**516/537 = 96.1%** vs. **505/537 = 94.0%** — **34% fewer unseen failures**, including the first-ever **62/62 (100%)** on `holdout`, **24/25** on `holdout_v4`, **99/100** on `dev_short`, **192/200** on `schema_shift`, and **139/150** on `complex_shift`), and **ties** both Harness suites (`8/21`, `9/50` strict).
- **Remaining gap vs. `q9r6w32-q4`:** Only in-distribution synthetic sets (`complex_v8` 87 vs 100, `test_fixed` 143 vs 150, `star_probe` 26 vs 29, `dev_long` 78 vs 95) where `q9` had 10+ rounds and adapter blending (`w=0.32`). Linearly blending `v2_4bit` + `v3_orpo_4bit` or one more `long_v21`/synthetic-anchored pass can close those remaining synthetic gaps without touching the unseen lead.

## Serving Options on 32 GB Mac mini (Ollama Untouched)

| Serving Option | Active GPU RAM | Throughput | Setup / Trade-offs |
|---|---:|---:|---|
| **Current live (`q9r6w32-q4` via Ollama `:11434`)** | ~6.5 GiB | ~55 tok/s | Lowest RAM, live production (`https://sql2pyspark.praponb.com`) |
| **MLX `serve_q4.py` (`4bit-text` + `adapters_v3_orpo_4bit` + `ple_mmap` on `:11435`)** | **18.4 GiB** | **~42 tok/s** | Ready now, zero GGUF conversion, OpenAI `/v1/chat/completions`, keeps Ollama untouched; needs ~20 GiB free RAM when active |
| **`llama.cpp` GGUF (`Q4_K_M` / `IQ4_XS` + `-ot per_layer_token_embd=CPU`)** | ~19–22 GiB | ~45–55 tok/s | Requires upgrading `llama.cpp` past `b11406` + `mlx_lm.fuse` dequantize (114 GB BF16 temp disk) + `convert_hf_to_gguf.py` (`qwen4` exporter); Ollama `0.40.22` default Q4_K_M is ~36–37 GB (too big without CPU PLE offload) |

To launch the standalone Qwen4 OpenAI server locally (port 11435, Ollama untouched):
```bash
HF_HUB_OFFLINE=1 sql2pyspark-mlx/.venv-qwen4/bin/python sql2pyspark-mlx/qwen4_pilot/serve_q4.py \
  --model mlx-community/Qwen4-35B-A3B-4bit-text \
  --adapter-path sql2pyspark-mlx/qwen4_pilot/adapters_v3_orpo_4bit \
  --host 127.0.0.1 --port 11435 --chat-template-args '{"enable_thinking": false}'
```
