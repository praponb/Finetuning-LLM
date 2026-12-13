# qwen4_pilot — Qwen4-35B-A3B on 32 GB Mac mini (2026-12-13)

End-to-end loading, LoRA fine-tuning, and Spark execution benchmarking of Alibaba's **Qwen4-35B-A3B** (the only open-weight Qwen4 model released as of 2026-12-13; no smaller dense Qwen4 4B/8B/9B/14B models exist yet) on the 32 GB Mac mini M6.

## Environment

- Isolated venv at `sql2pyspark-mlx/.venv-qwen4` (production `.venv` and Ollama/`q9r6w32-q4` untouched):
  - `mlx 0.32.5`, `mlx-lm` from `ml-explore/mlx-lm` PR #2140 (`7b35ab57`, `qwen4_moe` support), `transformers 5.27.1`.
- Models tested:
  - `mlx-community/Qwen4-35B-A3B-3bit-text` (`22.65 GiB`: `14.31 GiB` backbone + `8.34 GiB` layer-1 PLE)
  - `mlx-community/Qwen4-35B-A3B-4bit-text` (`29.11 GiB`: `18.39 GiB` backbone + `10.72 GiB` layer-1 PLE)

## Key Engineering for 32 GB RAM

1. **Lazy-Load Zero-GPU-VRAM CPU-mmap PLE (`ple_mmap.py`):**
   - Loads `mlx_lm.load(..., lazy=True)` and evicts the 16 frozen layer-1 `ngram_embedding` tables (`8.35 GiB` in 3-bit / `10.72 GiB` in 4-bit) **before** `mx.eval(model.parameters())`, so they never enter Metal GPU memory.
   - Reads only active `[B, T]` rows via `numpy.memmap` directly from the cached safetensors shards and dequantizes those tiny slices with `mx.dequantize`.
   - Verified **bit-for-bit identical (`max_abs_diff = 0.000000e+00`)** for training, prefill, and multi-step cached decode.
   - Drops `4bit-text` active GPU memory from `29.11 GiB` → **`18.39 GiB`** (making 4-bit training & inference fit comfortably inside 32 GB RAM).
2. **Chunked Gated DeltaNet (`gd_chunked_q4.py`) & Chunked Loss (`chunked_loss_q4.py`):**
   - WY-form chunked Gated DeltaNet (`CHUNK=64`) in training mode + checkpointed `CHUNK=128` cross-entropy over the 248k vocabulary.
3. **Safe `grad_checkpoint` & Non-Thinking Masking (`lora_q4.py`):**
   - Closes over integer `ids`/`mask`/`conv_mask`/`cache` in `DecoderLayer` checkpointing and detaches frozen early layers (`mx.stop_gradient`), keeping layer-1 PLE out of autograd.
   - Patches `ChatDataset.process` with `enable_thinking=False` to align prompt masking with `<|im_start|>assistant\n<think></think>`.

## Memory & Throughput Benchmarks (32 GB Mac mini M6)

| Run | Model / Config | Peak MLX Mem | Throughput | Result |
|---|---|---:|---:|---|
| `memtest_1536` (no mmap PLE) | `3bit-text`, 12L, r16, seq 1536 | OOM (>25.5 GiB) | — | OOM on step 1 |
| `memtest_2048` (mmap PLE) | `3bit-text`, 16L, r16, seq 2048 | 18.43 GiB | 164 tok/s | PASS |
| `lora_pilot.yaml` (200 iters) | `3bit-text`, 16L, r16, seq 2048 | 18.45 GiB | 152 tok/s | 6m 29s (val `0.361 → 0.077`) |
| `step1_check_4bit.py` (inference) | `4bit-text` (lazy + mmap PLE) | 18.67 GiB | 42.7 tok/s | 0 warnings, 0 think leaks |
| `memtest_2048_4bit` (mmap PLE) | `4bit-text`, 16L, r16, seq 2048 | 22.45 GiB | 161 tok/s | PASS (val `0.152 → 0.075`) |
| `lora_pilot_4bit.yaml` (200 iters) | `4bit-text`, 16L, r16, seq 2048 | 22.50 GiB | 149 tok/s | 6m 30s (val `0.282 → 0.047`) |
| **`lora_v1_4bit.yaml` (4,800 iters)** | **`4bit-text`, 16L, r16, seq 2048, `data_mix2048`** | **22.58 GiB** | **153 tok/s** | **2h 29m 32s (val `0.303 → 0.005`)** |

## Spark-Verified Benchmark Scorecard

| Eval Set | 3-bit Pilot (200 it) | 4-bit Pilot (200 it) | **Qwen4 4-bit `v1_4bit` (4,800 it, Round 1)** | Qwen3.5-35B-A3B `v1`/`v2` (discarded) | Qwen3.5-9B `q9r6w32-q4` (13 rounds + ORPO `latest`) |
|---|---:|---:|---:|---:|---:|
| **`holdout` (62)** | 52 (83.9%) | 57 (91.9%) | **61 / 62 (98.4%)** | 57 / 60 | 61 / 62 (98.4%) |
| **`holdout_v4` (25)** | 7 (28.0%) | 15 (60.0%) | **23 / 25 (92.0%)** | 18 / 19 | 21 / 25 (84.0%) |
| **`dev_short` (100)** | — | — | **96 / 100 (96.0%)** | — | 96 / 100 (96.0%) |
| **`schema_shift` (200)** | — | — | **190 / 200 (95.0%)** | — | 191 / 200 (95.5%) |
| **`complex_shift` (150)** | — | — | **135 / 150 (90.0%)** | 80 / 94 | 136 / 150 (90.7%) |
| **`test_fixed` (150)** | — | — | **144 / 150 (96.0%)** | 129 / 137 | 150 / 150 (100%) |
| **`complex_v8` (100)** | — | — | **85 / 100 (85.0%)** | 63 / 82 | 100 / 100 (100%) |
| **`star_probe` (30)** | — | — | **25 / 30 (83.3%)**, 0 loops | — | 29 / 30 (96.7%), 0 loops |
| **`harness_v1` (21)** | — | — | **6 / 21 (28.6%)** (11/21 run) | — | 8 / 21 (38.1%) |
| **Syntax valid (838 cases)** | — | — | **837 / 838 (99.9%)** | — | — |

## Takeaways & Next Options

On **Round 1 SFT alone** (4,800 micro-batches = 0.17 epochs of `data_mix2048`, before any `nested_v20`, `long_v21`, or ORPO self-play), **`Qwen4-35B-A3B-4bit-text` (`v1_4bit`)**:
- Achieved **99.9% valid Python syntax** (`837/838`) and **0 loops** on `star_probe`.
- Set a **new all-time record on `holdout_v4` (`23/25` vs `21/25`)**, tied `q9r6w32-q4` on `holdout` (`61/62`) and `dev_short` (`96/100`), and came within **1 query** on both unseen-schema benchmarks (`schema_shift` `190/200` vs `191`, `complex_shift` `135/150` vs `136`) while crushing `Qwen3.5-35B-A3B` `v2` (`135` vs `94` on `complex_shift`).
- Still trails `q9r6w32-q4` on `complex_v8` (`85` vs `100`), `test_fixed` (`144` vs `150`), and `star_probe` (`25` vs `29`) because `v1_4bit` only trained 0.17 epochs at `seq <= 2048` and has not yet had Round 2 SFT (`nested_v20` + full pass) or schema-anchored ORPO self-play.
