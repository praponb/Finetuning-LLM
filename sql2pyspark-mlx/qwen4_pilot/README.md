# qwen4_pilot — Qwen4-35B-A3B on 32 GB Mac mini (2026-12-13)

End-to-end loading, LoRA fine-tuning, and Spark execution benchmarking of Alibaba's **Qwen4-35B-A3B** (the only open-weight Qwen4 model released as of 2026-12-13; no smaller dense Qwen4 4B/8B/9B/14B models exist yet) on the 32 GB Mac mini M6.

## Environment

- Isolated venv at `sql2pyspark-mlx/.venv-qwen4` (production `.venv` and Ollama/`q9r6w32-q4` untouched):
  - `mlx 0.32.5`, `mlx-lm` from `ml-explore/mlx-lm` PR #2140 (`7b35ab57`, `qwen4_moe` support), `transformers 5.27.1`.
- Models tested:
  - `mlx-community/Qwen4-35B-A3B-3bit-text` (`22.65 GiB`, deleted from HF cache after `4bit-text` beat it decisively)
  - `mlx-community/Qwen4-35B-A3B-4bit-text` (`29.11 GiB`: `18.39 GiB` backbone + `10.72 GiB` layer-1 PLE)

## Key Engineering for 32 GB RAM

1. **Lazy-Load Zero-GPU-VRAM CPU-mmap PLE (`ple_mmap.py`):**
   - Loads `mlx_lm.load(..., lazy=True)` and evicts the 16 frozen layer-1 `ngram_embedding` tables (`10.72 GiB` in 4-bit) **before** `mx.eval(model.parameters())`, so they never enter Metal GPU memory.
   - Reads only active `[B, T]` rows via `numpy.memmap` directly from the cached safetensors shards and dequantizes those tiny slices with `mx.dequantize`.
   - Verified **bit-for-bit identical (`max_abs_diff = 0.000000e+00`)** for training, prefill, and multi-step cached decode.
   - Drops `4bit-text` active GPU memory from `29.11 GiB` → **`18.39 GiB`**, enabling both 4-bit LoRA training (`seq <= 2400`) and 4-bit inference cleanly inside 32 GB RAM.
2. **Chunked Gated DeltaNet (`gd_chunked_q4.py`) & Chunked Loss (`chunked_loss_q4.py`):**
   - WY-form chunked Gated DeltaNet (`CHUNK=64`) in training mode + checkpointed `CHUNK=128` cross-entropy over the 248k vocabulary.
3. **Safe `grad_checkpoint` & Non-Thinking Masking (`lora_q4.py`):**
   - Closes over integer `ids`/`mask`/`conv_mask`/`cache` in `DecoderLayer` checkpointing and detaches frozen early layers (`mx.stop_gradient`), keeping layer-1 PLE out of autograd.
   - Patches `ChatDataset.process` with `enable_thinking=False` to align prompt masking with `<|im_start|>assistant\n<think></think>`.

## Training Runs (32 GB Mac mini M6)

| Run | Model / Data | Peak MLX Mem | Throughput | Duration / Val Loss |
|---|---|---:|---:|---|
| `lora_pilot.yaml` (200 it) | `3bit-text`, `data_mix2048`, 16L r16 | 18.45 GiB | 152 tok/s | 6m 29s (`0.361 → 0.077`) |
| `lora_pilot_4bit.yaml` (200 it) | `4bit-text`, `data_mix2048`, 16L r16 | 22.50 GiB | 149 tok/s | 6m 30s (`0.282 → 0.047`) |
| **`lora_v1_4bit.yaml` (4,800 it)** | **`4bit-text`, `data_mix2048` (27,263), lr `1e-4 → 1e-5`** | **22.58 GiB** | **153 tok/s** | **2h 29m 32s (`0.303 → 0.005`)** |
| **`lora_v2_4bit.yaml` (7,200 it)** | **`4bit-text`, resumed from `v1_4bit` on `data_v2_2400` (11,737 `data_q9g`: `nested_v20` + `star_pool` + `harness_pilot` + `data_q9e` replay), lr `3e-5 → 3e-6`** | **23.59 GiB** | **154 tok/s** | **3h 38m 11s (`0.011 → 0.005`)** |

## Spark-Verified Benchmark Scorecard (838 Queries)

| Eval Set | `v1_4bit` (R1 SFT) | **`v2_4bit` (R2 SFT)** | Delta (`v1 → v2`) | Qwen3.5-9B `q9r6w32-q4` (13 rounds + ORPO `latest`) |
|---|---:|---:|---:|---:|
| **`dev_short` (100)** | 96 / 100 | **98 / 100 (98.0%)** | **+2** | 96 / 100 (96.0%) |
| **`complex_shift` (150)** | 135 / 150 | **139 / 150 (92.7%)** | **+4** | 136 / 150 (90.7%) |
| **`schema_shift` (200)** | 190 / 200 | **191 / 200 (95.5%)** | **+1** | 191 / 200 (95.5%) |
| **`holdout` (62)** | 61 / 62 | **61 / 62 (98.4%)** | 0 | 61 / 62 (98.4%) |
| **`holdout_v4` (25)** | 23 / 25 | **21 / 25 (84.0%)** | −2 | 21 / 25 (84.0%) |
| **`harness_v1` (21)** | 6 / 21 | **8 / 21 (38.1%)** | **+2** | 8 / 21 (38.1%) |
| **`test_fixed` (150)** | 144 / 150 | **147 / 150 (98.0%)** | **+3** | 150 / 150 (100%) |
| **`complex_v8` (100)** | 85 / 100 | **90 / 100 (90.0%)** | **+5** | 100 / 100 (100%) |
| **`star_probe` (30)** | 25 / 30 | **28 / 30 (93.3%)**, 0 loops | **+3** | 29 / 30 (96.7%), 0 loops |
| **Total passed (838 cases)** | **765 / 838 (91.3%)** | **783 / 838 (93.4%)** | **+18** | **792 / 838 (94.5%)** |
| **Syntax valid (838 cases)** | 837 / 838 (99.9%) | **837 / 838 (99.9%)** | 0 | — |

## Takeaways

After just **2 SFT rounds** (zero ORPO self-play yet), **`Qwen4-35B-A3B-4bit-text` (`v2_4bit`)**:
- Sets **new all-time records** on unseen/generalization benchmarks: **`dev_short` 98/100 (+2 vs `q9r6w32-q4`)** and **`complex_shift` 139/150 (+3 vs `q9r6w32-q4`)**.
- **Ties** `q9r6w32-q4` on `schema_shift` (`191/200`), `holdout` (`61/62`), `holdout_v4` (`21/25`), and `harness_v1` (`8/21`, 13/21 run), with **0 loops** on `star_probe` and **99.9% valid Python syntax** across all 838 queries.
- Remaining gap vs `q9r6w32-q4` is strictly on in-distribution synthetic sets (`complex_v8` 90 vs 100, `test_fixed` 147 vs 150, `star_probe` 28 vs 29) — prime targets for a free **Round 3 schema-anchored ORPO self-play** pass (plus `dev_long` / `harness_v2` / remaining 12-set evaluation).
