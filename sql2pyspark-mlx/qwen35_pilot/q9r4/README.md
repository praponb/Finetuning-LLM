# q9r4 — long real-style Kimi round (2026-12-09) — BLOCKED on Kimi credit

Item 3 of `PENDING_ITEMS.md`: improve the long-query / real-style runtime failures with verified Kimi pairs (the old
Step B idea), instead of more short template forms. The owner approved a **~$50 pilot** and auto-promotion if the
result is clean + better than `q9r3w24-q4`.

## What happened

- Generator: `realstyle_v19/generate.py --n 300 --split train --workers 10 --budget 50 --effort high --seed 2029
  --out realstyle_v19/q9r4` (started 13:10 Bangkok).
- **16 verified pairs / 300 cases** ($4.53 spent, $0.28 per pair). 284 cases failed with HTTP 429: 199 rate limits and
  **85 "credit balance is running low"**.
- Balance API at 13:44: `available_balance 0`, `voucher_balance 0`, `cash_balance −1.24` → generation stopped; no
  further spend is possible without a top-up.
- The 16 pairs are kept (too few for a meaningful training round).

## Resume (if the account is topped up)

The 16 verified pairs are kept (committed), so a rerun skips them and starts the remaining cases fresh; use fewer
workers (4–6) to avoid the per-minute 429s:

```bash
cd sql2pyspark-mlx
caffeinate -s -i .venv/bin/python realstyle_v19/generate.py --n 300 --split train --workers 5 --budget 50 \
  --effort high --seed 2029 --out realstyle_v19/q9r4
.venv/bin/python qwen35_pilot/q9r4/build_data.py            # data_q9r4 (eval SQL excluded, <= 4,000 tokens)
zsh qwen35_pilot/q9r4/train.sh                              # 2,000 SFT micro-batches from adapters_q9r3
zsh qwen35_pilot/q9r4/screen.sh                             # blends 0.20-0.32, hold-out/v12/fixed
zsh qwen35_pilot/q9i/full_evals.sh <best tag>               # full 12-set evals
```

Baseline to beat (`q9r3w24-q4`): real-style **1/74**, dev_long 60, harness v2 10, failures 103, name slips 29; clean =
no full-eval set more than 1 below q9r3w24.

## Files

| File | What |
| --- | --- |
| `build_data.py` | turns the verified Kimi cases into `data_q9r4` (excludes every eval SQL, incl. the 74-query real-style set; ≤ 4,000 Qwen tokens; replay from `q9i/replay.jsonl`) |
| `../lora_config_q9r4.yaml` | rank 192, 4,096 tokens, 2,000 iters, lr 3e-6 → 3e-7, resumes `adapters_q9r3` |
| `train.sh`, `mk.sh`, `screen.sh` | training with restarts/guard, blend + Q4 export, hold-out/v12/fixed screen |
| `../../realstyle_v19/q9r4/cases.jsonl` + `report.json` | the 16 verified pairs and the run report (committed) |

The 284 retryable error rows (`failed.jsonl`) and the noisy generator log were deleted in the 2026-12-09 close-out
cleanup; a rerun rebuilds the retry list from the seed.
