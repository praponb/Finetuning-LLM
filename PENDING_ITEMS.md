# Pending items

Last updated: 2026-12-11 17:18 Bangkok time

Nothing is required right now. Every item below is optional.

## Current state

| Area | State |
|---|---|
| GitHub | Public repo `praponb/Finetuning-LLM`. The q9i2 → q9r3 campaign is committed on `b_pbv_main` and merged to `main` via PR #65. |
| Repo cleanup (2026-11-29) | Done. Old LoRA adapters and training mixes removed from git and history; files stay on the Mac. PRs #58/#59 merged; the pre-rewrite backup was deleted; the secret scan found nothing. 2026-12-09: the 66,210 per-pair `raw_pairs/` `.sql`/`.py` files were removed from git (the consolidated `verified.jsonl`, meta and reports stay; per-pair files are rebuildable and now git-ignored). |
| Model work (2026-12-11) | Done. `q9r5` (free targeted trap self-play ORPO from `adapters_q9r3`: 382 verified trap queries, 273 greedy fails, 1,500 iters) eliminated the `||` / `0L` / `F.timestampdiff` / `pivot()` bugs (`q9r5w30-q4`: `dev_long` **94/100** vs. 60, `dev_short` **97** vs. 95, `v11` **300/300**; `q9r5w24-q4`: harness v2 **13/50** strict), but `q9r5w30-q4` lost 2 on `schema_shift` (190 vs. 192; failures 107 vs. 103) → **not promoted; `q9r3w24-q4` stays `latest`**. Record: `sql2pyspark-mlx/qwen35_pilot/q9r5/README.md`. Nothing running. |
| Production model | `sql2pyspark:latest` = **q9r3w24-q4** (`6d3ca07e4957`, since 2026-12-09 ~12:00). Rollback: `q9gm-q4`. Root `sql2pyspark-q4.gguf` = q9r3w24-q4; `sql2pyspark.gguf` stays v18a Q8_0. |
| Other Ollama tags | `q9r3w24-q4`, `q9gm-q4`, `q9hw35-q4`, `q9df3-q4`, `v18a-q4`, `v18a` |
| Disk cleanup (2026-12-09) | Done: 25 q9h2 segment dirs, all mid-run checkpoints, the fused work dirs (34 GB), 31 candidate GGUFs and tags, the non-promoted combined blend adapters and the raw pools. 424 GB → 358 GB used. Record: `sql2pyspark-mlx/qwen35_pilot/cleanup_2026-12-09.txt`. |
| Site | <https://sql2pyspark.praponb.com> on the Mac mini, responding; AppTest 7/7 on the new model. |

## Optional items

| # | Item | Who | Notes |
|---|---|---|---|
| 1 | Ask GitHub Support to drop the old data still held by past PRs | Owner | GitHub keeps reporting about 1.25 GB until then (the branches are about 205 MiB). Likely declined, because Support only removes sensitive data. Ticket details below. |
| 2 | Long-query round (was item 3) | Owner decides | **BLOCKED on Kimi credit.** The approved ~$50 pilot generated only **16 of 300** verified long pairs ($4.53 spent) — 284 cases failed with HTTP 429 (199 rate limits + 85 "credit balance is running low"); the account balance is 0 (`cash_balance −1.24`). Closed out; the 16 pairs and the pipeline are kept (`qwen35_pilot/q9r4/`, `lora_config_q9r4.yaml`). Once funded, rerun the generator with 4–6 workers to the same $50 cap (it skips the 16 kept cases), then train/screen/evaluate; auto-promote if clean + better than q9r3w24 (record: `qwen35_pilot/q9r4/README.md`). |

## GitHub Support ticket details (item 1)

Open a ticket at <https://support.github.com> and ask GitHub to remove the old pull request references, run garbage collection and clear cached views after a history rewrite.

- **Repository:** `praponb/Finetuning-LLM`
- **Number of affected pull requests:** 56 (#2 to #57)
- **First changed commit:** `96b25ee74d02a2ef8da25622005c2c5668e0560a`
- **Git LFS objects:** none

If they agree, PRs #2–#57 keep their descriptions and comments, but their code diffs stop showing.
