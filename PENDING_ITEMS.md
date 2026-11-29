# Pending items

Last updated: 2026-11-29 17:30 Bangkok time

Nothing is required right now. Every item below is optional.

## Current state

| Area | State |
|---|---|
| GitHub | Public repo `praponb/Finetuning-LLM`. No open PRs. `main` and `b_pbv_main` both at `a264312f7`. |
| Repo cleanup (2026-11-29) | Done. The old LoRA adapters and training mixes were removed from git and from its history; the files stay on the Mac. PRs #58 (cleanup) and #59 (docs: repo is public) merged. The pre-rewrite backup was deleted. A secret scan of the history found nothing. |
| Model work | Closed. Nothing running. |
| Production model | `sql2pyspark:latest` = `q9gm-q4` (since 2026-11-27 12:02). Rollback: `q9df3-q4`. |
| Other Ollama tags | `q9hw35-q4` (kept for future retraining), `q9df3-q4`, `v18a-q4`, `v18a` |
| Site | <https://sql2pyspark.praponb.com> on the Mac mini, responding |

## Optional items

| # | Item | Who | Notes |
|---|---|---|---|
| 1 | Ask GitHub Support to drop the old data still held by past PRs | Owner | GitHub keeps reporting about 1.25 GB until then (the branches themselves are about 205 MiB). Likely declined, because Support only removes sensitive data. Ticket details below. |
| 2 | Next training round | Owner decides | Fix the long-query generator (`sql2pyspark-mlx/long_v21`) so SQL `UNION` becomes `.union` instead of always `unionByName`, then retrain or reblend q9h. To rebuild q9hw35: `sql2pyspark-mlx/qwen35_pilot/q9g/combine_adapters.py out adapters_q9h_init adapters_q9h --weights 0.65 0.35`. |
| 3 | Remove `raw_pairs/` from the repo | Owner decides | 66K per-pair `.sql`/`.py` files kept on purpose (`sql2pyspark-mlx/raw_pairs/`, `sql2pyspark-mlx/complex_v8/raw_pairs/`). Each pair is also in `verified.jsonl`. |

## GitHub Support ticket details (item 1)

Open a ticket at <https://support.github.com> and ask GitHub to remove the old pull request references, run garbage collection and clear cached views after a history rewrite.

- **Repository:** `praponb/Finetuning-LLM`
- **Number of affected pull requests:** 56 (#2 to #57)
- **First changed commit:** `96b25ee74d02a2ef8da25622005c2c5668e0560a`
- **Git LFS objects:** none

If they agree, PRs #2–#57 keep their descriptions and comments, but their code diffs stop showing.
