# Pending items

Last updated: 2026-12-06 01:30 Bangkok time

Nothing is required right now. Every item below is optional.

## Current state

| Area | State |
|---|---|
| GitHub | Public repo `praponb/Finetuning-LLM`. No open PRs. Before this round `main` and `b_pbv_main` were both at `e6339f8b5`. |
| Repo cleanup (2026-11-29) | Done. The old LoRA adapters and training mixes were removed from git and from its history; the files stay on the Mac. PRs #58 (cleanup) and #59 (docs: repo is public) merged. The pre-rewrite backup was deleted. A secret scan of the history found nothing. |
| Model work | Item #2 done 2026-12-06: `long_v21` UNION fixed (0 `unionByName`), q9i ORPO fix round ran. **`q9iw20-q4` is better than q9gm overall but v12 held-out is 247 vs. 249 (−2), so it was not promoted** (rule: no set more than 1 below q9gm). Nothing running. |
| Production model | `sql2pyspark:latest` = `q9gm-q4` (since 2026-11-27 12:02). Rollback: `q9df3-q4`. |
| Other Ollama tags | `q9iw20-q4` (new, kept for a follow-up), `q9hw35-q4`, `q9df3-q4`, `v18a-q4`, `v18a` |
| Site | <https://sql2pyspark.praponb.com> on the Mac mini, responding |

## Optional items

| # | Item | Who | Notes |
|---|---|---|---|
| 1 | Ask GitHub Support to drop the old data still held by past PRs | Owner | GitHub keeps reporting about 1.25 GB until then (the branches themselves are about 205 MiB). Likely declined, because Support only removes sensitive data. Ticket details below. |
| 2 | Decide what to do with the q9i candidate | Owner | `q9iw20-q4` (0.80 q9gm + 0.20 q9i) passes the gate and is better than q9gm on most sets (failures 109 vs. 115, harness v2 11 vs. 8, harness v1 9 vs. 6, dev_long 52 vs. 22, real-style 1 vs. 0, complex 99, complex-shift 137, schema-shift 190), but fixed −1 and v12 −2, so it fails the strict clean rule. Options: (a) accept the v12 −2 and promote (`ollama cp sql2pyspark:q9iw20-q4 sql2pyspark:latest` + root q4 GGUF = `variants/gguf/q9iw20-q4.gguf`), (b) keep q9gm and try another blend weight / another targeted round, (c) close it. Everything is kept: `adapters_q9i/`, `adapters_q9iw20-q4/`, the GGUF and the tag. |
| 3 | Remove `raw_pairs/` from the repo | Owner decides | 66K per-pair `.sql`/`.py` files kept on purpose (`sql2pyspark-mlx/raw_pairs/`, `sql2pyspark-mlx/complex_v8/raw_pairs/`). Each pair is also in `verified.jsonl`. |
| 4 | Full q9h2 retrain (fallback, not needed) | Owner decides | Only if the q9i route is abandoned: regenerate `nested_v20` raw (`nested_v20/build.sh`), run `polishmix/build_q9h2.py` (writes `data_q9h2` + `dev_long_v21b.jsonl`), then the 9,600-iteration q9h recipe from `adapters_q9h_init`. Not started; the corrected long_v21 data is already on disk. |

## GitHub Support ticket details (item 1)

Open a ticket at <https://support.github.com> and ask GitHub to remove the old pull request references, run garbage collection and clear cached views after a history rewrite.

- **Repository:** `praponb/Finetuning-LLM`
- **Number of affected pull requests:** 56 (#2 to #57)
- **First changed commit:** `96b25ee74d02a2ef8da25622005c2c5668e0560a`
- **Git LFS objects:** none

If they agree, PRs #2–#57 keep their descriptions and comments, but their code diffs stop showing.
