# SQL → PySpark Fine-Tuning: Documentation Index

Welcome to the technical documentation for the **SQL → PySpark Fine-Tuning Pipeline**. This project implements an end-to-end, local machine learning and data engineering workflow on Apple Silicon to fine-tune **Qwen2.5-Coder** (v1–v5: 3B; v6–v10: 7B) for translating Spark SQL queries into idiomatic PySpark DataFrame code.

**Status (2026-11-29):**

- **Close-out cleanup (2026-11-29, owner):** the work is closed.
  - **Kept on the Mac mini (after the 2026-12-09 cleanup):**
    - Ollama tags `latest` (= **q9r3w24-q4**), `q9r3w24-q4`, `q9gm-q4` (rollback), `q9hw35-q4`, `q9df3-q4`,
      `v18a-q4`, `v18a`.
    - The GGUFs `qwen35_pilot/variants/gguf/{q9r3w24,q9gm,q9hw35,q9df3}-q4.gguf` and the two root GGUFs.
    - Every round's final adapter (`adapters_*/adapters.safetensors`) and the promoted combined adapter
      `qwen35_pilot/q9r3/adapters_q9r3w24-q4`.
  - **Deleted (2026-11-29: ~930 GB; 2026-12-09: checkpoints, 34 GB fused work dirs, 31 candidate GGUFs and tags, raw
    pools):**
    - the restart-checkpoint folders and mid-run checkpoints
    - the fused working models (`variants/work/`), `qwen35_pilot/gguf/` and `base_r5_fused/`
    - the other candidate GGUFs and Ollama tags
  - Older notes that call a tag or file "kept" are superseded. The full records are
    [`cleanup_2026-11-29.txt`](../sql2pyspark-mlx/qwen35_pilot/cleanup_2026-11-29.txt) and
    [`cleanup_2026-12-09.txt`](../sql2pyspark-mlx/qwen35_pilot/cleanup_2026-12-09.txt).

- **Qwen3.5-9B q9h (2026-11-27 → 11-29) — not promoted:** one more round from q9gm-q4 (rebuilt exactly as one rank-192 LoRA) on 4,500 free long multi-CTE / literal-dense pairs ([long_v21](../sql2pyspark-mlx/long_v21/README.md)), no Kimi spend. The long form is learned (`dev_long` 94/100 vs. 22), and the blends at q9h weight 0.10–0.35 reach harness v2 **10/50** (q9gm 8), but every candidate loses hold-out queries (56–59 vs. 61). The main cause is a `unionByName` bias from the generator. **q9gm-q4 stays `latest`.** Real-style: q9hw35-q4 1/74 (the first pass for any model), q9h-q4 0/74. See [Evaluation](04-evaluation-and-benchmarking.md#-qwen35-9b-q9h-2026-11-27--11-29--not-promoted-q9gm-q4-stays-latest) and [q9h](../sql2pyspark-mlx/qwen35_pilot/q9h/README.md).

- **Qwen3.5-9B q9i (2026-12-05 → 12-06) — fix round, not promoted:** pending item #2. `long_v21` now writes positional `.union` (0 `unionByName` left) and a q9f2-style ORPO round from q9h on 327 self-play UNION / pct-of-total pairs fixed both misses (holdout031 UNION, holdout041 bracket). **q9iw20-q4** (0.80 q9gm + 0.20 q9i) passes the quick gate (hold-out 61, v4 22, fixed 148, `dev_long` **52**, harness v2 **11**) and the full evals are better than q9gm (failures **109** vs. 115, harness v1 9 vs. 6, real-style **1** vs. 0, complex 99, complex-shift 137, schema-shift 190), but **v12 held-out 247 vs. 249 (−2)** breaks the ±1 clean tolerance, so **q9gm-q4 stays `latest`**. See [Evaluation](04-evaluation-and-benchmarking.md#-qwen35-9b-q9i-2026-12-05--12-06--fix-round-not-promoted-q9gm-q4-stays-latest) and [q9i](../sql2pyspark-mlx/qwen35_pilot/q9i/README.md).

- **Qwen3.5-9B q9r6 (2026-12-11 → 12-12) — `q9r6w32-q4` promoted to `latest`:** schema-anchored ORPO follow-up to `q9r5` (`adapters_q9r5 → adapters_q9r6`, 1,400 micro-batches, `lr 2e-6 → 2e-7`) using a 5,000-line schema-enriched replay pool (`2,400 q9i` + `1,200 schema_v15` + `1,000 complex_v16` + `400 targeted_v13`) plus on-policy training-domain self-play pairs. Keeps all `q9r5` trap fixes (`||` 21 → 0, `F.timestampdiff` 10 → 1, `0L` 2 → 0, `pivot()` 2 → 0) while recovering `schema_shift` (191), `complex_shift` (136), `complex_v8` (**100/100**), and `v13` (**150/150**). **`q9r6w32-q4`** is clean + better: all-time low **102** failures (vs. `q9r3w24` 103), six 100% sets (`fixed` **150/150**, `complex_v8` **100/100**, `inlist` **50/50**, `v11` **300/300**, `v13` **150/150**, `v14` **200/200**), `dev_long` **95/100** (+35, record), `dev_short` **96/100**, `realstyle` syntax **63.5%** (vs. 54.1%), `star_probe` 29/30 (0 loops). **Promoted 2026-12-12 ~17:48 Bangkok** (`72e267487c4b`; root `sql2pyspark-q4.gguf` = `q9r6w32-q4`; rollback `q9r3w24-q4`; AppTest 7/7). See [q9r6](../sql2pyspark-mlx/qwen35_pilot/q9r6/README.md).

- **Qwen3.5-9B q9r5 (2026-12-10 → 12-11) — targeted trap ORPO round, not promoted:** free self-play ORPO round from `adapters_q9r3` on 382 Spark-verified trap pairs (`||`, `0L`/`NULL`/`SEQUENCE`, `TRY_CAST`/`TIMESTAMPDIFF`/`NULLIF`, `AGGREGATE`, `PIVOT`/`GROUPING SETS`, wide `FROM_JSON`, long column names, fresh `long_v21` chains; 273 greedy failures; 1,500 micro-batches, val acc 66.2% → 100%). Eliminated all four targeted trap classes (`dev_long` `||` errors 21 → 0, `realstyle` `F.timestampdiff` 10 → 1, `harness_v2` `0L` 2 → 0 and `pivot()` 2 → 0): `q9r5w30-q4` reached `dev_long` **94/100** (+34), `dev_short` **97/100** (+2), `v11` **300/300**, and `q9r5w24-q4` hit a new record **13/50** strict on Harness v2. However, `q9r5w30-q4` dropped −2 on `schema_shift` (190 vs. 192) with 107 total failures vs. 103, so **`q9r3w24-q4` stays `latest`**. See [q9r5](../sql2pyspark-mlx/qwen35_pilot/q9r5/README.md).

- **Qwen3.5-9B q9i2 → q9r3 (2026-12-06 → 12-09) — q9r3w24-q4 promoted:** three targeted fix rounds after q9i (fresh self-play pools + 800-iteration ORPO + blend + screen each). q9i2 fixed v12 (249) but fixed dropped to 147; the full q9h2 retrain on the corrected long_v21 data failed the hold-out (60 at every weight). Then q9r1 (failures 108, fixed 150, dev_long 67, harness v2 12), q9r2 (failures **105**, v11 **300/300**) and q9r3 (failures **103**, name slips **29**, v4 21). **q9r3w24-q4** is clean + better (hold-out 61, fixed 149, complex **100**, schema **192**, v12 249, real-style **1**, failures **103** vs. 115, slips **29** vs. 34), **promoted 2026-12-09 ~12:00 Bangkok** (`6d3ca07e4957`; root q4 GGUF = q9r3w24; rollback q9gm-q4; AppTest 7/7). See [Evaluation](04-evaluation-and-benchmarking.md#-qwen35-9b-q9i2--q9r3-2026-12-06--12-09--q9r3w24-q4-promoted) and [q9r1](../sql2pyspark-mlx/qwen35_pilot/q9r1/README.md).

- **Qwen3.5-9B q9g (2026-11-26 → 11-27) — q9gm-q4 promoted:** one more full round continued from q9df3 (rebuilt exactly as one rank-96 LoRA) on 4,000 free template pairs ([nested_v20](../sql2pyspark-mlx/nested_v20/README.md)) for the harness v2 gaps, no Kimi spend. The 50/50 merge **q9gm-q4** (q9g + q9df3) vs. q9df3-q4: hold-out 61 / 61, v4 20 / 21 (accepted), fixed **149** / 147, complex **98** / 93, complex-shift **135** / 131, harness v2 **8/50** / 6/50, failures **115** / 130. `latest` since 2026-11-27 12:02 Bangkok time; root `sql2pyspark-q4.gguf` = q9gm-q4; rollback `ollama cp sql2pyspark:q9df3-q4 sql2pyspark:latest`. See [Evaluation](04-evaluation-and-benchmarking.md#qwen35-9b-q9g-2026-11-26--11-27--q9gm-q4-promoted) and [q9g](../sql2pyspark-mlx/qwen35_pilot/q9g/README.md).

- **Harness v2 + harness_v20 pilot (2026-11-26):** new 50-query test set from [`sql2pyspark_sql_suite/`](../sql2pyspark_sql_suite/) (`eval/harness_suite_v2.jsonl`; Q20a left out, partition-dependent): q9df3-q4 **6/50** (Part 1 5/21, Part 2 1/29), v18a-q4 5/50 — see [Evaluation](04-evaluation-and-benchmarking.md#harness-v2-evalharness_suite_v2jsonl-50-queries--added-2026-11-26). Training-data pilot [harness_v20](../sql2pyspark-mlx/harness_v20/README.md): 37 Kimi-built, type-strict verified pairs for $8.94 (used ×3 in q9g's mix since 2026-11-26). `sql2pyspark.gguf` stays v18a (the q9df3 Q8_0 build scored hold-out 59).

- **Model in use:** `sql2pyspark:latest` is **q9r3w24-q4 (Qwen3.5-9B) on the Mac mini** since 2026-12-09 ~12:00 Bangkok time (`ollama cp sql2pyspark:q9r3w24-q4 sql2pyspark:latest`, id `6d3ca07e4957`; rollback `ollama cp sql2pyspark:q9gm-q4 sql2pyspark:latest`; root `sql2pyspark-q4.gguf` = q9r3w24-q4, `sql2pyspark.gguf` stays v18a Q8_0; `app.py` sends `"think": false` + `num_predict` 4,096); the Mac mini also serves the public site. See [Evaluation](04-evaluation-and-benchmarking.md#-qwen35-9b-q9i2--q9r3-2026-12-06--12-09--q9r3w24-q4-promoted).
- **Qwen3.5-9B q9e → q9df3 (2026-11-22 → 11-25) — q9df3-q4 promoted (`latest` until 2026-11-27):** fresh run q9e, precision / merge variants, self-play + ORPO (q9f), the merge q9df (looped on `SELECT *` + subqueries) and a loop-fix ORPO round (q9f2); the merge q9df3 = 0.5 q9d + 0.25 q9f + 0.25 q9f2 passes the full rule: hold-out 61, v4 21, fixed 147, complex **93** (v18a-q4 88), complex-shift **131** (126), failures **130** (179), name slips **32** (66), 0 loops on the 30-query probe. See [Evaluation](04-evaluation-and-benchmarking.md#-qwen35-9b-q9e--q9df3-2026-11-22--11-25--q9df3-q4-promoted).
- **v18 (2026-11-15) — v18a-q4 promoted (`latest` until 2026-11-25):** v15 continued on the v17 mix at lr 2e-5 (2,400 micro-batches). v18a-q4 vs. v15-q4: hold-out **61** / 60, fixed 145 / 145, complex 88 / **89**, complex schema-shift **126** / 110, failures **105** / 121; it missed the rule by one complex query and the owner promoted it. The other candidate, v18avg (the exact v15 + v17 adapter average), lost on fixed / complex. See [v18](../sql2pyspark-mlx/v18/README.md).
- **Qwen3.5-35B-A3B (2026-11-15 → 11-17) — discarded:** MoE LoRA with frozen routed experts; v1 / v2 below v18a-q4 on every set (best v2: hold-out 60, complex 82, complex-shift 94), v3 diverged and the Mac mini rebooted; deleted on 2026-11-17. See [qwen35moe](../sql2pyspark-mlx/qwen35moe/README.md).
- **Qwen3.5-9B run q9a (2026-11-17/18) — not promoted:** fresh QLoRA from the 4-bit base, 9,600 micro-batches with the resume-seed fix. q9a-q4 vs. v18a-q4: complex **93** / 88, v12 **236** / 232, v14 **197** / 195; but hold-out 59 / **61**, v11 279 / **281**, v13 143 / **148**, schema-shift 184 / **186**, complex-shift 122 / **126**; name slips 83 / 66. See [qwen35_pilot](../sql2pyspark-mlx/qwen35_pilot/README.md).
- **Qwen3.5-9B polish rounds q9b-q9d (2026-11-20 → 11-22) — not promoted:** three short rounds on top of q9a (renamed tables and columns, stem extensions, short anti-joins and targeted subqueries). q9d-q4 vs. v18a-q4: v4 **22** / 20, fixed **147** / 145, complex **95** / 88, v11–v14 **294 / 245 / 150 / 199** / 281 / 232 / 148 / 195, complex-shift **130** / 126, failures **61** / 105, name slips **29** / 53; but hold-out 59 / **61**. The owner kept v18a-q4. On the new 21-query harness stretch set ([sql2pyspark_harness](../sql2pyspark_harness/README.md)) all three tested models score 5/21. See [Evaluation](04-evaluation-and-benchmarking.md#-qwen35-9b-polish-rounds-q9b-q9d-2026-11-20--11-22--not-promoted).
- **Real-style test set (2026-11-15):** 74 long Kimi-built, Spark-verified pairs ([realstyle_v19](../sql2pyspark-mlx/realstyle_v19/README.md)); every model scores 0/74.
- **Earlier `latest` models:** **v15-q4 on the Mac** (2026-10-09 05:50 → 11-15, `make promote TAG=v15-q4 PREV=v12-q4`; v12-q4 2026-10-03 06:05 → 10-09, v11-q4 2026-10-02 → 10-03) and was on the Ubuntu server 2026-10-09 06:29 → 11-08 (v12-q4 2026-10-03 16:48 → 10-09 and v9-q4 before); since 2026-11-08 the Mac mini serves the site, and the server copy was removed on 2026-11-14. **v12-q4** (2026-10-03): v11 continued on `targeted_v12` (`OR` / mixed `AND`-`OR` conditions + replay) fixes v11's `OR` slip (fixed-test `OR` queries 11/12 vs. 9, held-out `or_where` 97/100 vs. 79) and keeps the subquery gains (287/300 and 230/250 held-out targeted pairs vs. 283 / 169); 59 hold-out, 21 v4 hold-out, 143 fixed test (classic 95/97), 83 complex test; see [Evaluation](04-evaluation-and-benchmarking.md#-v12-results-2026-10-03).
- **v13 (2026-10-03) — regression, not used:** v12 continued on `targeted_v13` (2,000 uncorrelated scalar-subquery pairs + replay); v13-q4 vs. v12-q4: 150 / 123 of 150 held-out scalar-subquery pairs, but hold-out 52 / 59 (`df_patents` for `df_patients` in 7 answers), fixed test 134 / 143 (classic `subquery` family 6 / 15 of 17: correlated scalar subqueries now written as a separate aggregate), v4 hold-out 19 / 21, complex 79 / 83; the Q8_0 build is no better (49/62). v12-q4 stays `latest` on the Mac; see [Evaluation](04-evaluation-and-benchmarking.md#-v13-results-2026-10-03--regression-not-used).
- **v15 (2026-10-08) — `latest` on the Mac 2026-10-09 → 11-15 (and the server 2026-10-09 → 11-08):** v14 continued on `schema_v15` (10,000 pairs of the existing query forms on 221 synthetic tables in 35 domains with names never seen, + replay = 25,008). v15-q4 vs. v12-q4: hold-out **60** / 59, classic **97** / 95 (`subquery` 17/17), fixed test **145** / 143, complex **89** / 83, schema-shift (5 domains never trained on) **189** / 155, failures with an unresolved name **42** / 93 (v14-q4 57); but v4 hold-out 20 / **21** and v11 held-out 278 / **287**. See [Evaluation](04-evaluation-and-benchmarking.md#-v15-results-2026-10-08).
- **v17 (2026-11-08) — not promoted:** the first training run on the Mac mini M6 (32 GB; ~3 h vs. ~10 h on the M2): v15 continued on `complex_v17` (v15's full 25,008 mix + 4,000 complex_v16 pairs). v17-q4 vs. v15-q4: hold-out **61** / 60, v4 **21** / 20, complex schema-shift **116** / 110, failures **110** / 121; but fixed 142 / **145**, complex 85 / **89** → the rule fails; `latest` stays v15-q4. See [Evaluation](04-evaluation-and-benchmarking.md#-v17-results-2026-11-08--not-promoted).
- **Qwen3.5-9B runs 2-9 (2026-11-09 → 11-12) — stopped:** after the 2026-10-09 pilot, 8 runs on the Mac mini (longer training, name-copy data, a 16-layer rank-32 adapter, a complex-focused round). Best = run 8 (`sql2pyspark:q35m6g-q4`): hold-out 59, v4 22, fixed 143, complex 82, complex-shift 111 — 7 behind v15-q4 on complex. Qwen3.8 (27B and up) was too big for long samples. See [qwen35_pilot](../sql2pyspark-mlx/qwen35_pilot/README.md).
- **v16 (2026-10-09) — not promoted:** v15 continued on `complex_v16` (10,000 complex pairs — pipelines up to 9 stages, many-window queries, set operations, gaps-and-islands, grouping sets, pivot / unpivot — on the synthetic tables, + replay = 21,008; 3,600 micro-batches, final val loss 0.004). v16-q4 vs. v15-q4: complex schema-shift (complex pairs on the 5 unseen domains, 150 of 300) **128** / 110, fixed test **146** / 145; but hold-out 58 / **60**, complex 84 / **89**, v11 / v12 held-out 261 / 216 (**278** / **232**), unresolved-name failures 74 / **42**. v15-q4 was promoted on the Mac instead; see [Evaluation](04-evaluation-and-benchmarking.md#-v16-results-2026-10-09--not-promoted).
- **v14 (2026-10-07) — not promoted:** the v13 retry, v12 continued on `targeted_v14` (10,000 correlated + uncorrelated scalar-subquery pairs side by side + all 708 classic scalar-subquery pairs + large replay = 25,008; 4,800 micro-batches). v14-q4 vs. v12-q4: classic `subquery` family **17 / 15**, 196 / 96 of 200 held-out pairs, 150 / 123 v13 held-out, fixed test **145** / 143 — but names from the training tables leak into unseen schemas (`apppt_date`, `num_stores`, `ss.restock`): hold-out 58 / **59**, v4 hold-out 18 / **21**, v11 / v12 held-out 280 / 227 (287 / 230), complex 82 / 83. The iter-2,400 checkpoint has the same slips (58 / 19, fixed test 139). v12-q4 stays `latest`; see [Evaluation](04-evaluation-and-benchmarking.md#-v14-results-2026-10-07--not-promoted).
- **v9-q4** (`latest` on the Mac 2026-10-01 → 10-02, on the server 10-01 → 10-03): **v9** (trained 2026-10-01): Qwen2.5-Coder-7B continued from v8's adapters (2,400 steps, peak LR 5e-5, final val loss 0.008 / train loss 0.003) on `complex_v9/data_mix` (13,251 pairs) with the **"mirror" window style** (inline Window specs for `OVER (...)` instead of a hoisted block of variables), exported as Q8_0 (`sql2pyspark:v9`) and Q4_K_M (`sql2pyspark:v9-q4`, 4.7 GB). **87/100** on the complex test (v8 60; many-window queries 11–12/15 vs. 1/15); v9 / v9-q4: 59 / 59 hold-out, 134 / **140** fixed test, 18 / **21** v4 hold-out, 0 / 0 real queries. **v9-q4** missed the promotion rule only by one hold-out query; on the server's CPU it generates 4.05 tokens/s vs. v8's 2.47. Rollback: `ollama cp sql2pyspark:v8 sql2pyspark:latest`.
- **v10** (not promoted; superseded by v11 / v12): **v10-q4** / **v10** (trained 2026-10-01 12:18 → 18:42): v9 continued on `classic_v10/data_mix` (12,463 pairs: the classic pairs in the mirror window style + 817 bare `IN` / `NOT IN` pairs), val loss 0.013 → **0.007**. v10-q4 vs. v9-q4: **49 / 11** of 50 held-out `IN` / `NOT IN`, **60** / 59 hold-out, **147** / 140 fixed test, 18 / **21** v4 hold-out, 85 / **87** complex test, 0 / 0 real queries (`real001` no longer loops). Misses the rule on the v4 hold-out and the complex test; see [Evaluation](04-evaluation-and-benchmarking.md#-v10-results-2026-10-01).
- **v11 (`latest` on the Mac 2026-10-02 → 10-03):** **v11-q4** / **v11** (trained 2026-10-02 05:55 → 11:59): v10 continued on `targeted_v11/data_mix` (15,000 pairs: 10,000 new targeted pairs + 5,000 classic_v10 mix), val loss 0.072 → **0.007**. Teaches the rule: *every condition referencing the outer query goes into the join condition (`left_semi`/`left_anti`), only inner-only conditions into the inner `.filter()`*, plus select-before-setop and explode-before-filter (14,700/14,700 raw pairs Spark-verified). v11-q4 vs. v10-q4 / v9-q4: **283** / 83 / 130 of 300 held-out targeted pairs, **21** / 18 / 21 v4 hold-out (`holdout_v4_012`, `017`, `021` fixed), **50** / 49 / 11 `IN` / `NOT IN`, 60 / 60 / 59 hold-out, 143 / 147 / 140 fixed test (classic 93 / 97 / 97: an `OR` became two `.filter()` calls on 2 queries), 84 / 85 / 87 complex test, 0 real queries. Misses the rule on classic (93 vs. 97) and complex (84 vs. 87); see [Evaluation](04-evaluation-and-benchmarking.md#-v11-results-2026-10-02).
- **Previous production model:** **v8** (2026-09-30 → 10-01, kept as `sql2pyspark:v8`): v7 continued for 3,200 steps on `complex_v8/data_mix`: 60/62 hold-out, 139/150 fixed test set, 18/25 v4 hold-out, 60/100 complex test, 0/4 real queries (4/4 and 4/4 with the Kimi K3 repair).
- **Previous models:** v7 (61/62 hold-out, kept as `sql2pyspark:v7`), v6 (the first 7B model, 60/62), v5 (3B, 56/62). Older tags can be rebuilt from their adapters.
- **Agent repair loop:** Kimi (Moonshot AI; Kimi K3.1 Pro in the app since 2026-11-08, earlier results with Kimi K3) integration in `kimi_repair.py`, used by `app.py` and `eval/agent_repair.py` to statically check code (syntax, undefined names, missing `result`, positional `UNION` column ordering via `setop_check`, and ambiguous unqualified columns in aliased joins via `join_check`) and repair it on empty tables with declared schemas.
- **Environment:** Native Apple Silicon training with MLX; Docker setup for Streamlit UI, Spark data pipeline, and evaluation; deployment options for Ubuntu servers with native Ollama, systemd, and Cloudflare Tunnel/Access.
- **Open items (2026-11-22):** the real-world queries stay 0/4, the real-style pairs 0/74 and the harness set 5/21 without the Kimi repair. Done: v17 (not promoted), v18 (v18a-q4 promoted 2026-11-15), the move to the Mac mini M6 (2026-11-08, the public site included), Qwen3.5-35B-A3B (discarded) and Qwen3.5-9B runs 2-9, q9a and q9b-q9d (not promoted).

---

## 📚 Documentation Suite

| Document | Topic | Target Audience | Key Contents |
| :--- | :--- | :--- | :--- |
| [Architecture Overview](01-architecture-overview.md) | High-Level System Architecture | All Developers | End-to-end pipeline diagram, design principles, output conventions (`df_<table>`, `result = ...`, mirror window style, subquery join conditions), Kimi K3 repair loop |
| [Data Engineering Pipeline](02-data-engineering-pipeline.md) | Dataset Synthesis & Verification | Data Engineers, ML Engineers | Table catalog (22 train + 6 hold-out), dual-rendering expression engine (`sqlspec.py`), 12 query families + v4/v5 families (`advanced.py`), `complex_v8` standalone dataset, `complex_v9` mirror window style, `classic_v10` (classic mirror + `IN` / `NOT IN`), `targeted_v11` (correlated subqueries, set operations, LATERAL VIEW filters), Spark dual-execution check |
| [Model Training & Export](03-model-training-and-export.md) | MLX LoRA & GGUF Quantization | ML Engineers, MLOps | Base model progression (3B v1–v5 → 7B v6–v17, Qwen3.5-9B runs), LoRA hyperparameters, crash-proof `train_resumable.py`, training curves, adapter fusion, BF16 dequantization, Q8_0 and Q4_K_M GGUF export, Ollama packaging |
| [Evaluation & Benchmarking](04-evaluation-and-benchmarking.md) | Execution-Based Scoring | ML Engineers, QA | 62 hold-out queries on unseen schemas, 25 v4-feature hold-out queries, 4 real-world queries on their own tables, strict vs. lenient scoring, v1–v17 benchmark results, fixed test set, repetition penalty experiment, Kimi K3 agent repair benchmark |
| [Serving & Streamlit UI](05-serving-and-streamlit-ui.md) | Local Inference & Frontend | Frontend Developers, Users | Ollama `/api/chat` integration, `OLLAMA_URL`, Streamlit UI (`app.py`), code-block extraction, long-SQL repetition window, Kimi K3 static check & empty-table repair, containerized app with Java 17 + PySpark |
| [File Catalog & Reference](06-file-catalog-and-reference.md) | Repository Index | All Contributors | Comprehensive reference of all scripts, datasets, configs, logs, and artifacts in the repository |
| [Operations Runbook](07-operations-runbook.md) | Practical How-To & Makefile Guide | Developers, DevOps | Environment setup, Make targets (`TAG=v9 PREV=v8`), memory limits, Docker profiles, troubleshooting & FAQs |
| [Server Deployment](08-server-deployment.md) | Hosting: Mac mini (since 2026-11-08), formerly Ubuntu + Cloudflare Tunnel | DevOps, Owners | The Mac mini LaunchDaemons (`deploy/macmini/`) and the switch; moving the trained GGUF to an Ubuntu server, Q4_K_M export for CPU inference, RAM/disk sizing, native Ollama + systemd app (`deploy/`), Cloudflare Tunnel & Access for sql2pyspark.praponb.com, updates, troubleshooting |
| [Mac mini Migration](09-mac-mini-migration.md) | Moving to the Mac mini M6 (32 GB) — **done 2026-11-08** | Owners | Plan and record: what to copy (≈185 GB incl. Ollama models and the other `~/GitHub` projects), setup, rebuild, verification checks with pass bars (incl. the Cloudflare tunnel cutover), re-measuring the 16 GB settings, v17 as the first M6 run, wrap-up |
| [User Manual](../USER_MANUAL.md) | End-User Guide & API Reference | End Users, Developers | Web UI walkthrough, Ollama CLI usage, REST API curl/Python examples, SQL feature support, Kimi K3 repair, troubleshooting |
| [Master Project Documentation](../PROJECT_DOCUMENTATION.md) | All-in-One Guide | All Readers | Single-file consolidated summary of the entire documentation suite |

---

## 🚀 Quick Navigation by Persona

### For Data Engineers

- How queries are generated: [Data Engineering Pipeline § 3](02-data-engineering-pipeline.md#3-compositional-query-generator-generate_datasetpy)
- Table schemas and seed data: [Data Engineering Pipeline § 1](02-data-engineering-pipeline.md#1-table-catalog--schema-definitions-schemaspy)
- The Spark verification engine: [Data Engineering Pipeline § 5](02-data-engineering-pipeline.md#5-spark-dual-execution-verifier-verify_pairspy)
- Complex datasets & mirror window style: [Data Engineering Pipeline § 7 & 8](02-data-engineering-pipeline.md#7-the-complex_v8-dataset-v8)

### For Machine Learning Engineers

- Base model selection & LoRA configs: [Model Training & Export § Base Model](03-model-training-and-export.md#🧠-base-model-selection)
- The leakage-free signature split: [Data Engineering Pipeline § 6](02-data-engineering-pipeline.md#6-leakage-free-dataset-splitting-convert_sql_pysparkpy)
- Benchmark metrics and failure analysis: [Evaluation & Benchmarking](04-evaluation-and-benchmarking.md)

### For Developers & Users

- End-user guide & query conversion: [User Manual](../USER_MANUAL.md)
- Start the Streamlit interface: [Operations Runbook § Phase 6](07-operations-runbook.md#phase-6-launch-web-interface)
- Serve the model via Ollama: [Serving & Streamlit UI](05-serving-and-streamlit-ui.md)
- Look up specific files: [File Catalog & Reference](06-file-catalog-and-reference.md)

---

## 🧭 Repository At A Glance

```text
.
├── Makefile                      # Pipeline runner (`make help` lists targets, default TAG=v9 PREV=v8)
├── Modelfile                     # Ollama model definition & system prompt
├── README.md                     # Project summary and results table
├── USER_MANUAL.md                # End-user manual (Web UI, CLI, API, SQL guide)
├── PROJECT_DOCUMENTATION.md      # Consolidated single-file documentation
├── app.py                        # Streamlit web converter UI (Ollama + Kimi K3 repair)
├── kimi_repair.py                # Kimi K3 check + repair loop (app and eval, incl. join_check)
├── requirements.txt              # Pinned dependencies (MLX, PySpark, Streamlit, openai, ...)
├── pyrefly.toml                  # Editor type-checker config (uses the project venv)
├── sql2pyspark.gguf              # Q8_0 GGUF export (8.1 GB); Ollama keeps its own copies
├── sql2pyspark-q4.gguf           # Q4_K_M GGUF export (4.7 GB, compact CPU export)
├── docker-compose.yml            # Docker: app, tools (Spark data/eval) and ollama services
├── docker/                       # Dockerfiles, container requirements, Ollama entrypoint
├── docs/                         # Detailed modular documentation
│   ├── INDEX.md                  # This documentation index
│   ├── 01-architecture-overview.md
│   ├── 02-data-engineering-pipeline.md
│   ├── 03-model-training-and-export.md
│   ├── 04-evaluation-and-benchmarking.md
│   ├── 05-serving-and-streamlit-ui.md
│   ├── 06-file-catalog-and-reference.md
│   ├── 07-operations-runbook.md
│   ├── 08-server-deployment.md
│   └── 09-mac-mini-migration.md
├── deploy/                       # macmini/ (public site since 2026-11-08); former Ubuntu server: sql2pyspark.service, setup_server.sh, update_model.sh
├── sql2pyspark-mlx/              # Data synthesis, verification & MLX training
│   ├── schemas.py                # Table catalog (17 base + 5 extra train, 5 base + 1 extra hold-out)
│   ├── sqlspec.py                # Dual-rendering expression/query objects
│   ├── generate_dataset.py       # Compositional query generator (12 families + v4/v5 families)
│   ├── advanced.py               # v4/v5 stage-based families: pipelines, advanced SQL, nested data
│   ├── complex_v8/               # 10k complex pairs dataset build (20 new tables, 8 families), v8 LoRA config, v8 adapters + train_v8.log
│   ├── complex_v9/               # Mirror window style dataset build (13.2k mix), v9 LoRA config, v9 adapters + train_v9.log
│   ├── classic_v10/              # Classic pairs in mirror style + 900 IN / NOT IN pairs (12.5k mix), v10 LoRA config, v10 adapters + train_v10.log
│   ├── targeted_v11/             # 10k targeted pairs dataset build (correlated subqueries, setops, lateral view), v11 LoRA config, v11 adapters + train_v11.log
│   ├── targeted_v12/             # 4.7k OR / mixed AND-OR pairs + replay (13k mix), v12 LoRA config, v12 adapters + train_v12.log
│   ├── targeted_v13/             # 2k scalar-subquery pairs + replay (11.5k mix), v13 LoRA config, v13 adapters (v13 not used)
│   ├── targeted_v14/             # 10k correlated + uncorrelated scalar-subquery pairs + replay (25k mix), v14 LoRA config, v14 adapters (not promoted)
│   ├── schema_v15/               # synthetic catalog (221 tables) + generators, 10k pairs + schema-shift set (25k mix), v15 LoRA config, v15 adapters
│   ├── complex_v16/              # 10k complex pairs on the synthetic catalog + complex schema-shift set (21k mix), v16 LoRA config, v16 adapters (not promoted)
│   ├── complex_v17/              # v15 mix + 4,000 complex_v16 pairs (29k), v17 LoRA config + adapters (not promoted)
│   ├── v18/                      # v18avg (adapter average) + v18a config, adapters, log (v18a-q4 = latest)
│   ├── qwen35_pilot/             # Qwen3.5-9B pilot, runs 2-9, q9a and q9b-q9d on the Mac mini: mlx-lm patches, name-copy / complex-mix builders, configs, results (not promoted)
│   ├── qwen35moe/                # Qwen3.5-35B-A3B MoE LoRA: launcher, expert export fix, configs, logs (discarded)
│   ├── realstyle_v19/            # Kimi-built real-style pairs: generator, 74-pair test set, eval_realstyle.py
│   ├── handwritten_pairs.py      # 105 curated pairs
│   ├── verify_pairs.py           # PySpark dual-execution verifier
│   ├── convert_sql_pyspark.py    # Leakage-free splitter & chat formatter
│   ├── lora_config.yaml          # MLX LoRA training hyperparameters (v7: 7B model, continues from v6)
│   ├── train_resumable.py        # Crash-proof training wrapper used by `make train`
│   ├── train.log                 # Training log (v7; older ones in runs/vN/)
│   ├── data/                     # train.jsonl (16.9k), valid.jsonl, test.jsonl (+ *_meta.jsonl)
│   ├── raw_pairs/                # 20.1k pair files, verified.jsonl & reports
│   ├── adapters/                 # Fine-tuned LoRA weights (v7; v6 in runs/v6/)
│   ├── runs/v2/ … runs/v7/       # Backups: adapters, configs, logs (v2–v5 data only in git history)
│   └── sql2pyspark-model/        # Fused 4-bit MLX model (only between `make fuse` and `make clean`)
├── sql2pyspark-hf/               # Dequantized BF16 fused model (only between `make fuse` and `make clean`)
├── eval/                         # Execution-based evaluation
│   ├── build_holdout.py          # 62 hand-written queries on unseen schemas
│   ├── build_holdout_v4.py       # 25 hand-written queries for the v4 features
│   ├── holdout_v4.jsonl          # v4 feature benchmark
│   ├── test_fixed.jsonl          # Fixed 150-query test set (since v5)
│   ├── holdout.jsonl             # Benchmark query set
│   ├── build_real_queries.py     # 4 real-world production queries checked in Spark
│   ├── real_queries.jsonl        # Real-world query benchmark (real001–real004)
│   ├── real_tables.py            # Sample tables for real-world queries
│   ├── evaluate.py               # Execution-based model evaluation (--tables, --num-predict, --option)
│   ├── agent_repair.py           # Kimi K3 repair loop for failed answers (key in .env)
│   ├── report.py                 # Markdown results-table generator
│   ├── post_training_v4.sh … post_training_v8.sh # Automated post-training scripts
│   ├── start_training_v7.sh … start_training_v17.sh, eval_v14_ckpt.sh, name_slips.py, schema_shift_tables.py, complex_shift_tables.py, harness_suite.jsonl / harness_tables.py / harness_strict.py, build_harness_v2.py / harness_suite_v2.jsonl / harness_tables_v2.py # Training, eval runners & reports
│   ├── complex_eval_v8.sh        # Complex test benchmarking script
│   ├── complex_v8_test.jsonl     # 300 held-out complex_v8 test pairs (100 sampled, seed 0)
│   ├── logs-repair-rules/        # Console logs for v7 repair with Spark-default rules
│   └── results/                  # <tag>__<set>.json (+ v2..v4-split, v5..v8-repair, v7-repair-rules, v9 / v9-q4 results, v9-q4-repair, v10-q4 results, inlist/, v11-heldout/, v12-heldout/, v13-heldout/, v14-heldout/, schema-shift/, complex-shift/, realstyle/, harness/)
├── sql2pyspark_harness/          # 21-query Spark SQL suite on nested-type tables, type-strict compare_harness.py, reference conversions
├── sql2pyspark_sql_suite/        # 51-query suite = harness Part 1 + Part 2 (Q13-Q26, 5 more tables); source of eval/harness_suite_v2.jsonl
└── llama.cpp/                    # Upstream checkout (GGUF converter)
```
