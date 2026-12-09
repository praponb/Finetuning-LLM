# SQL → PySpark fine-tune

A local, Apple-Silicon pipeline that LoRA-fine-tunes **Qwen2.5-Coder-7B-Instruct (4-bit, MLX; 3B up to v5)** to translate
Spark SQL into idiomatic PySpark DataFrame code, then serves it with **Ollama** behind a small **Streamlit** UI.

> 📖 **Documentation**: [USER_MANUAL.md](USER_MANUAL.md) is the end-user guide (Web UI, CLI, API, SQL support);
> [PROJECT_DOCUMENTATION.md](PROJECT_DOCUMENTATION.md) is the single-file technical guide;
> [docs/INDEX.md](docs/INDEX.md) indexes the modular guides (architecture, data, training, evaluation, serving, file catalog, runbook).

**Close-out cleanup (2026-11-29, owner), superseded by the 2026-12-09 cleanup:** the work was briefly closed.
- **Kept on the Mac mini (after the 2026-12-09 cleanup):**
  - Ollama tags `latest` (= **q9r3w24-q4**), `q9r3w24-q4`, `q9gm-q4` (rollback), `q9hw35-q4`, `q9df3-q4`,
    `v18a-q4`, `v18a`.
  - The GGUFs `qwen35_pilot/variants/gguf/{q9r3w24,q9gm,q9hw35,q9df3}-q4.gguf` and the two root GGUFs.
  - Every round's final adapter (`adapters_*/adapters.safetensors`) and the promoted combined adapter
    `qwen35_pilot/q9r3/adapters_q9r3w24-q4`.
- **Deleted (2026-11-29: ~930 GB; 2026-12-09: ~66 GB of checkpoints, 34 GB fused work dirs, 31 candidate GGUFs and
  tags, raw pools):**
  - the restart-checkpoint folders and mid-run checkpoints
  - the fused working models (`variants/work/`), `qwen35_pilot/gguf/` and `base_r5_fused/`
  - the other candidate GGUFs and Ollama tags
- Older notes that call a tag or file "kept" are superseded. The full records are
  [`qwen35_pilot/cleanup_2026-11-29.txt`](sql2pyspark-mlx/qwen35_pilot/cleanup_2026-11-29.txt) and
  [`qwen35_pilot/cleanup_2026-12-09.txt`](sql2pyspark-mlx/qwen35_pilot/cleanup_2026-12-09.txt).

**Models in use:** on the **Mac mini**, `sql2pyspark:latest` = **q9r3w24-q4** (Qwen3.5-9B) since 2026-12-09 ~12:00 Bangkok time
(`ollama cp sql2pyspark:q9r3w24-q4 sql2pyspark:latest`, id `6d3ca07e4957`; see
[Qwen3.5-9B q9i2 → q9r3](#qwen35-9b-q9i2--q9r3-2026-12-06--12-09--q9r3w24-q4-promoted); roll back with
`ollama cp sql2pyspark:q9gm-q4 sql2pyspark:latest` and copy `variants/gguf/q9gm-q4.gguf` back to the root; q9gm-q4 was
`latest` 2026-11-27 → 12-09, q9df3-q4 2026-11-25 → 11-27, v18a-q4
2026-11-15 → 11-25, v15-q4 2026-10-09 → 11-15). The app sends `"think": false` and caps replies at 4,096 tokens for the Qwen3.5 model. The
public site **<https://sql2pyspark.praponb.com>** runs on the **Mac mini M6** since 2026-11-08 and serves that same
`latest`, so promoting a model on the Mac mini also updates the site (the Ubuntu server served it from 2026-09-29 to
2026-11-08; see [docs/08](docs/08-server-deployment.md)).

**v9-q4** (`latest` 2026-10-01 → 10-02 on the Mac, 10-01 → 10-03 on the server): v9 as a 4-bit Q4_K_M build (4.7 GB). v9 is v8 continued on the
[complex_v9 dataset](sql2pyspark-mlx/complex_v9/README.md): the complex_v8 queries with **"mirror" window code** (an
inline `Window` spec for `OVER (...)`, a variable only for a SQL-named `WINDOW`) + 1,990 extra many-window pairs.
v9-q4 scores **87/100** on the complex test (v8 60; many-window queries **12/15**, v8 1/15), **140/150** on the fixed
test set (v8 139), **21/25** on the v4 hold-out (v8 18) and 59/62 on the hold-out (v8 60: one `NOT IN` join slip, which
the app's `join_check()` flags), 0/4 on the real-world queries like every model. It is faster too: 39 s vs. 97 s per
complex query on the Mac, and on the CPU-only server 4.05 vs. 2.47 tokens/s. See [v9 results](#v9-results-2026-10-01).
**v8** (the previous `latest`) is kept as `sql2pyspark:v8`: roll back with `ollama cp sql2pyspark:v8 sql2pyspark:latest`
(the server kept v7 until 2026-11-14). `sql2pyspark:v9` is the same model at Q8_0 (8.1 GB).

**v10-q4** (trained 2026-10-01, never promoted; superseded by v11 / v12): v9 continued on the
[classic_v10 dataset](sql2pyspark-mlx/classic_v10/README.md) (the classic pairs in the mirror window style + bare
`IN` / `NOT IN` subqueries). **49/50** on held-out `IN` / `NOT IN` queries (v9-q4 11), **147/150** on the fixed test
(140), **60/62** on the hold-out (59; `holdout024` and `holdout052` fixed), `real001` no longer loops; but **18/25** on the
v4 hold-out (21) and 85/100 on the complex test (87). See [v10 results](#v10-results-2026-10-01).

**v11-q4** (trained 2026-10-02; `latest` on the Mac 2026-10-02 18:45 → 10-03 06:05):
v10 continued on the [targeted_v11 dataset](sql2pyspark-mlx/targeted_v11/README.md) (10,000 new pairs for correlated
subqueries whose outer columns sit outside the key equality, two-subquery `WHERE`s, set operations and `LATERAL VIEW`
filters + 5,000 v10 pairs). **283/300** on held-out pairs of those forms (v10-q4 83, v9-q4 130), **21/25** on the v4
hold-out (v10-q4 18; `holdout_v4_012`, `017`, `021` fixed), **50/50** `IN` / `NOT IN`, 60/62 hold-out, 143/150 fixed test
(v10-q4 147; on 2 queries v11 turned an `OR` into two `.filter()` calls), 84/100 complex test (v9-q4 87). See
[v11 results](#v11-results-2026-10-02).

**v12-q4** (trained 2026-10-02/03; `latest` on the Mac 2026-10-03 → 10-09 and on the server 2026-10-03 → 10-09): v11 continued on the
[targeted_v12 dataset](sql2pyspark-mlx/targeted_v12/README.md) (4,700 new pairs with `OR` / mixed `AND`-`OR` conditions +
replay). It fixes v11's `OR` slip (fixed-test `OR` queries 11/12, v11-q4 9; held-out `OR` pairs 97/100, v11-q4 79) and
keeps the subquery gains (287/300 v11 held-out pairs, 230/250 v12 held-out pairs vs. v11-q4 169), 21/25 v4 hold-out;
143/150 fixed test (classic 95/97), 59/62 hold-out, 83/100 complex test. See [v12 results](#v12-results-2026-10-03).

**v13** (2026-10-03, scalar subqueries) is a **regression and not used**: it fixes the two scalar-subquery misses but
misreads correlated scalar subqueries and misspells an unseen table (hold-out 52/62, fixed test 134/150). See
[v13 results](#v13-results-2026-10-03--regression-not-used).

**v14** (2026-10-06/07, the v13 retry: correlated *and* uncorrelated scalar subqueries side by side, from v12) is **not
promoted**: it fixes the whole classic `subquery` family (17/17) and its 200 held-out pairs (196, v12-q4 96), fixed test
145/150, but copies training-table names into unseen schemas (`apppt_date`, `num_stores`, `ss.restock`): hold-out 58/62,
v4 hold-out 18/25 (v12-q4 59 / 21). Its iter-2400 checkpoint is no better (58 / 19, fixed test 139). See
[v14 results](#v14-results-2026-10-07--not-promoted).

**v15-q4** (trained 2026-10-07; `latest` on the Mac 2026-10-09 05:50 → 2026-11-15 and on the server 2026-10-09 → 11-08): v14 continued on the
[schema_v15 dataset](sql2pyspark-mlx/schema_v15/README.md) — 10,000 pairs of the existing query forms on **221 synthetic
tables in 35 domains** with names the model has never seen, against v13 / v14's name drift. **60/62** hold-out (v12-q4
59), classic families **97/97**, fixed test 145/150, complex test **89/100** (best so far), **189/200** on 5 domains
never trained on (v12-q4 155), failures with an unresolved name 42 (v14-q4 57, v12-q4 93); but v4 hold-out 20/25
(v12-q4 21) and v11 held-out 278/300 (287). See [v15 results](#v15-results-2026-10-08).

**v16** (2026-10-08/09, complex forms on the synthetic schemas, from v15) is **not promoted**: v15 continued on the
[complex_v16 dataset](sql2pyspark-mlx/complex_v16/README.md) — 10,000 complex pairs (pipelines of up to 9 stages,
many-window queries, set operations, gaps-and-islands, grouping sets, pivot / unpivot) on the synthetic tables. It wins
the **complex schema-shift** set (complex pairs on 5 domains never trained on) **128/150** vs. v15-q4 110, but loses
elsewhere: hold-out 58/62, complex test 84/100, v11 / v12 held-out 261 / 216 (v15-q4 60, 89, 278 / 232). See
[v16 results](#v16-results-2026-10-09--not-promoted).

**v17** (2026-11-08, the first training run on the Mac mini M6) is **not promoted**: v15 continued on the
[complex_v17 dataset](sql2pyspark-mlx/complex_v17/README.md) — v15's whole 25,008-pair mix + 4,000 of v16's complex pairs
(14%). Best hold-out so far (**61/62**), v4 hold-out 21/25, complex schema-shift 116/150 (v15-q4 110), fewest failures
(110 vs. 121), but fixed test 142/150 and complex test 85/100 are below v15-q4 (145 / 89), so the promotion rule fails.
Training took ~3 h on the M6 (the M2 estimate was ~10 h). See [v17 results](#v17-results-2026-11-08--not-promoted).

**v18a-q4** (2026-11-15, `latest` 2026-11-15 ~12:20 → 2026-11-25 19:20, now the rollback): v15's adapter continued on the v17 mix with a low
learning rate (2,400 micro-batches, lr 2e-5; [v18](sql2pyspark-mlx/v18/README.md)). Hold-out 61/62, fixed 145/150,
complex 88/100 (v15-q4 89), complex schema-shift **126/150** (v15-q4 110), fewest failures (105 vs. 121). It missed the
rule by one complex query; the owner promoted it anyway. The other candidate, **v18avg** (the exact average of the v15
and v17 adapters), lost on fixed and complex. See [v18 and Qwen3.5 results](#v18-and-qwen35-results-2026-11-15--11-18).

**q9gm-q4** (2026-11-27, **`latest` since 2026-11-27 12:02**): Qwen3.5-9B, a 50/50 weight merge of q9df3 and **q9g**, a
full round continued from q9df3 with 4,000 free template pairs on nested types, maps, JSON and higher-order functions.
Against q9df3-q4: fixed 149 vs. 147, complex 98 vs. 93, complex-shift 135 vs. 131, harness v2 8/50 vs. 6/50, failures
115 vs. 130; v4 20 vs. 21 (accepted). See [Qwen3.5-9B q9g](#qwen35-9b-q9g-2026-11-26--11-27--q9gm-q4-promoted).

**q9h** (2026-11-29, **not promoted**): one more round from q9gm-q4 on 4,500 free long multi-CTE / literal-dense pairs.
It learned that form (100 held-out long pairs: 94 vs. 22), but every candidate lost hold-out queries (56–59 vs. 61), so
q9gm-q4 stays `latest`. Real-style: q9hw35-q4 1/74 (the first pass for any model), q9h-q4 0/74. See [Qwen3.5-9B q9h](#qwen35-9b-q9h-2026-11-27--11-29--not-promoted-q9gm-q4-stays-latest).

**q9i** (2026-12-06, **not promoted**): item #2 of the pending list — the quick fix for q9h's two hold-out misses.
The long_v21 generator now writes positional `.union` instead of `unionByName`, and a q9f2-style ORPO round from q9h on
400 self-play prompts fixed holdout031 (different-named `UNION`) and holdout041 (one-bracket slip). **q9iw20-q4**
(0.80 q9gm + 0.20 q9i) passes the quick gate (hold-out 61, v4 22, fixed 148, dev_long 52, harness v2 11) and beats
q9gm on failures 109 vs. 115, harness v1 9 vs. 6 and real-style 1 vs. 0 — but v12 held-out drops 2 (247 vs. 249), so
it is not clean and **q9gm-q4 stays `latest`**. See [Qwen3.5-9B q9i](#qwen35-9b-q9i-2026-12-05--12-06--not-promoted-q9gm-q4-stays-latest).

**q9i2 → q9r3** (2026-12-06 → 12-09, **q9r3w24-q4 promoted**): three targeted fix rounds after the q9i round narrowed
the blocker to v12 held-out (247 vs. 249). q9r3w24-q4 (0.76 q9gm + 0.24 q9r3) is **clean + better**: hold-out 61,
v4 **21**, fixed 149, complex **100/100**, schema **192/200**, v12 249, dev_long **60**, harness v2 **10**, real-style
**1**, failures **103** vs. 115 and name slips **29** vs. 34. Promoted 2026-12-09 ~12:00 Bangkok; rollback q9gm-q4.
See [Qwen3.5-9B q9i2 → q9r3](#qwen35-9b-q9i2--q9r3-2026-12-06--12-09--q9r3w24-q4-promoted).

**q9df3-q4** (2026-11-25, `latest` 2026-11-25 19:20 → 11-27 12:02, the rollback): Qwen3.5-9B, a weight merge of the polish round q9d, an
ORPO round on its own Spark-checked mistakes (q9f) and a small loop-fix round (q9f2). It passes every part of the
promotion rule: hold-out 61, v4 21, fixed 147, complex 93, complex-shift 131, failures 130 vs. 179 and name
slips 32 vs. 66 (v18a-q4). See [Qwen3.5-9B q9e → q9df3](#qwen35-9b-q9e--q9df3-2026-11-22--11-25--q9df3-q4-promoted).

**Qwen3.5-35B-A3B** (2026-11-15 → 11-17, [qwen35moe](sql2pyspark-mlx/qwen35moe/README.md)) is **discarded**: a 35B
mixture-of-experts model trained with LoRA on its attention and shared-expert layers (routed experts frozen to fit
32 GB). Two rounds stayed below v18a-q4 on every set (best: hold-out 60, complex 82, complex-shift 94); a third
diverged and the Mac mini rebooted (watchdog panic). All its tags, GGUFs and adapters were deleted on 2026-11-17.

**Qwen3.5-9B run q9a** (2026-11-17/18, [qwen35_pilot](sql2pyspark-mlx/qwen35_pilot/README.md#run-q9a-2026-111718-fresh-qlora-from-the-base--best-qwen35-so-far-not-promoted))
is **not promoted**: a fresh QLoRA run from the 4-bit base on the v18a mix + 8,000 renamed pairs, 9,600 micro-batches
(~13.7 h), after fixing a resume bug that had made runs 3-9 replay the same batches after each restart. Best complex
score of any model (**93/100** vs. v18a-q4 88) and better v12 / v14 held-out, but hold-out 59, v11 279, v13 143,
schema-shift 184 and complex-shift 122 are below v18a-q4 (61, 281, 148, 186, 126); it slips on table / column names
on unseen schemas more often (83 vs. 66). The owner kept v18a-q4 (2026-11-18).

**Qwen3.5-9B runs 2-9** (a newer base model; [qwen35_pilot](sql2pyspark-mlx/qwen35_pilot/README.md)) were **not used**. The 2026-10-09
pilot on the 16 GB M2 needed three local mlx-lm patches and would have taken ~14 h per run. On the Mac mini the owner
ran 8 more rounds (2026-11-09 → 11-12: longer training, consistent table renames against name drift, a 16-layer rank-32
adapter, a complex-focused round). The best, run 8 (`sql2pyspark:q35m6g-q4`), scores 59 / 22 / 143 / 82 / 111
(hold-out / v4 / fixed / complex / complex-shift; v15-q4 60 / 20 / 145 / 89 / 110) and stays 7 behind on the complex
test, which a complex-focused round did not move; those runs stopped on 2026-11-12. **Qwen3.8** only comes as 27B and larger;
its pilot (2026-11-09) ran out of Metal memory on long samples at ~50 tokens/s, so it was not pursued.

```text
schemas.py ─┐
            ├─ generate_dataset.py ─┐                         ┌─ data/train.jsonl ─ mlx_lm.lora ─ adapters/
handwritten_pairs.py ───────────────┴─ raw_pairs/ ─ verify ─ split ┤                        │
                                         (Spark: SQL result ==     └─ valid/test.jsonl     mlx_lm.fuse (--dequantize)
                                          PySpark result)                                  │
                                                                   sql2pyspark.gguf ◄─ llama.cpp convert_hf_to_gguf (Q8_0)
                                                                          │
                                                        ollama create sql2pyspark:<tag> ─ app.py (Streamlit)
                                                                          │
                                                          eval/evaluate.py (execution-based scoring)
```

## Setup

```bash
brew install openjdk@17          # PySpark needs Java
make setup                       # venv in sql2pyspark-mlx/.venv + requirements.txt
```

Ollama must be installed and running (`open -a Ollama`). The app and the evaluator talk to
`http://localhost:11434` by default; set `OLLAMA_URL` to use another Ollama server.

Editor type-checking (Pyrefly) is configured in [`pyrefly.toml`](pyrefly.toml) to use the project venv.

## Pipeline

| Step | Command | What it does |
| --- | --- | --- |
| Data | `make data N=20000 SEED=5` | Generate 20k pairs + 105 hand-written pairs, execute both sides of every pair in local Spark, keep only pairs whose results match, split by feature signature (~20 min). |
| Train | `make train` | `train_resumable.py` runs `mlx_lm.lora -c sql2pyspark-mlx/lora_config.yaml` and resumes from the last checkpoint if Metal aborts a step (v6: Qwen2.5-Coder-7B-Instruct-4bit, batch 1 × 4 accumulation, ~8.5 h; v5: continued from v4's 3B adapters with peak LR 5e-5; ~5 h 40 min on a base M2). |
| Export | `make export TAG=v9` | Fuse adapters, dequantize, convert to Q8_0 GGUF, `ollama create sql2pyspark:v9`. |
| Evaluate | `make eval TAG=v9 PREV=v8` | Score both models on the hold-out set, the v4 hold-out set, the real-world queries and the same sample of the test split. |
| Promote | `make promote TAG=v8 PREV=v7` | Point `sql2pyspark:latest` (what `app.py` uses by default) at the new model; keeps the old one as `:$(PREV)`. |
| UI | `make app` | Streamlit converter on <http://localhost:8501>; the sidebar field picks any Ollama tag. |

`make help` lists every target. The Makefile defaults are `TAG=v9` and `PREV=v8` (v8 exists, so promote it explicitly with `TAG=v8 PREV=v7`) (`BASE` is `mlx-community/Qwen2.5-Coder-7B-Instruct-4bit` since v6; v1–v5 used 3B). On a 16 GB Mac,
don't run Ollama (evaluations, the app) or Docker while training: Ollama plus training ran out of GPU memory once, and
Docker Desktop's VM takes another 8 GB.

## Dataset (v5)

* **`sql2pyspark-mlx/schemas.py`**: catalog of 17 base training tables (+ 5 extra tables for v4: `carts`, `app_logs`,
  `price_tiers` with nested data, `device_readings` and `promotions` with dense time series / validity windows) and 5
  base hold-out tables (+ the nested hold-out table `vehicle_trips`), with typed columns, foreign keys, realistic value
  pools, nested types (structs, arrays of structs, maps, JSON strings) and seeded sample data for execution checks.
* **`sql2pyspark-mlx/generate_dataset.py`** + **`sqlspec.py`**: compositional generator. Each sample picks a family
  (select, aggregation, joins, join+aggregation, windows, top-N per group, CTE + join, CTE chains, derived tables,
  IN/EXISTS/NOT EXISTS/scalar/correlated subqueries, set operations, pivot/explode/cross join, window-over-aggregate)
  and fills it with random building blocks: boolean filter trees, string/date/numeric functions, CASE, CAST,
  COALESCE, conditional aggregates, frames, HAVING, ORDER BY/LIMIT, … SQL surface style varies (case, layout,
  aliases). SQL and PySpark are rendered from the same objects, so they agree by construction.
* **`sql2pyspark-mlx/advanced.py`** (v4): stage-based families. A query is a chain of stages, each one a CTE: cleaning
  with timestamp literals, ROW_NUMBER/RANK dedup (QUALIFY or subquery), 2-5 different windows (LAG/LEAD, running and
  `ROWS n PRECEDING` frames, epoch `RANGE` frames, `NULLS FIRST/LAST`, CUME_DIST, NTILE, `LAST_VALUE ... IGNORE NULLS`,
  named `WINDOW` clauses), gaps-and-islands sessions with `INTERVAL`, joins (foreign key, `INTERVAL` / `BETWEEN` validity
  windows, `<=>`, `COALESCE` keys), `LATERAL ... LIMIT 1`, `[NOT] EXISTS` with extra correlated conditions,
  `EXCEPT/INTERSECT [ALL|DISTINCT]`, aggregation (`GROUPING SETS`, `ROLLUP`, `CUBE`, `GROUPING_ID`, `FILTER (WHERE ...)`,
  `COUNT_IF`, `NULLIF` ratios, `PERCENTILE_APPROX`, `CORR`, `BIT_OR`, sorted `COLLECT_SET`), multi-aggregate `PIVOT`,
  `UNPIVOT`, final reports (correlated scalar subqueries in SELECT, `RLIKE`), and nested data (`LATERAL VIEW [OUTER]
  EXPLODE/POSEXPLODE`, `INLINE`, struct fields, map lookups, `TRY_CAST`, `FROM_JSON`, `GET_JSON_OBJECT`, `TRANSFORM`,
  `FILTER`, `EXISTS`, `FORALL`, `AGGREGATE`, `ZIP_WITH`, bit masks). One-stage chains are short feature queries;
  `fam_pipeline` chains 4-8 stages into production-style queries of up to ~2.7k tokens.
* **`sql2pyspark-mlx/verify_pairs.py`**: runs `spark.sql(sql)` and the PySpark code on the sample tables and
  compares column names, rows and ORDER BY sequence. Only passing pairs are used (v5: 20,073 of 20,105; v4: 20,068 of 20,105; v3: all 15,105).
* **`sql2pyspark-mlx/convert_sql_pyspark.py`**: chat-format JSONL. Whole feature signatures are held out for
  valid/test, so validation loss measures generalisation to unseen feature combinations.

v4 dataset: 20,068 verified pairs (train 16,924 / valid 2,096 / test 1,048); 42% come from the v4 families and 16%
are long pipelines (median ~1,100 tokens, max 3,119; the v3 data maxed at 603). `UNION` (with `.distinct()`) is now
drawn more often than `UNION ALL`.

v3 changes to the generator, aimed at the v2 hold-out failures: set operations over differently named columns
(`union()` / aliases), `GROUP BY` ordinals on `CASE` keys, and exact `NOT IN` semantics
(`isNotNull() | F.lit(excluded.isEmpty())`). The v2 and v3 adapters and logs are kept in
`sql2pyspark-mlx/runs/v2/` and `runs/v3/` (their datasets were removed on 2026-09-30 and are still in the git history).

### Output conventions (what the model learns to write)

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window        # only when needed

w = Window.partitionBy("dept_id").orderBy(F.col("salary").desc(), "id")

result = (
    df_employees                              # inputs are always df_<table>
    .filter(F.col("is_remote"))
    .select("id", "dept_id", "salary", F.rank().over(w).alias("salary_rank"))
)                                             # final DataFrame is always `result`
```

* the final column list, order and aliases match the SQL select list;
* joins use `df_x.alias("a")` + `F.col("a.col")`, mirroring SQL aliases;
* aggregates always use `.agg(F.count("*").alias(...))`, never a bare `.count()`;
* `UNION ALL` → `unionByName` (or `union` when the two sides' column names differ, since SQL matches by position),
  `UNION` → the same plus `.distinct()`, `EXCEPT` → `subtract`;
* CTEs become named intermediate DataFrames; scalar subqueries become a value computed up front.

## Evaluation

`eval/build_holdout.py` → `eval/holdout.jsonl`: 62 hand-written queries (15 simple, 22 medium, 25 complex) over the
hold-out tables, each with a verified reference answer. `eval/evaluate.py` sends each query to an Ollama model with
the same prompt as `app.py`, executes the returned code and compares it with the SQL result.

`eval/build_holdout_v4.py` → `eval/holdout_v4.jsonl`: 25 hand-written queries for the v4 features (aggregation,
window, join, set operation, reshape, nested and pipeline groups) on the hold-out tables, including the nested
`vehicle_trips`.

`eval/build_real_queries.py` → `eval/real_queries.jsonl`: 4 real-world queries supplied by users, run against the
hand-made tables in `eval/real_tables.py` (scored with `--tables eval/real_tables.py`):

1. `real001` (`marketing_attribution`): 4-CTE report with sessionization, interval joins, dedup windowing, grouping sets.
2. `real002` (`order_fulfillment`): higher-order array lambdas, lateral view explode, RANGE windows, QUALIFY, PIVOT, correlated SLA subquery.
3. `real003` (`iot_telemetry`): complex JSON parsing, bitwise masks, native UNPIVOT, correlated LATERAL join, stateful imputation with `LAST_VALUE IGNORE NULLS`, CUME_DIST, MAP_FROM_ARRAYS, aggregate FILTER.
4. `real004` (`trade_analytics`): regex tokens, `TRY_CAST`, higher-order `ZIP_WITH` and `AGGREGATE` (fold/reduce), sessionization gaps-and-islands, named windows, CUBE with `GROUPING_ID`, `APPROX_PERCENTILE`.

* **strict**: code must run as-is and assign `result` (the convention since v2).
* **lenient**: imports added, bare `df` bound to the main table, last expression taken as the result (fair to v1).

The table below is generated by `python eval/report.py --readme README.md`. The `test_fixed` rows use the fixed test set
`eval/test_fixed.jsonl` (150 queries of the v4 test split, kept out of v5 training); results on older splits are in
`eval/results/v3-split/` (v2 95%, v3 95%) and `eval/results/v2-split/` (v1 8%, v2 98%). `real003` and `real004` carry a `ref_sql`: Spark rejects string-literal
`UNPIVOT` aliases and a repeated `GROUPING_ID(... CASE ...)` in `HAVING`, so the expected result comes from a rewrite
with the same meaning while the model gets the original SQL.
Replies are capped at 2,048 tokens (`--num-predict`; 1,024 before 2026-09-27, which only ever cut off the real query).

<!-- RESULTS:START -->
| Model | Eval set | n | Syntax OK | Runs (strict) | Correct (strict) | Runs (lenient) | Correct (lenient) | s / query |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `sql2pyspark:v1` | holdout | 62 | 79% | 0% | **0%** | 16% | **6%** | 4.2 |
| `sql2pyspark:v10-q4` | holdout | 62 | 98% | 97% | **97%** | 97% | **97%** | 4.9 |
| `sql2pyspark:v11-q4` | holdout | 62 | 98% | 97% | **97%** | 97% | **97%** | 8.4 |
| `sql2pyspark:v12-q4` | holdout | 62 | 98% | 95% | **95%** | 95% | **95%** | 6.3 |
| `sql2pyspark:v13` | holdout | 62 | 100% | 79% | **79%** | 79% | **79%** | 7.1 |
| `sql2pyspark:v13-q4` | holdout | 62 | 98% | 84% | **84%** | 84% | **84%** | 4.5 |
| `sql2pyspark:v14-c2400-q4` | holdout | 62 | 98% | 94% | **94%** | 94% | **94%** | 4.7 |
| `sql2pyspark:v14-q4` | holdout | 62 | 98% | 94% | **94%** | 94% | **94%** | 5.9 |
| `sql2pyspark:v15-q4` | holdout | 62 | 100% | 98% | **97%** | 98% | **97%** | 6.2 |
| `sql2pyspark:v16-q4` | holdout | 62 | 100% | 94% | **94%** | 94% | **94%** | 9.6 |
| `sql2pyspark:v17-q4` | holdout | 62 | 100% | 98% | **98%** | 98% | **98%** | 2.6 |
| `sql2pyspark:v2` | holdout | 62 | 98% | 92% | **90%** | 92% | **90%** | 4.1 |
| `sql2pyspark:v3` | holdout | 62 | 97% | 95% | **95%** | 95% | **95%** | 3.3 |
| `sql2pyspark:v4` | holdout | 62 | 100% | 95% | **94%** | 95% | **94%** | 4.0 |
| `sql2pyspark:v5` | holdout | 62 | 97% | 92% | **90%** | 92% | **90%** | 4.3 |
| `sql2pyspark:v6` | holdout | 62 | 100% | 97% | **97%** | 97% | **97%** | 9.9 |
| `sql2pyspark:v7` | holdout | 62 | 100% | 98% | **98%** | 98% | **98%** | 9.1 |
| `sql2pyspark:v8` | holdout | 62 | 100% | 97% | **97%** | 97% | **97%** | 9.3 |
| `sql2pyspark:v9` | holdout | 62 | 100% | 95% | **95%** | 95% | **95%** | 7.3 |
| `sql2pyspark:v9-q4` | holdout | 62 | 100% | 95% | **95%** | 95% | **95%** | 8.3 |
| `sql2pyspark:v10-q4` | holdout_v4 | 25 | 100% | 80% | **72%** | 80% | **72%** | 11.5 |
| `sql2pyspark:v11-q4` | holdout_v4 | 25 | 100% | 84% | **84%** | 84% | **84%** | 9.7 |
| `sql2pyspark:v12-q4` | holdout_v4 | 25 | 100% | 84% | **84%** | 84% | **84%** | 12.2 |
| `sql2pyspark:v13-q4` | holdout_v4 | 25 | 100% | 76% | **76%** | 76% | **76%** | 8.3 |
| `sql2pyspark:v14-c2400-q4` | holdout_v4 | 25 | 100% | 80% | **76%** | 80% | **76%** | 10.1 |
| `sql2pyspark:v14-q4` | holdout_v4 | 25 | 100% | 76% | **72%** | 76% | **72%** | 11.5 |
| `sql2pyspark:v15-q4` | holdout_v4 | 25 | 100% | 84% | **80%** | 84% | **80%** | 11.5 |
| `sql2pyspark:v16-q4` | holdout_v4 | 25 | 100% | 80% | **80%** | 80% | **80%** | 15.3 |
| `sql2pyspark:v17-q4` | holdout_v4 | 25 | 100% | 88% | **84%** | 88% | **84%** | 4.8 |
| `sql2pyspark:v2` | holdout_v4 | 25 | 92% | 32% | **20%** | 32% | **20%** | 6.5 |
| `sql2pyspark:v3` | holdout_v4 | 25 | 88% | 32% | **12%** | 32% | **12%** | 7.1 |
| `sql2pyspark:v4` | holdout_v4 | 25 | 96% | 60% | **36%** | 60% | **36%** | 7.0 |
| `sql2pyspark:v5` | holdout_v4 | 25 | 88% | 68% | **56%** | 68% | **56%** | 8.1 |
| `sql2pyspark:v6` | holdout_v4 | 25 | 100% | 80% | **64%** | 80% | **64%** | 18.4 |
| `sql2pyspark:v7` | holdout_v4 | 25 | 100% | 80% | **64%** | 80% | **64%** | 16.4 |
| `sql2pyspark:v8` | holdout_v4 | 25 | 100% | 76% | **72%** | 76% | **72%** | 17.1 |
| `sql2pyspark:v9` | holdout_v4 | 25 | 100% | 76% | **72%** | 76% | **72%** | 13.3 |
| `sql2pyspark:v9-q4` | holdout_v4 | 25 | 100% | 84% | **84%** | 84% | **84%** | 16.2 |
| `sql2pyspark:v10-q4` | real_queries | 4 | 100% | 25% | **0%** | 25% | **0%** | 144.4 |
| `sql2pyspark:v11-q4` | real_queries | 4 | 50% | 0% | **0%** | 0% | **0%** | 76.5 |
| `sql2pyspark:v12-q4` | real_queries | 4 | 50% | 0% | **0%** | 0% | **0%** | 101.7 |
| `sql2pyspark:v13-q4` | real_queries | 4 | 75% | 0% | **0%** | 0% | **0%** | 69.9 |
| `sql2pyspark:v14-q4` | real_queries | 4 | 75% | 0% | **0%** | 0% | **0%** | 95.9 |
| `sql2pyspark:v15-q4` | real_queries | 4 | 100% | 0% | **0%** | 0% | **0%** | 97.0 |
| `sql2pyspark:v16-q4` | real_queries | 4 | 75% | 0% | **0%** | 0% | **0%** | 104.4 |
| `sql2pyspark:v17-q4` | real_queries | 4 | 75% | 0% | **0%** | 0% | **0%** | 41.9 |
| `sql2pyspark:v2` | real_queries | 4 | 0% | 0% | **0%** | 0% | **0%** | 55.3 |
| `sql2pyspark:v3` | real_queries | 4 | 0% | 0% | **0%** | 0% | **0%** | 78.9 |
| `sql2pyspark:v4` | real_queries | 4 | 25% | 0% | **0%** | 0% | **0%** | 92.8 |
| `sql2pyspark:v5` | real_queries | 4 | 50% | 0% | **0%** | 0% | **0%** | 75.6 |
| `sql2pyspark:v6` | real_queries | 4 | 75% | 0% | **0%** | 0% | **0%** | 189.4 |
| `sql2pyspark:v7` | real_queries | 4 | 50% | 0% | **0%** | 0% | **0%** | 163.6 |
| `sql2pyspark:v8` | real_queries | 4 | 100% | 0% | **0%** | 0% | **0%** | 195.5 |
| `sql2pyspark:v9` | real_queries | 4 | 75% | 0% | **0%** | 0% | **0%** | 131.2 |
| `sql2pyspark:v9-q4` | real_queries | 4 | 75% | 0% | **0%** | 0% | **0%** | 164.5 |
| `sql2pyspark:v10-q4` | test_fixed | 150 | 100% | 99% | **98%** | 99% | **98%** | 17.1 |
| `sql2pyspark:v11-q4` | test_fixed | 150 | 100% | 98% | **95%** | 98% | **95%** | 11.9 |
| `sql2pyspark:v12-q4` | test_fixed | 150 | 100% | 97% | **95%** | 97% | **95%** | 16.7 |
| `sql2pyspark:v13-q4` | test_fixed | 150 | 100% | 91% | **89%** | 91% | **89%** | 11.9 |
| `sql2pyspark:v14-c2400-q4` | test_fixed | 150 | 98% | 95% | **93%** | 95% | **93%** | 14.8 |
| `sql2pyspark:v14-q4` | test_fixed | 150 | 99% | 97% | **97%** | 97% | **97%** | 15.8 |
| `sql2pyspark:v15-q4` | test_fixed | 150 | 100% | 97% | **97%** | 97% | **97%** | 15.6 |
| `sql2pyspark:v16-q4` | test_fixed | 150 | 100% | 98% | **97%** | 98% | **97%** | 17.2 |
| `sql2pyspark:v17-q4` | test_fixed | 150 | 99% | 95% | **95%** | 95% | **95%** | 6.8 |
| `sql2pyspark:v3` | test_fixed | 150 | 92% | 73% | **69%** | 73% | **70%** | 8.0 |
| `sql2pyspark:v4` | test_fixed | 150 | 90% | 80% | **73%** | 80% | **73%** | 11.6 |
| `sql2pyspark:v5` | test_fixed | 150 | 97% | 88% | **85%** | 89% | **85%** | 11.2 |
| `sql2pyspark:v6` | test_fixed | 150 | 99% | 91% | **88%** | 91% | **88%** | 22.5 |
| `sql2pyspark:v7` | test_fixed | 150 | 100% | 93% | **91%** | 93% | **91%** | 25.8 |
| `sql2pyspark:v8` | test_fixed | 150 | 99% | 96% | **93%** | 96% | **93%** | 24.3 |
| `sql2pyspark:v9` | test_fixed | 150 | 99% | 94% | **89%** | 94% | **89%** | 19.4 |
| `sql2pyspark:v9-q4` | test_fixed | 150 | 100% | 97% | **93%** | 97% | **93%** | 18.6 |
| `sql2pyspark:v10-q4` | complex_v8_test | 100 | 98% | 90% | **85%** | 90% | **85%** | 53.6 |
| `sql2pyspark:v11-q4` | complex_v8_test | 100 | 99% | 89% | **84%** | 89% | **84%** | 35.7 |
| `sql2pyspark:v12-q4` | complex_v8_test | 100 | 98% | 88% | **83%** | 88% | **83%** | 49.5 |
| `sql2pyspark:v13-q4` | complex_v8_test | 100 | 97% | 81% | **79%** | 81% | **79%** | 38.6 |
| `sql2pyspark:v14-q4` | complex_v8_test | 100 | 98% | 87% | **82%** | 87% | **82%** | 47.6 |
| `sql2pyspark:v15-q4` | complex_v8_test | 100 | 99% | 93% | **89%** | 93% | **89%** | 47.0 |
| `sql2pyspark:v16-q4` | complex_v8_test | 100 | 99% | 88% | **84%** | 88% | **84%** | 51.2 |
| `sql2pyspark:v17-q4` | complex_v8_test | 100 | 100% | 91% | **85%** | 91% | **85%** | 19.8 |
| `sql2pyspark:v7` | complex_v8_test | 100 | 83% | 38% | **31%** | 38% | **31%** | 72.9 |
| `sql2pyspark:v8` | complex_v8_test | 100 | 96% | 68% | **60%** | 68% | **60%** | 96.9 |
| `sql2pyspark:v9` | complex_v8_test | 100 | 100% | 92% | **87%** | 92% | **87%** | 57.9 |
| `sql2pyspark:v9-q4` | complex_v8_test | 100 | 99% | 91% | **87%** | 91% | **87%** | 39.2 |

Hold-out, correct results (lenient) by difficulty:

| Model | simple (n=15) | medium (n=22) | complex (n=25) |
| --- | --- | --- | --- |
| `sql2pyspark:v1` | 7% | 14% | 0% |
| `sql2pyspark:v10-q4` | 100% | 95% | 96% |
| `sql2pyspark:v11-q4` | 100% | 95% | 96% |
| `sql2pyspark:v12-q4` | 100% | 95% | 92% |
| `sql2pyspark:v13` | 80% | 82% | 76% |
| `sql2pyspark:v13-q4` | 87% | 86% | 80% |
| `sql2pyspark:v14-c2400-q4` | 100% | 91% | 92% |
| `sql2pyspark:v14-q4` | 100% | 91% | 92% |
| `sql2pyspark:v15-q4` | 100% | 95% | 96% |
| `sql2pyspark:v16-q4` | 93% | 91% | 96% |
| `sql2pyspark:v17-q4` | 100% | 95% | 100% |
| `sql2pyspark:v2` | 93% | 95% | 84% |
| `sql2pyspark:v3` | 100% | 95% | 92% |
| `sql2pyspark:v4` | 100% | 95% | 88% |
| `sql2pyspark:v5` | 93% | 95% | 84% |
| `sql2pyspark:v6` | 93% | 95% | 100% |
| `sql2pyspark:v7` | 100% | 95% | 100% |
| `sql2pyspark:v8` | 100% | 91% | 100% |
| `sql2pyspark:v9` | 100% | 91% | 96% |
| `sql2pyspark:v9-q4` | 100% | 91% | 96% |

v4 hold-out, correct results (lenient) by feature group:

| Model | aggregation (n=4) | window (n=5) | join (n=5) | setop (n=3) | reshape (n=2) | nested (n=4) | pipeline (n=2) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `sql2pyspark:v10-q4` | 75% | 100% | 80% | 33% | 0% | 75% | 100% |
| `sql2pyspark:v11-q4` | 75% | 100% | 100% | 67% | 50% | 75% | 100% |
| `sql2pyspark:v12-q4` | 50% | 100% | 100% | 67% | 100% | 75% | 100% |
| `sql2pyspark:v13-q4` | 75% | 100% | 80% | 67% | 50% | 75% | 50% |
| `sql2pyspark:v14-c2400-q4` | 100% | 100% | 100% | 67% | 50% | 25% | 50% |
| `sql2pyspark:v14-q4` | 75% | 100% | 100% | 67% | 50% | 25% | 50% |
| `sql2pyspark:v15-q4` | 100% | 100% | 60% | 67% | 100% | 75% | 50% |
| `sql2pyspark:v16-q4` | 75% | 100% | 80% | 67% | 50% | 75% | 100% |
| `sql2pyspark:v17-q4` | 75% | 100% | 80% | 67% | 50% | 100% | 100% |
| `sql2pyspark:v2` | 0% | 40% | 20% | 67% | 0% | 0% | 0% |
| `sql2pyspark:v3` | 0% | 40% | 0% | 33% | 0% | 0% | 0% |
| `sql2pyspark:v4` | 25% | 40% | 20% | 67% | 50% | 50% | 0% |
| `sql2pyspark:v5` | 50% | 100% | 40% | 67% | 50% | 50% | 0% |
| `sql2pyspark:v6` | 75% | 80% | 60% | 67% | 50% | 50% | 50% |
| `sql2pyspark:v7` | 50% | 80% | 60% | 33% | 100% | 75% | 50% |
| `sql2pyspark:v8` | 100% | 60% | 60% | 67% | 100% | 75% | 50% |
| `sql2pyspark:v9` | 75% | 100% | 100% | 33% | 50% | 50% | 50% |
| `sql2pyspark:v9-q4` | 75% | 100% | 100% | 67% | 50% | 75% | 100% |
<!-- RESULTS:END -->

**v3 vs. v2:** v3 fixes 3 of v2's 6 hold-out failures (`GROUP BY 1` on a `CASE`, two unbalanced-parenthesis slips)
with no regressions. On the test sample the two are tied (v2 286/300, v3 284/300).

### Qwen3.5-9B q9h (2026-11-27 → 11-29) — not promoted, q9gm-q4 stays `latest`

On 2026-11-27 the owner asked for one more round from q9gm-q4, with free data only, aimed at long queries and syntax
slips. Harness v2 Part 2 was 2/29 and real-style 0/74; most failures were broken brackets / quotes and undefined CTE
DataFrames in long answers. Full record: [`qwen35_pilot/q9h/`](sql2pyspark-mlx/qwen35_pilot/q9h/README.md).

1. **Exact starting point:** q9gm (0.5 q9df3 + 0.5 q9g, both rank 96) was rebuilt as one rank-192 LoRA. Its Q4 export
   scored 61 / 20 / 149, the same as q9gm-q4.
2. **Free long pairs** [`long_v21/`](sql2pyspark-mlx/long_v21/README.md):
   - `longpipe`: 4–9 chained CTEs, each a PySpark DataFrame of the same name.
   - `literals`: dense in decimal casts, JSON schemas / paths, quotes and regexes.
   - 5,950 of 7,000 passed the type-strict Spark check.
   - `dev_long`: 100 held-out long pairs, used only to compare candidates.
3. **Training mix and run:**
   - Mix `data_q9h`: 4,500 long_v21 + 1,500 unused nested_v20 + 511 pilot / `SELECT *` + 6,000 replay = 12,511 lines.
     Leakage 0. The new pairs average 1,755 tokens.
   - Training: 9,600 micro-batches, 24 h (2026-11-27 21:53 → 11-28 21:49), no divergence.
   - The run hit Metal's resource limit 23 times. [`train_resumable.py`](sql2pyspark-mlx/train_resumable.py) gained `--continue` and
     `--segment-save-every`, which doubled the effective speed.
4. **Candidates:** q9h-q4, plus weight merges with q9gm at q9h weight 0.65 / 0.5 / 0.35 / 0.20 / 0.10.

| Model | Hold-out (62) | v4 (25) | Fixed (150) | dev_long (100) | Harness v2 (50) | Quick gate |
| --- | --- | --- | --- | --- | --- | --- |
| **q9gm-q4** (`latest`) | **61** | 20 | **149** | 22 | 8 | pass |
| q9hw10-q4 | 59 | 20 | **149** | 33 | **10** | fail |
| q9hw20-q4 | 59 | **21** | 147 | 48 | **10** | fail |
| q9hw35-q4 | 59 | 20 | 148 | 69 | **10** | fail |
| q9hm-q4 (0.5) | 57 | 20 | 148 | 79 | 8 | fail |
| q9hw65-q4 | 57 | 18 | 146 | **94** | 7 | fail |
| q9h-q4 | 56 | 17 | 141 | **94** | 6 | fail |

**Real-style (74, record only):** q9hw35-q4 **1/74** (the first pass for any model; code parses 57%, 3 run) and q9h-q4 0/74 (parses 53%), against q9gm-q4 0/74 (parses 41%). Some transfer, but long answers still fail at run time.

**What went wrong:**
- **`unionByName` bias from the generator:** every long_v21 `UNION ALL` stage was written with `unionByName`, which
  raised its share of the union lines in the mix from 40% to 87%. Even the 10% blend then used it for a plain
  `UNION` whose two sides have different column names (hold-out case 31). This is the first thing to fix in any next
  round.
- **Bracket slips:** still the main syntax problem (harness v2 syntax errors 14–21 of 50).

After the close-out cleanup (2026-11-29), only q9hw35-q4 (Ollama tag + GGUF, kept for future retraining) and the two adapters that rebuild it (`adapters_q9h_init/`, `adapters_q9h/` final) remain from this round.

### Qwen3.5-9B q9i (2026-12-05 → 12-06) — not promoted, q9gm-q4 stays `latest`

The fix round for q9h's two hold-out misses (owner's pending item #2). Full record:
[`qwen35_pilot/q9i/`](sql2pyspark-mlx/qwen35_pilot/q9i/README.md).

1. **Generator fix** ([`long_v21/generate.py`](sql2pyspark-mlx/long_v21/generate.py)): `stg_union` now writes
   `.union(...)` (positional) for `UNION [ALL]`, 35% of pairs use `UNION` → `.union(...).distinct()`, and half rename
   1–2 right-branch columns so `unionByName` errors (the holdout031 shape). Rebuild: 5,950/7,000 verified, 460 UNION
   pairs, **0 `unionByName`**.
2. **Self-play fix data** ([`selfplay/fix_gen.py`](sql2pyspark-mlx/qwen35_pilot/selfplay/fix_gen.py)): 400 short
   Spark-verified prompts on training tables — 260 positional UNIONs + 140 pct-of-total windows. q9h-q4 fails 363 of
   them (223/260 UNION, 140/140 windows). → 327 preference pairs + replay (corrected long pairs + `data_q9g`).
3. **ORPO** from `adapters_q9h`: 1,200 micro-batches, lr 3e-6 → 3e-7, held-out preference accuracy 0.0 → **36/36**,
   margin −3.49 → +7.38, peak 14 GB, no Metal restarts.
4. **Blends** with the exact q9gm adapter: hold-out 60 (w0.10), **61 (w0.20)**, 60 (w0.35 and w0.50). **q9iw20-q4**
   passes the quick gate.

| Set | q9gm-q4 (`latest`) | q9iw20-q4 | Δ |
| --- | --- | --- | --- |
| Hold-out (62) | 61 | 61 | 0 |
| v4 hold-out (25) | 20 | **22** | +2 |
| Fixed (150) | 149 | 148 | −1 |
| Dev (100) | 95 | 95 | 0 |
| dev_long (100) | 22 | **52** | **+30** |
| Harness v2 (50) / v1 (21) | 8 / 6 | **11 / 9** | +3 / +3 |
| complex_v8 (100) | 98 | **99** | +1 |
| complex-shift (150) | 135 | **137** | +2 |
| schema-shift (200) | 187 | **190** | +3 |
| targeted v11 / v12 (300 / 250) | 297 / 249 | 297 / **247** | 0 / **−2** |
| targeted v13 / v14 (150 / 200) | 150 / 200 | 150 / 200 | 0 |
| `IN` / `NOT IN` (50) | 50 | 50 | 0 |
| Real queries (4) / real-style (74) | 0 / 0 | 0 / **1** | +1 |
| **Failures, all sets** (name slips) | 115 (34) | **109** (37) | **−6** |

- The candidate is **better** (harness v2 ≥ 10, real-style ≥ 1, dev_long +30, failures ≤ 120) but **not clean**: v12
  is 2 below q9gm (tolerance 1), so it was **not promoted** (owner rule applied strictly while away).
- Both target replies are correct now: holdout031 uses `.select("city").union(...select("hospital"))`; holdout041 has
  balanced brackets around `F.sum("total_fee").over(Window.partitionBy())`.
- Kept for a follow-up: `adapters_q9i/`, `adapters_q9iw20-q4/`, `variants/gguf/q9iw20-q4.gguf` and the tag
  `sql2pyspark:q9iw20-q4`.

### Qwen3.5-9B q9i2 → q9r3 (2026-12-06 → 12-09) — q9r3w24-q4 promoted

After q9i, the only blocker was the v12 held-out set (247/250 vs. q9gm 249): correlated predicates pushed into the
right-side `.filter()` before a semi join, and inner `IN`-lists duplicated into the join. The weight sweep (0.14–0.28),
the full q9h2 retrain on the corrected long_v21 data, and the first targeted round (q9i2) all failed the rule —
q9i2 fixed v12 (249) but dropped fixed to 147. The owner then asked for **three targeted rounds**, all to be run with
the best kept and promoted. Full record:
[`qwen35_pilot/q9r1/README.md`](sql2pyspark-mlx/qwen35_pilot/q9r1/README.md).

1. **Each round:** a fresh self-play pool (`generate_dataset.py` classic CTE/join/pipeline + `targeted_v11
   --counts v12`, new seeds, Spark-verified, every eval SQL excluded) → collect the current best's greedy answers →
   preference pairs → ORPO (800 micro-batches, lr 3e-6 → 3e-7, replay from `q9i/replay.jsonl`) from the previous
   round's adapter → blend with the exact q9gm adapter at weight 0.20–0.28 → screen hold-out/v12/fixed → full evals.
2. **Rounds:** q9i2 (v12 249, fixed 147 ❌); q9r1 (failures 108, fixed 150, dev_long 67, harness v2 12 ✅);
   q9r2 (failures **105**, fixed 150, v11 **300/300** ✅); q9r3 (failures **103**, name slips **29**, v4 21 ✅).
3. **Final pick:** **q9r3w24-q4** (q9i weight 0.24) — clean and better.

| Set | q9gm-q4 (rollback) | q9r1w26 | q9r2w26 | **q9r3w24** (`latest`) |
| --- | --- | --- | --- | --- |
| Hold-out (62) | 61 | 61 | 61 | 61 |
| v4 (25) | 20 | 20 | 20 | **21** |
| Fixed (150) | 149 | 150 | 150 | 149 |
| complex_v8 (100) | 98 | 100 | 99 | **100** |
| complex-shift (150) | 135 | 136 | 136 | 136 |
| schema-shift (200) | 187 | 191 | 191 | **192** |
| targeted v11 / v12 / v13 / v14 | 297 / 249 / 150 / 200 | 297 / 249 / 149 / 200 | **300** / 249 / 149 / 200 | 299 / 249 / 150 / 200 |
| `IN` / `NOT IN` (50) | 50 | 50 | 50 | 50 |
| dev (100) / dev_long (100) | 95 / 22 | 95 / **67** | 95 / 64 | 95 / 60 |
| Harness v1 / v2 (21 / 50) | 6 / 8 | **9 / 12** | 8 / 11 | 8 / 10 |
| Real-style (74) | 0 | 0 | **1** | **1** |
| **Failures, all sets** (name slips) | 115 (34) | 108 (31) | 105 (34) | **103** (**29**) |

**Promoted** 2026-12-09 ~12:00 Bangkok (owner pre-approved): `ollama cp sql2pyspark:q9r3w24-q4 sql2pyspark:latest`
(`6d3ca07e4957`); root `sql2pyspark-q4.gguf` = q9r3w24-q4 (SHA-256 3040f92d…); `sql2pyspark.gguf` stays v18a Q8_0.
Rollback: `ollama cp sql2pyspark:q9gm-q4 sql2pyspark:latest` + copy `variants/gguf/q9gm-q4.gguf` back. Checks: test
conversion 3.2 s, correct code, no think leak; health 200; public 302; AppTest 7/7.

Cleanup on 2026-12-09 removed the segment dirs, mid-run checkpoints, fused work dirs, 31 candidate GGUFs/tags, the
non-promoted combined adapters and the raw pools (424 GB → 358 GB used); the record is
[`qwen35_pilot/cleanup_2026-12-09.txt`](sql2pyspark-mlx/qwen35_pilot/cleanup_2026-12-09.txt).

### Qwen3.5-9B q9g (2026-11-26 → 11-27) — q9gm-q4 promoted

On 2026-11-26 the owner asked for one more **full** Qwen3.5-9B training round with no new Kimi API spend. The aim was
to keep the promotion-rule numbers and lift **harness v2** (50 nested-type / map / JSON / higher-order-function /
semi-join / set-operation / time-window queries; q9df3-q4 6/50). Full record: [`qwen35_pilot/q9g/`](sql2pyspark-mlx/qwen35_pilot/q9g/README.md).

1. **Exact starting point:**
   - q9df3 (0.5 q9d + 0.25 q9f + 0.25 q9f2, all rank 32) is exactly one rank-96 LoRA on the 4-bit base: concatenated
     A matrices, weighted B matrices ([`combine_adapters.py`](sql2pyspark-mlx/qwen35_pilot/q9g/combine_adapters.py)).
   - Its fused weights match the q9df3 merge to bf16 rounding.
   - Its Q4 export scored 61 / 21 / 147, the same as q9df3-q4.
2. **Free template pairs** [`nested_v20/`](sql2pyspark-mlx/nested_v20/README.md):
   - 6,000 SQL + PySpark pairs in 17 families (posexplode / inline, maps, `from_json`, higher-order functions,
     `max_by`, LEFT SEMI / ANTI, INTERSECT / EXCEPT ALL, RANGE INTERVAL frames, UNPIVOT, time buckets, date spines,
     DECIMAL, GROUP BY ALL, a 3-stage pipeline).
   - Each pair has its own typed tables from the training domains.
   - 5,797 passed the type-strict Spark check.
3. **Training mix and run:**
   - Mix `data_q9g` ([`build_q9g.py`](sql2pyspark-mlx/qwen35_pilot/polishmix/build_q9g.py)): 4,000 nested_v20 + 37 Kimi pilot pairs × 3 +
     400 `SELECT *` pairs + 7,500 replay = 12,011 lines. Leakage 0.
   - Training continued the rank-96 adapter: 9,600 micro-batches, lr 1e-5 → 5e-7, 11.7 h (2026-11-26 14:47 →
     11-27 02:30), 9 auto-resumed Metal restarts, no divergence.
4. **Candidates:**
   - q9g-q4 alone failed the quick gate (hold-out 59).
   - **q9gm-q4**, a 50/50 weight merge of the fused q9g and q9df3 models, passed the gate and the full evals.
   - Merges at q9g weight 0.35 / 0.65 passed the gate but did not beat q9gm-q4 (harness v2 5 / 7).

| Eval set | v18a-q4 | q9df3-q4 (before) | **q9gm-q4** (`latest`) | Rule |
| --- | --- | --- | --- | --- |
| Hold-out (62) | 61 | 61 | **61** | ≥ 61 |
| v4 hold-out (25) | 20 | **21** | 20 | ≥ 20 |
| Fixed test (150) | 145 | 147 | **149** | ≥ 145 |
| complex_v8 test (100) | 88 | 93 | **98** | ≥ 88 |
| Complex schema-shift (150 of 300) | 126 | 131 | **135** | ≥ 126 |
| Schema-shift (200) | 186 | 186 | **187** | no clear drop |
| targeted_v11 / v12 held-out (300 / 250) | 281 / 232 | 295 / 247 | **297** / **249** | no clear drop |
| targeted_v13 / v14 held-out (150 / 200) | 148 / 195 | **150** / **200** | **150** / **200** | no clear drop |
| `IN` / `NOT IN` (50) | 50 | 50 | 50 | |
| Failures, all sets / with a name slip | 179 / 66 | 130 / **32** | **115** / 34 | slips ≤ 53 |
| Loop probe `SELECT *` + subquery (30) | 27, 0 loops | 28, 0 loops | 28, 0 loops | |
| Harness v1 (21) / harness v2 (50), type-strict | 5 / 5 | 5 / 6 | **6** / **8** (Part 2: 2/29) | |
| Real queries (4) / real-style pairs (74) | 0 / 0 | 0 / 0 | 0 / 0 | |

**Promoted** (owner pre-approved for this round, v4 20 vs. 21 accepted; 2026-11-27 12:02 Bangkok time):
- `ollama cp sql2pyspark:q9gm-q4 sql2pyspark:latest` (`20b780359182`).
- `sql2pyspark-q4.gguf` = q9gm-q4 (same SHA-256 as `variants/gguf/q9gm-q4.gguf`). `sql2pyspark.gguf` stays v18a Q8_0.
- Checks after the switch: AppTest on the live `app.py` 7/7 (2–5 s each), the long-input test passed, health 200, and
  an anonymous request gets a 302 to Cloudflare Access.

**Rollback:**
```bash
ollama cp sql2pyspark:q9df3-q4 sql2pyspark:latest
cp sql2pyspark-mlx/qwen35_pilot/variants/gguf/q9df3-q4.gguf sql2pyspark-q4.gguf
```

Harness v2 Part 2 is still mostly unsolved: most long answers fail before the results can be compared (wrong `pivot`
calls, `Column is not callable`, indentation).

### Qwen3.5-9B q9e → q9df3 (2026-11-22 → 11-25) — q9df3-q4 promoted

On 2026-11-22 the owner asked for more Qwen3.5 training aimed at passing the promotion rule. Steps, in order (all on the
Mac mini, Qwen3.5 models scored with `--think false`; scripts in [`qwen35_pilot/`](sql2pyspark-mlx/qwen35_pilot/) and [`variants/`](sql2pyspark-mlx/qwen35_pilot/variants/)):

1. **q9e**: a fresh QLoRA run from the 4-bit base on one combined mix (q9a's data + the new pairs of q9b-q9d, 53,486
   pairs, 16,800 micro-batches, ~27 h). Hold-out 58, complex 87, schema-shift 176 → fails.
2. **Export and merge variants** ([`variants/`](sql2pyspark-mlx/qwen35_pilot/variants/)): Q8 / Q6 / imatrix-Q4 exports of q9e and q9d did not help
   (higher precision lost a hold-out case), and averaging q9e checkpoints changed nothing. A 50/50 weight merge of the
   fused q9d and q9e models, **q9de**, had the best quick-set sum (hold-out 59). A 100-query dev set on the hold-out
   tables (`eval/dev_short.jsonl`, selection only) was added for picking between variants.
3. **Self-play + ORPO (q9f)**: q9d answered 6,000 training-style queries ([`selfplay/`](sql2pyspark-mlx/qwen35_pilot/selfplay/)); its 162
   Spark-checked mistakes plus sampled answers gave 234 preference pairs, and a short ORPO round from the q9d adapter
   ([`pref_q35.py`](sql2pyspark-mlx/qwen35_pilot/pref_q35.py), 1,080 micro-batches) made **q9f**: hold-out 61, but 5 fixed-set queries looped
   (fixed 135).
4. **q9df** = 50/50 merge of fused q9d and q9f: passed every number of the rule (hold-out 61, complex 92, complex-shift
   131, name slips 31), but the local app test found it **looping** on `SELECT *` with an `[NOT] IN` / `[NOT] EXISTS`
   subquery, a shape missing from all training data. A 30-query loop probe (`eval/star_probe.jsonl`) was built:
   q9df 18/30 with 6 loops, v18a-q4 27/30 with none.
5. **Fix round q9f2**: 400 Spark-verified `SELECT *` / `t.*` subquery pairs on training tables
   ([`selfplay/star_gen.py`](sql2pyspark-mlx/qwen35_pilot/selfplay/star_gen.py)); q9df failed 75 of them → a second ORPO round from q9f (272
   micro-batches). Merged at full / half strength (q9df2 / q9df2h) the loops were gone (probe 28/30, 0 loops), but
   hold-out fell to 59 / 60.
6. **q9df3 = 0.5 q9d + 0.25 q9f + 0.25 q9f2** (a quarter of the fix; no training,
   [`step_q9df3.sh`](sql2pyspark-mlx/qwen35_pilot/variants/step_q9df3.sh), [`avg_weights.py`](sql2pyspark-mlx/qwen35_pilot/variants/avg_weights.py)): probe 28/30 with
   0 loops **and** hold-out 61. The 1/8 mix (q9df3b) kept one loop.

| Eval set | v18a-q4 (before) | q9d-q4 | q9df-q4 | **q9df3-q4** (`latest` 11-25 → 11-27) | Rule |
| --- | --- | --- | --- | --- | --- |
| Hold-out (62) | 61 | 59 | 61 | **61** | ≥ 61 |
| v4 hold-out (25) | 20 | **22** | 21 | 21 | ≥ 20 |
| Fixed test (150) | 145 | **147** | **147** | **147** | ≥ 145 |
| complex_v8 test (100) | 88 | **95** | 92 | 93 | ≥ 88 |
| Complex schema-shift (150 of 300) | 126 | 130 | **131** | **131** | ≥ 126 |
| Schema-shift (200) | 186 | 185 | **191** | 186 | no clear drop |
| targeted_v11 / v12 held-out (300 / 250) | 281 / 232 | 294 / 245 | **295** / **248** | **295** / 247 | no clear drop |
| targeted_v13 / v14 held-out (150 / 200) | 148 / 195 | **150** / 199 | **150** / 199 | **150** / **200** | no clear drop |
| `IN` / `NOT IN` (50) | **50** | **50** | 49 | **50** | |
| Failures, all sets incl. real-style / with a name slip | 179 / 66 | 61 / 29 (no real-style) | 126 / 31 | 130 / 32 | slips ≤ 53 |
| Loop probe `SELECT *` + subquery (30) | 27, 0 loops | | 18, 6 loops | **28, 0 loops** | |
| Harness stretch set (21) | 5 | 5 | 6 | 5 | |
| Real queries (4) / real-style pairs (74) | 0 / 0 | 0 / | 0 / 0 | 0 / 0 | |

**Promoted** (owner pre-approved, 2026-11-25 19:20 Bangkok time): `ollama cp sql2pyspark:q9df3-q4 sql2pyspark:latest`
(`94c353738904`). For a Qwen3.5 model `app.py` now sends `"think": false` (without it the model "thinks" and times out)
and caps a reply at `num_predict` 4,096 tokens (a rare loop would otherwise hold the single Ollama slot for minutes);
both settings are harmless for v18a-q4. Since 2026-11-26 the app warns before converting SQL over 12,000 characters
(its reply can't fit in 4,096 tokens) and shows a notice when a reply is cut off at the cap (no automatic Kimi repair then). The app test (Streamlit AppTest, 7 conversions incl. 4 `SELECT *` + subquery)
passed with q9df3-q4 and with v18a-q4. Root GGUFs (2026-11-26): `sql2pyspark-q4.gguf` = q9df3-q4 (same SHA-256 as the
Ollama blob; register it with `ollama create … -f Modelfile.qwen35`); `sql2pyspark.gguf` stays v18a Q8_0, because a Q8_0
build of q9df3 (`sql2pyspark:q9df3-q8`) scored hold-out 59 vs. 61 (v4 22, fixed 148, dev 96). **Rollback:** `ollama cp sql2pyspark:v18a-q4
sql2pyspark:latest` (works with the new `app.py`). Kept: adapters `adapters_q9d/e/f/f2`, `data_q9f`, `data_q9f2`,
`selfplay/`, every variant GGUF in `variants/gguf/` and its Ollama tag.

**Harness v2 (2026-11-26):** 50 queries from `sql2pyspark_sql_suite/` on 13 nested-type tables (`eval/harness_suite_v2.jsonl`,
test only; Q20a left out because its `corr` result depends on partitioning): q9df3-q4 **6/50** (Part 1 5/21, Part 2 1/29),
v18a-q4 5/50 (5/21, 0/29). Training-data pilot [`harness_v20`](sql2pyspark-mlx/harness_v20/README.md): 37 Kimi-built pairs
verified type-strict in Spark for $8.94, not used for training yet.

### v18 and Qwen3.5 results (2026-11-15 → 11-18)

All on the Mac mini M6, `--think false` for the Qwen3.5 models. Real-style = the 74 long Kimi-built pairs
([realstyle_v19](sql2pyspark-mlx/realstyle_v19/README.md)); every model scores 0 there.

| Eval set | v15-q4 | v18avg-q4 | **v18a-q4** (`latest` until 11-25) | q35moe-v2-q4 | q9a-q4 |
| --- | --- | --- | --- | --- | --- |
| Hold-out (62, unseen tables) | 60 | **61** | **61** | 60 | 59 |
| v4 hold-out (25) | 20 | 20 | 20 | 19 | 20 |
| Fixed test set (150) | **145** | 143 | **145** | 137 | **145** |
| complex_v8 test (100 of 300) | 89 | 85 | 88 | 82 | **93** |
| Held-out `IN` / `NOT IN` (50) | **50** | **50** | **50** | **50** | **50** |
| Held-out targeted_v11 / v12 pairs (300 / 250) | 278 / 232 | **285** / **236** | 281 / 232 | 255 / 222 | 279 / **236** |
| Held-out targeted_v13 / v14 pairs (150 / 200) | **150** / 193 | **150** / 195 | 148 / 195 | 147 / 192 | 143 / **197** |
| Schema-shift pairs (200) | 189 | **190** | 186 | 171 | 184 |
| Complex schema-shift pairs (150 of 300) | 110 | 110 | **126** | 94 | 122 |
| Real-style pairs (74) | | | 0 | 0 | 0 |

- **v18a-q4 promoted** (owner, 2026-11-15 ~12:20): it misses the rule only on the complex test (88 vs. 89), like v15
  missed v4 by one, and is the best overall: complex-shift +16 and the fewest failures (105 vs. v15-q4 121, without
  real-style). Root GGUFs = v18a / v18a-q4; rollback `ollama cp sql2pyspark:v15-q4 sql2pyspark:latest`.
- **Qwen3.5-35B-A3B** (v1 / v2 / v3, [qwen35moe](sql2pyspark-mlx/qwen35moe/README.md)): v2 above is the better round
  (v1: hold-out 57, complex 63, complex-shift 80); v3 diverged. Discarded and deleted 2026-11-17.
- **q9a-q4** ([qwen35_pilot](sql2pyspark-mlx/qwen35_pilot/README.md)): best complex score so far and the best Qwen3.5
  model, but below v18a-q4 on 5 sets; failures over all sets incl. real-style 183 vs. 179, with a name slip 83 vs. 66
  (complex-shift 25 vs. 10). Not promoted (owner, 2026-11-18); kept as the Ollama tag `sql2pyspark:q9a-q4`.

### v17 results (2026-11-08) — not promoted

| Eval set | **v15-q4** (`latest`, Mac mini) | v16-q4 | **v17-q4** |
| --- | --- | --- | --- |
| Hold-out (62, unseen tables) | 60 | 58 | **61** |
| Fixed test set: all (150) | 145 | **146** | 142 |
| … `subquery` family (17) | **17** | **17** | **17** |
| v4 hold-out (25) | 20 | 20 | **21** |
| complex_v8 test (100 of 300) | **89** | 84 | 85 |
| Held-out `IN` / `NOT IN` (50) | **50** | **50** | **50** |
| Held-out targeted_v11 / v12 pairs (300 / 250) | 278 / 232 | 261 / 216 | **283** / **233** |
| Held-out targeted_v13 / v14 scalar-subquery pairs (150 / 200) | **150** / 193 | 149 / 190 | **150** / **197** |
| Schema-shift pairs (200, 5 domains never trained on) | **189** | 185 | **189** |
| Complex schema-shift pairs (150 of 300) | 110 | **128** | 116 |
| Failures in total / with an unresolved name | 121 / 62 | 150 / 83 | **110** / **58** |

**Why v17**: v16 showed that complex pairs on the synthetic tables lift the complex schema-shift set, but at 48% of the
mix they cost the earlier forms. [complex_v17](sql2pyspark-mlx/complex_v17/README.md) keeps v15's whole mix (25,008) and
adds 4,000 complex_v16 pairs (13.8%); config unchanged from v15 (4,800 micro-batches, seed 17). It was the first real
run on the **Mac mini M6**: training 2026-11-08 16:03 → 19:05 (~3 h, 137–156 tokens/s, peak 10.1 GB, no restarts;
validation loss 0.009 → 0.013 → 0.008), the whole chain incl. all evals done at 22:30.

**Recommendation**: do not promote (hold-out and failures improve, but the rule also needs no loss on fixed and
complex: 142 < 145, 85 < 89). `sql2pyspark:latest` stays v15-q4; v17 / v17-q4 stay as Ollama tags. The export
overwrote the root `sql2pyspark.gguf` / `sql2pyspark-q4.gguf`; they were restored to v15 / v15-q4 from the Ollama blobs on 2026-11-12 (same SHA-256).

### v16 results (2026-10-09) — not promoted

| Eval set | **v12-q4** (`latest`, Mac + server) | **v15-q4** (recommended) | v16-q4 |
| --- | --- | --- | --- |
| Hold-out (62, unseen tables) | 59 | **60** | 58 |
| Fixed test set: classic families (97) | 95 | **97** | **97** |
| … `subquery` family (17) | 15 | **17** | **17** |
| Fixed test set: all (150) | 143 | 145 | **146** |
| v4 hold-out (25) | **21** | 20 | 20 |
| complex_v8 test (100 of 300) | 83 | **89** | 84 |
| … `cx_setop` (25) / `cx_pipeline` (32) | 19 / 22 | **22** / **29** | 21 / 26 |
| Held-out `IN` / `NOT IN` (50) | **50** | **50** | **50** |
| Held-out targeted_v11 pairs (300) | **287** | 278 | 261 |
| Held-out targeted_v12 pairs (250) | 230 | **232** | 216 |
| Held-out targeted_v13 / v14 scalar-subquery pairs (150 / 200) | 123 / 96 | **150** / **193** | 149 / 190 |
| Schema-shift pairs (200, 5 domains never trained on) | 155 | **189** | 185 |
| **Complex schema-shift pairs (150 of 300, the same 5 domains)** | — | 110 | **128** |
| Failures with an unresolved name, all sets above except complex-shift | 93 of 240 | **42 of 81** | 74 of 128 |
| … on the complex schema-shift pairs | — | 20 of 40 | **9 of 22** |
| Real-world queries (4) | 0 | 0 | 0 |

**Why v16**: the complex forms had only been trained on complex_v8's 20 tables (the complex test's tables), and v15
showed that new names generalize better than more pairs on known tables. [complex_v16](sql2pyspark-mlx/complex_v16/README.md)
runs the complex_v8 generator on the schema_v15 synthetic catalog (`cx_patch.py` converts and installs the tables and
rebinds the generator's table lists) with longer pipelines (6–9 stages): 13,494 / 13,500 raw pairs verified, 10,000
under 3,000 tokens for training, and 300 **complex schema-shift** pairs on the 5 held-out domains
(`--tables eval/complex_shift_tables.py`; scored on a seeded 150, ~45 s a query). The mix (21,008) adds 2,500
schema_v15, 1,500 targeted_v14, all 708 classic scalar-subquery, 3,300 classic, 1,500 complex_v9, 800 targeted_v12 and
700 targeted_v11 pairs. v15's adapters continued for 3,600 micro-batches, 2026-10-08 06:55 → 18:49 (11 h 54 min, peak
10.0 GB, no sleep); validation loss 0.008 → 0.012 (peak learning rate) → 0.007 → 0.006 → **0.004**.

* **Gain**: complex schema-shift 128/150 vs. 110 (set operations 17 / 9 of 20, long pipelines 13 / 9 of 15, grouping
  17 / 14 of 19; window-heavy 16 / 19 of 24 is the one family it loses), with fewer name slips there (9 vs. 20).
* **Costs**: the replay share fell (10,000 of 21,008 pairs new), and the earlier forms on the 42 original tables slipped:
  v11 held-out 261 (two-subquery `exists_multi` 32/50 vs. 41, `lateral_filter` 44 vs. 49), v12 held-out 216, complex
  test 84 (pipelines 26/32), hold-out 58 (`holdout003` `F.distinct`, `holdout016` / `holdout046` unresolved columns).
  Most new failures are unresolved names (74 vs. 42 outside complex-shift); the lowest validation loss so far did not
  carry over to the held-out sets.

**Recommendation**: do not promote v16-q4 (hold-out 58; the agreed rule needs at least 60; complex test and v11 / v12
held-out down too).
v15-q4 stayed the recommended candidate and the owner promoted it on the Mac on 2026-10-09 05:50
(`make promote TAG=v15-q4 PREV=v12-q4`; rollback `ollama cp sql2pyspark:v12-q4 sql2pyspark:latest`). `sql2pyspark.gguf` /
`sql2pyspark-q4.gguf` were restored to v15 / v15-q4 from the Ollama blobs (same SHA-256); v16 / v16-q4 stay as Ollama
tags. A later run could keep v16's complex-shift gain with a smaller complex share (e.g. 4,000 new pairs) and v15's full
replay.

### v15 results (2026-10-08)

| Eval set | **v12-q4** (`latest`, Mac + server) | v14-q4 | **v15-q4** |
| --- | --- | --- | --- |
| Hold-out (62, unseen tables) | 59 | 58 | **60** |
| Fixed test set: classic families (97) | 95 | 95 | **97** |
| … `subquery` family (17) | 15 | **17** | **17** |
| Fixed test set: all (150) | 143 | **145** | **145** |
| v4 hold-out (25) | **21** | 18 | 20 |
| complex_v8 test (100 of 300) | 83 | 82 | **89** |
| … `cx_setop` (25) / `cx_pipeline` (32) | 19 / 22 | 17 / 26 | **22** / **29** |
| Held-out `IN` / `NOT IN` (50) | **50** | **50** | **50** |
| Held-out targeted_v11 pairs (300) | **287** | 280 | 278 |
| Held-out targeted_v12 pairs (250) | 230 | 227 | **232** |
| Held-out targeted_v13 / v14 scalar-subquery pairs (150 / 200) | 123 / 96 | **150** / **196** | **150** / 193 |
| **Schema-shift pairs (200, 5 domains never trained on)** | 155 | 179 | **189** |
| Failures with an unresolved name, all sets above (`eval/name_slips.py`) | 93 of 240 | 57 of 102 | **42 of 81** |
| Real-world queries (4) | 0 | 0 | 0 |

**Why v15**: v13 and v14 recalled names from the 42 training tables (191 column names) instead of copying them from the
SQL, most of all where an unseen name looks like a familiar one (`apppt_date`, `num_stores` for `num_stops`,
`ss.restock` for `ss.revenue`). [schema_v15](sql2pyspark-mlx/schema_v15/README.md) keeps the forms and changes every
name: a synthetic catalog of **35 domains, 221 tables, 759 column names** (prefixes, per-table abbreviations, near
neighbours of training names such as `store_kiosks` / `restock_qty`; no hold-out or real-query identifier), filled by the
existing generators (`schema_v15/patch.py` puts the catalog into `schemas` before they are imported) plus a new nested
builder: 4,000 classic + 1,000 advanced + 1,000 nested + 2,000 subquery / `OR` + 2,000 scalar-subquery pairs (13,983 /
14,000 raw pairs verified). 5 more domains (pets, space, charity, auto_dealer, water_utility) are never trained on and
give the **schema-shift** eval set (200 pairs, `--tables eval/schema_shift_tables.py`). The mix (25,008) adds 3,000
targeted_v14, all 708 classic scalar-subquery, 5,300 other classic, 3,500 complex_v9, 1,500 targeted_v12 and 1,000
targeted_v11 pairs. v14's adapters continued for 4,800 micro-batches, 2026-10-07 13:18 → 21:27 (8 h 09 min, peak
10.0 GB, no sleep thanks to `caffeinate -s`); validation loss 0.011 → 0.019 (peak learning rate) → 0.009 → 0.008 →
0.007 → 0.007 → 0.007.

* **Name drift down**: hold-out 60/62 (`holdout023` `apppt_date`, `holdout040`, `holdout041` fixed), schema-shift
  **189/200** (v14-q4 179, v12-q4 155; every group up, nested 30/30), and failures with an unresolved name 42 across all
  sets (v14-q4 57, v12-q4 93; complex 3 vs. 8).
* **Everything learned so far is kept or better**: classic families 97/97 (`subquery` 17/17, `gen01245` / `gen05869`
  fixed), fixed test 145, complex 89 (set operations 22/25, pipelines 29/32), `IN` / `NOT IN` 50/50, v12 / v13
  held-out 232 / 150.
* **Costs**: v4 hold-out 20/25 (v12-q4 21; `holdout_v4_011` `.over` on a non-window expression, `holdout_v4_014` wrong
  values, `holdout_v4_025` `trip_id`; `001` and `004` fixed) and v11 held-out 278 (287; two-subquery `exm` pairs). The
  real-world queries stay 0/4.

**Recommendation**: promote v15-q4 (**done: the Mac 2026-10-09 05:50, the server 06:29**). It beats v12-q4 on the hold-out (60 > 59, the agreed rule) and on the fixed test,
the complex test and the schema-shift set, and keeps the classic subquery family; it misses the plan's "no loss on the
v4 hold-out" clause by one query. `make promote TAG=v15-q4 PREV=v12-q4` on the Mac (rollback
`ollama cp sql2pyspark:v12-q4 sql2pyspark:latest`); the server deploy is a separate decision
(`GGUF=sql2pyspark-q4.gguf zsh deploy/update_model.sh v15-q4 v12-q4`). `sql2pyspark.gguf` / `sql2pyspark-q4.gguf` hold
v15 / v15-q4 now (v12 stays as Ollama tags).

### v14 results (2026-10-07) — not promoted

| Eval set | **v12-q4** (`latest`, Mac + server) | v14-q4 (iter 4,800) | v14-c2400-q4 (iter 2,400) |
| --- | --- | --- | --- |
| Hold-out (62, unseen tables) | **59** | 58 | 58 |
| Fixed test set: classic families (97) | **95** | **95** | 93 |
| … `subquery` family (17) | 15 | **17** | **17** |
| Fixed test set: `pipeline` family (22) | 17 | **19** | 16 |
| Fixed test set: all (150) | 143 | **145** | 139 |
| v4 hold-out (25) | **21** | 18 | 19 |
| complex_v8 test (100 of 300) | **83** | 82 | — |
| … set operations / pipelines (`cx_setop` 25, `cx_pipeline` 32) | **19** / 22 | 17 / **26** | — |
| Held-out `IN` / `NOT IN` (50) | **50** | **50** | — |
| Held-out targeted_v11 pairs (300) | **287** | 280 | — |
| Held-out targeted_v12 pairs (250) | **230** | 227 | — |
| Held-out targeted_v13 scalar-subquery pairs (150) | 123 | **150** | — |
| Held-out targeted_v14 scalar-subquery pairs (200) | 96 | **196** | 190 |
| Real-world queries (4) | 0 | 0 | — |

**Why v14**: the retry of v13 that its results called for. [targeted_v14](sql2pyspark-mlx/targeted_v14/README.md) has
**10,000 new pairs** (13,499 / 13,500 raw pairs verified in Spark) in which uncorrelated scalar subqueries
(`v = df.filter(...).agg(...).first()[0]`) and correlated ones (a window `F.avg("x").over(Window.partitionBy("k"))`
before any outer filter; a filtered `groupBy` + join when the subquery has its own filter; `groupBy` + join for child
tables, with `F.coalesce(..., F.lit(0))` for `COUNT`) appear side by side, also within one query. The mix (25,008)
replays all 708 classic scalar-subquery pairs, 5,500 other classic pairs, 4,500 complex_v9, 2,500 targeted_v12 and
1,800 targeted_v11 pairs, and validation includes the classic scalar-subquery pairs. v12's adapters (not v13's) continued
for 4,800 micro-batches (2x v13), 2026-10-06 14:21 → 10-07 00:47 (peak 10.0 GB; ~2.5 h of that lost to the Mac sleeping);
validation loss 0.055 → 0.015 → 0.010 → 0.008 → 0.006 → 0.006 → 0.006.

* **The target was hit without v13's over-generalization**: fixed-test `subquery` family **17/17** (v12-q4 15, v13-q4 6),
  `gen01245` / `gen05869` and all 12 correlated ones pass; 196/200 new held-out pairs (each family 50/50 except 46/50
  mixed), 150/150 v13 held-out pairs. Pipelines improve too (fixed test 19/22, complex `cx_pipeline` 26/32).
* **But names drift on unseen schemas**: the new failures are mostly copied names from the 17 training tables —
  `apppt_date` (`holdout023`), `num_stores` / `long_wait_stores` for `num_stops` / `long_wait_stops`, `name` for the struct
  field `stop_name`, `checkup_1`, and on the fixed test `ss.restock` for `ss.revenue` plus one unbalanced parenthesis.
  Hold-out 58/62, v4 hold-out 18/25, v11 / v12 held-out 280 / 227 (v12-q4 59 / 21 / 287 / 230).
* **Not a matter of training length**: the iter-2,400 checkpoint (`sql2pyspark:v14-c2400-q4`, exported with
  `eval/eval_v14_ckpt.sh`) has the same slips (hold-out 58, v4 19) and a weaker fixed test (139), so the drift comes from
  the data (10,000 more pairs on the same 17 tables), as with v13's `df_patents`.

**Decision**: v14 fails the promotion rule (hold-out 58 < 59); **v12-q4 stays `latest`** on the Mac and the server.
`sql2pyspark.gguf` / `sql2pyspark-q4.gguf` were restored to v12 / v12-q4 from the Ollama blobs after the run. The v14 data,
adapters and results stay in the repo; `sql2pyspark:v14`, `:v14-q4` and `:v14-c2400-q4` stay as Ollama tags. A next step,
if wanted, is more schema / column-name variety (synthetic tables beyond the 17) so new forms do not pull training names
into unseen schemas.

### v13 results (2026-10-03) — regression, not used

| Eval set | v9-q4 (server until 10-03) | **v12-q4** (`latest` on the Mac) | v13-q4 | v13 (Q8_0) |
| --- | --- | --- | --- | --- |
| Hold-out (62, unseen tables) | 59 | **59** | 52 | 49 |
| Fixed test set: classic families (97) | **97** | 95 | 86 | — |
| … `subquery` family (17) | **17** | 15 | 6 | — |
| Fixed test set: all (150) | 140 | **143** | 134 | — |
| v4 hold-out (25) | 21 | **21** | 19 | — |
| complex_v8 test (100 of 300) | **87** | 83 | 79 | — |
| … set operations (`cx_setop`, 25) | 20 | 19 | 12 | — |
| Held-out `IN` / `NOT IN` (50) | 11 | **50** | **50** | — |
| Held-out targeted_v11 pairs (300) | 130 | **287** | 284 | — |
| Held-out targeted_v12 pairs (250) | 148 | **230** | 227 | — |
| Held-out targeted_v13 scalar-subquery pairs (150) | — | 123 | **150** | — |
| Real-world queries (4) | 0 | 0 | 0 | — |

**Why v13**: v12's two remaining classic misses (`gen01245`, `gen05869`) are uncorrelated scalar subqueries with a
`WHERE` inside (`x >= (SELECT MAX(x) FROM t WHERE ...)`). [targeted_v13](sql2pyspark-mlx/targeted_v13/README.md) adds
2,000 such pairs (`v = df.filter(...).agg(F.max("x")).first()[0]`, then compare; comparisons, arithmetic, `BETWEEN`,
`SELECT` items, `HAVING`, joins; 2,600 / 2,600 verified) + a larger complex_v9 replay (4,000), 2,000 targeted_v12, 1,500
targeted_v11 and 2,000 classic pairs (11,500). v12's adapters continued, 2,400 micro-batches, 2026-10-03 06:29 → 11:38
(5 h 09 min, peak 10.0 GB); validation loss 0.010 → 0.010 → 0.008 → 0.007.

* **The target was learned** — 150/150 held-out scalar-subquery pairs (v12-q4 123), `gen01245` and `gen05869` pass — **but
  over-generalized**: classic *correlated* scalar subqueries (`x > (SELECT AVG(x) FROM t t2 WHERE t2.k = t.k)`, which
  the classic data writes as a window `AVG ... OVER (PARTITION BY k)`) are now written as a separate aggregate and a
  column that does not exist (`s2.avg_sqft_by_city`): the fixed-test `subquery` family drops from 15/17 to 6/17. The new
  pairs had no correlated counter-examples, and the classic replay was small (2,000 of 11,500).
* **A spelling slip on an unseen table**: v13-q4 writes `df_patents` for `df_patients` in 7 of the 13 hold-out queries on
  that table (no earlier model did; "patents" is in no training sample). The Q8_0 build is no better (49/62, `df_patents`
  in 10 answers), so it is the training, not the 4-bit export.
* complex test 79/100 (set operations 12/25), v4 hold-out 19/25.

**Decision**: v13 is not used; **v12-q4 stays `latest` on the Mac** (and went to the server on 2026-10-03 16:48). `sql2pyspark.gguf` /
`sql2pyspark-q4.gguf` were restored to v12 / v12-q4 from the Ollama blobs after the run (same SHA-256 as the tags), so
the files on disk match the recommended model. The v13 data, adapters and results stay in the repo as a record. A retry
would start from v12's adapters with correlated / uncorrelated contrast pairs, all 296 classic scalar-subquery pairs and
a larger classic replay.

### v12 results (2026-10-03)

| Eval set | v9-q4 (server until 10-03) | v11-q4 (`latest` 10-02 → 10-03) | **v12-q4** |
| --- | --- | --- | --- |
| Hold-out (62, unseen tables) | 59 | 60 | **59** |
| Fixed test set: classic families (97) | 97 | 93 | **95** |
| Fixed test set: v4 families (53) | 43 | 50 | **48** |
| Fixed test set: all (150) | 140 | 143 | **143** |
| … of which queries with `OR` (12) | 11 | 9 | **11** |
| v4 hold-out (25, new features) | 21 | 21 | **21** |
| Real-world queries (4) | 0 | 0 | 0 |
| complex_v8 test (100 of 300) | 87 | 84 | **83** |
| Held-out `IN` / `NOT IN` (50) | 11 | 50 | **50** |
| Held-out targeted_v11 pairs (300) | 130 | 283 | **287** |
| Held-out targeted_v12 pairs (250, `targeted_v12/data/heldout_meta.jsonl`) | 148 | 169 | **230** |
| … of which `or_where` (100) | 98 | 79 | **97** |

**Why v12**: v11 split `WHERE a OR b` into two chained `.filter()` calls (AND, wrong rows without an error) because its
10,000 new pairs never contained `OR`. targeted_v12 adds an `or_where` family (`a OR b`, `(a AND b) OR c`,
`a OR b AND c`, `a AND (b OR c)`, `NOT (a OR b)`, `a OR b OR c` on one table, `child JOIN parent` and `GROUP BY`) and
`OR`s inside the six v11 families (an `OR` that mixes inner and outer columns stays in the join condition), all made
with `targeted_v11/generate.py --counts v12 --or-rate 0.5`; 6,950 / 6,950 raw pairs match in Spark. The mix replays
every classic v7 training pair with `OR` (976), 2,800 other classic pairs, 2,500 complex_v9 pairs and 2,000
targeted_v11 pairs (12,976 in total, 4,982 with `OR`).

**Training**: v11's adapters continued, 2,400 micro-batches of 1 (600 updates of 4, peak LR 5e-5), 2026-10-02 18:55 →
23:47 (4 h 52 min, peak 9.9 GB, no crash); validation loss 0.012 → 0.014 → 0.008 → **0.007**.

* **`OR` fixed**: `gen10459` and `gen11114` pass again; the fixed-test `OR` queries are back to 11/12 and the held-out
  `or_where` pairs to 97/100 (v9-q4 98, v11-q4 79). v9-q4 handled plain `OR` already: the slip was v11's alone.
* **Subqueries kept**: 287/300 on the v11 held-out pairs (v11-q4 283) and 230/250 on the v12 held-out pairs (v11-q4
  169, v9-q4 148); `IN` / `NOT IN` 50/50; `holdout_v4_012`, `017`, `021` still pass.
* **Classic 95/97**: the two misses are both an uncorrelated scalar subquery in `WHERE`
  (`rating >= (SELECT MAX(rating) ...)`): v12 builds the aggregate as a separate DataFrame and compares against its
  column (`max_df["max_rating"]`), which Spark rejects (`MISSING_ATTRIBUTES`); `gen05869` fails on v11-q4 too.
* **complex test 83/100**: many-window queries 14/15 (best so far; v11-q4 10), but pipelines 22/32 (v11-q4 26) and set
  operations 19/25 (22). Fixed-test pipelines 17/22 (v11-q4 19).
* **Real-world queries 0/4**: `real001` / `real002` end with a syntax error, `real003` / `real004` fail at run time; no
  loops.

**Recommendation**: v12-q4 is better than v11-q4 where it matters most for trust: it no longer returns silently
wrong rows for `OR` filters, and it keeps every subquery gain. It is slightly behind on complex pipelines (run-time
errors, which the app's static check / Kimi K3 repair can catch) and the four general sets are even (v9-q4 307,
v11-q4 308, v12-q4 306). The owner approved it: `make promote TAG=v12-q4 PREV=v11-q4` on the Mac (2026-10-03 06:05; a
smoke test through the app gave a correct `OR` + correlated `NOT EXISTS` answer); deployed to the server the same day (2026-10-03 16:48). Next data targets: uncorrelated scalar subqueries in `WHERE`
(`crossJoin` with the one-row aggregate, or `.first()[0]` as a literal) and more complex-pipeline replay.

### v11 results (2026-10-02)

| Eval set | v9-q4 (`latest`) | v10-q4 | **v11-q4** | Rule (vs. v9-q4) |
| --- | --- | --- | --- | --- |
| Hold-out (62, unseen tables) | 59 | 60 | **60** | ✅ ≥ 59 |
| Fixed test set: classic families (97) | 97 | 97 | **93** | ❌ ≥ 97 |
| Fixed test set: v4 families (53, incl. 22 pipelines) | 43 (14) | 50 (19) | **50 (19)** | — |
| Fixed test set: all (150) | 140 | 147 | **143** | ✅ ≥ 140 |
| v4 hold-out (25, new features) | 21 | 18 | **21** | ✅ ≥ 21 |
| Real-world queries (4) | 0 | 0 | 0 | no loop, but 2 answers with an unbalanced `(` |
| complex_v8 test (100 of 300) | 87 | 85 | **84** | ❌ ≥ 87 |
| Held-out `IN` / `NOT IN` (50) | 11 | 49 | **50** | ✅ |
| Held-out targeted_v11 pairs (300, `targeted_v11/data/heldout_meta.jsonl`) | 130 | 83 | **283** | ✅ |
| Seconds per query: hold-out / fixed test / complex test | 8.3 / 18.6 / 39.2 | 4.9 / 17.1 / 53.6 | 8.4 / 11.9 / 35.7 | — |

**Why v11**: v10's new miss `holdout_v4_012` came from a gap in every earlier dataset: subqueries were only ever
correlated on the key (`o.customer_id = c.id`), so a condition like `a.appt_date >= p.birth_date` had no pattern, and
v10's `IN` / `NOT IN` data ("subquery conditions go in the inner filter") pushed it into the inner `.filter()`, where
the outer alias does not exist. `targeted_v11/generate.py` writes 10,000 pairs that follow one rule: **every subquery
condition that references the outer query goes in the join condition; only inner-only conditions go in the inner
`.filter()`** (correlated `EXISTS` / `NOT EXISTS` with comparisons, `DATE_ADD`, `DATEDIFF`, `BETWEEN`, arithmetic;
correlated `IN`; two subqueries in one `WHERE`; subquery + `GROUP BY`), plus select-before-set-operation and
filter-after-explode pairs for `holdout_v4_017` / `021`. 14,700 / 14,700 raw pairs match in Spark.

**Training**: v10's adapters continued on `targeted_v11/data_mix` (10,000 new + 5,000 from `classic_v10/data_mix` =
15,000), 4,000 micro-batches of 1 (1,000 updates of 4, peak LR 5e-5), 2026-10-02 05:55 → 11:59 (6 h 04 min, peak 9.7 GB,
no crash); validation loss 0.072 → 0.009 → 0.008 → 0.007 → **0.007**. The new pairs are short (mean ~1,430 characters per
mix sample), so 4,000 steps took less time than v10's 2,400.

* **Held-out targeted pairs 283/300** (per family: correlated `EXISTS` 47/50, correlated `IN` 46/50, two subqueries
  44/50, subquery + `GROUP BY` 48/50, set operations 49/50, `LATERAL VIEW` filters 49/50). v10-q4 scores only 83/300 —
  worse than v9-q4 (130) — which confirms that v10's `IN` / `NOT IN` pattern hurt correlated subqueries in general.
  These pairs come from the same generators as the training pairs (new SQL, same templates).
* **v4 hold-out 21/25** (v10-q4 18): `holdout_v4_012` (correlated `NOT EXISTS` with `>=` on outer columns), `017`
  (`INTERSECT ALL`), `021` (filter after `posexplode`) and `018` (pivot names) are fixed; `023` is lost (a nested field
  path `speed.max` written as one name).
* **Fixed test 143/150** (v10-q4 147): 4 classic queries lost. Two are a new systematic slip: a `WHERE a OR b` became two
  chained `.filter()` calls (AND) — the new pairs always write one `.filter()` per condition and contain no `OR` at all
  (only 405 of the 15,000 mix samples have one); on the 12 fixed-test queries with `OR`, v11-q4 gets 9 (v9-q4 / v10-q4
  11). The others: a scalar subquery taken with `.first()[0]` inside `withColumn` (`gen05869`) and a typo in a literal
  (`'after_204'`, `gen19760`).
* **complex test 84/100** (v10-q4 85, v9-q4 87): 8 gained, 9 lost vs. v10-q4 across families, within the noise of 100
  queries.
* **Real-world queries 0/4**: `real001` and `real003` now end with an unbalanced parenthesis (syntax error, which the
  app's static check sends to Kimi K3), `real002` / `real004` fail with column / boolean-operator errors; no loops.

**Recommendation**: v11-q4 is the best model so far on subqueries (283 vs. 130 held-out, 50/50 `IN` / `NOT IN`) and
repairs v10's v4 hold-out regressions, but by the rule it does not pass (classic 93 vs. 97, complex 84 vs. 87), and the
`OR` → two `.filter()` slip returns wrong rows silently. Over hold-out, v4 hold-out, fixed test and complex test the
three are even (v9-q4 307, v10-q4 310, v11-q4 308). I recommended keeping v9-q4 until the `OR` slip was fixed; the owner
chose v11-q4 for the Mac (`make promote TAG=v11-q4 PREV=v9-q4`, 2026-10-02 18:45; the server keeps v9-q4), and the `OR`
fix became v12 ([v12 results](#v12-results-2026-10-03)).

### v10 results (2026-10-01)

| Eval set | **v9-q4** (`latest`) | **v10-q4** | Rule (vs. v9-q4) |
| --- | --- | --- | --- |
| Hold-out (62, unseen tables) | 59 | **60** | ✅ needs ≥ 59 (`holdout024`, `holdout052` fixed; `holdout041` lost: one extra `)`) |
| Fixed test set: classic families (97) | 97 | **97** | ✅ |
| Fixed test set: v4 families (53, incl. 22 pipelines) | 43 (14) | **50 (19)** | — |
| Fixed test set: all (150) | 140 | **147** | ✅ needs ≥ 140 |
| v4 hold-out (25, new features) | 21 | **18** | ❌ needs ≥ 21 |
| Real-world queries (4) | 0 | 0 | ✅ `real001` no longer loops (no window variables; fails on `F.distinct`) |
| complex_v8 test (100 of 300) | 87 | **85** | ❌ needs ≥ 87 (5 gained, 7 lost) |
| Held-out `IN` / `NOT IN` pairs (50, `classic_v10/data/inlist_valid_meta.jsonl`) | 11 | **49** | ✅ |
| Seconds per query: hold-out / fixed test / complex test | 8.3 / 18.6 / 39.2 | 4.9 / 17.1 / 53.6 | — |

**Why v10**: two failure causes v9 left in the classic data. (1) The classic v1–v7 targets still hoisted every window
spec (`w`, `w2`, … `w21`), and `real001` (classic tables) looped on exactly that block (`w70`, `w71`, …).
`classic_v10/mirror.py` rewrote the 7,858 classic pairs with windows to the mirror style (7,857 still match in Spark).
(2) Every classic `IN` subquery aliased the outer table in the SQL, so on the bare form (`WHERE id NOT IN (SELECT
doctor_id FROM appointments)`) v8/v9 wrote an unqualified `F.col("id")` in the join condition (ambiguous).
`classic_v10/inlist.py` added 900 such pairs (900/900 verified; 50 held out).

**Training**: v9's adapters continued on `classic_v10/data_mix` (6,646 mirrored classic + 817 `IN` / `NOT IN` + 2,000
classic without windows + 3,000 complex_v9 = 12,463), 2,400 micro-batches of 1 (600 updates of 4, peak LR 5e-5),
2026-10-01 12:18 → 18:42 (6 h 24 min, peak 9.9 GB, no crash); validation loss 0.013 → 0.012 → 0.006 → **0.007**.

* **`IN` / `NOT IN` 49/50** (v9-q4 11/50: 34 of its 39 misses are the ambiguous `id`, 4 more are other join-column errors). The one miss (`inl00420`)
  returns 0 rows instead of 5.
* **Fixed test 147/150**: pipelines 19/22 (v9-q4 14), advanced families 31/31.
* **Hold-out 60/62**: both `IN` / `NOT IN` slips are fixed; new miss `holdout041` (an extra `)` after `.over(...)`).
* **`real001`** now writes its windows inline and ends normally (148 s); it fails on a made-up `F.distinct`, so the real
  queries stay 0/4 (they are long, and Kimi K3 repair is still needed there).
* **v4 hold-out 18/25** (−3 net: 4 lost, 1 gained). One loss is systematic and comes from the new data: on a correlated
  `NOT EXISTS` with an outer column in a non-equality condition (`a.appt_date >= p.birth_date`, `holdout_v4_012`) v10
  puts that condition in the inner `.filter()`, where `p` does not exist, instead of in the join condition. The others:
  `INTERSECT ALL` before the `select` (017), renamed pivot columns (018), a filter before `posexplode` (021).
* **complex test 85/100** (−2: 5 gained, 7 lost across families), within the noise of a 100-query sample. The answers are
  as long as v9-q4's (2,152 vs. 2,126 characters); the higher time per query was not seen on the other sets (hold-out
  4.9 vs. 8.3 s), so it is likely load on the Mac rather than the model.

**Recommendation**: by the rule v10-q4 does not pass (v4 hold-out −3, complex −2). Without the targeted `IN` / `NOT IN`
set the two models are even (310 vs. 307 correct over hold-out, v4 hold-out, fixed test and complex test), and v10-q4
fixes two real failure modes (bare `IN` / `NOT IN`, the `real001` loop) that the app otherwise needs Kimi for. Promoting
it is the owner's call: `make promote TAG=v10-q4 PREV=v9-q4`, then
`GGUF=sql2pyspark-q4.gguf zsh deploy/update_model.sh v10-q4 v9-q4`. Next data target: correlated `EXISTS` / `NOT EXISTS`
with outer columns in non-equality conditions (keep them in the join condition).

### v9 results (2026-10-01)

| Eval set | v8 | v9 (Q8_0) | **v9-q4 (Q4_K_M)** | Rule (vs. v8) |
| --- | --- | --- | --- | --- |
| Hold-out (62, unseen tables) | 60 | 59 | **59** | ❌ needs ≥ 60 (both: new miss `holdout052`) |
| Fixed test set: classic families (97) | 97 | 96 | **97** | v9 ❌, v9-q4 ✅ |
| Fixed test set: all (150) | 139 | 134 | **140** | v9 ❌, v9-q4 ✅ needs ≥ 139 |
| v4 hold-out (25, new features) | 18 | 18 | **21** | v9 tie, v9-q4 ✅ |
| Real-world queries (4) | 0 | 0 | 0 | ❌ (as every model) |
| complex_v8 test (100 of 300) | 60 | 87 | **87** | ✅ |
| … many-window queries (`cx_window_heavy`, 15) | 1 | 11 | **12** | — |
| … pipelines (`cx_pipeline`, 32) | 15 | 26 | **27** | — |
| Seconds per query: hold-out / fixed test / complex test | 9.3 / 24.3 / 96.9 | 7.3 / 19.4 / 57.9 | 8.3 / 18.6 / 39.2 | — |

**Why v9**: v8 scored 1/15 on the many-window family although it had 1,690 training pairs of it. Its answers showed the
cause: the v8 target code defined *every* window spec as a variable at the top of the script, so the model had to plan
8–16 near-identical lines first, and it repeated one (`w_..._56`) until the token limit, used names it never defined, or
attached the wrong frame. complex_v9 keeps the SQL, tables and split of complex_v8 (so the complex test stays held out)
and only changes the PySpark side to **mirror** the SQL: `OVER (...)` → an inline `Window...` spec, `OVER w` + `WINDOW w
AS (...)` → a variable `w` defined right before the stage that uses it (`complex_v8/generate.py --window-style mirror`;
the default `hoist` reproduces complex_v8 byte for byte). 15,499 of the 15,500 re-rendered pairs match in Spark.

**Training**: v8's adapters continued on `complex_v9/data_mix` (the 7,251 pairs with windows + 2,000 complex pairs
without + 4,000 v7 pairs = 13,251), 2,400 micro-batches of 1 (600 updates of 4, peak LR 5e-5), 2026-09-30 19:05 →
10-01 05:23 (10 h 18 min, peak 10.0 GB, no crash); validation loss 0.034 → 0.018 → 0.007 → **0.008**.

* **complex_v8 test 87/100** (v8 60): many-window queries 11/15 (v8 1/15), pipelines 26/32 (15), reshape 8/8, grouping
  5/5, sessions 12/12; 40% less time per query because the answers no longer loop.
* **Hold-out 59/62**: the two old misses (`holdout024`, `holdout031`) plus `holdout052`: `NOT IN (subquery)` becomes a
  `left_anti` join with an unqualified `F.col("id")` (ambiguous), the same slip as `holdout024`. The app's new
  `join_check()` flags both, so the Kimi K3 repair runs on them.
* **Real-world queries 0/4**: `real001` still loops (`w70`, `w71`, … all the same spec). Those queries use the classic
  tables, and the 4,000 v7 pairs in the mix still hoist their windows, so the mirror style did not carry over there.
* **v9-q4 vs. v9**: the Q4_K_M build (made with `llama-quantize` from the same f16 export) is equal or better on every
  set; on sets this small (+3 on the v4 hold-out, +6 on the fixed test) that is noise, not a gain from quantizing, but it
  shows the 4-bit build costs nothing measurable here. It is also faster on the Mac (39 vs. 58 s per complex query).
  On the CPU-only server it generates 1.64× as fast as v8 (4.05 vs. 2.47 tokens/s).

**Decision**: v9 misses the rule on the hold-out and the fixed test; **v9-q4 misses only the hold-out, by one query**
(`holdout052`, caught by `join_check`). The owner **promoted v9-q4** on 2026-10-01 (`make promote TAG=v9-q4 PREV=v8`)
and put it on the server (`GGUF=sql2pyspark-q4.gguf zsh deploy/update_model.sh v9-q4 v8`); on the server's CPU v9-q4 generates **4.05 tokens/s vs. v8's 2.47** (1.64×): the app's default GROUP BY query takes **23.5 s vs. 38.5 s** warm, and loading the model takes 16 s vs. 36 s (measured 2026-10-01).
Next data targets: the mirror style for the classic generators (`real001`), and qualified columns in `IN` / `NOT IN`
semi/anti joins.

### v8 results (2026-09-30)

| Eval set | v6 | v7 | **v8** | Rule for v8 (vs. v7) |
| --- | --- | --- | --- | --- |
| Hold-out (62, unseen tables) | 60 | 61 | **60** | ❌ needs ≥ 61 |
| Fixed test set: classic families (97) | 96 | 97 | **97** | ✅ needs ≥ 94 |
| Fixed test set: v4 families (53, incl. 22 pipelines) | 36 (10) | 40 (12) | **42 (13)** | — |
| Fixed test set: all (150) | 132 | 137 | **139** | ✅ needs ≥ 137 |
| v4 hold-out (25, new features) | 16 | 16 | **18** | ✅ needs > 16 |
| Real-world queries (4) | 0 | 0 | 0 | ❌ needs ≥ 1 |
| Real-world queries + Kimi K3 repair (sample / empty tables), 1 run | 3 / 4 | 4 / 3 | **4 / 4** | — |
| complex_v8 test (100 of 300, new) | — | 31 | **60** | — |
| Seconds per hold-out query | 9.9 | 9.1 | 9.3 | — |

v8 continues from v7's adapters on `complex_v8/data_mix`: the 10,000 new pairs of the standalone
[complex_v8](sql2pyspark-mlx/complex_v8/README.md) build (20 new tables in 6 domains; multi-stage pipelines, 8–16-window
queries, positional set operations, grouping sets, PIVOT/UNPIVOT, sessions, range joins, FULL OUTER JOINs; 12,999 of
13,000 generated pairs match in Spark) plus 7,000 v7 pairs. 800 updates (3,200 micro-batches of 1, peak LR 5e-5;
11 h 42 min because the samples are ~2× longer; validation loss 0.135 → 0.021 at step 800 → 0.016 → 0.012 → **0.011**).

* **complex_v8 test 60/100** (v7 31): set operations 21/25 (v7 4), pipelines 15/32 (8), sessions 11/12, grouping sets
  4/5, range joins 3/3, PIVOT/UNPIVOT 5/8 (v7 6), but **many-window queries only 1/15** (v7 0). Same generator and tables
  as the training data (unseen feature combinations only), so treat this gain as optimistic.
* **Hold-out 60/62**: new miss `holdout024`, a simple `IN (subquery)` where v8 writes `F.col("id") == F.col("patient_id")`
  in a `left_semi` join without aliases (ambiguous `id`); `holdout031` (positional `UNION` of `city` and `hospital`)
  still uses `.unionByName()`, even though v8 learned positional unions on the new tables.
* **v4 hold-out 18/25**: gains 5 (`002`, `004`, `014`, `017`, `021`), loses 3 (`006`, `011`, `023`).
* **Fixed test set 139/150**: 6 gains (4 pipelines), 4 losses (3 pipelines, 1 window); all 97 classic queries correct.
* **Real-world queries 0/4**: all 4 replies now parse (v7: 2) but none runs (`real001` never assigns `result`, an
  undefined alias, `WindowSpec.rows`, `F.try_cast`). The Kimi K3 repair fixes **4/4 on sample tables ($0.91) and 4/4 on
  empty tables ($0.81)** (`eval/results/v8-repair/`).

**Decision**: it misses the hold-out condition by one query (and, like every model, the real-world one) but gains on
every other set; the owner **promoted** it on 2026-09-30 (`make promote TAG=v8 PREV=v7`) and put it on the Ubuntu server
(`deploy/update_model.sh v8 v7`). Roll back with `ollama cp sql2pyspark:v7 sql2pyspark:latest`.

### v7 results (2026-09-29)

| Eval set | v5 | v6 | **v7** | Rule for v7 (vs. v6) |
| --- | --- | --- | --- | --- |
| Hold-out (62, unseen tables) | 56 | 60 | **61** | ✅ needs ≥ 60 |
| Fixed test set: classic families (97) | 95 | 96 | **97** | ✅ needs ≥ 94 |
| Fixed test set: v4 families (53, incl. 22 pipelines) | 33 (8) | 36 (10) | **40 (12)** | — |
| Fixed test set: all (150) | 128 | 132 | **137** | ✅ needs ≥ 132 |
| v4 hold-out (25, new features) | 14 | 16 | 16 | ❌ needs > 16 (tie) |
| Real-world queries (4) | 0 | 0 | 0 | ❌ needs ≥ 1 |
| Real-world queries + Kimi K3 repair (sample / empty tables), 1 run | 3 / 3 | 3 / **4** | **4** / 3 | — |
| … with the Spark-default rules, 3 runs (of 12) | — | — | 11 / **12** | — |
| Seconds per hold-out query | 4.3 | 9.9 | 9.1 | — |

v7 continues from v6's adapters for 600 updates (2,400 micro-batches of 1, peak LR 5e-5; 4 h 58 min, validation loss
0.011 → 0.021 at step 800 → 0.010 → **0.009**) on a new dataset (`SEED=7`, 20,066 of 20,105 pairs verified) whose
generator adds three patterns aimed at v6's failures: `DATEDIFF(...)` arithmetic (`/ 365`, `/ 7`; 321 pairs), `UNION`
of unrelated columns with `IS NOT NULL` filters (144 + 133 pairs) and windows partitioned by a date expression
(`PARTITION BY DATE_TRUNC('month', ts)`, `YEAR(d)`; 1,578 pairs; none existed before).

* **Hold-out 61/62**: `holdout015` (`DATEDIFF(...) / 365`) is fixed; since the new data targeted it, count this gain
  as optimistic. `holdout031` still uses `.unionByName()` for a positional `UNION` of `city` and `hospital`.
* **Fixed test set 137/150** (not targeted): 7 queries right that v6 misses (3 pipelines, 3 aggregations, a nested
  query) and 2 wrong that v6 gets right; all 97 classic queries correct.
* **v4 hold-out 16/25**: gains 2 (`holdout_v4_019`, `holdout_v4_023`) and loses 2 (`holdout_v4_002`, `holdout_v4_017`).
* **Real-world queries 0/4**: `real001` still loops (88 window definitions) despite the expression-partition data; only
  2 of 4 replies parse (v6: 3). With the Kimi K3 repair and the added rules for `UNPIVOT` NULL exclusion and positional `UNION`
  handling, v7's answers were repaired 11/12 times on sample tables and 12/12 on empty tables over 3 runs per mode
  (`eval/results/v7-repair-rules/`; before the rules one run per mode gave 4/4 and 3/4).

**Decision**: v7 beats or ties v6 on every set and misses two rule conditions: the v4 hold-out is a tie and no model
has solved a real-world query yet (v6 was promoted with the latter). The owner promoted it on 2026-09-29
(`make promote TAG=v7 PREV=v6`); roll back with `ollama cp sql2pyspark:v6 sql2pyspark:latest`.

### v6 results (2026-09-28)

| Eval set | v3 | v5 | **v6 (7B)** | Rule for v6 |
| --- | --- | --- | --- | --- |
| Hold-out (62, unseen tables) | 59 | 56 | **60** | ✅ needs ≥ 56 (v5) |
| Fixed test set: classic families (97) | 96 | 95 | **96** | ✅ needs ≥ 94 |
| Fixed test set: v4 families (53, incl. 22 pipelines) | 9 (0) | 33 (8) | **36 (10)** | — |
| Fixed test set: all (150) | 105 | 128 | **132** | ✅ needs ≥ 128 |
| v4 hold-out (25, new features) | 3 | 14 | **16** | ✅ needs > 14 |
| Real-world queries (4) | 0 | 0 | 0 | ❌ needs ≥ 1 |
| Seconds per hold-out query | 3.3 | 4.3 | 9.9 | — |

v6 is the first model on `Qwen2.5-Coder-7B-Instruct-4bit`: fresh LoRA adapters (rank 16, last 8 of 28 blocks) trained
for 1,200 updates of 4 samples on the v5 dataset, as 4,800 micro-batches of 1 (batch 2 runs out of GPU memory with the
7B). Training took 8 h 19 min on a base M2 (peak 10.1 GB, no crashes), validation loss 0.289 → **0.010** (v5: 0.012).
It fixes 4 of v5's 6 hold-out failures (incl. the long-standing `UNION ALL` alias case `holdout053` and the
`CROSS JOIN` of two `SELECT DISTINCT`s `holdout058`) with no new ones; on the fixed test set it gets 7 queries right
that v5 misses (3 pipelines) and misses 3 that v5 gets right. It was promoted: it beats or ties v5 on every set, and
the one failed condition, a real-world query, has never been met by any model (v5 was promoted by override while
missing it too).

* **Hold-out failures**: `holdout015` (`DATEDIFF(CURRENT_DATE(), birth_date)` written as `F.current_date() - "birth_date"`,
  which subtracts the string literal, plus a misplaced `.alias`) and `holdout031`
  (`UNION` of differently named columns, failing since v3).
* **Real-world queries 0/4**: `real001` still repeats window definitions (`w1` … `w92`) until the reply is cut off,
  also with the app's `repeat_last_n=2048` (which stopped v5's loop), so the app relies on its check + Kimi repair there;
  `real002`-`real004` now parse (v5: 2 of 4) but fail on a column qualifier or a `grouping_id` column.

### v5 results (2026-09-28)

| Eval set | v3 | v4 | v5 | Rule for v5 |
| --- | --- | --- | --- | --- |
| Hold-out (62, unseen tables) | 59 | 58 | 56 | ❌ needs ≥ 59 |
| Fixed test set: classic families (97) | 96 | 84 | **95** | ✅ needs ≥ 94 |
| Fixed test set: v4 families (53, incl. 22 pipelines) | 9 (0) | 26 (5) | **33 (8)** | — |
| Fixed test set: all (150) | 105 | 110 | **128** | ✅ needs ≥ 105 |
| v4 hold-out (25, new features) | 3 | 9 | **14** | ✅ needs > 3 |
| Real-world queries (4) | 0 | 0 | 0 | ❌ needs ≥ 1 |

v5 continued from v4 for 1,200 more updates (peak LR 5e-5) on a 55% classic / 25% short-feature / 20% pipeline mix
with the v5 generator fixes (exact projections, `<=>`, `GROUPING SETS` over joins, `UNPIVOT` keyword arguments, aliased
explodes, window reuse, denser pipelines). It recovered v3's classic accuracy and solves 5/5 window queries of the v4
hold-out set (incl. `RANGE` frames, named `WINDOW`, sessionization), `GROUPING SETS` over a join, `LATERAL ... LIMIT 1`,
the `<=>` join and `LATERAL VIEW OUTER EXPLODE`. It misses the promotion rule on two points (below); on 2026-09-28 it was
promoted to `latest` anyway by the owner's decision, with v3 kept as `sql2pyspark:v3` for rollback:

* **Hold-out 56/62**: besides v3's three failures and v4's `holdout058` (`.distinct()` dropped in a CROSS JOIN), it
  fails `holdout015` (`DATEDIFF(...) / 365` rendered as `... / 365.alias(...)`) and `holdout041` (no `result`).
* **Real-world queries 0/4**: `real001` still loops (`w1` … `w93` window definitions until the token limit), `real002`
  leaves a parenthesis open, `real004` drops a quote in a regex; `real003` parses and runs but names an `UNPIVOT` value
  `temperature` instead of `TEMPERATURE`. Two replies now parse (v4: 1).

### v4 results (2026-09-27)

| Eval set | v3 | v4 | Change |
| --- | --- | --- | --- |
| Hold-out (62, unseen tables) | 59/62 (95.2%) | 58/62 (93.5%) | -1: `holdout058` (dropped `.distinct()` on one side of a CROSS JOIN) |
| v4 hold-out (25, new features) | 3/25 (12%) | 9/25 (36%) | ×3: `FILTER`/`COUNT_IF`, `NULLS LAST` + `IGNORE NULLS`, `INTERVAL` join, `INTERSECT ALL`, multi-agg `PIVOT`, lambdas, struct/map/JSON |
| Real-world queries (4) | 0/4 | 0/4 | 1 reply now parses and runs up to an alias error (`real003`) |
| Test sample (150, v4 split) | 105/150 (70.0%) | 110/150 (73.3%) | On the 150-query test sample v4 is 5 queries ahead overall, but only because it gains 17 on the v4 families (26/53 vs. 9/53; long pipelines 5/22 vs. 0/22) while losing 12 on the classic v1–v3 families (84/97 vs. 96/97: 5 syntax errors, 3 runtime errors, 2 wrong column lists, 2 wrong row sets), so v4 is not a safe drop-in replacement either. |

**Promotion rule** (promote only if the new model scores at least the old one's hold-out result, beats it on the v4
hold-out and the real queries, and doesn't regress on the test sample): v4 misses the first and third condition, so
`sql2pyspark:latest` stayed on v3 at the time (v5 later replaced it). v4 stays available as `sql2pyspark:v4`.

**Why the real queries still fail:** `real001` sends v4 into a repetition loop (it defines the same window `w1`...`w93`
until the 2,048-token limit), `real002` turns the null-safe `<=>` into `=`, `real004` leaves a parenthesis unclosed, and
`real003` parses and runs but mixes up a column qualifier. These queries are 1,200-2,400 tokens long and combine ~15
features each; the v4 pipelines teach the individual features but rarely at that length and density.

**Repetition penalty (2026-09-28)**: Ollama's default repetition window (64 tokens) is too short to stop `real001`'s
window-definition loop. `repeat_last_n=2048` stops it at the cost of one hold-out query, and stronger `repeat_penalty`
values make the model misspell repeated column names (hold-out 49 and 41). No setting makes a real query correct.
`app.py` therefore uses `repeat_last_n=2048` only for SQL longer than 2,000 characters (details in docs/04).

**Agent repair with Kimi K3 (2026-09-28)**: `eval/agent_repair.py` gives Kimi K3 (Moonshot AI) each real query, the
model's answer and one tool that runs PySpark on the sample tables (no expected output, no `.sql(...)`, at most 5 runs).
On **v6** it fixes 3 of the 4 real queries in only **4 tool runs** (1 per query) for **$0.59** (on v5: 11 runs, $0.90).
`real003` still keeps NULL rows that Spark SQL's `UNPIVOT` drops by default. Needs `KIMI_API_KEY` in a `.env` file in
the repo root (gitignored; see [USER_MANUAL.md](USER_MANUAL.md#activating-kimi-k3); details in docs/04).

**Kimi K3 repair in the app**: with a key, the app statically flags syntax errors, undefined names, a missing `result`,
positional set-operation mismatches (`setop_check()`) and, since 2026-10-01, unqualified columns in a join condition
between aliased DataFrames (`join_check()`: `holdout024`, `holdout052`), letting Kimi K3 repair the code. The sidebar repair mode
defaults to *When a check fails or the SQL is long* (> 2,000 characters). With no data available, Kimi checks its code
on empty tables with schemas inferred from the SQL, comparing output columns with the SQL's projection (`kimi_repair.py`).
With explicit rules for `UNPIVOT` NULL exclusion and positional `UNION` matching it repaired v7's real-query answers
11/12 times on sample tables and **12/12** on empty tables over 3 runs per mode (~$0.18 per query; docs/04, docs/05).

**Known gaps (after v5)**: `real001`'s repetition loop, the long-standing `UNION` alias gaps (`holdout031`,
`holdout053`), `holdout050`, `holdout058`, pipelines in the v4 hold-out set (0/2) and on the fixed test set (8/22), and
two v5 slips on simple expressions (`holdout015`, `holdout041`). The v4 list below is kept for reference.

**Known gaps (v4)**, targets for the v5 dataset:

* **Classic-query regression**: on the test sample v4 loses 12 of the v1–v3 family queries that v3 gets right
  (84/97 vs. 96/97). The v4 run saw the same ~4,800 samples as v3, but only ~58% of them were classic families; v5 should
  train longer (or continue from v3's adapters) so the new families don't crowd out the old ones.
* Very long inputs: repetition loops on the longest query; long pipelines are v4's weakest test family (5/22). More
  training samples near 2-3k tokens (and more steps).
* `<=>` translated as `=`; parenthesis balance in long join conditions.
* `UNION` of differently named columns (`holdout031`) and garbled aliases in `UNION ALL` with literals (`holdout053`),
  still failing since v3.
* `holdout058`: `.distinct()` dropped on one side of a CROSS JOIN of two `SELECT DISTINCT` subqueries.
* Generator: some `HAVING agg < 0` filters and an inherited `NOT IN` over every value of a column produce empty results,
  which makes their Spark check weak (the pairs are still correct).
* Pipelines in the v4 hold-out (0/2) and windows (40%, unchanged) are the weakest groups.

## Docker

Everything except training runs in Docker (tested with Docker Desktop 29.8.0; both images use `python:3.12-slim-bookworm`):

```bash
docker compose up -d --build                                          # Streamlit UI on :8501, model from the host's Ollama
docker compose --profile tools run --rm tools make data PY=python     # dataset pipeline (Java 17 + PySpark)
docker compose --profile tools run --rm tools make eval PY=python TAG=v5 PREV=v3   # evaluation against the host's Ollama
OLLAMA_URL=http://ollama:11434 docker compose --profile ollama up -d --build      # Ollama in a container (Linux servers)
```

Verified: the app container, the v3 dataset build in `tools` (15,105/15,105 pairs), and the v3 hold-out evaluation in
`tools` (59/62, identical replies and scores to the native run). Training cannot run in Docker on a Mac (MLX needs
Metal, which containers can't use), and Ollama in a container is CPU-only there, so native Ollama stays the recommended
way to serve the model on macOS. Stop Docker before `make train`.

## Public site (Mac mini) and server deployment

Since 2026-11-08 **<https://sql2pyspark.praponb.com>** is served from the **Mac mini M6** (32 GB): three LaunchDaemons
(Ollama, the Streamlit app on 127.0.0.1:8502, Cloudflare Tunnel `sql2pyspark`) start at boot; the Metal GPU answers a
typical query in ~3 s (the server took 35–50 s). Files and operation: [deploy/macmini/](deploy/macmini/README.md). The
Kimi repair on the site uses **Kimi K3.1 Pro** (`KIMI_MODEL=kimi-k3.1-pro` in `.env`).

History (2026-09-29 → 2026-11-08): the site was served from a home Ubuntu machine
(`192.168.1.49`, CPU only, native Ollama with v12-q4, the Streamlit app as a systemd service, Cloudflare Tunnel for HTTPS,
**Cloudflare Access login**: owner's email only, sign in with Cloudflare or an emailed one-time code). The 7B model needs
~8–12 GB RAM as Q4_K_M (12–16 GB as Q8_0) and ~15–25 GB disk; without a GPU a short query takes ~25 s and a typical one up to a minute. `deploy/update_model.sh` copies a
newly promoted model to the server (`GGUF=sql2pyspark-q4.gguf zsh deploy/update_model.sh v9-q4 v8` sent the 4.7 GB Q4_K_M build on 2026-10-01; on the server's CPU v9-q4 generates **4.05 tokens/s vs. v8's 2.47** (1.64×): the app's default GROUP BY query takes **23.5 s vs. 38.5 s** warm, and loading the model takes 16 s vs. 36 s (measured 2026-10-01)). Steps, sizing, updates and
troubleshooting: [docs/08-server-deployment.md](docs/08-server-deployment.md); service files in `deploy/`.

## Layout

```text
app.py, kimi_repair.py, Modelfile, Makefile, requirements.txt, pyrefly.toml, .gitignore
README.md, USER_MANUAL.md, PROJECT_DOCUMENTATION.md, docs/          documentation
sql2pyspark-mlx/   schemas.py, sqlspec.py, generate_dataset.py, advanced.py (v4–v7 families), handwritten_pairs.py,
                   verify_pairs.py, convert_sql_pyspark.py, lora_config.yaml, train_resumable.py, train.log,
                   data_v7.log, raw_pairs/ (verified.jsonl + meta; per-pair files removed 2026-12-09), data/, adapters/,
                   complex_v8/ (10k complex pairs & v8 LoRA config),
                   complex_v9/ (mirror window style, 13.2k mix & v9 LoRA config),
                   classic_v10/ (classic pairs in mirror style + IN / NOT IN pairs, 12.5k mix & v10 LoRA config),
                   targeted_v11/ (10k targeted pairs: correlated subqueries, set operations, LATERAL VIEW filters; 15k mix & v11 LoRA config;
                   generate.py also builds targeted_v12),
                   targeted_v12/ (4.7k pairs with OR / mixed AND-OR + replay, 13k mix & v12 LoRA config),
                   targeted_v13/ (2k scalar-subquery pairs + replay, 11.5k mix & v13 LoRA config; v13 not used),
                   targeted_v14/ (10k correlated + uncorrelated scalar-subquery pairs + replay, 25k mix & v14 LoRA config; not promoted),
                   schema_v15/ (synthetic catalog of 221 tables + generators, 10k pairs + schema-shift set, 25k mix & v15 LoRA config),
                   complex_v16/ (10k complex pairs on the synthetic catalog + complex schema-shift set, 21k mix & v16 LoRA config; not promoted),
                   complex_v17/ (v15 mix + 4,000 complex_v16 pairs = 29k, v17 LoRA config + adapters; not promoted),
                   v18/ (v18avg adapter average + v18a config, adapters and log; v18a-q4 = rollback, `latest` 11-15 → 11-25),
                   qwen35_pilot/ (Qwen3.5-9B: pilot, runs 2-9, q9a-q9f2, mlx-lm patches, polish / self-play / ORPO scripts, variants/ merges, q9g/ q9h/ and q9i/ rounds; q9gm-q4 = `latest`),
                   qwen35moe/ (Qwen3.5-35B-A3B: MoE LoRA launcher, expert export fix, configs, logs; discarded),
                   realstyle_v19/ (Kimi-built real-style pairs: generator, 74-pair test set, eval_realstyle.py),
                   nested_v20/ (free template pairs for the harness gaps, type-strict Spark check; used by q9g; outputs git-ignored),
                   long_v21/ (free long multi-CTE + literal-dense pairs, type-strict Spark check, dev_long set; used by q9h; outputs git-ignored),
                   harness_v20/ (Kimi-built harness-style training pairs, type-strict check; 2026-11-26 pilot: 37 pairs, outputs git-ignored),
                   runs/v2/ … runs/v7/ (adapters, configs, logs; v6/v7 data is in the git history too)
sql2pyspark.gguf   Q8_0 GGUF of v18a (copied from the Ollama blob at the 2026-11-15 promotion); Ollama keeps its own copy of every tag
sql2pyspark-q4.gguf Q4_K_M GGUF of q9gm-q4 (`latest`, Qwen3.5-9B, 5.6 GB; copied from qwen35_pilot/variants/gguf/ on 2026-11-27, same SHA-256 as the Ollama blob; q9df3-q4 11-26 → 11-27, v18a-q4 before)
Modelfile.qwen35   Qwen3.5 Modelfile (empty think block) for sql2pyspark-q4.gguf; `Modelfile` (Qwen2.5 template) is for sql2pyspark.gguf
eval/              build_holdout.py, holdout.jsonl, build_holdout_v4.py, holdout_v4.jsonl, build_real_queries.py,
                   real_queries.jsonl, real_tables.py, test_fixed.jsonl, evaluate.py, report.py, agent_repair.py,
                   post_training_v4.sh … post_training_v8.sh, start_training_v7.sh … start_training_v18.sh, start_training_q35moe*.sh, eval_v14_ckpt.sh, name_slips.py, schema_shift_tables.py,
                   complex_shift_tables.py,
                   complex_v8_test.jsonl, complex_eval_v8.sh,
                   results/ (+ v2-split/ … v8-repair/, v7-repair-rules/, v9-q4-repair/, inlist/, v11-heldout/, v12-heldout/, v13-heldout/, v14-heldout/, schema-shift/, complex-shift/, realstyle/), logs-repair-rules/, *.log
docker/, docker-compose.yml, .dockerignore          Docker setup
deploy/            macmini/: LaunchDaemons + install.sh for the public site on the Mac mini (since 2026-11-08);
                   (the former Ubuntu server files sql2pyspark.service, setup_server.sh, update_model.sh were removed on 2026-11-29)
llama.cpp/         upstream checkout, used only for convert_hf_to_gguf.py
```

The Docker `ollama` profile registers the model from the mounted `sql2pyspark.gguf`, i.e. the last export (v8, not `latest`).

`archive/` (earlier experiments and the v1 model/data) and the legacy `mlx-env/` venv were deleted on 2026-09-27.
`make export` also writes `sql2pyspark-hf/` (~15 GB BF16) and `sql2pyspark-mlx/sql2pyspark-model/` (~4 GB), and training
writes LoRA checkpoints every 200 steps; once the export is in Ollama, `make clean` deletes all of these (and `__pycache__/`)
and keeps `sql2pyspark.gguf` and each run's final `adapters.safetensors`.

Cleanup on 2026-09-30: those leftovers (~21.6 GB), the Ollama tags `sql2pyspark:v1` … `:v6` (~24.6 GB; the Mac keeps
`latest` = v8 and v7) and the v2–v5 datasets in `runs/` (~760 MB, still in the git history) were removed. v2–v6 can be
rebuilt from their adapters: `mlx_lm.fuse --adapter-path runs/vN/adapters` (v2–v5 with `--model mlx-community/Qwen2.5-Coder-3B-Instruct-4bit`), then `make gguf ollama TAG=vN`.

The code is in the public GitHub repo `praponb/Finetuning-LLM` (https://github.com/praponb/Finetuning-LLM); `.gitignore` keeps large model binaries (`*.gguf`, `sql2pyspark-hf/`, `sql2pyspark-model/`), venvs, and `llama.cpp/` out of git, while raw pairs, run logs, configs and eval sets are tracked in plain git. Since the 2026-11-29 cleanup, LoRA adapters (except `v18/adapters_avg`, the v18a rollback) and the training mixes (`train/valid/test.jsonl`) are no longer in git or its history: they stay on the Mac only and each round's build script recreates its mix.
