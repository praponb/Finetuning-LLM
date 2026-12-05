#!/bin/zsh
# Full evals for a passing q9i candidate: same 12 sets + name slips as the q9h chains (copied from q9h/blends.sh).
#   zsh qwen35_pilot/q9i/full_evals.sh q9iw20-q4
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
T=$1
H=$M/complex_v16/data/complex_shift_meta.jsonl; HS=$M/schema_v15/data/schema_shift_meta.jsonl
caffeinate -s -i -w $$ &
ensure() { until ollama list >/dev/null 2>&1; do sleep 2; done }; ensure
unload() { for m in $(ollama ps 2>/dev/null | awk 'NR>1{print $1}'); do ollama stop $m; done; }
[ -s eval/results/realstyle/${T}__realstyle.json ] && { step "$T full evals already done"; exit 0; }
E() { $PY eval/evaluate.py --model sql2pyspark:$T --think false --timeout 600 "$@"; }
step "full evals: $T"
for s in holdout holdout_v4 test_fixed; do
  [ -s eval/results/${T}__$s.json ] || cp $R/${T}__$s.json eval/results/${T}__$s.json
done
[ -s eval/results/${T}__real_queries.json ] || { step "$T real_queries"; E --set eval/real_queries.jsonl --tables eval/real_tables.py; }
step "$T complex_v8 test (100 of 300)"
E --set eval/complex_v8_test.jsonl --tables $M/complex_v8/eval_tables.py --sample 100 --seed 0
step "$T IN / NOT IN held-out pairs (50)"
E --set $M/classic_v10/data/inlist_valid_meta.jsonl --out eval/results/inlist/${T}__inlist_valid.json
for v in 11 12 13 14; do
  step "$T targeted_v$v held-out pairs"
  E --set $M/targeted_v$v/data/heldout_meta.jsonl --out eval/results/v$v-heldout/${T}__heldout.json
done
step "$T schema-shift pairs (200)"
E --set $HS --tables eval/schema_shift_tables.py --out eval/results/schema-shift/${T}__schema_shift.json
step "$T complex schema-shift pairs (150 of 300)"
E --set $H --sample 150 --seed 0 --tables eval/complex_shift_tables.py --out eval/results/complex-shift/${T}__complex_shift.json
unload
step "$T harness_suite (21)"
E --num-predict 4096 --set eval/harness_suite.jsonl --tables eval/harness_tables.py --out eval/results/harness/${T}__harness_suite.json
$PY eval/harness_strict.py eval/results/harness/${T}__harness_suite.json
unload
step "$T real-style pairs (74)"
$PY $M/realstyle_v19/eval_realstyle.py --model sql2pyspark:$T --think false
unload
step "name slips"
python3 eval/name_slips.py --models v18a-q4 q9gm-q4 $T
step "FULL EVALS DONE"
