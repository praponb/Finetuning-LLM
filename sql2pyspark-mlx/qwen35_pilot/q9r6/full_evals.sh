#!/bin/zsh
# Full 12-set evals + dev_short + star_probe + summary & name slips for a q9r6 candidate (skips already-completed sets).
#   zsh sql2pyspark-mlx/qwen35_pilot/q9r6/full_evals.sh <tag>
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
T=$1
[ -n "$T" ] || { echo "usage: full_evals.sh <tag>"; exit 1; }
H=$M/complex_v16/data/complex_shift_meta.jsonl; HS=$M/schema_v15/data/schema_shift_meta.jsonl
caffeinate -s -i -w $$ &
ensure() { until ollama list >/dev/null 2>&1; do sleep 2; done }; ensure
unload() { for m in $(ollama ps 2>/dev/null | awk 'NR>1{print $1}'); do ollama stop $m; done; }
E() { $PY eval/evaluate.py --model sql2pyspark:$T --think false --timeout 600 "$@"; }

step "full evals: $T"
for s in holdout holdout_v4 test_fixed; do
  [ -s eval/results/${T}__$s.json ] || cp $R/${T}__$s.json eval/results/${T}__$s.json
done
[ -s $R/${T}__dev_short.json ] || { step "$T dev_short (100)"; E --set eval/dev_short.jsonl --out $R/${T}__dev_short.json; }
[ -s $R/${T}__star_probe.json ] || { step "$T star_probe (30)"; E --num-predict 2048 --set eval/star_probe.jsonl --out $R/${T}__star_probe.json; }
[ -s eval/results/${T}__real_queries.json ] || { step "$T real_queries (4)"; E --set eval/real_queries.jsonl --tables eval/real_tables.py; }
[ -s eval/results/${T}__complex_v8_test.json ] || { step "$T complex_v8 test (100)"; E --set eval/complex_v8_test.jsonl --tables $M/complex_v8/eval_tables.py --sample 100 --seed 0; }
[ -s eval/results/inlist/${T}__inlist_valid.json ] || { step "$T IN/NOT IN (50)"; E --set $M/classic_v10/data/inlist_valid_meta.jsonl --out eval/results/inlist/${T}__inlist_valid.json; }
for v in 11 12 13 14; do
  [ -s eval/results/v$v-heldout/${T}__heldout.json ] || {
    step "$T targeted_v$v held-out"
    E --set $M/targeted_v$v/data/heldout_meta.jsonl --out eval/results/v$v-heldout/${T}__heldout.json
  }
done
[ -s eval/results/schema-shift/${T}__schema_shift.json ] || { step "$T schema-shift (200)"; E --set $HS --tables eval/schema_shift_tables.py --out eval/results/schema-shift/${T}__schema_shift.json; }
[ -s eval/results/complex-shift/${T}__complex_shift.json ] || { step "$T complex-shift (150)"; E --set $H --sample 150 --seed 0 --tables eval/complex_shift_tables.py --out eval/results/complex-shift/${T}__complex_shift.json; }
unload
[ -s eval/results/harness/${T}__harness_suite.json ] || {
  step "$T harness_suite v1 (21)"
  E --num-predict 4096 --set eval/harness_suite.jsonl --tables eval/harness_tables.py --out eval/results/harness/${T}__harness_suite.json
  $PY eval/harness_strict.py eval/results/harness/${T}__harness_suite.json
}
unload
[ -s eval/results/realstyle/${T}__realstyle.json ] || {
  step "$T real-style (74)"
  $PY $M/realstyle_v19/eval_realstyle.py --model sql2pyspark:$T --think false
}
unload
step "summary"
$PY $P/q9i/summary.py q9gm-q4 q9r3w24-q4 q9r5w30-q4 $T
step "name slips"
$PY eval/name_slips.py --models q9gm-q4 q9r3w24-q4 q9r5w30-q4 $T
step "FULL EVALS DONE"
