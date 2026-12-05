#!/bin/zsh
# Quick gate for one q9i candidate: same sets and flags as the q9h chain (star probe, hold-out, v4, fixed, dev_short,
# harness v2 (50, type-strict), dev_long (100)) + the gate row. Anything that already has a result file is skipped.
#   zsh qwen35_pilot/q9i/gate.sh q9iw20-q4
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
T=$1
DEV=$M/long_v21/dev_long.jsonl
caffeinate -s -i -w $$ &
ensure() { until ollama list >/dev/null 2>&1; do sleep 2; done }; ensure
unload() { for m in $(ollama ps 2>/dev/null | awk 'NR>1{print $1}'); do ollama stop $m; done; }
smoke $T || { step "smoke $T failed"; exit 1; }
zsh $V/star_probe.sh $T
quick_evals $T
if [ ! -s eval/results/harness/${T}__harness_suite_v2.strict.json ]; then
  step "$T harness v2 (50)"
  $PY eval/evaluate.py --model sql2pyspark:$T --think false --timeout 600 --num-predict 4096 \
    --set eval/harness_suite_v2.jsonl --tables eval/harness_tables_v2.py \
    --out eval/results/harness/${T}__harness_suite_v2.json > $R/${T}__harness_v2.log 2>&1
  $PY eval/harness_strict.py --v2 eval/results/harness/${T}__harness_suite_v2.json >> $R/${T}__harness_v2.log 2>&1
fi
unload
if [ ! -s eval/results/realstyle/${T}__dev_long.json ]; then
  step "$T dev_long (100)"
  $PY $M/realstyle_v19/eval_realstyle.py --model sql2pyspark:$T --think false --set $DEV \
    --out eval/results/realstyle/${T}__dev_long.json > $R/${T}__dev_long.log 2>&1
fi
unload
python3 $V/gate_q9h.py $T
