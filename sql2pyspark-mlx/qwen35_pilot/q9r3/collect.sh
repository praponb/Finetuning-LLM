#!/bin/zsh
# q9r3 self-play: wait for the running full evals, then collect q9r2w26-q4's answers on the fresh round-1 pool
# (classic CTE/join/pipeline + v12 families) and build preference pairs.
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
Q=$P/q9r3; mkdir -p $Q
while pgrep -f 'eval/evaluate.py' >/dev/null; do sleep 60; done
ensure() { until ollama list >/dev/null 2>&1; do sleep 2; done }; ensure
if ! grep -q "COLLECT DONE" $Q/collect.log 2>/dev/null; then
  step "collect q9r2w26-q4 on round-1 pool ($(wc -l < $Q/pool.jsonl) queries)"
  $PY $P/selfplay/collect.py --model sql2pyspark:q9r2w26-q4 --pool $Q/pool.jsonl \
    --num-predict 1024 --temp-k 0 --out $Q/raw_q9r2w26.jsonl >> $Q/collect.log 2>&1 || { step "collect failed"; exit 1; }
fi
unload
step "make_pref pairs"
$PY $P/selfplay/make_pref.py --raw $Q/raw_q9r2w26.jsonl --pool $Q/pool.jsonl --out $Q/pref --max-rejected 2
step "COLLECT+PREF DONE"
