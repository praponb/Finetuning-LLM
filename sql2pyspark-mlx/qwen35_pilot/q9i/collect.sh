#!/bin/zsh
# q9i self-play: collect q9h's answers on the fix pool (positional UNION + pct-of-total windows), then preference pairs.
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
Q=$P/q9i; mkdir -p $Q
ensure() { until ollama list >/dev/null 2>&1; do sleep 2; done }; ensure
while ! ollama list | grep -q '^sql2pyspark:q9h-q4 '; do step "waiting for sql2pyspark:q9h-q4"; sleep 30; done
if ! grep -q "COLLECT DONE" $Q/collect.log 2>/dev/null; then
  step "collect q9h-q4 on fix_pool ($(wc -l < $P/selfplay/fix_pool.jsonl) queries)"
  $PY $P/selfplay/collect.py --model sql2pyspark:q9h-q4 --pool $P/selfplay/fix_pool.jsonl \
    --num-predict 1024 --temp-k 0 >> $Q/collect.log 2>&1 || { step "collect failed"; exit 1; }
fi
unload
step "make_pref pairs"
$PY $P/selfplay/make_pref.py --raw $P/selfplay/raw_q9h-q4.jsonl \
  --pool $P/selfplay/fix_pool.jsonl --out $P/data_q9i --max-rejected 2
step "COLLECT+PREF DONE"
