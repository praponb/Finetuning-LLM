#!/bin/zsh
# q9i2 self-play for the v12 miss classes: collect q9iw20-q4's answers on a fresh correlated-EXISTS / IN pool
# (star_gen.py --seed 2055), then build preference pairs. Starts only when no evaluate.py is running.
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
Q=$P/q9i2; mkdir -p $Q
while pgrep -f 'eval/evaluate.py' >/dev/null; do sleep 30; done
ensure() { until ollama list >/dev/null 2>&1; do sleep 2; done }; ensure
if ! grep -q "COLLECT DONE" $Q/collect.log 2>/dev/null; then
  step "collect q9iw20-q4 on corr pool ($(wc -l < $Q/pool_corr.jsonl) queries)"
  $PY $P/selfplay/collect.py --model sql2pyspark:q9iw20-q4 --pool $Q/pool_corr.jsonl \
    --num-predict 1024 --temp-k 0 >> $Q/collect.log 2>&1 || { step "collect failed"; exit 1; }
fi
unload
step "make_pref pairs"
$PY $P/selfplay/make_pref.py --raw $P/selfplay/raw_q9iw20-q4.jsonl \
  --pool $Q/pool_corr.jsonl --out $Q/corr_pref --max-rejected 2
step "COLLECT+PREF DONE"
