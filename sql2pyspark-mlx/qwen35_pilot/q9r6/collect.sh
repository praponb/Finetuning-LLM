#!/bin/zsh
# q9r6 self-play collection: rebuild temporary q9r5w30-q4 -> collect on-policy schema/complex/scalar failures ->
# clean up temporary tag/GGUF -> build preference pairs and data_q9r6.
set -e
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
Q=$P/q9r6
caffeinate -s -i -w $$ &
ensure() { until ollama list >/dev/null 2>&1; do sleep 2; done }; ensure

if ! grep -q "COLLECT DONE" $Q/collect.log 2>/dev/null; then
  step "export temporary q9r5w30-q4 for on-policy self-play"
  zsh $P/q9r5/mk.sh q9r5w30-q4 0.30
  step "collect q9r5w30-q4 on 360 training-domain schema/complex/scalar queries"
  $PY $Q/collect_shift.py --model sql2pyspark:q9r5w30-q4 --pool $Q/pool.jsonl --out $Q/raw_q9r5w30.jsonl >> $Q/collect.log 2>&1
  unload
  step "remove temporary q9r5w30-q4 tag & GGUF"
  ollama rm sql2pyspark:q9r5w30-q4 || true
  rm -rf $P/q9r5/adapters_q9r5w30-q4 $G/q9r5w30-q4.gguf* $V/Modelfile.q9r5w30-q4
fi

step "make_pref + build_data"
$PY $P/selfplay/make_pref.py --raw $Q/raw_q9r5w30.jsonl --pool $Q/pool.jsonl --out $Q/pref --max-rejected 1
$PY $Q/build_data.py
step "COLLECT+DATA DONE"
