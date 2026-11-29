#!/bin/zsh
# q9h record-only real-style test (owner 2026-11-29): if no q9h candidate passes the quick gate (incl. the w20 / w10
# blends), run the 74 real-style test queries on q9h-q4 (best dev_long) and q9hw35-q4 (best harness v2). Test only,
# nothing is promoted on it. Waits for blends.sh. Log: qwen35_pilot/q9h/realstyle_extra.log (run with >>).
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
while pgrep -f "q9h/(chain_q9h|blends).sh" >/dev/null; do sleep 60; done
grep -q "BLENDS DONE: no candidate passes" $P/q9h/blends.log || { step "a candidate passed (or blends failed): skipping"; exit 0; }
caffeinate -s -i -w $$ &
for T in q9h-q4 q9hw35-q4; do
  [ -s eval/results/realstyle/${T}__realstyle.json ] && continue
  step "$T real-style pairs (74)"
  $PY $M/realstyle_v19/eval_realstyle.py --model sql2pyspark:$T --think false
  unload
done
step "REALSTYLE EXTRA DONE"
