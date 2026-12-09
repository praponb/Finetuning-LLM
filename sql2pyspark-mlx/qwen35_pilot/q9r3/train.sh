#!/bin/zsh
# q9r3 ORPO round 2: continue adapters_q9i on the v12-class preference pairs (correlated EXISTS / IN) + a sample of
# round-1 union/paren pairs; replay = qwen35_pilot/q9i/replay.jsonl. q9f2 recipe; restarts + replay-loss guard.
#   zsh qwen35_pilot/q9r3/train.sh [max-iters] [max-tokens]
# Writes qwen35_pilot/adapters_q9r3. Never touches live tags.
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
Q=$P/q9r3; LOG=$Q/pref.log; ADP=qwen35_pilot/adapters_q9r3
MAXITERS=${1:-800}; MAXTOK=${2:-3200}
caffeinate -s -i -w $$ &
[ -s $P/data_q9r3/pref_train.jsonl ] || { step "no preference pairs ($P/data_q9r3); stopping"; exit 1; }
step "pairs: $(wc -l < $P/data_q9r3/pref_train.jsonl) train / $(wc -l < $P/data_q9r3/pref_valid.jsonl) valid"
guard() {
  while kill -0 $1 2>/dev/null; do
    sleep 300
    local v=$(grep -oE "replay loss [0-9.]+" $LOG | awk '{print $3}' | awk '$1>0')
    [ $(echo "$v" | grep -c .) -ge 4 ] || continue
    if echo "$v" | awk 'NR==1{f=$1} {l=$1} END{exit !(l > 3*f && l > 0.05)}'; then
      echo "DIVERGED $(date "+%F %T %z"): replay loss > 3x the first report" >> $LOG
      pkill -f "pref_q35.py --resume"; return
    fi
  done
}
PREF=(.venv/bin/python qwen35_pilot/pref_q35.py --resume-adapter-dir qwen35_pilot/adapters_q9r2 --out $ADP
      --data qwen35_pilot/data_q9r3 --replay qwen35_pilot/q9i/replay.jsonl --replay-ratio 2 --epochs 2 --max-iters $MAXITERS
      --lam 0.1 --lr 3e-6 --lr-end 3e-7 --warmup 20 --seed 54 --max-tokens $MAXTOK
      --save-every 100 --eval-every 500 --report-every 25)
if ! grep -q '^\[pref\] finished' $LOG 2>/dev/null; then
  grep -q '^DIVERGED' $LOG 2>/dev/null && { step "training diverged earlier; stopping"; exit 1; }
  step "ORPO q9r3 ($MAXITERS iters, max-tokens $MAXTOK) from adapters_q9r2"
  for r in {0..40}; do
    (cd $M && "${PREF[@]}") >> $LOG 2>&1 &
    TP=$!; guard $TP & GP=$!; wait $TP; kill $GP 2>/dev/null
    grep -q '^DIVERGED' $LOG && { step "training DIVERGED; stopping"; exit 1; }
    grep -q '^\[pref\] finished' $LOG && break
    echo "[restart $((r + 1)) $(date "+%F %T %z")]" >> $LOG; sleep 20
  done
fi
grep -q '^\[pref\] finished' $LOG || { step "training failed (restart limit); stopping"; exit 1; }
step "ORPO DONE: $(grep -E 'val at end' $LOG | tail -1)"
