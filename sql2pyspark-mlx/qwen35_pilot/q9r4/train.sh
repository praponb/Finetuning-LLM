#!/bin/zsh
# q9r4 training: long real-style Kimi pairs + replay, continued from adapters_q9r3 (2,000 micro-batches).
# Auto-resume after Metal aborts; one half-lr retry on divergence. Run: zsh qwen35_pilot/q9r4/train.sh
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
LOG=$P/train_q9r4.log; CFG=qwen35_pilot/lora_config_q9r4.yaml
caffeinate -s -i -w $$ &
[ -s $P/data_q9r4/train.jsonl ] && [ -s $P/data_q9r4/valid.jsonl ] || { step "data_q9r4 missing; run q9r4/build_data.py first"; exit 1; }
guard() {
  while kill -0 $1 2>/dev/null; do
    sleep 300
    local vals=$(grep -oE "Val loss [0-9.]+" $LOG | awk '{print $3}')
    [ $(echo "$vals" | grep -c .) -ge 3 ] || continue
    if echo "$vals" | awk 'NR==1{m=$1} {p=l; l=$1; if(NR>1 && p<m)m=p} END{exit !(NR>=3 && l > 3*m && p > 3*m && l > 0.05 && p > 0.05)}'; then
      echo "DIVERGED $(date "+%F %T %z"): last two val losses > 3x best" >> $LOG
      pkill -f "train_resumable.py --config $2"; sleep 2; pkill -f "qwen35_pilot/lora_q35.py"
      return
    fi
  done
}
train() {
  grep -q "^exit=0" $LOG 2>/dev/null && return 0
  grep -q "^DIVERGED" $LOG 2>/dev/null && return 1
  unload; step "training: $1 -> $LOG"
  (echo "start $(date "+%F %T %z")"
   cd $M && .venv/bin/python train_resumable.py --config $1 --launcher qwen35_pilot/lora_q35.py --max-restarts 150 --segment-val-batches 25 --segment-save-every 25 --continue
   echo "exit=$?"; echo "end $(date "+%F %T %z")") >> $LOG 2>&1 &
  local TP=$!; guard $TP $1 & local GP=$!
  wait $TP; kill $GP 2>/dev/null
  grep -q "^DIVERGED" $LOG && return 1
  grep -q "^exit=0" $LOG
}
if ! train $CFG; then
  if grep -q "^DIVERGED" $LOG; then
    step "q9r4 DIVERGED -> one retry at half lr"
    CFG2=qwen35_pilot/q9r4/lora_config_q9r4_r2.yaml; LOG=$P/train_q9r4_r2.log
    sed -e "s#adapters_q9r4\$#adapters_q9r4_r2#; s#learning_rate: 3.0e-6#learning_rate: 1.5e-6#; s#warmup_init: 3.0e-7#warmup_init: 1.5e-7#; s#\[3.0e-6, 500, 3.0e-7\]#[1.5e-6, 500, 1.5e-7]#" \
      $M/$CFG > $M/$CFG2
    train $CFG2 || { step "retry DIVERGED / failed; stopping"; exit 1; }
  else
    step "training failed (not divergence); stopping"; exit 1
  fi
fi
step "TRAINING DONE: $(grep -E 'Val loss' $LOG | tail -1)"
