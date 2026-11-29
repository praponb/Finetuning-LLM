#!/bin/zsh
# Qwen3.5-9B round "q9h" on the Mac mini M6 (owner 2026-11-27): one more round CONTINUED FROM q9gm (the live model),
# free data only (long_v21 long multi-CTE + literal-dense pairs), aimed at long queries + quote / bracket slips.
#   1. train lora_config_q9h.yaml (9,600 micro-batches on data_q9h; auto-resume after Metal aborts) with a divergence
#      guard (last two val losses > 3x the best and > 0.05). Rank 192 + 4k-token pairs hit the Metal resource limit
#      every ~250-380 steps, so resumed segments save every 50 steps and validate on 25 batches; --continue picks
#      up the newest global checkpoint if the chain is restarted (2026-11-28). On divergence: ONE retry at half the lr (owner 11-27), from the
#      start adapter (the run's checkpoints carry no reliable iteration / time stamps); a second divergence stops.
#   2. candidates: q9h-q4 (fused q9h) and q9hm-q4 (50/50 avg_weights of fused q9h + fused q9gm), then q9hw35 / q9hw65
#      (q9h weight 0.35 / 0.65); Q4_K_M, Ollama tags
#   3. quick gate each: smoke, star probe (loops), hold-out / v4 / fixed / dev, harness v2 (+ type-strict), dev_long
#      (100 generated long pairs, selection only); q9gm-q4 gets dev_long too (baseline)
#   4. full evals (12 sets, harness v1, real-style) on the best passing candidate; name slips
# Never touches sql2pyspark:latest / v18a-q4, the root GGUFs or the site: promotion is done by hand afterwards.
# Logs: qwen35_pilot/q9h/chain_q9h.log (run with >>), qwen35_pilot/train_q9h.log. Resumable: rerun to continue.
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
Q=$P/q9h; LOG=$P/train_q9h.log; CFG=qwen35_pilot/lora_config_q9h.yaml; ADP=qwen35_pilot/adapters_q9h
H=$M/complex_v16/data/complex_shift_meta.jsonl; HS=$M/schema_v15/data/schema_shift_meta.jsonl
DEV=$M/long_v21/dev_long.jsonl
ensure_ollama() { until ollama list >/dev/null 2>&1; do sleep 2; done }

guard() {   # $1 = training pid, $2 = log
  while kill -0 $1 2>/dev/null; do
    sleep 300
    local vals=$(grep -oE "Val loss [0-9.]+" $2 | awk '{print $3}')
    [ $(echo "$vals" | grep -c .) -ge 3 ] || continue
    # the last TWO val losses both > 3x the best and > 0.05 (segment-start validations use 25 batches, so one is noisy)
    if echo "$vals" | awk 'NR==1{m=$1} {p=l; l=$1; if(NR>1 && p<m)m=p} END{exit !(NR>=3 && l > 3*m && p > 3*m && l > 0.05 && p > 0.05)}'; then
      echo "DIVERGED $(date "+%F %T %z"): last two val losses > 3x best" >> $2
      pkill -f "train_resumable.py --config $3"; sleep 2; pkill -f "qwen35_pilot/lora_q35.py"
      return
    fi
  done
}
train() {   # $1 = config, $2 = log
  grep -q "^exit=0" $2 2>/dev/null && return 0
  grep -q "^DIVERGED" $2 2>/dev/null && return 1
  unload; step "training: $1 -> $2"
  (echo "start $(date "+%F %T %z")"
   cd $M && .venv/bin/python train_resumable.py --config $1 --launcher qwen35_pilot/lora_q35.py --max-restarts 150 --segment-val-batches 25 --segment-save-every 50 --continue
   echo "exit=$?"; echo "end $(date "+%F %T %z")") >> $2 2>&1 &
  local TP=$!; guard $TP $2 $1 & local GP=$!
  wait $TP; kill $GP 2>/dev/null
  grep -q "^DIVERGED" $2 && return 1
  grep -q "^exit=0" $2
}

[ -s $P/data_q9h/train.jsonl ] && [ -s $P/data_q9h/valid.jsonl ] && [ -s $DEV ] || { step "data missing; stopping"; exit 1; }
[ -d $W/hf_q9gm ] || { step "fused q9gm ($W/hf_q9gm) missing; stopping"; exit 1; }
caffeinate -s -i -w $$ &

# 1. training (+ one half-lr retry on divergence)
if ! train $CFG $LOG; then
  if grep -q "^DIVERGED" $LOG; then
    step "q9h DIVERGED -> one retry at half lr (5e-6 -> 2.5e-7)"
    CFG2=qwen35_pilot/q9h/lora_config_q9h_r2.yaml; LOG=$P/train_q9h_r2.log; ADP=qwen35_pilot/adapters_q9h_r2
    sed -e "s#adapters_q9h\$#adapters_q9h_r2#; s#learning_rate: 1.0e-5#learning_rate: 5.0e-6#; s#warmup_init: 1.0e-6#warmup_init: 5.0e-7#; s#\[1.0e-5, 2300, 5.0e-7\]#[5.0e-6, 2300, 2.5e-7]#" \
      $M/$CFG > $M/$CFG2
    train $CFG2 $LOG || { step "retry DIVERGED / failed; stopping (see $LOG)"; exit 1; }
  else
    step "training failed (not divergence); stopping"; exit 1
  fi
fi
step "training done: $(grep -E 'Val loss' $LOG | tail -1)"

# 2. candidates
unload
[ -d $W/hf_q9h ] || fuse_adapter $ADP $W/hf_q9h || { step "fuse q9h failed; stopping"; exit 1; }
mk() {   # mk <tag> <q9h weight>: avg_weights of fused q9h and fused q9gm (weight 1 = q9h itself) -> Q4_K_M -> tag
  local T=$1 w=$2 hf=$W/hf_$1
  if [ ! -s $G/$T.gguf ]; then
    step "$T: q9h weight $w (rest q9gm) -> f16 -> Q4_K_M"
    if [ "$w" = 1 ]; then hf=$W/hf_q9h; else
      rm -rf $hf; $PY $V/avg_weights.py $hf $W/hf_q9h $W/hf_q9gm --weights $w $((1 - w)) || return 1; fi
    to_f16 $hf $W/$T-f16.gguf || return 1
    [ "$hf" = "$W/hf_q9h" ] || rm -rf $hf
    quant $W/$T-f16.gguf $G/$T.gguf Q4_K_M || return 1
    rm -f $W/$T-f16.gguf
  fi
  ensure_ollama; tag $G/$T.gguf ${T#sql2pyspark:} || return 1
}
devlong() {
  [ -s eval/results/realstyle/$1__dev_long.json ] && return 0
  step "$1 dev_long (100)"
  $PY $M/realstyle_v19/eval_realstyle.py --model sql2pyspark:$1 --think false --set $DEV \
    --out eval/results/realstyle/$1__dev_long.json > $R/$1__dev_long.log 2>&1
  unload
}
gate() {
  local T=$1
  smoke $T || step "smoke $T failed"
  zsh $V/star_probe.sh $T
  quick_evals $T
  if [ ! -s eval/results/harness/${T}__harness_suite_v2.strict.json ]; then
    step "$T harness v2 (50)"
    $PY eval/evaluate.py --model sql2pyspark:$T --think false --timeout 600 --num-predict 4096 --set eval/harness_suite_v2.jsonl \
      --tables eval/harness_tables_v2.py --out eval/results/harness/${T}__harness_suite_v2.json > $R/${T}__harness_v2.log 2>&1
    $PY eval/harness_strict.py --v2 eval/results/harness/${T}__harness_suite_v2.json >> $R/${T}__harness_v2.log 2>&1
  fi
  unload
  devlong $T
}
TAGS=(q9h-q4 q9hm-q4 q9hw35-q4 q9hw65-q4)
mk q9h-q4 1 || { step "export q9h-q4 failed; stopping"; exit 1; }
mk q9hm-q4 0.5 || { step "export q9hm-q4 failed; stopping"; exit 1; }
devlong q9gm-q4
gate q9h-q4; gate q9hm-q4
for w in 0.35 0.65; do T=q9hw${w#0.}-q4; mk $T $w && gate $T || step "export $T failed"; done
python3 $V/gate_q9h.py v18a-q4 q9gm-q4 $TAGS
PASS=($(python3 $V/gate_q9h.py --all $TAGS))
step "passing: ${PASS:-none}"
[ ${#PASS} = 0 ] && { step "Q9H DONE: no candidate passes the quick gate"; exit 0; }

# 4. full evals on the best passing candidate
full_evals() {
  local T=$1
  [ -s eval/results/realstyle/${T}__realstyle.json ] && { step "$T full evals already done"; return 0; }
  step "full evals: $T"
  for s in holdout holdout_v4 test_fixed; do
    [ -s eval/results/${T}__$s.json ] || cp $R/${T}__$s.json eval/results/${T}__$s.json
  done
  E() { $PY eval/evaluate.py --model sql2pyspark:$T --think false --timeout 600 "$@"; }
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
}
BEST=${PASS[1]}
full_evals $BEST
step "name slips"; python3 eval/name_slips.py --models v18a-q4 q9gm-q4 $BEST
python3 $V/gate_q9h.py v18a-q4 q9gm-q4 $TAGS
step "Q9H DONE (full evals: $BEST)"
