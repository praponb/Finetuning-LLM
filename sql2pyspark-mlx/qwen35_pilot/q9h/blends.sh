#!/bin/zsh
# q9h extra blends (owner 2026-11-29 08:10): no q9h candidate passed the quick gate (hold-out 56-59 < 61; hold-out rises
# as the q9h share drops: 1.0 56, 0.65 57, 0.5 57, 0.35 59), so two lighter blends of fused q9h + fused q9gm:
# q9hw20-q4 (q9h weight 0.20) and q9hw10-q4 (0.10). Same quick gate; full evals on the best passing one (and the next
# one if the first is not clean + better than q9gm; owner 11-28). Functions copied from chain_q9h.sh. Never promotes.
# Waits for chain_q9h.sh to finish first. Log: qwen35_pilot/q9h/blends.log (run with >>). Resumable.
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
Q=$P/q9h; LOG=$P/train_q9h.log; CFG=qwen35_pilot/lora_config_q9h.yaml; ADP=qwen35_pilot/adapters_q9h
H=$M/complex_v16/data/complex_shift_meta.jsonl; HS=$M/schema_v15/data/schema_shift_meta.jsonl
DEV=$M/long_v21/dev_long.jsonl
ensure_ollama() { until ollama list >/dev/null 2>&1; do sleep 2; done }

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

while pgrep -f "q9h/chain_q9h.sh" >/dev/null; do sleep 60; done
caffeinate -s -i -w $$ &
TAGS=(q9h-q4 q9hm-q4 q9hw35-q4 q9hw65-q4 q9hw20-q4 q9hw10-q4)
for w in 0.20 0.10; do T=q9hw${w#0.}-q4; mk $T $w && gate $T || step "export $T failed"; done
python3 $V/gate_q9h.py v18a-q4 q9gm-q4 $TAGS
PASS=($(python3 $V/gate_q9h.py --all $TAGS))
step "passing: ${PASS:-none}"
[ ${#PASS} = 0 ] && { step "BLENDS DONE: no candidate passes the quick gate"; exit 0; }
BEST=${PASS[1]}
full_evals $BEST
step "name slips"; python3 eval/name_slips.py --models v18a-q4 q9gm-q4 $BEST
step "BLENDS DONE (full evals: $BEST; passing: $PASS)"
