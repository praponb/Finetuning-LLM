#!/bin/zsh
# q9r5 candidate builder: blend adapters_q9r5 with exact q9gm adapter (adapters_q9h_init) and export Q4_K_M Ollama tag.
#   zsh sql2pyspark-mlx/qwen35_pilot/q9r5/mk.sh q9r5w24-q4 0.24
# Never touches sql2pyspark:latest / the root GGUFs or the site.
set -e
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
T=$1; w=$2
[ -n "$T" ] && [ -n "$w" ] || { echo "usage: mk.sh <tag> <q9r5-weight 0-1>"; exit 1; }
caffeinate -s -i -w $$ &
ensure() { until ollama list >/dev/null 2>&1; do sleep 2; done }; ensure
ADP=$P/q9r5/adapters_$T; HF=$W/hf_$T
if [ ! -s $G/$T.gguf ]; then
  if [ "$w" = "1" ]; then ADP=$P/adapters_q9r5; else
    step "$T: adapters_q9h_init x$(python3 -c "print(1-float('$w'))") + adapters_q9r5 x$w -> $ADP"
    rm -rf $ADP
    $PY $P/q9g/combine_adapters.py $ADP $P/adapters_q9h_init $P/adapters_q9r5 \
      --weights $(python3 -c "print(1-float('$w'))") $w || { step "combine failed"; exit 1; }
  fi
  step "$T: fuse -> $HF"
  fuse_adapter ${ADP#$M/} $HF || { step "fuse failed"; exit 1; }
  step "$T: f16 gguf"
  to_f16 $HF $W/$T-f16.gguf || { step "f16 failed"; exit 1; }
  step "$T: Q4_K_M"
  quant $W/$T-f16.gguf $G/$T.gguf Q4_K_M || { step "quant failed"; exit 1; }
  rm -f $W/$T-f16.gguf
  [ "$w" = "1" ] || rm -rf $HF
fi
ensure; tag $G/$T.gguf $T || { step "tag failed"; exit 1; }
smoke $T || { step "smoke failed"; exit 1; }
step "$T READY"
