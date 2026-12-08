#!/bin/zsh
# Rebuild sql2pyspark:q9h-q4 (tag deleted in the 2026-11-29 cleanup) from adapters_q9h, for q9i self-play collection.
# Same export path as q9h/chain_q9h.sh: fuse --dequantize -> fix_norms -> f16 GGUF (--no-mtp) -> Q4_K_M -> Ollama.
# Never touches sql2pyspark:latest / q9gm-q4 / the root GGUFs or the site.
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
Q=$P/q9i; mkdir -p $Q
caffeinate -s -i -w $$ &
if [ ! -s $G/q9h-q4.gguf ]; then
  step "fuse adapters_q9h -> $W/hf_q9h"
  fuse_adapter qwen35_pilot/adapters_q9h $W/hf_q9h || { step "fuse failed"; exit 1; }
  step "q9h -> f16 gguf"
  to_f16 $W/hf_q9h $W/q9h-f16.gguf || { step "f16 failed"; exit 1; }
  step "q9h f16 -> Q4_K_M"
  quant $W/q9h-f16.gguf $G/q9h-q4.gguf Q4_K_M || { step "quant failed"; exit 1; }
  rm -f $W/q9h-f16.gguf
fi
ensure() { until ollama list >/dev/null 2>&1; do sleep 2; done }; ensure
tag $G/q9h-q4.gguf q9h-q4 || { step "tag failed"; exit 1; }
smoke q9h-q4 || { step "smoke failed"; exit 1; }
step "q9h-q4 READY"
