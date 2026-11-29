#!/bin/zsh
# q9h step 0 (owner 2026-11-27): is the rank-192 combined adapter exactly q9gm (= 0.5 q9df3 + 0.5 q9g)?
#   q9df3 = adapters_q9g_init (rank 96), q9g = adapters_q9g (rank 96)  ->  adapters_q9h_init (rank 192)
#   A: fused tensors vs avg_weights of fused q9g + fused q9df3 (= hf_q9gm, kept for the later merges)
#   B: export q9h0-q4 -> same SHA as q9gm-q4.gguf, else hold-out / v4 / fixed must be >= 61 / 20 / 149
# Fallback if B fails (owner 11-27): continue from adapters_q9g (rank 96), merge with fused q9gm at the end.
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
caffeinate -s -i -w $$ &
Q=$P/q9h
step "combine adapters_q9g_init x0.5 + adapters_q9g x0.5 -> adapters_q9h_init (rank 192)"
[ -s $P/adapters_q9h_init/adapters.safetensors ] || \
  $PY $P/q9g/combine_adapters.py $P/adapters_q9h_init $P/adapters_q9g_init $P/adapters_q9g --weights 0.5 0.5 || exit 1
[ -d $W/hf_q9gm ] || { step "hf_q9gm = 0.5 hf_q9g + 0.5 hf_q9df3"; $PY $V/avg_weights.py $W/hf_q9gm $W/hf_q9g $W/hf_q9df3 --weights 0.5 0.5 || exit 1; }
[ -d $W/hf_q9h0 ] || { step "fuse adapters_q9h_init"; fuse_adapter qwen35_pilot/adapters_q9h_init $W/hf_q9h0 || exit 1; }
step "check A"
$PY $P/q9g/compare_fused.py $W/hf_q9gm $W/hf_q9h0
if [ ! -s $G/q9h0-q4.gguf ]; then
  step "export q9h0-q4"
  to_f16 $W/hf_q9h0 $W/q9h0-f16.gguf || exit 1
  quant $W/q9h0-f16.gguf $G/q9h0-q4.gguf Q4_K_M || exit 1
  rm -f $W/q9h0-f16.gguf
fi
a=$(shasum -a 256 $G/q9h0-q4.gguf | cut -c1-16); b=$(shasum -a 256 $G/q9gm-q4.gguf | cut -c1-16)
step "check B sha: q9h0-q4 $a vs q9gm-q4 $b"
if [ "$a" = "$b" ]; then step "CHECK B PASS (identical GGUF)"; else
  ensure() { until ollama list >/dev/null 2>&1; do sleep 2; done }; ensure
  tag $G/q9h0-q4.gguf q9h0-q4 || exit 1
  smoke q9h0-q4
  for s in holdout holdout_v4 test_fixed; do
    [ -s $R/q9h0-q4__$s.json ] || { step "q9h0-q4 $s"; $PY eval/evaluate.py --model sql2pyspark:q9h0-q4 --think false --timeout 600 --set eval/$s.jsonl --out $R/q9h0-q4__$s.json > $R/q9h0-q4__$s.log 2>&1; }
  done
  unload
  $PY - <<'PY'
import json
def sc(p):
    d = json.load(open(p))["summary"]["ALL"]; return round(d["strict_match"] * d["n"])
r = {s: (sc(f"eval/results/variants/q9h0-q4__{s}.json"), sc(f"eval/results/q9gm-q4__{s}.json")) for s in ("holdout", "holdout_v4", "test_fixed")}
print("SCORES q9h0 vs q9gm:", r)
print("CHECK B", "PASS" if all(a >= b for a, b in r.values()) else "FAIL")
PY
fi
step "STEP0 DONE"
