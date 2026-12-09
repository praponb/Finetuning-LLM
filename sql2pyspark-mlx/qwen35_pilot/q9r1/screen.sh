#!/bin/zsh
# q9r1 export + screen: blend weights 0.20-0.28, hold-out screen, v12 + fixed on survivors. Prints the table.
# A weight only advances if hold-out is 61; v12 must be >= 248 (at most -1 vs q9gm 249) and fixed >= 148.
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
Q=$P/q9r1
caffeinate -s -i -w $$ &
ensure() { until ollama list >/dev/null 2>&1; do sleep 2; done }; ensure
unload() { for m in $(ollama ps 2>/dev/null | awk 'NR>1{print $1}'); do ollama stop $m; done; }
E() { local t=$1; shift; $PY eval/evaluate.py --model sql2pyspark:$t --think false --timeout 600 "$@"; }
WEIGHTS=(0.20 0.22 0.24 0.26 0.28)
TAGS=()
for w in $WEIGHTS; do T=q9r1w${w#0.}-q4; TAGS+=($T); zsh $P/q9r1/mk.sh $T $w || { step "export $T failed"; exit 1; }; done
for T in $TAGS; do
  [ -s eval/results/variants/${T}__holdout.json ] || E $T --set eval/holdout.jsonl --out eval/results/variants/${T}__holdout.json
  unload
done
python3 - <<'EOF'
import json, os
ok=[]
for t in ("q9r1w20-q4","q9r1w22-q4","q9r1w24-q4","q9r1w26-q4","q9r1w28-q4"):
    p=f"eval/results/variants/{t}__holdout.json"
    if not os.path.exists(p): print(t,"missing"); continue
    cs=json.load(open(p))["cases"]; n=len(cs); m=sum(1 for c in cs if c["strict"]["match"])
    print(f"HOLDOUT {t}: {m}/{n}")
    if m>=61: ok.append(t)
open("/tmp/q9r1_survivors.txt","w").write("\n".join(ok))
EOF
SURV=$(cat /tmp/q9r1_survivors.txt)
[ -z "$SURV" ] && { step "no weight passes hold-out; stopping"; exit 0; }
for T in ${(f)SURV}; do
  [ -s eval/results/v12-heldout/${T}__heldout.json ] || E $T --set $M/targeted_v12/data/heldout_meta.jsonl --out eval/results/v12-heldout/${T}__heldout.json
  unload
done
python3 - <<'EOF'
import json, os
ok=[]
for t in open("/tmp/q9r1_survivors.txt").read().split():
    p=f"eval/results/v12-heldout/{t}__heldout.json"
    cs=json.load(open(p))["cases"]; n=len(cs); m=sum(1 for c in cs if c["strict"]["match"])
    print(f"V12 {t}: {m}/{n}")
    if m>=248: ok.append(t)
open("/tmp/q9r1_v12ok.txt","w").write("\n".join(ok))
EOF
VOK=$(cat /tmp/q9r1_v12ok.txt)
[ -z "$VOK" ] && { step "no weight recovers v12; stopping"; exit 0; }
for T in ${(f)VOK}; do
  [ -s eval/results/variants/${T}__test_fixed.json ] || E $T --set eval/test_fixed.jsonl --out eval/results/variants/${T}__test_fixed.json
  unload
done
python3 - <<'EOF'
import json
for t in open("/tmp/q9r1_v12ok.txt").read().split():
    cs=json.load(open(f"eval/results/variants/{t}__test_fixed.json"))["cases"]
    m=sum(1 for c in cs if c["strict"]["match"])
    print(f"FIXED {t}: {m}/{len(cs)} -> {'CANDIDATE' if m>=148 else 'fixed too low'}")
EOF
step "SCREEN DONE"
