#!/bin/zsh
# q9h2 export + screen: q9h2 alone and blends with q9gm at 0.65 / 0.50 / 0.35 / 0.20; hold-out screen, then
# v12 + fixed on survivors. A weight advances if hold-out 61, v12 >= 248 (at most -1 vs q9gm 249), fixed >= 148.
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
Q=$P/q9h2
caffeinate -s -i -w $$ &
ensure() { until ollama list >/dev/null 2>&1; do sleep 2; done }; ensure
unload() { for m in $(ollama ps 2>/dev/null | awk 'NR>1{print $1}'); do ollama stop $m; done; }
E() { local t=$1; shift; $PY eval/evaluate.py --model sql2pyspark:$t --think false --timeout 600 "$@"; }
SPECS=("q9h2-q4 1" "q9h2w65-q4 0.65" "q9h2w50-q4 0.5" "q9h2w35-q4 0.35" "q9h2w20-q4 0.2")
TAGS=()
for spec in $SPECS; do T=${spec% *}; w=${spec#* }; TAGS+=($T); zsh $P/q9h2/mk.sh $T $w || { step "export $T failed"; exit 1; }; done
for T in $TAGS; do
  [ -s eval/results/variants/${T}__holdout.json ] || E $T --set eval/holdout.jsonl --out eval/results/variants/${T}__holdout.json
  unload
done
python3 - <<'EOF'
import json, os
ok=[]
for t in ("q9h2-q4","q9h2w65-q4","q9h2w50-q4","q9h2w35-q4","q9h2w20-q4"):
    p=f"eval/results/variants/{t}__holdout.json"
    if not os.path.exists(p): print(t,"missing"); continue
    cs=json.load(open(p))["cases"]; n=len(cs); m=sum(1 for c in cs if c["strict"]["match"])
    print(f"HOLDOUT {t}: {m}/{n}")
    if m>=61: ok.append(t)
open("/tmp/q9h2_survivors.txt","w").write("\n".join(ok))
EOF
SURV=$(cat /tmp/q9h2_survivors.txt)
[ -z "$SURV" ] && { step "no q9h2 weight passes hold-out; stopping"; exit 0; }
for T in ${(f)SURV}; do
  [ -s eval/results/v12-heldout/${T}__heldout.json ] || E $T --set $M/targeted_v12/data/heldout_meta.jsonl --out eval/results/v12-heldout/${T}__heldout.json
  unload
done
python3 - <<'EOF'
import json, os
ok=[]
for t in open("/tmp/q9h2_survivors.txt").read().split():
    p=f"eval/results/v12-heldout/{t}__heldout.json"
    cs=json.load(open(p))["cases"]; n=len(cs); m=sum(1 for c in cs if c["strict"]["match"])
    print(f"V12 {t}: {m}/{n}")
    if m>=248: ok.append(t)
open("/tmp/q9h2_v12ok.txt","w").write("\n".join(ok))
EOF
VOK=$(cat /tmp/q9h2_v12ok.txt)
[ -z "$VOK" ] && { step "no q9h2 weight recovers v12; stopping"; exit 0; }
for T in ${(f)VOK}; do
  [ -s eval/results/variants/${T}__test_fixed.json ] || E $T --set eval/test_fixed.jsonl --out eval/results/variants/${T}__test_fixed.json
  unload
done
python3 - <<'EOF'
import json
for t in open("/tmp/q9h2_v12ok.txt").read().split():
    cs=json.load(open(f"eval/results/variants/{t}__test_fixed.json"))["cases"]
    m=sum(1 for c in cs if c["strict"]["match"])
    print(f"FIXED {t}: {m}/{len(cs)} -> {'CANDIDATE' if m>=148 else 'fixed too low'}")
EOF
step "SCREEN DONE"
