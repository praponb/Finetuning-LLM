#!/bin/zsh
# q9r5 export + screen: blend weights 0.22-0.30, screen hold-out -> v12 -> fixed -> (v4, dev_long, harness_v2).
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
Q=$P/q9r5
caffeinate -s -i -w $$ &
ensure() { until ollama list >/dev/null 2>&1; do sleep 2; done }; ensure
unload() { for m in $(ollama ps 2>/dev/null | awk 'NR>1{print $1}'); do ollama stop $m; done; }
E() { local t=$1; shift; $PY eval/evaluate.py --model sql2pyspark:$t --think false --timeout 600 "$@"; }
WEIGHTS=(0.22 0.24 0.26 0.28 0.30)
TAGS=()
for w in $WEIGHTS; do T=q9r5w${w#0.}-q4; TAGS+=($T); zsh $P/q9r5/mk.sh $T $w || { step "export $T failed"; exit 1; }; done
for T in $TAGS; do
  [ -s eval/results/variants/${T}__holdout.json ] || E $T --set eval/holdout.jsonl --out eval/results/variants/${T}__holdout.json
  unload
done
python3 - <<'EOF'
import json, os
ok=[]
for t in ("q9r5w22-q4","q9r5w24-q4","q9r5w26-q4","q9r5w28-q4","q9r5w30-q4"):
    p=f"eval/results/variants/{t}__holdout.json"
    if not os.path.exists(p): print(t,"missing"); continue
    cs=json.load(open(p))["cases"]; n=len(cs); m=sum(1 for c in cs if c["strict"]["match"])
    print(f"HOLDOUT {t}: {m}/{n}")
    if m>=61: ok.append(t)
open("/tmp/q9r5_survivors.txt","w").write("\n".join(ok))
EOF
SURV=$(cat /tmp/q9r5_survivors.txt)
[ -z "$SURV" ] && { step "no weight passes hold-out; stopping"; exit 0; }
for T in ${(f)SURV}; do
  [ -s eval/results/v12-heldout/${T}__heldout.json ] || E $T --set $M/targeted_v12/data/heldout_meta.jsonl --out eval/results/v12-heldout/${T}__heldout.json
  unload
done
python3 - <<'EOF'
import json
ok=[]
for t in open("/tmp/q9r5_survivors.txt").read().split():
    p=f"eval/results/v12-heldout/{t}__heldout.json"
    cs=json.load(open(p))["cases"]; n=len(cs); m=sum(1 for c in cs if c["strict"]["match"])
    print(f"V12 {t}: {m}/{n}")
    if m>=248: ok.append(t)
open("/tmp/q9r5_v12ok.txt","w").write("\n".join(ok))
EOF
VOK=$(cat /tmp/q9r5_v12ok.txt)
[ -z "$VOK" ] && { step "no weight passes v12; stopping"; exit 0; }
for T in ${(f)VOK}; do
  [ -s eval/results/variants/${T}__test_fixed.json ] || E $T --set eval/test_fixed.jsonl --out eval/results/variants/${T}__test_fixed.json
  unload
done
python3 - <<'EOF'
import json
ok=[]
for t in open("/tmp/q9r5_v12ok.txt").read().split():
    cs=json.load(open(f"eval/results/variants/{t}__test_fixed.json"))["cases"]
    m=sum(1 for c in cs if c["strict"]["match"])
    print(f"FIXED {t}: {m}/{len(cs)} -> {'CANDIDATE' if m>=148 else 'fixed too low'}")
    if m>=148: ok.append(t)
open("/tmp/q9r5_candidates.txt","w").write("\n".join(ok))
EOF
CANDS=$(cat /tmp/q9r5_candidates.txt)
[ -z "$CANDS" ] && { step "no weight passes fixed; stopping"; exit 0; }
for T in ${(f)CANDS}; do
  [ -s eval/results/variants/${T}__holdout_v4.json ] || E $T --set eval/holdout_v4.jsonl --out eval/results/variants/${T}__holdout_v4.json
  [ -s eval/results/realstyle/${T}__dev_long.json ] || $PY $M/realstyle_v19/eval_realstyle.py --model sql2pyspark:$T --think false --set $M/long_v21/dev_long.jsonl --out eval/results/realstyle/${T}__dev_long.json
  [ -s eval/results/harness/${T}__harness_suite_v2.json ] || {
    E $T --num-predict 4096 --set eval/harness_suite_v2.jsonl --tables eval/harness_tables_v2.py --out eval/results/harness/${T}__harness_suite_v2.json
    $PY eval/harness_strict.py --v2 eval/results/harness/${T}__harness_suite_v2.json
  }
  unload
done
python3 - <<'EOF'
import json
for t in open("/tmp/q9r5_candidates.txt").read().split():
    def sc(p):
        cs=json.load(open(p))["cases"]
        return sum(1 for c in cs if c["strict"]["match"]), len(cs)
    ho = sc(f"eval/results/variants/{t}__holdout.json")
    v4 = sc(f"eval/results/variants/{t}__holdout_v4.json")
    fx = sc(f"eval/results/variants/{t}__test_fixed.json")
    v12 = sc(f"eval/results/v12-heldout/{t}__heldout.json")
    dl = sc(f"eval/results/realstyle/{t}__dev_long.json")
    hv2 = sc(f"eval/results/harness/{t}__harness_suite_v2.json")
    hv2s = json.load(open(f"eval/results/harness/{t}__harness_suite_v2.strict.json"))["counts"].get("PASS", 0)
    print(f"SUMMARY {t}: holdout={ho[0]}/{ho[1]} v4={v4[0]}/{v4[1]} fixed={fx[0]}/{fx[1]} v12={v12[0]}/{v12[1]} dev_long={dl[0]}/{dl[1]} hv2={hv2[0]}/{hv2[1]} (strict={hv2s})")
EOF
step "SCREEN DONE"
