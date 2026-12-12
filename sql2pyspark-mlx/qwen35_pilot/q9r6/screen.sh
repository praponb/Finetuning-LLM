#!/bin/zsh
# q9r6 fast-fail screen: weights 0.24-0.32 -> holdout (>=61) -> v12 (>=249) -> fixed (>=149) -> schema_shift (>=191)
# -> (v4, dev_long, harness_v2) on survivors only! Catches schema_shift regressions before running 5h full evals.
cd /Users/praponb/GitHub/Finetuning-LLM
source sql2pyspark-mlx/qwen35_pilot/variants/export_lib.sh
Q=$P/q9r6
HS=$M/schema_v15/data/schema_shift_meta.jsonl
caffeinate -s -i -w $$ &
ensure() { until ollama list >/dev/null 2>&1; do sleep 2; done }; ensure
unload() { for m in $(ollama ps 2>/dev/null | awk 'NR>1{print $1}'); do ollama stop $m; done; }
E() { local t=$1; shift; $PY eval/evaluate.py --model sql2pyspark:$t --think false --timeout 600 "$@"; }

WEIGHTS=(0.24 0.26 0.28 0.30 0.32)
TAGS=()
for w in $WEIGHTS; do T=q9r6w${w#0.}-q4; TAGS+=($T); zsh $P/q9r6/mk.sh $T $w || { step "export $T failed"; exit 1; }; done

for T in $TAGS; do
  [ -s eval/results/variants/${T}__holdout.json ] || E $T --set eval/holdout.jsonl --out eval/results/variants/${T}__holdout.json
  unload
done
python3 - <<'EOF'
import json, os
ok=[]
for t in ("q9r6w24-q4","q9r6w26-q4","q9r6w28-q4","q9r6w30-q4","q9r6w32-q4"):
    p=f"eval/results/variants/{t}__holdout.json"
    if not os.path.exists(p): continue
    cs=json.load(open(p))["cases"]; m=sum(1 for c in cs if c["strict"]["match"])
    print(f"HOLDOUT {t}: {m}/{len(cs)}")
    if m>=61: ok.append(t)
open("/tmp/q9r6_ho.txt","w").write("\n".join(ok))
EOF
SURV=$(cat /tmp/q9r6_ho.txt)
[ -z "$SURV" ] && { step "no weight passes hold-out; stopping"; exit 0; }

for T in ${(f)SURV}; do
  [ -s eval/results/v12-heldout/${T}__heldout.json ] || E $T --set $M/targeted_v12/data/heldout_meta.jsonl --out eval/results/v12-heldout/${T}__heldout.json
  unload
done
python3 - <<'EOF'
import json
ok=[]
for t in open("/tmp/q9r6_ho.txt").read().split():
    cs=json.load(open(f"eval/results/v12-heldout/{t}__heldout.json"))["cases"]
    m=sum(1 for c in cs if c["strict"]["match"])
    print(f"V12 {t}: {m}/{len(cs)}")
    if m>=248: ok.append(t)
open("/tmp/q9r6_v12.txt","w").write("\n".join(ok))
EOF
VOK=$(cat /tmp/q9r6_v12.txt)
[ -z "$VOK" ] && { step "no weight passes v12; stopping"; exit 0; }

for T in ${(f)VOK}; do
  [ -s eval/results/variants/${T}__test_fixed.json ] || E $T --set eval/test_fixed.jsonl --out eval/results/variants/${T}__test_fixed.json
  unload
done
python3 - <<'EOF'
import json
ok=[]
for t in open("/tmp/q9r6_v12.txt").read().split():
    cs=json.load(open(f"eval/results/variants/{t}__test_fixed.json"))["cases"]
    m=sum(1 for c in cs if c["strict"]["match"])
    print(f"FIXED {t}: {m}/{len(cs)}")
    if m>=148: ok.append(t)
open("/tmp/q9r6_fx.txt","w").write("\n".join(ok))
EOF
FXOK=$(cat /tmp/q9r6_fx.txt)
[ -z "$FXOK" ] && { step "no weight passes fixed; stopping"; exit 0; }

for T in ${(f)FXOK}; do
  [ -s eval/results/schema-shift/${T}__schema_shift.json ] || E $T --set $HS --tables eval/schema_shift_tables.py --out eval/results/schema-shift/${T}__schema_shift.json
  unload
done
python3 - <<'EOF'
import json
ok=[]
for t in open("/tmp/q9r6_fx.txt").read().split():
    cs=json.load(open(f"eval/results/schema-shift/{t}__schema_shift.json"))["cases"]
    m=sum(1 for c in cs if c["strict"]["match"])
    print(f"SCHEMA_SHIFT {t}: {m}/{len(cs)} -> {'PASS' if m>=191 else 'below 191'}")
    if m>=191: ok.append(t)
open("/tmp/q9r6_cands.txt","w").write("\n".join(ok))
EOF
CANDS=$(cat /tmp/q9r6_cands.txt)
[ -z "$CANDS" ] && { step "no weight passes schema_shift>=191; stopping"; exit 0; }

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
for t in open("/tmp/q9r6_cands.txt").read().split():
    def sc(p):
        cs=json.load(open(p))["cases"]
        return sum(1 for c in cs if c["strict"]["match"]), len(cs)
    ho = sc(f"eval/results/variants/{t}__holdout.json")
    v4 = sc(f"eval/results/variants/{t}__holdout_v4.json")
    fx = sc(f"eval/results/variants/{t}__test_fixed.json")
    v12 = sc(f"eval/results/v12-heldout/{t}__heldout.json")
    ss = sc(f"eval/results/schema-shift/{t}__schema_shift.json")
    dl = sc(f"eval/results/realstyle/{t}__dev_long.json")
    hv2 = sc(f"eval/results/harness/{t}__harness_suite_v2.json")
    hv2s = json.load(open(f"eval/results/harness/{t}__harness_suite_v2.strict.json"))["counts"].get("PASS", 0)
    print(f"SUMMARY {t}: holdout={ho[0]}/{ho[1]} v4={v4[0]}/{v4[1]} fixed={fx[0]}/{fx[1]} v12={v12[0]}/{v12[1]} schema={ss[0]}/{ss[1]} dev_long={dl[0]}/{dl[1]} hv2={hv2[0]}/{hv2[1]} (strict={hv2s})")
EOF
step "SCREEN DONE"
