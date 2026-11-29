"""Quick gate for the q9h candidates (2026-11-27): gate_q9g.py (star probe / hold-out / v4 / fixed / dev / harness v2)
+ dev_long = strict matches on long_v21/dev_long.jsonl (100 long generated pairs, selection only), from
eval/results/realstyle/<tag>__dev_long.json.
  python3 gate_q9h.py tag ...            -> table
  python3 gate_q9h.py --all tag ...      -> tags passing the gate (0 loops, hold-out >= 61, v4 >= 20, fixed >= 145),
                                            best first (harness v2 + dev_long + hold-out + v4 + fixed)
  python3 gate_q9h.py --key tag          -> selection key (or -1 if the tag does not pass)
"""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from gate_q9g import row as row_g
from gate_q9df3 import passes

def dev_long(m):
    p = f"eval/results/realstyle/{m}__dev_long.json"
    if not os.path.exists(p):
        return None
    return sum(1 for c in json.load(open(p))["cases"] if c["strict"]["match"])

def row(m):
    r = row_g(m); r["dev_long"] = dev_long(m); return r

def key(r):
    return (r["harness_v2"] or 0) + (r["dev_long"] or 0) + r["holdout"] + r["holdout_v4"] + r["test_fixed"]

if __name__ == "__main__":
    a = sys.argv[1:]
    if a and a[0] == "--all":
        print(" ".join(r["model"] for r in sorted([r for r in map(row, a[1:]) if passes(r)], key=key, reverse=True)))
    elif a and a[0] == "--key":
        r = row(a[1]); print(key(r) if passes(r) else -1)
    else:
        print("| Model | Star probe | Loops | Hold-out | v4 | Fixed | Dev | Dev long | Harness v2 | Gate |\n|---|---|---|---|---|---|---|---|---|---|")
        for r in map(row, a):
            print(f"| {r['model']} | {r['star']} | {r['loops']} | {r['holdout']} | {r['holdout_v4']} | {r['test_fixed']} | "
                  f"{r['dev_short']} | {r['dev_long']} | {r['harness_v2']} | {'PASS' if passes(r) else 'no'} |")
