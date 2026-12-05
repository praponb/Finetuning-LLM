"""Full-eval comparison table for q9i candidates vs q9gm (no Ollama needed; reads eval/results/*.json).

Failures, all sets = sum of misses over the 11 name_slips.py sets + real-style (the same definition used for the
q9gm promotion: 115), i.e. holdout, v4, fixed, complex, v11-v14, schema-shift, complex-shift, real-style.

  .venv/bin/python qwen35_pilot/q9i/summary.py q9iw20-q4 q9gm-q4
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
R = ROOT / "eval/results"
SETS = [
    ("holdout", "{m}__holdout.json", "variants"),
    ("v4", "{m}__holdout_v4.json", "variants"),
    ("fixed", "{m}__test_fixed.json", "variants"),
    ("dev_short", "{m}__dev_short.json", "variants"),
    ("dev_long", "{m}__dev_long.json", "realstyle"),
    ("harness_v2", "{m}__harness_suite_v2.json", "harness"),
    ("harness_v1", "{m}__harness_suite.json", "harness"),
    ("real_queries", "{m}__real_queries.json", ""),
    ("complex_v8", "{m}__complex_v8_test.json", ""),
    ("inlist", "{m}__inlist_valid.json", "inlist"),
    ("v11", "{m}__heldout.json", "v11-heldout"),
    ("v12", "{m}__heldout.json", "v12-heldout"),
    ("v13", "{m}__heldout.json", "v13-heldout"),
    ("v14", "{m}__heldout.json", "v14-heldout"),
    ("schema_shift", "{m}__schema_shift.json", "schema-shift"),
    ("complex_shift", "{m}__complex_shift.json", "complex-shift"),
    ("realstyle", "{m}__realstyle.json", "realstyle"),
]
COUNT_SETS = ("holdout", "v4", "fixed", "complex_v8", "v11", "v12", "v13", "v14", "schema_shift", "complex_shift",
              "realstyle")


def path_for(m: str, pat: str, sub: str) -> Path:
    p = R / sub / pat.format(m=m) if sub else R / pat.format(m=m)
    if p.exists():
        return p
    if sub == "variants":
        q = R / pat.format(m=m)
        if q.exists():
            return q
    return p


def score(p: Path):
    if not p.exists():
        return None
    d = json.loads(p.read_text())
    if "cases" in d:
        c = d["cases"]
        return sum(1 for x in c if (x.get("strict") or {}).get("match")), len(c)
    s = d.get("summary", {}).get("ALL")
    if s:
        return round(s.get("strict_match", 0) * s.get("n", 0)), s.get("n", 0)
    return None


def row(m: str):
    out = {}
    for name, pat, sub in SETS:
        out[name] = score(path_for(m, pat, sub))
    tot = 0
    for name in COUNT_SETS:
        x = out.get(name)
        if x:
            tot += x[1] - x[0]
    out["failures"] = tot
    return out


def main() -> None:
    models = sys.argv[1:]
    rows = {m: row(m) for m in models}
    print("| Set | " + " | ".join(f"`{m}`" for m in models) + " |")
    print("| --- |" + " --- |" * len(models))
    for name, _, _ in SETS:
        cells = []
        for m in models:
            x = rows[m][name]
            cells.append("missing" if x is None else f"{x[0]}/{x[1]}")
        print(f"| {name} | " + " | ".join(cells) + " |")
    print("| **failures, all sets** | " + " | ".join(f"**{rows[m]['failures']}**" for m in models) + " |")


if __name__ == "__main__":
    main()
