"""q9r6 ORPO dataset: new q9r6 on-policy schema/complex/scalar failure pairs (repeated x2 if < 60 so they get
strong gradient) + balanced q9r5 trap pairs + ALL data_q9r3 pairs.

  .venv/bin/python qwen35_pilot/q9r6/build_data.py
"""
from __future__ import annotations

import argparse
import json
import random
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
P = HERE.parent
OUT = P / "data_q9r6"


def rd(p: Path):
    return [json.loads(x) for x in p.read_text().splitlines() if x.strip()]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--keep-r5-traps", type=int, default=140, help="q9r5 new trap pairs to retain")
    ap.add_argument("--keep-r3", type=int, default=215, help="data_q9r3 train pairs to retain")
    ap.add_argument("--seed", type=int, default=2096)
    a = ap.parse_args()

    rng = random.Random(a.seed)
    new_tr = rd(HERE / "pref/pref_train.jsonl")
    new_va = rd(HERE / "pref/pref_valid.jsonl")

    # Upweight new schema/complex/scalar fixes x2 when scarce so they aren't drowned out
    mult = 2 if 0 < len(new_tr) < 60 else 1
    new_tr_weighted = new_tr * mult

    # Keep balanced subset of q9r5 trap pairs (the non-r3 pairs in data_q9r5)
    r5_new_all = rd(P / "q9r5/pref/pref_train.jsonl")
    rng.shuffle(r5_new_all)
    r5_kept = r5_new_all[: a.keep_r5_traps]
    r5_va = rd(P / "q9r5/pref/pref_valid.jsonl")

    r3_tr = rd(P / "data_q9r3/pref_train.jsonl")
    r3_va = rd(P / "data_q9r3/pref_valid.jsonl")
    rng.shuffle(r3_tr)
    r3_kept = r3_tr[: a.keep_r3]

    tr = new_tr_weighted + r5_kept + r3_kept
    va = new_va + r5_va + r3_va
    rng.shuffle(tr)
    rng.shuffle(va)

    OUT.mkdir(exist_ok=True)
    (OUT / "pref_train.jsonl").write_text("".join(json.dumps(x) + "\n" for x in tr))
    (OUT / "pref_valid.jsonl").write_text("".join(json.dumps(x) + "\n" for x in va))
    stats = {
        "new_r6_train": len(new_tr),
        "new_r6_mult": mult,
        "new_r6_valid": len(new_va),
        "r5_traps_kept": len(r5_kept),
        "r3_kept": len(r3_kept),
        "train": len(tr),
        "valid": len(va),
        "types_train": dict(Counter(x.get("type") for x in tr)),
    }
    (OUT / "pref_stats.json").write_text(json.dumps(stats, indent=2) + "\n")
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
