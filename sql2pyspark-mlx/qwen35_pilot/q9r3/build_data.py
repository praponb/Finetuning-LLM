"""q9r3 ORPO data: fresh round-1 preference pairs (classic + v12 families) + a sample of the round-2 pairs
(data_q9r2: corrected v12/union fixes) so both rounds' gains are kept.
  .venv/bin/python qwen35_pilot/q9r3/build_data.py
"""
from __future__ import annotations

import argparse
import json
import random
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
P = HERE.parent
OUT = P / "data_q9r3"


def rd(p: Path):
    return [json.loads(x) for x in p.read_text().splitlines() if x.strip()]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--keep-prev", type=int, default=209, help="data_q9r2 train pairs to keep")
    ap.add_argument("--seed", type=int, default=2063)
    a = ap.parse_args()
    new_tr = rd(HERE / "pref/pref_train.jsonl")
    new_va = rd(HERE / "pref/pref_valid.jsonl")
    pv_tr = rd(P / "data_q9r2/pref_train.jsonl")
    pv_va = rd(P / "data_q9r2/pref_valid.jsonl")
    rng = random.Random(a.seed)
    rng.shuffle(pv_tr)
    keep = pv_tr[:a.keep_prev]
    tr = new_tr + keep
    va = new_va + pv_va
    rng.shuffle(tr); rng.shuffle(va)
    OUT.mkdir(exist_ok=True)
    (OUT / "pref_train.jsonl").write_text("".join(json.dumps(x) + "\n" for x in tr))
    (OUT / "pref_valid.jsonl").write_text("".join(json.dumps(x) + "\n" for x in va))
    stats = {"new_train": len(new_tr), "new_valid": len(new_va), "prev_train_kept": len(keep),
             "prev_valid": len(pv_va), "train": len(tr), "valid": len(va),
             "types_train": dict(Counter(x.get("type") for x in tr))}
    (OUT / "pref_stats.json").write_text(json.dumps(stats, indent=2) + "\n")
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
