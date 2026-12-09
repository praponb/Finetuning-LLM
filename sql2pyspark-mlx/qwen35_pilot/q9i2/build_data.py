"""q9i2 ORPO data: fresh correlated-EXISTS / IN preference pairs (v12 miss classes) + a sample of the round-1
union/paren pairs, so the second round keeps both fixes. Replay stays qwen35_pilot/q9i/replay.jsonl.

  .venv/bin/python qwen35_pilot/q9i2/build_data.py
"""
from __future__ import annotations

import argparse
import json
import random
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
P = HERE.parent
OUT = P / "data_q9i2"


def rd(p: Path):
    return [json.loads(x) for x in p.read_text().splitlines() if x.strip()]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--keep-round1", type=int, default=200, help="round-1 preference pairs to keep in train")
    ap.add_argument("--seed", type=int, default=2056)
    a = ap.parse_args()
    corr_tr = rd(HERE / "v12_pref/pref_train.jsonl")
    corr_va = rd(HERE / "v12_pref/pref_valid.jsonl")
    r1_tr = rd(P / "data_q9i/pref_train.jsonl")
    r1_va = rd(P / "data_q9i/pref_valid.jsonl")
    rng = random.Random(a.seed)
    rng.shuffle(r1_tr)
    keep = r1_tr[:a.keep_round1]
    tr = corr_tr + keep
    va = corr_va + r1_va
    rng.shuffle(tr)
    rng.shuffle(va)
    OUT.mkdir(exist_ok=True)
    (OUT / "pref_train.jsonl").write_text("".join(json.dumps(x) + "\n" for x in tr))
    (OUT / "pref_valid.jsonl").write_text("".join(json.dumps(x) + "\n" for x in va))
    stats = {
        "v12_train": len(corr_tr), "v12_valid": len(corr_va),
        "round1_train_kept": len(keep), "round1_valid": len(r1_va),
        "train": len(tr), "valid": len(va),
        "types_train": dict(Counter(x.get("type") for x in tr)),
    }
    (OUT / "pref_stats.json").write_text(json.dumps(stats, indent=2) + "\n")
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
