"""q9r5 ORPO dataset: new q9r5 trap preference pairs (capped per family for balance) + ALL kept data_q9r3 pairs.

  .venv/bin/python qwen35_pilot/q9r5/build_data.py
"""
from __future__ import annotations

import argparse
import json
import random
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
P = HERE.parent
OUT = P / "data_q9r5"


def rd(p: Path):
    return [json.loads(x) for x in p.read_text().splitlines() if x.strip()]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-per-fam", type=int, default=35, help="cap new train pairs per trap family")
    ap.add_argument("--keep-prev", type=int, default=215, help="data_q9r3 train pairs to keep")
    ap.add_argument("--seed", type=int, default=2095)
    a = ap.parse_args()

    pool_fam = {d["id"]: d.get("family", "unknown") for d in rd(HERE / "pool.jsonl")}
    new_tr_all = rd(HERE / "pref/pref_train.jsonl")
    new_va = rd(HERE / "pref/pref_valid.jsonl")
    pv_tr = rd(P / "data_q9r3/pref_train.jsonl")
    pv_va = rd(P / "data_q9r3/pref_valid.jsonl")

    rng = random.Random(a.seed)
    by_fam: dict[str, list[dict]] = {}
    for r in new_tr_all:
        fam = pool_fam.get(r["id"], "unknown")
        r["family"] = fam
        by_fam.setdefault(fam, []).append(r)

    new_tr = []
    fam_kept = Counter()
    for fam, rs in sorted(by_fam.items()):
        rng.shuffle(rs)
        chosen = rs[: a.max_per_fam]
        new_tr.extend(chosen)
        fam_kept[fam] = len(chosen)

    rng.shuffle(pv_tr)
    keep = pv_tr[: a.keep_prev]
    tr = new_tr + keep
    va = new_va + pv_va
    rng.shuffle(tr)
    rng.shuffle(va)

    OUT.mkdir(exist_ok=True)
    (OUT / "pref_train.jsonl").write_text("".join(json.dumps(x) + "\n" for x in tr))
    (OUT / "pref_valid.jsonl").write_text("".join(json.dumps(x) + "\n" for x in va))
    stats = {
        "new_train_raw": len(new_tr_all),
        "new_train_kept": len(new_tr),
        "new_train_by_family": dict(fam_kept),
        "new_valid": len(new_va),
        "prev_train_kept": len(keep),
        "prev_valid": len(pv_va),
        "train": len(tr),
        "valid": len(va),
        "types_train": dict(Counter(x.get("type") for x in tr)),
    }
    (OUT / "pref_stats.json").write_text(json.dumps(stats, indent=2) + "\n")
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
