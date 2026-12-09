"""q9r4 data: the Kimi long real-style pairs (realstyle_v19/q9r4/cases.jsonl) + replay.

Filters: only ok cases; every eval SQL excluded (holdout, v4, fixed, complex, real_queries, harness v1/v2, star probe,
dev_short, schema/complex shift, v11-v14, and the 74-query realstyle_v19 eval set itself); each line <= 4,000 Qwen
tokens (max_seq_length 4,096); 90/10 split by query; replay = 2,500 lines from q9i/replay.jsonl; valid = data_q9g
valid + held-out new pairs.

  .venv/bin/python qwen35_pilot/q9r4/build_data.py
"""
from __future__ import annotations

import argparse
import json
import random
import sys
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
P = HERE.parent
MLX = P.parent
sys.path.insert(0, str(P / "polishmix"))
import build_q9g as b9g  # noqa: E402

OUT = P / "data_q9r4"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-tok", type=int, default=4000)
    ap.add_argument("--replay", type=int, default=2500)
    ap.add_argument("--seed", type=int, default=2029)
    a = ap.parse_args()
    rng = random.Random(a.seed)
    from transformers import AutoTokenizer
    tok = AutoTokenizer.from_pretrained("mlx-community/Qwen3.5-9B-4bit")
    ntok = lambda line: len(tok.apply_chat_template(json.loads(line)["messages"], tokenize=True, return_dict=False))
    ev = b9g.eval_sqls()
    ev_norm = {b9g.norm(s) for v in ev.values() for s in v}
    cases = [json.loads(x) for x in (MLX / "realstyle_v19/q9r4/cases.jsonl").read_text().splitlines() if x.strip()]
    cases = [r for r in cases if r.get("ok") and r.get("case")]
    seen, lines = set(), []
    stats = Counter()
    for r in cases:
        c = r["case"]
        k = b9g.norm(c["sql"])
        if k in ev_norm:
            stats["skip_eval_sql"] += 1
            continue
        if k in seen:
            stats["skip_dup"] += 1
            continue
        line = b9g.msg(c["sql"], c["code"])
        if ntok(line) > a.max_tok:
            stats["skip_too_long"] += 1
            continue
        seen.add(k)
        lines.append(line)
    rng.shuffle(lines)
    n_val = max(1, len(lines) // 10)
    valid_new, train_new = lines[:n_val], lines[n_val:]
    replay_all = [x.strip() for x in (P / "q9i/replay.jsonl").read_text().splitlines() if x.strip()]
    replay = rng.sample(replay_all, min(a.replay, len(replay_all)))
    train = train_new + replay
    rng.shuffle(train)
    valid = [x.strip() for x in (P / "data_q9g/valid.jsonl").read_text().splitlines() if x.strip()] + valid_new
    OUT.mkdir(exist_ok=True)
    (OUT / "train.jsonl").write_text("".join(x + "\n" for x in train))
    (OUT / "valid.jsonl").write_text("".join(x + "\n" for x in valid))
    out = {"kim_ok": len(cases), "kept_new": len(lines), "train_new": len(train_new), "valid_new": len(valid_new),
           "replay": len(replay), "train": len(train), "valid": len(valid), **dict(stats)}
    (OUT / "stats.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
