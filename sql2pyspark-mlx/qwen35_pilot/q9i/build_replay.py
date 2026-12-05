"""q9i ORPO replay: corrected long_v21 pairs (fixed `.union`) + data_q9g lines, filtered to <= MAXTOK Qwen tokens.

The pref_q35 ORPO round keeps broad skills with plain-NLL replay micro-batches (q9f2 used data_q9e). Here the round
starts from q9h, so the replay mixes the corrected long_v21 pairs (same length budget as the pref pairs) with data_q9g
to keep the q9h style without re-teaching the old `.unionByName` bias (those lines are never selected).

  .venv/bin/python qwen35_pilot/q9i/build_replay.py --out qwen35_pilot/q9i/replay.jsonl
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
sys.path.insert(0, str(MLX))
import build_q9g as b9g  # noqa: E402

MAXTOK = 2600


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n-long", type=int, default=1600)
    ap.add_argument("--n-g", type=int, default=3400)
    ap.add_argument("--max-tok", type=int, default=MAXTOK)
    ap.add_argument("--out", default=str(HERE / "replay.jsonl"))
    a = ap.parse_args()
    rng = random.Random(2054)
    from transformers import AutoTokenizer
    tok = AutoTokenizer.from_pretrained("mlx-community/Qwen3.5-9B-4bit")
    ntok = lambda line: len(tok.apply_chat_template(json.loads(line)["messages"], tokenize=True, return_dict=False))
    ev = b9g.eval_sqls()
    ev_norm = {b9g.norm(s) for v in ev.values() for s in v}
    ev_big = [e for e in ev_norm if len(e) > 40]
    near = [b9g.toks(s) for k in ("harness_suite.jsonl", "harness_suite_v2.jsonl", "realstyle_v19") for s in ev[k]]
    stats = Counter()

    def ok_eval(sql: str) -> bool:
        k = b9g.norm(sql)
        if k in ev_norm or any(e in k for e in ev_big):
            return False
        return not any(b9g.jaccard(b9g.toks(sql), h) >= 0.5 for h in near)

    # corrected long_v21 pairs from the fixed generator, LONGEST kept under the pref token budget
    lv = [json.loads(x) for x in (MLX / "long_v21/raw/verified.jsonl").read_text().splitlines() if x.strip()]
    lv = [r for r in lv if r.get("status") == "ok"]
    rng.shuffle(lv)
    long_lines, seen = [], set()
    for r in lv:
        if len(long_lines) >= a.n_long:
            break
        if not ok_eval(r["sql"]):
            stats["long_eval_leak"] += 1
            continue
        line = b9g.msg(r["sql"], r["code"])
        if ntok(line) > a.max_tok:
            stats["long_too_long"] += 1
            continue
        k = b9g.norm(r["sql"])
        if k in seen:
            continue
        seen.add(k)
        long_lines.append(line)
    stats["ok_long"] = len(long_lines)

    g_lines, seen_g = [], set()
    pool = (P / "data_q9g/train.jsonl").read_text().splitlines()
    rng.shuffle(pool)
    for x in pool:
        if len(g_lines) >= a.n_g:
            break
        line = x.strip()
        if not line:
            continue
        k = b9g.norm(b9g.sql_of(line))
        if k in seen_g:
            continue
        seen_g.add(k)
        if ntok(line) > a.max_tok:
            stats["g_too_long"] += 1
            continue
        g_lines.append(line)
    stats["ok_g"] = len(g_lines)

    lines = long_lines + g_lines
    rng.shuffle(lines)
    Path(a.out).write_text("".join(x + "\n" for x in lines))
    stats["total"] = len(lines)
    Path(a.out).with_suffix(".stats.json").write_text(json.dumps(dict(stats), indent=2) + "\n")
    print(json.dumps(dict(stats), indent=2))
    print(f"{len(lines)} replay lines -> {a.out}")


if __name__ == "__main__":
    main()
