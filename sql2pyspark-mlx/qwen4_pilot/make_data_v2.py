"""Build Qwen4 Round 2 SFT dataset from the verified, leak-checked data_q9g mix
(4,000 nested_v20 + 400 star_pool + 111 harness_v20_pilot_x3 + 7,500 data_q9e replay).

Tokenizes with Qwen4's tokenizer (enable_thinking=False) and writes length-capped splits:
  qwen4_pilot/data_v2_2048/{train,valid}.jsonl
  qwen4_pilot/data_v2_2400/{train,valid}.jsonl
  qwen4_pilot/data_memtest_2400/{train,valid}.jsonl  (longest 32 train / 4 valid <= 2400)

Usage (from repo root):
  HF_HUB_OFFLINE=1 sql2pyspark-mlx/.venv-qwen4/bin/python sql2pyspark-mlx/qwen4_pilot/make_data_v2.py
"""
from __future__ import annotations

import json
from pathlib import Path

from transformers import AutoTokenizer

HERE = Path(__file__).resolve().parent
SRC = HERE.parent / "qwen35_pilot/data_q9g"
MODEL = "mlx-community/Qwen4-35B-A3B-4bit-text"

tok = AutoTokenizer.from_pretrained(MODEL, local_files_only=True)


def lengths(path: Path):
    rows = [json.loads(l) for l in path.open() if l.strip()]
    out = []
    for r in rows:
        ids = tok.apply_chat_template(
            r["messages"],
            tokenize=True,
            enable_thinking=False,
            return_dict=False,
        )
        out.append((len(ids), r))
    return out


def write(rows, out: Path, name: str):
    out.mkdir(parents=True, exist_ok=True)
    with (out / f"{name}.jsonl").open("w") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


train = lengths(SRC / "train.jsonl")
valid = lengths(SRC / "valid.jsonl")
ls = sorted(n for n, _ in train)
print(
    f"data_q9g train {len(ls)}: median {ls[len(ls)//2]}, p90 {ls[int(len(ls)*0.9)]}, "
    f"p95 {ls[int(len(ls)*0.95)]}, p99 {ls[int(len(ls)*0.99)]}, max {ls[-1]}, "
    f"mean {sum(ls)/len(ls):.0f}"
)

for cap in (2048, 2400):
    tr_ok = [(n, r) for n, r in train if n <= cap]
    va_ok = [(n, r) for n, r in valid if n <= cap]
    print(
        f"  <= {cap}: {len(tr_ok)}/{len(train)} train ({100*len(tr_ok)/len(train):.1f}%), "
        f"{len(va_ok)}/{len(valid)} valid"
    )
    write([r for _, r in tr_ok], HERE / f"data_v2_{cap}", "train")
    write([r for _, r in va_ok], HERE / f"data_v2_{cap}", "valid")
    if cap == 2400:
        tr_long = [r for _, r in sorted(tr_ok, key=lambda x: -x[0])[:32]]
        va_long = [r for _, r in sorted(va_ok, key=lambda x: -x[0])[:4]]
        write(tr_long, HERE / "data_memtest_2400", "train")
        write(va_long, HERE / "data_memtest_2400", "valid")
