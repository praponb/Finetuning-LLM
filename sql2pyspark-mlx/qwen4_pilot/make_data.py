"""Build Qwen4 tokenized length-capped datasets from the Spark-verified v18a mix
(sql2pyspark-mlx/complex_v17/data_mix) using enable_thinking=False.

Writes (git-ignored):
  qwen4_pilot/data_memtest_{cap}/{train,valid}.jsonl  (64 longest <= cap, for memtest)
  qwen4_pilot/data_mix{cap}/{train,valid}.jsonl       (full mix <= cap) for cap in 1536, 2048

Usage (from repo root):
  sql2pyspark-mlx/.venv-qwen4/bin/python sql2pyspark-mlx/qwen4_pilot/make_data.py
"""
from __future__ import annotations

import json
from pathlib import Path

from transformers import AutoTokenizer

HERE = Path(__file__).resolve().parent
MIX = HERE.parent / "complex_v17/data_mix"
MODEL = "mlx-community/Qwen4-35B-A3B-3bit-text"

tok = AutoTokenizer.from_pretrained(MODEL, local_files_only=True)


def lengths(path: Path):
    rows = [json.loads(l) for l in path.open()]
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


train = lengths(MIX / "train.jsonl")
valid = lengths(MIX / "valid.jsonl")
ls = sorted(n for n, _ in train)
print(
    f"train {len(ls)}: median {ls[len(ls)//2]}, p90 {ls[int(len(ls)*0.9)]}, "
    f"p95 {ls[int(len(ls)*0.95)]}, p99 {ls[int(len(ls)*0.99)]}, max {ls[-1]}, "
    f"mean {sum(ls)/len(ls):.0f}"
)

for cap in (1024, 1536, 2048):
    tr_ok = [(n, r) for n, r in train if n <= cap]
    va_ok = [(n, r) for n, r in valid if n <= cap]
    print(
        f"  <= {cap}: {len(tr_ok)}/{len(train)} train ({100*len(tr_ok)/len(train):.1f}%), "
        f"{len(va_ok)}/{len(valid)} valid"
    )
    if cap in (1536, 2048):
        write([r for _, r in tr_ok], HERE / f"data_mix{cap}", "train")
        write([r for _, r in va_ok], HERE / f"data_mix{cap}", "valid")
    # Worst-case memtest slices: longest 32 train and 4 valid samples within cap
    tr_long = [r for _, r in sorted(tr_ok, key=lambda x: -x[0])[:32]]
    va_long = [r for _, r in sorted(va_ok, key=lambda x: -x[0])[:4]]
    write(tr_long, HERE / f"data_memtest_{cap}", "train")
    write(va_long, HERE / f"data_memtest_{cap}", "valid")
