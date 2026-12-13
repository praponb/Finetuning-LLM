"""Qwen4-35B-A3B-3bit-text feasibility, step 1:
- Load mlx-community/Qwen4-35B-A3B-3bit-text in mlx-lm (PR #2140)
- Measure active/peak memory and inspect layer modules (linear attn, full attn, PLE/ngram, MoE)
- Verify chat template rendering (enable_thinking=False) vs mlx_lm.lora prompt masking
- Run 3 hold-out SQL->PySpark conversions (thinking off) and measure speed & peak memory

Usage (from repo root):
  sql2pyspark-mlx/.venv-qwen4/bin/python sql2pyspark-mlx/qwen4_pilot/step1_check.py
"""
from __future__ import annotations

import json
import time
from pathlib import Path

import mlx.core as mx
from mlx_lm import generate, load

ROOT = Path(__file__).resolve().parents[2]
MODEL = "mlx-community/Qwen4-35B-A3B-3bit-text"
SYSTEM = (
    "You are an expert data engineer specializing in SQL and Apache Spark. "
    "Convert the provided SQL query into clean, idiomatic PySpark DataFrame code."
)

print(f"MLX {mx.__version__}, loading {MODEL} ...")
t0 = time.time()
model, tok = load(MODEL)
mx.eval(model.parameters())
dt = time.time() - t0
print(
    f"Loaded in {dt:.1f} s | active: {mx.get_active_memory() / 2**30:.2f} GiB "
    f"({mx.get_active_memory() / 1e9:.2f} GB) | peak: {mx.get_peak_memory() / 2**30:.2f} GiB"
)

# (a) Inspect layer types & LoRA-candidate module names
layers = model.layers
print(f"Total layers: {len(layers)}")
ple_indices = [i for i, l in enumerate(layers) if getattr(l, "ple", None) is not None]
print(f"PLE/ngram layer indices: {ple_indices}")

inspect_indices = sorted(set([0, 3] + ple_indices[:1]))
for i in inspect_indices:
    names = sorted({n for n, _ in layers[i].named_modules() if n})
    print(f"=== block {i} ({layers[i].layer_type}, ple={layers[i].ple is not None}) modules ===")
    for n in names:
        print(" ", n)

# (b) Chat template & mask alignment check
sample_path = ROOT / "sql2pyspark-mlx/complex_v17/data_mix/train.jsonl"
sample = json.loads(sample_path.open().readline())
msgs = sample["messages"]
full = tok.apply_chat_template(msgs, tokenize=False)
full_nothink = tok.apply_chat_template(msgs, tokenize=False, enable_thinking=False)
prompt_train = tok.apply_chat_template(msgs[:-1], tokenize=False, add_generation_prompt=True)
prompt_nothink = tok.apply_chat_template(
    msgs[:-1], tokenize=False, add_generation_prompt=True, enable_thinking=False
)
print("\n=== prompt_train tail ===", repr(prompt_train[-100:]))
print("=== prompt_nothink tail ===", repr(prompt_nothink[-100:]))
print("full starts with prompt_train:", full.startswith(prompt_train))
print("full starts with prompt_nothink:", full.startswith(prompt_nothink))
print("full_nothink starts with prompt_nothink:", full_nothink.startswith(prompt_nothink))
print("loss region (full_nothink):", repr(full_nothink[len(prompt_nothink):][:80]))

# (c) 3 hold-out conversions (thinking off)
cases = [json.loads(l) for l in (ROOT / "eval/holdout.jsonl").open()][:60:25]
for c in cases:
    m = [
        {"role": "system", "content": SYSTEM},
        {"role": "user", "content": f"Convert SQL to PySpark:\n```sql\n{c['sql']}\n```"},
    ]
    p = tok.apply_chat_template(
        m, tokenize=False, add_generation_prompt=True, enable_thinking=False
    )
    t0 = time.time()
    out = generate(model, tok, p, max_tokens=512, verbose=False)
    gen_t = time.time() - t0
    n = len(tok.encode(out))
    print(f"\n=== {c['id']} ({gen_t:.1f} s, {n} tok, {n / max(gen_t, 1e-6):.1f} tok/s) ===")
    print(out[:600])
    print("think leak:", "<think>" in out or "</think>" in out)

print(
    f"\nFinal peak memory: {mx.get_peak_memory() / 2**30:.2f} GiB "
    f"({mx.get_peak_memory() / 1e9:.2f} GB)"
)
