"""Download, lazy-load with CPU-mmap PLE, and test inference on mlx-community/Qwen4-35B-A3B-4bit-text."""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import mlx.core as mx  # noqa: E402
from mlx_lm import generate, load  # noqa: E402
from ple_mmap import install_mmap_ple  # noqa: E402

ROOT = HERE.parents[1]
MODEL = "mlx-community/Qwen4-35B-A3B-4bit-text"
SYSTEM = (
    "You are an expert data engineer specializing in SQL and Apache Spark. "
    "Convert the provided SQL query into clean, idiomatic PySpark DataFrame code."
)

print(f"Downloading / lazy-loading {MODEL} ...", flush=True)
t0 = time.time()
model, tok = load(MODEL, lazy=True)
install_mmap_ple(model, MODEL)
mx.eval(model.parameters())
mx.reset_peak_memory()
print(
    f"Ready in {time.time() - t0:.1f} s | active GPU mem: {mx.get_active_memory() / 2**30:.2f} GiB "
    f"({mx.get_active_memory() / 1e9:.2f} GB)",
    flush=True,
)

cases = [json.loads(l) for l in (ROOT / "eval/holdout.jsonl").open()][:60:25]
for c in cases:
    m = [
        {"role": "system", "content": SYSTEM},
        {"role": "user", "content": f"Convert SQL to PySpark:\n```sql\n{c['sql']}\n```"},
    ]
    p = tok.apply_chat_template(m, tokenize=False, add_generation_prompt=True, enable_thinking=False)
    t0 = time.time()
    out = generate(model, tok, p, max_tokens=400, verbose=False)
    dt = time.time() - t0
    n = len(tok.encode(out))
    print(f"\n=== {c['id']} ({dt:.1f} s, {n} tok, {n / max(dt, 1e-6):.1f} tok/s) ===")
    print(out[:450])
    print("think leak:", "<think>" in out or "</think>" in out)

print(f"\nFinal peak GPU memory: {mx.get_peak_memory() / 2**30:.2f} GiB ({mx.get_peak_memory() / 1e9:.2f} GB)")
