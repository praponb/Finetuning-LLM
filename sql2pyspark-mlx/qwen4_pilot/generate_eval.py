"""Generate greedy (temp=0) SQL->PySpark predictions from Qwen4-35B-A3B (3-bit or 4-bit) + optional LoRA adapter.

Loads lazily with CPU-mmap PLE (ple_mmap.install_mmap_ple) so even 4-bit (29.11 GiB total)
runs comfortably at ~18.4 GiB active GPU memory on a 32 GB Mac mini.

Usage (from repo root):
  HF_HUB_OFFLINE=1 sql2pyspark-mlx/.venv-qwen4/bin/python sql2pyspark-mlx/qwen4_pilot/generate_eval.py \
    --model mlx-community/Qwen4-35B-A3B-4bit-text \
    --adapter sql2pyspark-mlx/qwen4_pilot/adapters_pilot_4bit \
    --set eval/holdout.jsonl --out sql2pyspark-mlx/qwen4_pilot/preds_pilot4bit_holdout.jsonl
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import mlx.core as mx  # noqa: E402
from mlx_lm import generate, load  # noqa: E402
from mlx_lm.sample_utils import make_sampler  # noqa: E402
from ple_mmap import install_mmap_ple  # noqa: E402

MODEL = "mlx-community/Qwen4-35B-A3B-4bit-text"
SYSTEM = (
    "You are an expert data engineer specializing in SQL and Apache Spark. "
    "Convert the provided SQL query into clean, idiomatic PySpark DataFrame code."
)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", default=MODEL)
    ap.add_argument("--adapter", default=None)
    ap.add_argument("--set", dest="eval_sets", action="append", required=True,
                    help="path or path:sample or path:sample:max_tokens (seed=0 matches eval/evaluate.py)")
    ap.add_argument("--out", dest="outs", action="append", required=True)
    ap.add_argument("--max-tokens", type=int, default=1024)
    args = ap.parse_args()
    assert len(args.eval_sets) == len(args.outs), "Pass matching --set and --out pairs"

    model, tok = load(args.model, adapter_path=args.adapter, lazy=True)
    install_mmap_ple(model, args.model)
    mx.eval(model.parameters())
    mx.reset_peak_memory()
    print(f"Loaded {args.model} (mmap PLE) | active GPU mem: {mx.get_active_memory()/2**30:.2f} GiB", flush=True)

    sampler = make_sampler(temp=0.0)

    for eval_spec, out_str in zip(args.eval_sets, args.outs):
        parts = eval_spec.split(":")
        eval_set = parts[0]
        sample = int(parts[1]) if len(parts) > 1 and parts[1] else 0
        max_toks = int(parts[2]) if len(parts) > 2 and parts[2] else args.max_tokens
        cases = [json.loads(l) for l in Path(eval_set).open() if l.strip()]
        if sample and sample < len(cases):
            cases = random.Random(0).sample(cases, sample)
        out_path = Path(out_str)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        t_all = time.time()
        print(f"=== Generating {len(cases)} cases (max_tok={max_toks}): {eval_set} -> {out_str} ===", flush=True)
        with out_path.open("w") as f:
            for i, c in enumerate(cases, 1):
                sql_str = c.get("sql") or (c.get("case") or {}).get("sql", "")
                msgs = [
                    {"role": "system", "content": SYSTEM},
                    {"role": "user", "content": f"Convert SQL to PySpark:\n```sql\n{sql_str}\n```"},
                ]
                prompt = tok.apply_chat_template(
                    msgs, tokenize=False, add_generation_prompt=True, enable_thinking=False
                )
                t0 = time.time()
                reply = generate(
                    model, tok, prompt, max_tokens=max_toks, sampler=sampler, verbose=False
                )
                dt = time.time() - t0
                rec = {"id": c.get("id", f"case_{i}"), "sql": sql_str, "reply": reply, "sec": round(dt, 2)}
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                f.flush()
                if i % 10 == 0 or i == len(cases):
                    print(f"  [{i}/{len(cases)}] {rec['id']} ({dt:.1f}s) | total {time.time() - t_all:.0f}s", flush=True)
        print(f"Done {eval_set}: {len(cases)} cases in {time.time() - t_all:.1f}s | peak {mx.get_peak_memory()/2**30:.2f} GiB", flush=True)


if __name__ == "__main__":
    main()
