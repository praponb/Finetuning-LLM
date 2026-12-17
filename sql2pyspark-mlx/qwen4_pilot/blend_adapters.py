"""Linearly blend two same-shape Qwen4 LoRA adapters: out = (1 - w) * A + w * B.

Both adapters must share the same rank / layer keys (e.g., consecutive rounds resumed from
the same rank-16 Qwen4-35B-A3B LoRA). Writes adapters.safetensors + adapter_config.json.

Usage:
  sql2pyspark-mlx/.venv-qwen4/bin/python sql2pyspark-mlx/qwen4_pilot/blend_adapters.py \
    --a sql2pyspark-mlx/qwen4_pilot/adapters_v2_4bit \
    --b sql2pyspark-mlx/qwen4_pilot/adapters_v3_orpo_4bit \
    --w 0.5 --out sql2pyspark-mlx/qwen4_pilot/adapters_blend_w50
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import mlx.core as mx


def blend(dir_a: Path, dir_b: Path, w: float, out_dir: Path) -> Path:
    wa = mx.load(str(dir_a / "adapters.safetensors"))
    wb = mx.load(str(dir_b / "adapters.safetensors"))
    assert set(wa.keys()) == set(wb.keys()), "Adapter key mismatch"
    out_w = {}
    for k in wa:
        a = wa[k].astype(mx.float32)
        b = wb[k].astype(mx.float32)
        out_w[k] = ((1.0 - w) * a + w * b).astype(wa[k].dtype)
    out_dir.mkdir(parents=True, exist_ok=True)
    mx.save_safetensors(str(out_dir / "adapters.safetensors"), out_w)
    cfg = json.loads((dir_b / "adapter_config.json").read_text())
    cfg["adapter_path"] = str(out_dir)
    cfg["blend"] = {"a": str(dir_a), "b": str(dir_b), "w": w}
    (out_dir / "adapter_config.json").write_text(json.dumps(cfg, indent=4))
    return out_dir


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--a", required=True)
    ap.add_argument("--b", required=True)
    ap.add_argument("--w", type=float, required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    blend(Path(args.a), Path(args.b), args.w, Path(args.out))
    print(f"Blended (1-{args.w})*{args.a} + {args.w}*{args.b} -> {args.out}")


if __name__ == "__main__":
    main()
