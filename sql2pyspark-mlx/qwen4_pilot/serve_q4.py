"""OpenAI-compatible MLX server for Qwen4-35B-A3B-4bit-text + LoRA adapter on a 32 GB Mac mini.

Hooks mlx_lm.server.load with lazy=True + ple_mmap.install_mmap_ple so the 10.72 GiB layer-1
n-gram table stays memory-mapped on disk (active GPU memory ~18.4 GiB instead of 29.11 GiB),
leaving Ollama (127.0.0.1:11434) untouched. Also preserves --adapter-path whether clients
pass "default_model" or the full model repo ID in the OpenAI request body.

Usage (from repo root):
  HF_HUB_OFFLINE=1 sql2pyspark-mlx/.venv-qwen4/bin/python sql2pyspark-mlx/qwen4_pilot/serve_q4.py \
    --model mlx-community/Qwen4-35B-A3B-4bit-text \
    --adapter-path sql2pyspark-mlx/qwen4_pilot/adapters_v3_orpo_4bit \
    --host 127.0.0.1 --port 11435 --chat-template-args '{"enable_thinking": false}'
"""
from __future__ import annotations

import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import mlx.core as mx  # noqa: E402
import mlx_lm.server as srv  # noqa: E402
from ple_mmap import install_mmap_ple  # noqa: E402

_orig_load = srv.load
_DEFAULT_ADAPTER: str | None = None
for i, arg in enumerate(sys.argv):
    if arg == "--adapter-path" and i + 1 < len(sys.argv):
        _DEFAULT_ADAPTER = sys.argv[i + 1]
    elif arg.startswith("--adapter-path="):
        _DEFAULT_ADAPTER = arg.split("=", 1)[1]


def _load_with_mmap_ple(path_or_hf_repo, *args, **kwargs):
    kwargs["lazy"] = True
    if not kwargs.get("adapter_path") and _DEFAULT_ADAPTER:
        kwargs["adapter_path"] = _DEFAULT_ADAPTER
    res = _orig_load(path_or_hf_repo, *args, **kwargs)
    model = res[0]
    if getattr(model, "model_type", None) in ("qwen4_moe", "qwen4_exp"):
        install_mmap_ple(model, path_or_hf_repo)
        mx.eval(model.parameters())
        print(
            f"[serve_q4] Loaded {path_or_hf_repo} (adapter={kwargs.get('adapter_path')}) "
            f"with CPU-mmap PLE | active GPU mem: {mx.get_active_memory() / 2**30:.2f} GiB",
            flush=True,
        )
    else:
        mx.eval(model.parameters())
    return res


srv.load = _load_with_mmap_ple

if __name__ == "__main__":
    srv.main()
