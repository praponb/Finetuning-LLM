"""mlx_lm.lora launcher for Qwen4-35B-A3B (3-bit or 4-bit) on a 32 GB Mac mini.

Patches applied before calling mlx_lm.lora.main():
1. Lazy model loading (load(..., lazy=True)) + zero-GPU-VRAM CPU-mmap PLE (ple_mmap):
   evicts the 16 frozen ngram_embedding tables (~8.35 GiB in 3-bit / ~10.7 GiB in 4-bit)
   BEFORE mx.eval(model.parameters()), so they NEVER touch Metal GPU memory.
2. Chunked WY-form Gated DeltaNet (gd_chunked_q4) for training mode.
3. Chunked 248k-vocab lm_head + masked cross-entropy loss (chunked_loss_q4).
4. Non-thinking chat template rendering in ChatDataset (enable_thinking=False).
5. Safe gradient checkpointing for qwen4_exp.DecoderLayer: closes over non-differentiable
   keyword args (mask, conv_mask, cache, ids) and skips backward on completely frozen layers.
6. Safe memory/cache bounds (Q4_MEM_GB default 24.5, Q4_CACHE_MB default 512).

Usage (from sql2pyspark-mlx/):
  HF_HUB_OFFLINE=1 .venv-qwen4/bin/python -u qwen4_pilot/lora_q4.py -c qwen4_pilot/lora_pilot_4bit.yaml
"""
from __future__ import annotations

import functools
import os
import sys
from pathlib import Path

os.environ.pop("MLX_MAX_OPS_PER_BUFFER", None)
os.environ.pop("MLX_MAX_MB_PER_BUFFER", None)

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import gd_chunked_q4  # noqa: E402
from chunked_loss_q4 import chunked_loss_q4  # noqa: E402
from ple_mmap import install_mmap_ple  # noqa: E402

gd_chunked_q4.install()

import mlx.core as mx  # noqa: E402
import numpy as np  # noqa: E402
from mlx.utils import tree_flatten  # noqa: E402
import mlx_lm.lora as lora  # noqa: E402
from mlx_lm.models.qwen4_exp import layers as q4_layers  # noqa: E402
from mlx_lm.tuner import datasets as tuner_datasets  # noqa: E402
from mlx_lm.tuner import trainer as tuner_trainer  # noqa: E402


# 1. Load lazily so 4-bit ngram tables (~10.7 GiB) are NEVER evaluated into GPU memory
lora.load = functools.partial(lora.load, lazy=True)


# 4. Non-thinking ChatDataset rendering so training aligns with enable_thinking=False
def _nothink_process(self, d):
    messages = d[self.chat_key]
    tools = d.get("tools", None)
    tokens = self.tokenizer.apply_chat_template(
        messages,
        tools=tools,
        enable_thinking=False,
        return_dict=False,
    )
    if self.mask_prompt:
        add_generation_prompt = messages[-1].get("role") == "assistant"
        offset = len(
            self.tokenizer.apply_chat_template(
                messages[:-1],
                tools=tools,
                add_generation_prompt=add_generation_prompt,
                enable_thinking=False,
                return_dict=False,
            )
        )
        return (tokens, offset)
    return (tokens, 0)


tuner_datasets.ChatDataset.process = _nothink_process


# 5. Safe grad_checkpoint for Qwen4 DecoderLayer (close over ids/mask/conv_mask/cache;
#    skip backward graph completely for frozen layers)
_orig_grad_checkpoint = tuner_trainer.grad_checkpoint


def _safe_grad_checkpoint(layer):
    if not isinstance(layer, q4_layers.DecoderLayer):
        return _orig_grad_checkpoint(layer)

    fn = q4_layers.DecoderLayer.__call__
    if getattr(fn, "_q4_safe_ckpt", False):
        return

    def checkpointed_fn(self, h, *, mask, conv_mask, cache, ids):
        trainable = self.trainable_parameters()
        if not tree_flatten(trainable):
            return mx.stop_gradient(
                fn(self, h, mask=mask, conv_mask=conv_mask, cache=cache, ids=ids)
            )

        def inner_fn(params, h_in):
            self.update(params)
            return fn(self, h_in, mask=mask, conv_mask=conv_mask, cache=cache, ids=ids)

        return mx.checkpoint(inner_fn)(trainable, h)

    checkpointed_fn._q4_safe_ckpt = True
    q4_layers.DecoderLayer.__call__ = checkpointed_fn


tuner_trainer.grad_checkpoint = _safe_grad_checkpoint


# Wrap lora.train_model to evict ngram tables to CPU-mmap BEFORE evaluating backbone params
_orig_train_model = lora.train_model
_orig_iterate_batches = tuner_trainer.iterate_batches


def _train_model_with_ple_mmap(args, model, train_set, valid_set, training_callback=None):
    mmap_lookup, ple_idx = install_mmap_ple(model, args.model)
    model._q4_ple_layer = model.layers[ple_idx].ple
    mx.eval(model.parameters())
    mx.reset_peak_memory()
    print(
        f"[ple_mmap] Evicted layer-{ple_idx} ngram_embedding to CPU-mmap | "
        f"active GPU mem: {mx.get_active_memory() / 2**30:.2f} GiB",
        flush=True,
    )

    def _iterate_batches_with_ple(*b_args, **b_kwargs):
        for batch, lengths in _orig_iterate_batches(*b_args, **b_kwargs):
            ple_emb = mmap_lookup.lookup(np.asarray(batch[:, :-1]))
            yield batch, lengths, ple_emb

    lora.train = functools.partial(
        tuner_trainer.train,
        loss=chunked_loss_q4,
        iterate_batches=_iterate_batches_with_ple,
    )
    return _orig_train_model(args, model, train_set, valid_set, training_callback)


lora.train_model = _train_model_with_ple_mmap

# 6. Memory and cache bounds
mx.set_cache_limit(int(os.environ.get("Q4_CACHE_MB", "512")) << 20)
mx.set_memory_limit(int(float(os.environ.get("Q4_MEM_GB", "24.5")) * (1 << 30)))

lora.main()
print(
    f"Peak MLX memory: {mx.get_peak_memory() / 2**30:.2f} GiB "
    f"({mx.get_peak_memory() / 1e9:.2f} GB)",
    flush=True,
)
