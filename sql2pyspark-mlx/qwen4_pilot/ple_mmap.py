"""Zero-GPU-VRAM memory-mapped lookup for Qwen4's 20.5B Per-Layer N-gram Embedding (PLE).

Supports BOTH:
  - Training (@mx.compile): precomputed [B, T, 2048] embeddings injected via _precomputed_emb.
  - Inference (prefill + cached single-token decode): direct lookup_with_cache(ids, cache).
  - Lazy loading: when the model is loaded with mlx_lm.load(..., lazy=True), calling
    install_mmap_ple(model, model_id) evicts the 16 ngram_embedding tables BEFORE
    mx.eval(model.parameters()), so the 8.35 GiB (3-bit) or ~10.7 GiB (4-bit) n-gram tables
    NEVER enter Metal GPU memory at all.
"""
from __future__ import annotations

import gc
import json
import math
import struct
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import mlx.core as mx
import numpy as np
from huggingface_hub import hf_hub_download
from mlx_lm.models.qwen4_exp import layers as q4_layers


def _open_safetensors_memmap(shard_path: Path, key: str):
    """Return a zero-copy numpy.memmap view of a tensor inside a safetensors file."""
    with shard_path.open("rb") as f:
        header_len = struct.unpack("<Q", f.read(8))[0]
        header = json.loads(f.read(header_len))
    info = header[key]
    data_start = 8 + header_len + info["data_offsets"][0]
    shape = tuple(info["shape"])
    dtype_map = {
        "U32": np.uint32,
        "BF16": np.uint16,  # raw bfloat16 bits -> viewed as mx.bfloat16 on MLX side
        "F16": np.float16,
        "F32": np.float32,
    }
    np_dtype = dtype_map[info["dtype"]]
    return np.memmap(shard_path, dtype=np_dtype, mode="r", offset=data_start, shape=shape)


class MmapNGramLookup:
    """Bit-for-bit equivalent CPU-mmap replacement for qwen4_exp NGramEmbedding."""

    def __init__(self, model_id_or_path: str, ple_embedding_module, layer_idx: int = 1):
        model_dir = Path(model_id_or_path)
        if not model_dir.exists():
            model_dir = Path(
                hf_hub_download(model_id_or_path, "config.json", local_files_only=True)
            ).parent
        cfg = json.loads((model_dir / "config.json").read_text())
        qcfg = cfg.get("quantization") or cfg.get("quantization_config") or {}
        self.bits = int(qcfg.get("bits", 3))
        self.group_size = int(qcfg.get("group_size", 64))
        self.mode = qcfg.get("mode", "affine")

        self.ngram_size = int(ple_embedding_module.ngram_size)
        self.heads_per_ngram = int(ple_embedding_module.heads_per_ngram)
        self.ngram_heads = int(ple_embedding_module.ngram_heads)
        self.eos_token_id = int(ple_embedding_module.eos_token_id)
        self.mults = np.array(ple_embedding_module._mults.tolist(), dtype=np.int64)
        self.sizes = np.array(ple_embedding_module._sizes.tolist(), dtype=np.int64)

        idx = json.loads((model_dir / "model.safetensors.index.json").read_text())
        wmap = idx["weight_map"]
        prefix = f"model.layers.{layer_idx}.ple.ple_embedding.ngram_embedding"
        self.tables = []
        for h in range(self.ngram_heads):
            wk = f"{prefix}.{h}.weight"
            sk = f"{prefix}.{h}.scales"
            bk = f"{prefix}.{h}.biases"
            w_mm = _open_safetensors_memmap(model_dir / wmap[wk], wk)
            s_mm = _open_safetensors_memmap(model_dir / wmap[sk], sk)
            b_mm = _open_safetensors_memmap(model_dir / wmap[bk], bk)
            self.tables.append((w_mm, s_mm, b_mm))
        self._pool = ThreadPoolExecutor(max_workers=8)

    def _gather_one(self, args):
        h, r = args
        w_mm, s_mm, b_mm = self.tables[h]
        return (
            np.ascontiguousarray(w_mm[r]),
            np.ascontiguousarray(s_mm[r]),
            np.ascontiguousarray(b_mm[r]),
        )

    def _lookup_from_history(self, history: np.ndarray, T: int) -> mx.array:
        n, eos = self.ngram_size, self.eos_token_id
        tokens = [history[:, n - 1 :], history[:, n - 2 : n - 2 + T]]
        for s in range(2, n):
            older = history[:, n - 1 - s : n - 1 - s + T]
            tokens.append(np.where(tokens[-1] == eos, eos, older))

        mixed = tokens[0] * self.mults[0]
        row_parts = []
        for s in range(1, n):
            mixed = np.bitwise_xor(mixed, tokens[s] * self.mults[s])
            lo = (s - 1) * self.heads_per_ngram
            sz = self.sizes[lo : lo + self.heads_per_ngram]
            row_parts.append(np.remainder(mixed[..., None], sz))
        rows = np.concatenate(row_parts, axis=-1)  # [B, T, ngram_heads]

        if T <= 4:
            # Avoid thread-pool dispatch overhead for single-token decoding
            gathered = [
                self._gather_one((h, rows[..., h])) for h in range(self.ngram_heads)
            ]
        else:
            gathered = list(
                self._pool.map(
                    self._gather_one, [(h, rows[..., h]) for h in range(self.ngram_heads)]
                )
            )
        chunks = []
        for w_np, s_np, b_np in gathered:
            w = mx.array(w_np)
            sc = mx.array(s_np).view(mx.bfloat16)
            bi = mx.array(b_np).view(mx.bfloat16)
            chunks.append(
                mx.dequantize(
                    w, sc, bi, group_size=self.group_size, bits=self.bits, mode=self.mode
                )
            )
        out = mx.concatenate(chunks, axis=-1)
        mx.eval(out)
        return out

    def lookup(self, ids_np: np.ndarray) -> mx.array:
        """Compute exact [B, T, ple_embed_dim] bfloat16 embeddings without cache (training)."""
        ids = np.asarray(ids_np, dtype=np.int64)
        B, T = ids.shape
        prev = np.full((B, self.ngram_size - 1), self.eos_token_id, dtype=np.int64)
        history = np.concatenate([prev, ids], axis=1)
        return self._lookup_from_history(history, T)

    def lookup_with_cache(self, ids_mx: mx.array, cache=None) -> mx.array:
        """Compute exact [B, T, ple_embed_dim] bfloat16 embeddings with ArraysCache (inference)."""
        n, eos = self.ngram_size, self.eos_token_id
        ids = np.asarray(ids_mx, dtype=np.int64)
        B, T = ids.shape
        if cache is not None and cache[3] is not None:
            prev = np.asarray(cache[3], dtype=np.int64) ^ eos
        else:
            prev = np.full((B, n - 1), eos, dtype=np.int64)
        history = np.concatenate([prev, ids], axis=1)
        if cache is not None:
            # Mirror q4_layers._keep_last(history, n=n-1, lengths=cache.lengths) ^ eos
            lengths = getattr(cache, "lengths", None)
            if lengths is None:
                kept = history[:, -(n - 1) :]
            else:
                # Batching with variable lengths
                lens = np.asarray(lengths, dtype=np.int64)
                kept = np.stack(
                    [history[b, lens[b] : lens[b] + (n - 1)] for b in range(B)], axis=0
                )
            cache[3] = mx.array(kept ^ eos, dtype=ids_mx.dtype)
        return self._lookup_from_history(history, T)


def _ple_call_mmap(self, hidden, ids, cache=None, *, mask=None):
    emb = getattr(self, "_precomputed_emb", None)
    if emb is None:
        if mask is not None:
            ids = mx.where(mask, ids, self.ple_embedding.eos_token_id)
        mmap_lookup = getattr(self, "_mmap_lookup", None)
        if mmap_lookup is not None:
            emb = mmap_lookup.lookup_with_cache(ids, cache)
        else:
            emb = self.ple_embedding(ids, cache)

    key = self.norm_key(self.key_proj(emb))
    key = key.reshape(*key.shape[:-1], self.hc, self.d)
    value = self.value_proj(emb)
    query = self.norm_query(hidden)
    query = query.reshape(*query.shape[:-1], self.hc, self.d)

    gate = (key * query).sum(axis=-1, keepdims=True) / math.sqrt(self.d)
    gate = mx.sqrt(mx.maximum(mx.abs(gate), 1e-6)) * mx.sign(gate)
    gated = mx.sigmoid(gate) * value[..., None, :]
    gated = gated.reshape(*gated.shape[:-2], -1)
    if mask is not None:
        gated = mx.where(mask[..., None], gated, 0)

    return gated + self._short_conv(self.norm_conv(gated), cache)


def install_mmap_ple(model, model_id_or_path: str) -> tuple[MmapNGramLookup, int]:
    """Attach MmapNGramLookup to the PLE layer, evict GPU ngram tables, and hook PLELayer."""
    if not getattr(q4_layers.PLELayer.__call__, "_q4_mmap_ple", False):
        _ple_call_mmap._q4_mmap_ple = True
        q4_layers.PLELayer.__call__ = _ple_call_mmap

    ple_layers = [(i, l) for i, l in enumerate(model.layers) if getattr(l, "ple", None) is not None]
    assert len(ple_layers) == 1, f"Expected 1 PLE layer, found {[i for i, _ in ple_layers]}"
    layer_idx, layer = ple_layers[0]
    mmap_lookup = MmapNGramLookup(model_id_or_path, layer.ple.ple_embedding, layer_idx=layer_idx)
    layer.ple._mmap_lookup = mmap_lookup
    # Free the 16 QuantizedEmbedding tables (~8.35 GiB 3-bit / ~10.7 GiB 4-bit) from Metal GPU
    layer.ple.ple_embedding.ngram_embedding = []
    gc.collect()
    mx.clear_cache()
    return mmap_lookup, layer_idx


# Backward-compatible alias
evict_ngram_from_model = install_mmap_ple


def check():
    """Verify bit-for-bit equality for BOTH prefill AND multi-step cached decode."""
    import time
    from mlx_lm import load
    from mlx_lm.models.cache import ArraysCache

    model_id = "mlx-community/Qwen4-35B-A3B-3bit-text"
    model, tok = load(model_id, lazy=True)

    ids_list = tok.encode("SELECT customer_id, SUM(amount) OVER (PARTITION BY region ORDER BY dt) FROM orders")
    # Reference: evaluate only layer 1's ple_embedding on prefill + 2 decode steps
    c_ref = ArraysCache(4)
    prefill_mx = mx.array([ids_list[:-2]], dtype=mx.int32)
    step1_mx = mx.array([[ids_list[-2]]], dtype=mx.int32)
    step2_mx = mx.array([[ids_list[-1]]], dtype=mx.int32)
    ref0 = model.layers[1].ple.ple_embedding(prefill_mx, c_ref)
    ref1 = model.layers[1].ple.ple_embedding(step1_mx, c_ref)
    ref2 = model.layers[1].ple.ple_embedding(step2_mx, c_ref)
    mx.eval(ref0, ref1, ref2)

    mmap_lookup, _ = install_mmap_ple(model, model_id)
    mx.eval(model.parameters())
    active_gib = mx.get_active_memory() / 2**30

    c_got = ArraysCache(4)
    got0 = mmap_lookup.lookup_with_cache(prefill_mx, c_got)
    t0 = time.perf_counter()
    got1 = mmap_lookup.lookup_with_cache(step1_mx, c_got)
    dt1_ms = (time.perf_counter() - t0) * 1000
    got2 = mmap_lookup.lookup_with_cache(step2_mx, c_got)

    d0 = mx.abs(ref0.astype(mx.float32) - got0.astype(mx.float32)).max().item()
    d1 = mx.abs(ref1.astype(mx.float32) - got1.astype(mx.float32)).max().item()
    d2 = mx.abs(ref2.astype(mx.float32) - got2.astype(mx.float32)).max().item()
    print(f"Lazy-loaded active GPU mem: {active_gib:.2f} GiB | 1-tok decode lookup: {dt1_ms:.2f} ms")
    print(f"max_abs_diff -> prefill: {d0:.6e}, decode1: {d1:.6e}, decode2: {d2:.6e}")
    assert d0 == 0.0 and d1 == 0.0 and d2 == 0.0, f"Mismatch! {(d0, d1, d2)}"


if __name__ == "__main__":
    check()
