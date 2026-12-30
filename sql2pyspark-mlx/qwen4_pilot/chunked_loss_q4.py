"""Memory-bounded chunked cross-entropy loss for Qwen4 (248k vocabulary) LoRA training.

Also accepts optional precomputed ple_emb (from CPU-mmap NGramEmbedding lookup) and injects
it into the model's PLE layer for the duration of the forward pass so @mx.compile traces it
as a regular array input while keeping the 8.35 GiB n-gram tables completely off GPU memory.
"""
from __future__ import annotations

import mlx.core as mx
import mlx.nn as nn

CHUNK = 128


def chunked_loss_q4(model, batch, lengths, ple_emb=None):
    inputs = batch[:, :-1]
    targets = batch[:, 1:]
    head = (
        model.model.embed_tokens.as_linear
        if model.args.text.tie_word_embeddings
        else model.lm_head
    )

    ple_layer = getattr(model, "_q4_ple_layer", None)
    if ple_layer is not None and ple_emb is not None:
        ple_layer._precomputed_emb = ple_emb
    try:
        h = model.model(inputs)
    finally:
        if ple_layer is not None:
            ple_layer._precomputed_emb = None

    steps = mx.arange(1, targets.shape[1] + 1)
    mask = mx.logical_and(steps >= lengths[:, 0:1], steps <= lengths[:, 1:])

    def piece(t_c, m_c):
        return mx.checkpoint(
            lambda h_c: (nn.losses.cross_entropy(head(h_c), t_c) * m_c)
            .astype(mx.float32)
            .sum()
        )

    total = mx.array(0.0)
    for c in range(0, targets.shape[1], CHUNK):
        total = total + piece(
            targets[:, c : c + CHUNK], mask[:, c : c + CHUNK]
        )(h[:, c : c + CHUNK])
    ntoks = mask.sum()
    return total / ntoks, ntoks
