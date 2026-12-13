"""Chunked (WY-form) Gated DeltaNet in MLX ops for Qwen4-35B-A3B LoRA training.

mlx-lm's recurrent.gated_delta_update falls back to a sequential Python loop over T tokens when
use_kernel=False (self.training=True), which explodes activation memory and risks GPU watchdog
timeouts on long sequences. This replaces qwen4_exp.layers.gated_delta_update in training mode
(use_kernel=False, mask=None, lower_bound=None, not allow_neg_eigval) with the chunked WY-form
matrix recurrence (CHUNK=64), leaving inference completely unchanged.
"""
from __future__ import annotations

import mlx.core as mx
import mlx.nn as nn
from mlx_lm.layers import recurrent as rec
from mlx_lm.models.qwen4_exp import layers as q4_layers

CHUNK = 64


def _unit_lower_inv(m):
    """Inverse of unit lower-triangular matrices [..., n, n] (n a power of 2)."""
    n = m.shape[-1]
    if n == 1:
        return mx.ones_like(m)
    h = n // 2
    a_inv = _unit_lower_inv(m[..., :h, :h])
    b_inv = _unit_lower_inv(m[..., h:, h:])
    c = -(b_inv @ m[..., h:, :h] @ a_inv)
    top = mx.concatenate([a_inv, mx.zeros_like(m[..., :h, h:])], axis=-1)
    bottom = mx.concatenate([c, b_inv], axis=-1)
    return mx.concatenate([top, bottom], axis=-2)


def chunk_gated_delta(q, k, v, log_g, beta, state=None):
    B, T, Hk, Dk = q.shape
    Hv, Dv = v.shape[-2:]
    if Hv // Hk > 1:
        q = mx.repeat(q, Hv // Hk, -2)
        k = mx.repeat(k, Hv // Hk, -2)
    out_dtype = q.dtype
    C = CHUNK
    pad = (C - T % C) % C
    q, k, v = (
        mx.pad(x.astype(mx.float32), [(0, 0), (0, pad), (0, 0), (0, 0)]).transpose(0, 2, 1, 3)
        for x in (q, k, v)
    )
    beta, log_g = (
        mx.pad(x.astype(mx.float32), [(0, 0), (0, pad), (0, 0)]).transpose(0, 2, 1)
        for x in (beta, log_g)
    )
    N = (T + pad) // C
    q, k, v = (x.reshape(B, Hv, N, C, -1) for x in (q, k, v))
    beta, log_g = (x.reshape(B, Hv, N, C) for x in (beta, log_g))
    k_beta = k * beta[..., None]
    v_beta = v * beta[..., None]

    gc = mx.cumsum(log_g, axis=-1)
    tril = mx.tril(mx.ones((C, C), dtype=mx.bool_))
    strict = mx.tril(mx.ones((C, C), dtype=mx.bool_), k=-1)
    decay = mx.where(tril, mx.exp(mx.where(tril, gc[..., :, None] - gc[..., None, :], 0.0)), 0.0)
    lower = mx.where(strict, (k_beta @ k.swapaxes(-1, -2)) * decay, 0.0)
    w = _unit_lower_inv(lower + mx.eye(C))
    u = w @ v_beta
    k_cum = w @ (k_beta * mx.exp(gc)[..., None])

    s = (
        mx.zeros((B, Hv, Dk, Dv), dtype=mx.float32)
        if state is None
        else state.astype(mx.float32).swapaxes(-1, -2)
    )
    ys = []
    for i in range(N):
        qi, ki, gi = q[:, :, i], k[:, :, i], gc[:, :, i]
        attn = mx.where(tril, (qi @ ki.swapaxes(-1, -2)) * decay[:, :, i], 0.0)
        v_new = u[:, :, i] - k_cum[:, :, i] @ s
        ys.append((qi * mx.exp(gi)[..., None]) @ s + attn @ v_new)
        g_last = gi[..., -1:]
        s = s * mx.exp(g_last)[..., None] + (
            ki * mx.exp(g_last - gi)[..., None]
        ).swapaxes(-1, -2) @ v_new
    y = mx.stack(ys, axis=2).reshape(B, Hv, N * C, Dv)[:, :, :T].transpose(0, 2, 1, 3)
    return y.astype(out_dtype), s.swapaxes(-1, -2)


def gated_delta_update(
    q,
    k,
    v,
    a,
    b,
    A_log,
    dt_bias,
    state=None,
    mask=None,
    *,
    use_kernel: bool = True,
    lower_bound: float | None = None,
    allow_neg_eigval: bool = False,
):
    if use_kernel or mask is not None or lower_bound is not None or allow_neg_eigval:
        return rec.gated_delta_update(
            q,
            k,
            v,
            a,
            b,
            A_log,
            dt_bias,
            state=state,
            mask=mask,
            use_kernel=use_kernel,
            lower_bound=lower_bound,
            allow_neg_eigval=allow_neg_eigval,
        )
    beta = mx.sigmoid(b)
    log_g = -mx.exp(A_log.astype(mx.float32)) * nn.softplus(a + dt_bias)
    return chunk_gated_delta(q, k, v, log_g, beta, state)


def install():
    q4_layers.gated_delta_update = gated_delta_update


def check(T=150, seed=0):
    mx.random.seed(seed)
    B, Hk, Hv, D = 1, 16, 32, 128
    q, k = rec.normalize_qk(
        mx.random.normal((B, T, Hk, D)).astype(mx.bfloat16),
        mx.random.normal((B, T, Hk, D)).astype(mx.bfloat16),
        inv_scale=D**-0.5,
        eps=1e-6,
    )
    v = mx.random.normal((B, T, Hv, D)).astype(mx.bfloat16)
    a = mx.random.normal((B, T, Hv)).astype(mx.bfloat16)
    b = mx.random.normal((B, T, Hv)).astype(mx.bfloat16)
    A_log = mx.random.normal((Hv,)) * 0.5
    dt_bias = mx.random.normal((Hv,)) * 0.5
    w = mx.random.normal((B, T, Hv, D))

    def loss(fn):
        def f(q, k, v, a, b):
            y, st = fn(q, k, v, a=a, b=b, A_log=A_log, dt_bias=dt_bias, state=None, mask=None, use_kernel=False)
            return (y.astype(mx.float32) * w).sum() + st.sum()
        return f

    ref_val, ref_g = mx.value_and_grad(loss(rec.gated_delta_update), argnums=(0, 1, 2, 3, 4))(q, k, v, a, b)
    new_val, new_g = mx.value_and_grad(loss(gated_delta_update), argnums=(0, 1, 2, 3, 4))(q, k, v, a, b)
    print(f"loss ref {ref_val.item():.4f}  chunked {new_val.item():.4f}")
    for name, r, n in zip("qkvab", ref_g, new_g):
        r, n = r.astype(mx.float32), n.astype(mx.float32)
        rel = (mx.abs(r - n).max() / (mx.abs(r).max() + 1e-12)).item()
        print(f"  grad {name}: max rel diff {rel:.2e}")


if __name__ == "__main__":
    check()
