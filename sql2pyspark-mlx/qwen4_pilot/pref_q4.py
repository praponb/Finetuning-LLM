"""Schema-anchored ORPO preference trainer for Qwen4-35B-A3B-4bit-text on a 32 GB Mac mini.

Port of qwen35_pilot/pref_q35.py to Qwen4-35B-A3B with:
  1. Lazy model loading + zero-GPU-VRAM CPU-mmap PLE (ple_mmap.install_mmap_ple):
     keeps the 10.72 GiB layer-1 n-gram table off GPU memory (active weights 18.39 GiB).
  2. Chunked WY-form Gated DeltaNet (gd_chunked_q4) + chunked 248k-vocab CE loss (chunked_loss_q4).
  3. Safe DecoderLayer grad_checkpoint (closes over integer ids/masks, detaches frozen early layers).
  4. Non-thinking chat template rendering (enable_thinking=False).
  5. Exact two-pass chain-rule ORPO gradient decomposition:
       L(n_c, n_r) = n_c - lam * log_sigmoid(logodds(n_c) - logodds(n_r))
     Instead of holding BOTH chosen and rejected activation checkpoints in GPU memory at once,
     we compute scalar (n_c, n_r) forward-only, get exact scalar partials (w_c, w_r) = dL/d(n_c, n_r),
     then run backward on chosen (scaled by w_c) and backward on rejected (scaled by w_r) sequentially.
     Mathematically identical to joint ORPO backprop, with peak GPU memory identical to plain SFT!

Usage (from sql2pyspark-mlx/):
  HF_HUB_OFFLINE=1 .venv-qwen4/bin/python -u qwen4_pilot/pref_q4.py \
    --resume-adapter-dir qwen4_pilot/adapters_v2_4bit \
    --out qwen4_pilot/adapters_v3_orpo_4bit \
    --data qwen4_pilot/data_orpo \
    --replay qwen4_pilot/data_orpo/replay.jsonl
"""
from __future__ import annotations

import argparse
import json
import math
import os
import random
import re
import sys
import time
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
import mlx.nn as nn  # noqa: E402
import mlx.optimizers as optim  # noqa: E402
import numpy as np  # noqa: E402
from mlx.utils import tree_flatten, tree_map  # noqa: E402
from mlx_lm import load  # noqa: E402
from mlx_lm.models.qwen4_exp import layers as q4_layers  # noqa: E402
from mlx_lm.tuner.utils import linear_to_lora_layers  # noqa: E402


def apply_safe_q4_grad_checkpoint():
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


def encode(tok, messages, answer, max_tokens, mmap_lookup):
    full = tok.apply_chat_template(
        messages + [{"role": "assistant", "content": answer}],
        enable_thinking=False,
        return_dict=False,
    )
    off = len(
        tok.apply_chat_template(
            messages,
            add_generation_prompt=True,
            enable_thinking=False,
            return_dict=False,
        )
    )
    if len(full) > max_tokens or off >= len(full):
        return None
    pad = min(1 + 32 * ((len(full) + 31) // 32), max_tokens)
    arr = full + [0] * (pad - len(full))
    batch_np = np.array([arr], dtype=np.int32)
    ple_emb = mmap_lookup.lookup(batch_np[:, :-1])
    return mx.array(batch_np), mx.array([[off, len(full)]]), ple_emb


def logodds(nll: mx.array) -> mx.array:
    logp = -nll
    return logp - mx.log1p(-mx.exp(mx.minimum(logp, -1e-6)))


def orpo_scalar_loss(nll_c: mx.array, nll_r: mx.array, lam: float) -> mx.array:
    margin = logodds(nll_c) - logodds(nll_r)
    return nll_c - lam * nn.log_sigmoid(margin)


def orpo_weights(nll_c: mx.array, nll_r: mx.array, lam: float):
    """Exact float64 scalar ORPO loss and partials (dL/dnll_c, dL/dnll_r, margin).

    For o(n) = -n - log(1 - exp(-n)) = -n - log(-expm1(-n)):
      do/dn = -1 / (1 - exp(-n)) = 1 / expm1(-n)
      L = n_c - lam * log_sigmoid(o_c - o_r)
      dL/dn_c = 1 + lam * sigmoid(-(o_c - o_r)) / (1 - exp(-n_c))
      dL/dn_r =   - lam * sigmoid(-(o_c - o_r)) / (1 - exp(-n_r))
    """
    nc = max(float(nll_c.item()), 1e-6)
    nr = max(float(nll_r.item()), 1e-6)
    denom_c = -math.expm1(-nc)
    denom_r = -math.expm1(-nr)
    oc = -nc - math.log(denom_c)
    or_ = -nr - math.log(denom_r)
    m = oc - or_
    # Numerically stable log_sigmoid(m) and sigmoid(-m)
    if m >= 0:
        log_sig = -math.log1p(math.exp(-m))
        sig_neg_m = math.exp(-m) / (1.0 + math.exp(-m))
    else:
        log_sig = m - math.log1p(math.exp(m))
        sig_neg_m = 1.0 / (1.0 + math.exp(m))
    loss_val = nc - lam * log_sig
    wc = 1.0 + lam * sig_neg_m / denom_c
    wr = -lam * sig_neg_m / denom_r
    return (
        mx.array(loss_val, dtype=mx.float32),
        mx.array(wc, dtype=mx.float32),
        mx.array(wr, dtype=mx.float32),
        mx.array(m, dtype=mx.float32),
    )


def self_test_chain_rule():
    """Verify two-pass chain-rule ORPO gradient matches joint backprop."""
    mx.random.seed(0)
    w = mx.random.normal((4, 4))
    xc = mx.random.normal((4,))
    xr = mx.random.normal((4,))
    lam = 0.1

    def f_nll(param, x):
        return mx.mean((param @ x) ** 2) + 0.2

    def joint(param):
        return orpo_scalar_loss(f_nll(param, xc), f_nll(param, xr), lam)

    l_ref, g_ref = mx.value_and_grad(joint)(w)

    nc, gc = mx.value_and_grad(f_nll)(w, xc)
    nr, gr = mx.value_and_grad(f_nll)(w, xr)
    l_two, wc, wr, _ = orpo_weights(nc, nr, lam)
    g_two = wc * gc + wr * gr

    diff_l = mx.abs(l_ref - l_two).item()
    rel_g = (mx.abs(g_ref - g_two).max() / (mx.abs(g_ref).max() + 1e-12)).item()
    print(f"[self-test] loss diff={diff_l:.2e}, max rel grad diff={rel_g:.2e}")
    assert diff_l < 1e-5 and rel_g < 1e-3


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--base", default="mlx-community/Qwen4-35B-A3B-4bit-text")
    ap.add_argument("--resume-adapter-dir")
    ap.add_argument("--out")
    ap.add_argument("--data")
    ap.add_argument("--replay")
    ap.add_argument("--replay-ratio", type=float, default=2.5)
    ap.add_argument("--epochs", type=int, default=2)
    ap.add_argument("--max-iters", type=int, default=1600)
    ap.add_argument("--lam", type=float, default=0.1)
    ap.add_argument("--lr", type=float, default=3e-6)
    ap.add_argument("--lr-end", type=float, default=3e-7)
    ap.add_argument("--warmup", type=int, default=20, help="optimizer updates")
    ap.add_argument("--grad-accum", type=int, default=4)
    ap.add_argument("--max-tokens", type=int, default=2400)
    ap.add_argument("--save-every", type=int, default=200)
    ap.add_argument("--eval-every", type=int, default=400)
    ap.add_argument("--report-every", type=int, default=25)
    ap.add_argument("--seed", type=int, default=57)
    ap.add_argument("--limit-pairs", type=int, default=0)
    a = ap.parse_args()

    if a.self_test:
        self_test_chain_rule()
        return

    assert a.resume_adapter_dir and a.out and a.data and a.replay

    mx.set_cache_limit(int(os.environ.get("Q4_CACHE_MB", "256")) << 20)
    mx.set_memory_limit(int(float(os.environ.get("Q4_MEM_GB", "24.5")) * (1 << 30)))

    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    cfg = json.loads((Path(a.resume_adapter_dir) / "adapter_config.json").read_text())
    rd = lambda p: [json.loads(x) for x in Path(p).read_text().splitlines() if x.strip()]
    pref_tr = rd(Path(a.data) / "pref_train.jsonl")
    pref_va = rd(Path(a.data) / "pref_valid.jsonl")
    if a.limit_pairs:
        pref_tr = pref_tr[: a.limit_pairs]

    rng = random.Random(a.seed)
    replay_all = rd(a.replay)
    n_pref_total = a.epochs * len(pref_tr)
    n_replay = int(len(pref_tr) * a.replay_ratio)
    n_replay = max(0, min(n_replay, a.max_iters - n_pref_total, len(replay_all)))
    items = [("pref", i) for _ in range(a.epochs) for i in range(len(pref_tr))]
    items += [("sft", i) for i in rng.sample(range(len(replay_all)), n_replay)]
    rng.shuffle(items)
    items = items[: a.max_iters]
    total, n_updates = len(items), math.ceil(len(items) / a.grad_accum)

    cks = sorted(
        (int(m.group(1)), p)
        for p in out.glob("*_adapters.safetensors")
        if (m := re.match(r"(\d+)_adapters", p.name))
    )
    start = cks[-1][0] if cks else 0

    model, tok = load(a.base, lazy=True)
    mmap_lookup, ple_idx = install_mmap_ple(model, a.base)
    model._q4_ple_layer = model.layers[ple_idx].ple
    model.freeze()
    linear_to_lora_layers(model, cfg["num_layers"], cfg["lora_parameters"])
    src = cks[-1][1] if cks else Path(a.resume_adapter_dir) / "adapters.safetensors"
    model.load_weights(str(src), strict=False)
    mx.eval(model.parameters())
    mx.reset_peak_memory()

    print(
        f"[pref_q4] active GPU mem: {mx.get_active_memory() / 2**30:.2f} GiB | "
        f"{total} micro-batches ({sum(k == 'pref' for k, _ in items)} pref, "
        f"{sum(k == 'sft' for k, _ in items)} replay), {n_updates} updates; start={start} from {src}",
        flush=True,
    )
    new_cfg = dict(cfg) | {
        "adapter_path": str(out),
        "resume_adapter_file": str(src),
        "pref": vars(a),
    }
    (out / "adapter_config.json").write_text(json.dumps(new_cfg, indent=4))
    apply_safe_q4_grad_checkpoint()

    def sched(u):
        if u < a.warmup:
            return a.lr * (u + 1) / max(a.warmup, 1)
        t = min(1.0, (u - a.warmup) / max(1, n_updates - a.warmup))
        return a.lr_end + 0.5 * (a.lr - a.lr_end) * (1 + math.cos(math.pi * t))

    opt = optim.AdamW(learning_rate=sched(start // a.grad_accum))

    def nll_only(m, b, l, pe):
        nll, _ = chunked_loss_q4(m, b, l, pe)
        return nll

    vg_nll = nn.value_and_grad(model, nll_only)

    def evaluate():
        model.eval()
        acc = n = 0
        s_nll = s_m = 0.0
        for p in pref_va:
            c = encode(tok, p["messages"], p["chosen"], a.max_tokens, mmap_lookup)
            r = encode(tok, p["messages"], p["rejected"], a.max_tokens, mmap_lookup)
            if not c or not r:
                continue
            nc = nll_only(model, *c)
            nr = nll_only(model, *r)
            mx.eval(nc, nr)
            m = logodds(nc) - logodds(nr)
            mx.eval(m)
            n += 1
            s_nll += nc.item()
            s_m += m.item()
            acc += int(nc.item() < nr.item())
        mx.clear_cache()
        model.train()
        return {
            "pairs": n,
            "nll_chosen": round(s_nll / max(n, 1), 4),
            "margin": round(s_m / max(n, 1), 4),
            "acc": round(acc / max(n, 1), 4),
        }

    if start == 0:
        print(f"[pref_q4] val at 0: {evaluate()}", flush=True)

    model.train()
    grad, t0, stats, skipped = None, time.time(), [], 0
    for it in range(start, total):
        kind, i = items[it]
        if kind == "pref":
            p = pref_tr[i]
            c = encode(tok, p["messages"], p["chosen"], a.max_tokens, mmap_lookup)
            r = encode(tok, p["messages"], p["rejected"], a.max_tokens, mmap_lookup)
            if not c or not r:
                skipped += 1
                continue
            # Pass 1: forward + backward on chosen only (holds 1 activation graph)
            nc, gc = vg_nll(model, *c)
            mx.eval(nc, gc)
            mx.clear_cache()

            # Pass 2: forward + backward on rejected only (gc is only ~34 MB for 8.47M LoRA params)
            nr, gr = vg_nll(model, *r)
            mx.eval(nr, gr)
            mx.clear_cache()

            # Exact chain-rule combination: dL/dtheta = (dL/dnc)*gc + (dL/dnr)*gr
            loss_val, wc, wr, _ = orpo_weights(mx.stop_gradient(nc), mx.stop_gradient(nr), a.lam)
            g = tree_map(lambda u, v: u * wc + v * wr, gc, gr)
            mx.eval(loss_val, g)
            del gc, gr
            mx.clear_cache()
            loss = loss_val
        else:
            x = replay_all[i]["messages"]
            e = encode(tok, x[:-1], x[-1]["content"], a.max_tokens, mmap_lookup)
            if not e:
                skipped += 1
                continue
            loss, g = vg_nll(model, *e)
            mx.eval(loss, g)
            mx.clear_cache()

        grad = g if grad is None else tree_map(lambda u, v: u + v, grad, g)
        if (it + 1) % a.grad_accum == 0 or it + 1 == total:
            opt.learning_rate = sched(it // a.grad_accum)
            opt.update(model, tree_map(lambda u: u / a.grad_accum, grad))
            grad = None
        mx.eval(model.parameters(), opt.state, loss, *([grad] if grad is not None else []))
        if mx.get_cache_memory() > (256 << 20):
            mx.clear_cache()
        stats.append((kind, loss.item()))

        if (it + 1) % a.report_every == 0:
            pl = [v for k, v in stats if k == "pref"]
            sl = [v for k, v in stats if k == "sft"]
            print(
                f"[pref_q4] iter {it + 1}/{total}: pref loss {sum(pl) / max(len(pl), 1):.4f} ({len(pl)}), "
                f"replay loss {sum(sl) / max(len(sl), 1):.4f} ({len(sl)}), lr {opt.learning_rate.item():.2e}, "
                f"{(time.time() - t0) / len(stats):.1f} s/it, peak {mx.get_peak_memory() / 2**30:.2f} GiB, "
                f"skipped {skipped}",
                flush=True,
            )
            stats = []
            t0 = time.time()

        if (it + 1) % a.save_every == 0 or it + 1 == total:
            w = dict(tree_flatten(model.trainable_parameters()))
            mx.save_safetensors(str(out / f"{it + 1:07d}_adapters.safetensors"), w)
            mx.save_safetensors(str(out / "adapters.safetensors"), w)

        if (it + 1) % a.eval_every == 0 and it + 1 != total:
            print(f"[pref_q4] val at {it + 1}: {evaluate()}", flush=True)

    print(f"[pref_q4] val at end: {evaluate()}", flush=True)
    print(f"[pref_q4] peak GPU mem: {mx.get_peak_memory() / 2**30:.2f} GiB", flush=True)
    print("[pref_q4] finished", flush=True)


if __name__ == "__main__":
    main()
