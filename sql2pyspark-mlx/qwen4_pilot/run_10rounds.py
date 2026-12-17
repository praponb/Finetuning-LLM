"""Resumable, self-gating 10-round training campaign (r4 -> r13) for Qwen4-35B-A3B-4bit-text.

Starts from adapters_v3_orpo_4bit (which holds 516/537 on unseen suites, 78/100 dev_long,
143/150 test_fixed, 87/100 complex_v8, 26/30 star_probe) and runs 10 distinct, leak-free,
schema-anchored rounds (7 SFT + 3 on-policy ORPO self-play) with:
  - Per-round fast Spark gate (holdout 62, holdout_v4 25, star_probe 30, test_fixed 150,
    dev_short 100, schema_shift 200, dev_long_25 25 = 592 cases).
  - Automatic 50/50 adapter blending fallback if a round dips on the gate.
  - Full 11-suite (1,088-query) Spark evaluation at Midpoint (r8) and Final (r13 + blend sweep).
  - Live markdown scoreboard at qwen4_pilot/campaign_10r_scoreboard.md and resumable JSON state
    at qwen4_pilot/campaign_10r_state.json.
  - Keeps production Ollama (q9r6w32-q4) and .venv completely untouched.

Usage (from repo root):
  caffeinate -s -i /Users/praponb/GitHub/Finetuning-LLM/sql2pyspark-mlx/.venv-qwen4/bin/python -u \
    sql2pyspark-mlx/qwen4_pilot/run_10rounds.py [--stop-after r8]
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MLX = ROOT / "sql2pyspark-mlx"
Q4 = MLX / "qwen4_pilot"
P35 = MLX / "qwen35_pilot"
LOGS = Q4 / "logs_10r"
LOGS.mkdir(parents=True, exist_ok=True)

PY_Q4 = str(MLX / ".venv-qwen4/bin/python")
PY_SPARK = str(MLX / ".venv/bin/python")
MODEL = "mlx-community/Qwen4-35B-A3B-4bit-text"
STATE_PATH = Q4 / "campaign_10r_state.json"
BOARD_PATH = Q4 / "campaign_10r_scoreboard.md"

LORA_KEYS = [
    "self_attn.q_proj",
    "self_attn.k_proj",
    "self_attn.v_proj",
    "self_attn.o_proj",
    "linear_attn.in_proj_qkv",
    "linear_attn.in_proj_z",
    "linear_attn.in_proj_a",
    "linear_attn.in_proj_b",
    "linear_attn.out_proj",
    "mlp.shared_expert.gate_proj",
    "mlp.shared_expert.up_proj",
    "mlp.shared_expert.down_proj",
]

# 10-round curriculum specification (r4 -> r13)
ROUNDS = [
    {"id": "r4", "type": "sft", "data": "qwen4_pilot/data_r4", "iters": 2400, "lr": 2.0e-5, "lr_end": 2.0e-6, "warmup": 25, "seed": 204, "desc": "SFT: data_q9e deep Pass A + star_pool"},
    {"id": "r5", "type": "sft", "data": "qwen4_pilot/data_r5", "iters": 2400, "lr": 1.8e-5, "lr_end": 1.8e-6, "warmup": 25, "seed": 205, "desc": "SFT: data_q9h2 fixed long multi-CTE + nested_v20"},
    {"id": "r6", "type": "sft", "data": "qwen4_pilot/data_r6", "iters": 2400, "lr": 1.5e-5, "lr_end": 1.5e-6, "warmup": 25, "seed": 206, "desc": "SFT: hard complex (v8/v9/v16) + shift + v11..14 + star"},
    {"id": "r7", "type": "orpo", "pools": ["r5", "r6"], "max_iters": 1200, "lr": 6.0e-6, "lr_end": 6.0e-7, "seed": 207, "desc": "ORPO #1: on-policy r6 rollouts on q9r5 traps + q9r6 shift-train"},
    {"id": "r8", "type": "sft", "data": "qwen4_pilot/data_r8", "iters": 2400, "lr": 1.0e-5, "lr_end": 1.0e-6, "warmup": 25, "seed": 208, "desc": "SFT: balanced q9h2 + q9e consolidation (Midpoint Full Eval)", "full_eval": True},
    {"id": "r9", "type": "sft", "data": "qwen4_pilot/data_r9", "iters": 2400, "lr": 1.0e-5, "lr_end": 1.0e-6, "warmup": 25, "seed": 209, "desc": "SFT: data_q9e deep Pass B (fresh slice) + v8"},
    {"id": "r10", "type": "sft", "data": "qwen4_pilot/data_r10", "iters": 2400, "lr": 8.0e-6, "lr_end": 8.0e-7, "warmup": 25, "seed": 210, "desc": "SFT: nested_v20 + long_v21b + schema/complex anchor"},
    {"id": "r11", "type": "orpo", "pools": ["r5", "fix", "star"], "max_iters": 1200, "lr": 4.0e-6, "lr_end": 4.0e-7, "seed": 211, "desc": "ORPO #2: on-policy r10 rollouts on q9r5 traps + fix_pool + star_pool"},
    {"id": "r12", "type": "orpo", "pools": ["r6", "fix"], "max_iters": 1000, "lr": 3.0e-6, "lr_end": 3.0e-7, "seed": 212, "desc": "ORPO #3: on-policy r11 rollouts on q9r6 shift-train + fix_pool"},
    {"id": "r13", "type": "sft", "data": "qwen4_pilot/data_r13", "iters": 1600, "lr": 4.0e-6, "lr_end": 4.0e-7, "warmup": 20, "seed": 213, "desc": "SFT: final low-LR balanced polish + blend sweep + Full Eval", "full_eval": True, "final_blend": True},
]

# Fast gate suites (592 cases total: ~40 min)
FAST_SUITES = [
    ("holdout", str(ROOT / "eval/holdout.jsonl"), None, 0, 2048, "eval"),
    ("holdout_v4", str(ROOT / "eval/holdout_v4.jsonl"), None, 0, 2048, "eval"),
    ("star_probe", str(ROOT / "eval/star_probe.jsonl"), None, 0, 2048, "eval"),
    ("test_fixed", str(ROOT / "eval/test_fixed.jsonl"), None, 0, 2048, "eval"),
    ("dev_short", str(ROOT / "eval/dev_short.jsonl"), None, 0, 2048, "eval"),
    ("schema_shift", str(MLX / "schema_v15/data/schema_shift_meta.jsonl"), str(ROOT / "eval/schema_shift_tables.py"), 0, 2048, "eval"),
    ("dev_long_25", str(MLX / "long_v21/dev_long.jsonl"), None, 25, 2560, "dev_long"),
]

# Extra suites for full 11-suite evaluation (remaining 496 cases + full dev_long 100)
FULL_EXTRA_SUITES = [
    ("complex_v8", str(ROOT / "eval/complex_v8_test.jsonl"), str(MLX / "complex_v8/eval_tables.py"), 100, 2048, "eval"),
    ("complex_shift", str(MLX / "complex_v16/data/complex_shift_meta.jsonl"), str(ROOT / "eval/complex_shift_tables.py"), 150, 2048, "eval"),
    ("dev_long", str(MLX / "long_v21/dev_long.jsonl"), None, 0, 2560, "dev_long"),
    ("harness_v1", str(ROOT / "eval/harness_suite.jsonl"), str(ROOT / "eval/harness_tables.py"), 0, 4096, "eval"),
    ("harness_v2", str(ROOT / "eval/harness_suite_v2.jsonl"), str(ROOT / "eval/harness_tables_v2.py"), 0, 4096, "harness_v2"),
]


def env_offline(spark: bool = False) -> dict[str, str]:
    e = dict(os.environ)
    e["HF_HUB_OFFLINE"] = "1"
    if spark:
        e["JAVA_HOME"] = "/opt/homebrew/opt/openjdk@17"
    return e


def run_cmd(cmd: list[str], cwd: Path, log_path: Path | None = None, spark: bool = False) -> str:
    print(f"\n$ {' '.join(cmd)}", flush=True)
    if log_path is not None:
        with log_path.open("w") as lf:
            p = subprocess.Popen(
                cmd, cwd=str(cwd), env=env_offline(spark), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
            )
            chunks = []
            for line in p.stdout:
                lf.write(line)
                lf.flush()
                chunks.append(line)
            rc = p.wait()
            out = "".join(chunks)
    else:
        r = subprocess.run(cmd, cwd=str(cwd), env=env_offline(spark), capture_output=True, text=True)
        rc, out = r.returncode, r.stdout + "\n" + r.stderr
    if rc != 0:
        print(f"COMMAND FAILED (rc={rc}): tail:\n{out[-1500:]}", flush=True)
        raise RuntimeError(f"Command failed (rc={rc}): {' '.join(cmd[:4])}")
    return out


def write_sft_yaml(rid: str, resume_adapter: Path, data_rel: str, iters: int, lr: float, lr_end: float, warmup: int, seed: int) -> Path:
    n_updates = max(1, iters // 4)
    decay_steps = max(1, n_updates - warmup)
    y = LOGS / f"lora_{rid}.yaml"
    keys_yaml = "\n".join(f"    - {k}" for k in LORA_KEYS)
    y.write_text(
        f"""model: {MODEL}
train: true
fine_tune_type: lora
data: {data_rel}
adapter_path: qwen4_pilot/adapters_{rid}
resume_adapter_file: {resume_adapter.relative_to(MLX)}/adapters.safetensors
seed: {seed}
iters: {iters}
batch_size: 1
grad_accumulation_steps: 4
max_seq_length: 2400
mask_prompt: true
grad_checkpoint: true
clear_cache_threshold: 256MB
num_layers: 16
lora_parameters:
  rank: 16
  dropout: 0.05
  scale: 20.0
  keys:
{keys_yaml}
optimizer: adamw
learning_rate: {lr}
steps_per_report: 50
steps_per_eval: 600
val_batches: 25
save_every: 600
test: false
lr_schedule:
  name: cosine_decay
  warmup: {warmup}
  warmup_init: 1.0e-6
  arguments: [{lr}, {decay_steps}, {lr_end}]
"""
    )
    return y


def parse_strict_score(stdout: str) -> tuple[int, int]:
    m = re.search(r"strict (?:type-)?match\s*:\s*(\d+)/(\d+)", stdout)
    if m:
        return int(m.group(1)), int(m.group(2))
    m2 = re.search(r"strict-type PASS\s+(\d+)/(\d+)", stdout)
    if m2:
        return int(m2.group(1)), int(m2.group(2))
    raise ValueError(f"Could not parse score from output:\n{stdout[-600:]}")


def run_eval_suites(tag: str, adapter_dir: Path, suites: list[tuple]) -> dict[str, int]:
    # 1. Generate all predictions in ONE single model load
    gen_cmd = [PY_Q4, "-u", str(Q4 / "generate_eval.py"), "--model", MODEL, "--adapter", str(adapter_dir)]
    pred_paths: dict[str, Path] = {}
    for name, set_path, _, sample, max_tok, _ in suites:
        spec = f"{set_path}:{sample}:{max_tok}"
        out_p = LOGS / f"preds_{tag}_{name}.jsonl"
        pred_paths[name] = out_p
        gen_cmd += ["--set", spec, "--out", str(out_p)]
    run_cmd(gen_cmd, cwd=ROOT, log_path=LOGS / f"gen_{tag}.log", spark=False)

    # 2. Spark-verify every suite
    scores: dict[str, int] = {}
    for name, set_path, tables_path, _, _, mode in suites:
        pred_p = pred_paths[name]
        if mode == "eval":
            cmd = [PY_SPARK, str(Q4 / "score_eval.py"), "--set", set_path, "--preds", str(pred_p)]
            if tables_path:
                cmd += ["--tables", tables_path]
            out = run_cmd(cmd, cwd=ROOT, spark=True)
            passed, total = parse_strict_score(out)
        elif mode == "dev_long":
            cmd = [PY_SPARK, str(Q4 / "score_dev_long.py"), "--set", set_path, "--preds", str(pred_p)]
            out = run_cmd(cmd, cwd=ROOT, spark=True)
            passed, total = parse_strict_score(out)
        elif mode == "harness_v2":
            preds = [json.loads(l) for l in pred_p.read_text().splitlines() if l.strip()]
            tmp = LOGS / f"tmp_{tag}_harness_v2.json"
            tmp.write_text(
                json.dumps({"model": tag, "cases": [{"id": p["id"], "reply": p["reply"], "strict": {"match": False}} for p in preds]})
            )
            out = run_cmd([PY_SPARK, str(ROOT / "eval/harness_strict.py"), "--v2", str(tmp)], cwd=ROOT, spark=True)
            passed, total = parse_strict_score(out)
            tmp.unlink(missing_ok=True)
            Path(str(tmp).replace(".json", ".strict.json")).unlink(missing_ok=True)
        else:
            raise ValueError(mode)
        scores[name] = passed
        print(f"  [score] {tag} | {name}: {passed}/{total}", flush=True)
    return scores


def gate_total(s: dict[str, int]) -> int:
    return sum(s.get(k, 0) for k in ("holdout", "holdout_v4", "star_probe", "test_fixed", "dev_short", "schema_shift", "dev_long_25"))


def is_clean(s: dict[str, int]) -> bool:
    return s.get("holdout", 0) >= 60 and s.get("schema_shift", 0) >= 190


def run_orpo_round(rid: str, resume_dir: Path, pools: list[str], max_iters: int, lr: float, lr_end: float, seed: int) -> tuple[Path, dict]:
    # 1. Generate on-policy predictions on requested training-domain pools in ONE load
    gen_cmd = [PY_Q4, "-u", str(Q4 / "generate_eval.py"), "--model", MODEL, "--adapter", str(resume_dir)]
    pool_map = {
        "r5": (str(P35 / "q9r5/pool.jsonl"), 2560),
        "r6": (str(P35 / "q9r6/pool.jsonl"), 2048),
        "fix": (str(P35 / "selfplay/fix_pool.jsonl"), 2048),
        "star": (str(P35 / "selfplay/star_pool.jsonl"), 2048),
    }
    pred_files: dict[str, Path] = {}
    for pkey in pools:
        ppath, mt = pool_map[pkey]
        out_p = LOGS / f"preds_{rid}_pool_{pkey}.jsonl"
        pred_files[pkey] = out_p
        gen_cmd += ["--set", f"{ppath}:0:{mt}", "--out", str(out_p)]
    run_cmd(gen_cmd, cwd=ROOT, log_path=LOGS / f"collect_{rid}.log", spark=False)

    # 2. Spark-verify & build ORPO pairs + 5,000-line schema-anchored replay
    data_dir = Q4 / f"data_{rid}"
    b_cmd = [PY_SPARK, "-u", str(Q4 / "build_orpo_data.py"), "--out", str(data_dir), "--seed", str(2000 + seed)]
    if "r5" in pools:
        b_cmd += ["--r5-pool", pool_map["r5"][0], "--r5-preds", str(pred_files["r5"])]
    if "r6" in pools:
        b_cmd += ["--r6-pool", pool_map["r6"][0], "--r6-preds", str(pred_files["r6"])]
    for ckey in ("fix", "star"):
        if ckey in pools:
            b_cmd += ["--classic-pool", f"{pool_map[ckey][0]}:{pred_files[ckey]}"]
    run_cmd(b_cmd, cwd=ROOT, log_path=LOGS / f"build_{rid}.log", spark=True)

    stats = json.loads((data_dir / "stats.json").read_text())
    n_tr = stats["pref_train"]
    out_adp = Q4 / f"adapters_{rid}"
    if n_tr < 12:
        print(f"[{rid}] Only {n_tr} preference failures found — model already aced pool! Copying {resume_dir}.", flush=True)
        run_cmd(["cp", "-R", str(resume_dir), str(out_adp)], cwd=ROOT)
        return out_adp, {"skipped_orpo_few_fails": n_tr}

    epochs = 3 if n_tr >= 80 else 4
    n_pref = epochs * n_tr
    actual_max = max(max_iters, int(n_pref * 2.5))
    actual_max = min(actual_max, 1600)
    replay_ratio = max(1.5, (actual_max - n_pref) / max(n_tr, 1))

    p_cmd = [
        PY_Q4, "-u", str(Q4 / "pref_q4.py"),
        "--resume-adapter-dir", str(resume_dir.relative_to(MLX)),
        "--out", f"qwen4_pilot/adapters_{rid}",
        "--data", f"qwen4_pilot/data_{rid}",
        "--replay", f"qwen4_pilot/data_{rid}/replay.jsonl",
        "--epochs", str(epochs),
        "--replay-ratio", f"{replay_ratio:.2f}",
        "--max-iters", str(actual_max),
        "--lam", "0.1",
        "--lr", str(lr),
        "--lr-end", str(lr_end),
        "--warmup", "20",
        "--grad-accum", "4",
        "--max-tokens", "2400",
        "--save-every", "200",
        "--eval-every", "400",
        "--report-every", "25",
        "--seed", str(seed),
    ]
    run_cmd(p_cmd, cwd=MLX, log_path=LOGS / f"train_{rid}.log", spark=False)
    return out_adp, {"pref_train": n_tr, "pref_valid": stats["pref_valid"], "epochs": epochs, "max_iters": actual_max}


def write_scoreboard(state: dict) -> None:
    lines = [
        "# Qwen4-35B-A3B-4bit 10-Round Campaign Scoreboard (`r4` → `r13`)",
        "",
        f"Updated: {time.strftime('%Y-%m-%d %H:%M:%S %Z')}",
        f"Active best adapter: `{state['active_adapter']}` (gate `{state['active_gate_total']}/592`)",
        "",
        "## Per-Round Gate Progression (`holdout` 62, `v4` 25, `star` 30, `fixed` 150, `dev_short` 100, `schema_shift` 200, `dev_long_25` 25)",
        "",
        "| Round | Type | Decision | `holdout` | `v4` | `star` | `fixed` | `dev_short` | `schema_shift` | `dev_long_25` | **Gate / 592** | Elapsed |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    b = state["baseline_gate"]
    lines.append(
        f"| `v3_orpo` (start) | ORPO | baseline | {b['holdout']} | {b['holdout_v4']} | {b['star_probe']} | "
        f"{b['test_fixed']} | {b['dev_short']} | {b['schema_shift']} | {b['dev_long_25']} | **{gate_total(b)}** | — |"
    )
    for row in state["history"]:
        s = row["chosen_gate"]
        lines.append(
            f"| `{row['id']}` | {row['type']} | {row['decision']} | {s['holdout']} | {s['holdout_v4']} | {s['star_probe']} | "
            f"{s['test_fixed']} | {s['dev_short']} | {s['schema_shift']} | {s['dev_long_25']} | **{gate_total(s)}** | {row['minutes']:.1f}m |"
        )
    if state.get("full_evals"):
        lines += [
            "",
            "## Full 11-Suite Spark Evaluations (1,088 Queries)",
            "",
            "| Checkpoint | `holdout` | `v4` | `dev_short` | `schema_shift` | `complex_shift` | **Unseen / 537** | `harness_v1` | `harness_v2` | `dev_long` | `fixed` | `complex_v8` | `star` |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
            "| `q9r6w32-q4` (prod) | 61 | 21 | 96 | 191 | 136 | **505 (94.0%)** | 8 | 9 | 95 | 150 | 100 | 29 |",
            "| `v3_orpo_4bit` (start) | 62 | 24 | 99 | 192 | 139 | **516 (96.1%)** | 8 | 9 | 78 | 143 | 87 | 26 |",
        ]
        for tag, f in state["full_evals"].items():
            unseen = f["holdout"] + f["holdout_v4"] + f["dev_short"] + f["schema_shift"] + f["complex_shift"]
            lines.append(
                f"| `{tag}` | {f['holdout']} | {f['holdout_v4']} | {f['dev_short']} | {f['schema_shift']} | {f['complex_shift']} | "
                f"**{unseen} ({100*unseen/537:.1f}%)** | {f['harness_v1']} | {f['harness_v2']} | {f['dev_long']} | "
                f"{f['test_fixed']} | {f['complex_v8']} | {f['star_probe']} |"
            )
    BOARD_PATH.write_text("\n".join(lines) + "\n")


def save_state(state: dict) -> None:
    STATE_PATH.write_text(json.dumps(state, indent=2) + "\n")
    write_scoreboard(state)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stop-after", default="", help="optional round id (e.g. r8) to stop after")
    args = ap.parse_args()

    if STATE_PATH.exists():
        state = json.loads(STATE_PATH.read_text())
        print(f"Resuming campaign: completed {[h['id'] for h in state['history']]}", flush=True)
    else:
        # Compute exact baseline dev_long_25 from v3_orpo_4bit's already-generated dev_long predictions
        # (other 6 sets are already known from v3_orpo_4bit full eval)
        import random as _rnd
        dl_cases = [json.loads(l) for l in (MLX / "long_v21/dev_long.jsonl").read_text().splitlines() if l.strip()]
        sample_ids = {c["id"] for c in _rnd.Random(0).sample(dl_cases, 25)}
        v3_dl = Q4 / "preds_v3_orpo_dev_long.jsonl"
        tmp_dl = LOGS / "preds_v3_orpo_dev_long_25.jsonl"
        tmp_dl.write_text(
            "".join(l + "\n" for l in v3_dl.read_text().splitlines() if l.strip() and json.loads(l)["id"] in sample_ids)
        )
        out = run_cmd([PY_SPARK, str(Q4 / "score_dev_long.py"), "--set", str(MLX / "long_v21/dev_long.jsonl"), "--preds", str(tmp_dl)], cwd=ROOT, spark=True)
        dl25, _ = parse_strict_score(out)
        base_gate = {
            "holdout": 62,
            "holdout_v4": 24,
            "star_probe": 26,
            "test_fixed": 143,
            "dev_short": 99,
            "schema_shift": 192,
            "dev_long_25": dl25,
        }
        state = {
            "baseline_gate": base_gate,
            "active_adapter": str(Q4 / "adapters_v3_orpo_4bit"),
            "active_gate": base_gate,
            "active_gate_total": gate_total(base_gate),
            "history": [],
            "full_evals": {},
        }
        save_state(state)

    done_ids = {h["id"] for h in state["history"]}

    for r in ROUNDS:
        rid = r["id"]
        if rid in done_ids:
            continue
        t0 = time.time()
        prev_adapter = Path(state["active_adapter"])
        prev_gate = dict(state["active_gate"])
        print(f"\n==================== ROUND {rid.upper()}: {r['desc']} ====================", flush=True)
        print(f"Starting from active adapter: {prev_adapter} (gate {gate_total(prev_gate)}/592)", flush=True)

        extra_meta = {}
        if r["type"] == "sft":
            y = write_sft_yaml(rid, prev_adapter, r["data"], r["iters"], r["lr"], r["lr_end"], r["warmup"], r["seed"])
            run_cmd([PY_Q4, "-u", "qwen4_pilot/lora_q4.py", "-c", str(y.relative_to(MLX))], cwd=MLX, log_path=LOGS / f"train_{rid}.log", spark=False)
            new_adapter = Q4 / f"adapters_{rid}"
        else:
            new_adapter, extra_meta = run_orpo_round(rid, prev_adapter, r["pools"], r["max_iters"], r["lr"], r["lr_end"], r["seed"])

        # Fast Spark regression gate
        new_gate = run_eval_suites(rid, new_adapter, FAST_SUITES)
        chosen_adapter = new_adapter
        chosen_gate = new_gate
        decision = "promote"

        if not (is_clean(new_gate) and gate_total(new_gate) >= gate_total(prev_gate)):
            print(f"[{rid}] Raw gate {gate_total(new_gate)}/592 (clean={is_clean(new_gate)}) vs prev {gate_total(prev_gate)}/592 -> trying 50/50 blend...", flush=True)
            blend_dir = Q4 / f"adapters_{rid}_w50"
            run_cmd([PY_Q4, str(Q4 / "blend_adapters.py"), "--a", str(prev_adapter), "--b", str(new_adapter), "--w", "0.5", "--out", str(blend_dir)], cwd=ROOT)
            b_gate = run_eval_suites(f"{rid}_w50", blend_dir, FAST_SUITES)
            cands = [
                ("keep_prev", prev_adapter, prev_gate),
                ("blend_w50", blend_dir, b_gate),
                ("promote_raw", new_adapter, new_gate),
            ]
            # Prefer highest clean gate total; tie-break favors newer progress
            clean_cands = [c for c in cands if is_clean(c[2])]
            best = max(clean_cands or cands, key=lambda c: (gate_total(c[2]), c[2]["dev_long_25"]))
            decision, chosen_adapter, chosen_gate = best
            print(f"[{rid}] Gate decision: {decision} -> {chosen_adapter.name} ({gate_total(chosen_gate)}/592)", flush=True)

        # Final round extra blend sweep against v3_orpo_4bit if requested
        if r.get("final_blend"):
            best_adp, best_g, best_tag = chosen_adapter, chosen_gate, rid
            v3_adp = Q4 / "adapters_v3_orpo_4bit"
            for w in (0.65, 0.80):
                wtag = f"{rid}_vs_v3_w{int(w*100)}"
                bdir = Q4 / f"adapters_{wtag}"
                run_cmd([PY_Q4, str(Q4 / "blend_adapters.py"), "--a", str(v3_adp), "--b", str(chosen_adapter), "--w", str(w), "--out", str(bdir)], cwd=ROOT)
                bg = run_eval_suites(wtag, bdir, FAST_SUITES)
                if is_clean(bg) and gate_total(bg) > gate_total(best_g):
                    best_adp, best_g, best_tag = bdir, bg, wtag
                    decision = f"final_blend_{wtag}"
            chosen_adapter, chosen_gate = best_adp, best_g

        state["active_adapter"] = str(chosen_adapter)
        state["active_gate"] = chosen_gate
        state["active_gate_total"] = gate_total(chosen_gate)
        state["history"].append(
            {
                "id": rid,
                "type": r["type"],
                "desc": r["desc"],
                "decision": decision,
                "raw_gate": new_gate,
                "chosen_gate": chosen_gate,
                "chosen_adapter": str(chosen_adapter),
                "minutes": round((time.time() - t0) / 60.0, 1),
                "meta": extra_meta,
            }
        )
        save_state(state)

        # Midpoint (r8) and Final (r13) Full 11-Suite Spark Evaluation
        if r.get("full_eval"):
            ftag = f"{rid}_full"
            print(f"\n=== Running Full 11-Suite Eval for {ftag} ({chosen_adapter.name}) ===", flush=True)
            extra_scores = run_eval_suites(ftag, chosen_adapter, FULL_EXTRA_SUITES)
            full_map = {**chosen_gate, **extra_scores}
            state["full_evals"][f"{rid} ({chosen_adapter.name})"] = full_map
            save_state(state)

        if args.stop_after == rid:
            print(f"Stopping after {rid} as requested.", flush=True)
            break

    print("\n=== 10-ROUND CAMPAIGN COMPLETE ===", flush=True)
    print(BOARD_PATH.read_text(), flush=True)


if __name__ == "__main__":
    main()
