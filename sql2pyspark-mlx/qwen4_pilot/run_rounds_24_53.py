"""Part 3 of the Qwen4-35B-A3B-4bit campaign: 30 additional rounds (r24 -> r53).

Key upgrades over Parts 1-2 (r4 -> r23):
  1. Upgraded 842-case per-round Spark gate (adds complex_v8 100 + complex_shift 150 on top
     of the 592-case gate, exposing 24+ real failures instead of 8 so the gate directly rewards
     complex/shift gains and blocks blind regressions).
  2. Round 0 pre-check comparing adapters_r22 (818/842), adapters_r18 (819/842), and their
     50/50 blend (adapters_r18_r22_w50) so r24 starts from the single strongest baseline.
  3. Heavy on-policy ORPO ratio (18 ORPO + 12 gentle low-LR SFT rounds) tapping 16 brand-new
     Spark-verified self-play pools across ALL 4 catalogs (complex_v8/v9, synth complex_v16/
     schema_v15, classic selfplay/q9r1..3, and q9r5 traps).
  4. Adaptive multi-weight fallback blending (w=0.50, and w=0.30 if within 2 pts of prev).
  5. Full 11-suite (1,088-query) Spark eval every 5 rounds (r28, r33, r38, r43, r48, r53) +
     final multi-anchor blend sweep at r53.
  6. Resumable JSON state at qwen4_pilot/campaign_30r_state.json and live markdown scoreboard
     at qwen4_pilot/campaign_30r_scoreboard.md; logs in qwen4_pilot/logs_30r/.

Usage (from repo root):
  caffeinate -s -i /Users/praponb/GitHub/Finetuning-LLM/sql2pyspark-mlx/.venv-qwen4/bin/python -u \
    sql2pyspark-mlx/qwen4_pilot/run_rounds_24_53.py
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import run_10rounds as r10  # noqa: E402

ROOT = r10.ROOT
MLX = r10.MLX
Q4 = r10.Q4
P35 = r10.P35
LOGS30 = Q4 / "logs_30r"
LOGS30.mkdir(parents=True, exist_ok=True)

STATE30_PATH = Q4 / "campaign_30r_state.json"
BOARD30_PATH = Q4 / "campaign_30r_scoreboard.md"

# Upgraded 842-case per-round Spark gate (adds complex_v8 100 + complex_shift 150)
GATE_842_SUITES = list(r10.FAST_SUITES) + [
    ("complex_v8", str(ROOT / "eval/complex_v8_test.jsonl"), str(MLX / "complex_v8/eval_tables.py"), 100, 2048, "eval"),
    ("complex_shift", str(MLX / "complex_v16/data/complex_shift_meta.jsonl"), str(ROOT / "eval/complex_shift_tables.py"), 150, 2048, "eval"),
]

# Remaining 171 cases needed to complete the full 11-suite (1,088-query) eval
FULL_EXTRA_171 = [
    ("dev_long", str(MLX / "long_v21/dev_long.jsonl"), None, 0, 2560, "dev_long"),
    ("harness_v1", str(ROOT / "eval/harness_suite.jsonl"), str(ROOT / "eval/harness_tables.py"), 0, 4096, "eval"),
    ("harness_v2", str(ROOT / "eval/harness_suite_v2.jsonl"), str(ROOT / "eval/harness_tables_v2.py"), 0, 4096, "harness_v2"),
]

# 30-Round Precision Curriculum (r24 -> r53): 18 On-Policy ORPO + 12 Gentle SFT
ROUNDS_P3 = [
    # Phase A (r24 -> r33): Targeted Complex & Shift Breakthrough
    {"id": "r24", "type": "orpo", "pools": ["v8p_1"], "max_iters": 1200, "lr": 3.0e-6, "lr_end": 3.0e-7, "seed": 324, "desc": "ORPO #8: complex_v8/v9 self-play pool 1 (500 queries)"},
    {"id": "r25", "type": "orpo", "pools": ["synp_1"], "max_iters": 1200, "lr": 2.8e-6, "lr_end": 2.8e-7, "seed": 325, "desc": "ORPO #9: synth complex_v16/schema_v15 self-play pool 1 (500 queries)"},
    {"id": "r26", "type": "sft", "data": "qwen4_pilot/data_p3_s1", "iters": 1800, "lr": 3.0e-6, "lr_end": 3.0e-7, "warmup": 20, "seed": 326, "desc": "SFT: complex_v17 A + complex_v8 + complex_v16 + star"},
    {"id": "r27", "type": "orpo", "pools": ["sp_c", "q9r1"], "max_iters": 1200, "lr": 2.6e-6, "lr_end": 2.6e-7, "seed": 327, "desc": "ORPO #10: classic selfplay C (600) + q9r1 (340)"},
    {"id": "r28", "type": "orpo", "pools": ["v8p_2", "r5"], "max_iters": 1200, "lr": 2.4e-6, "lr_end": 2.4e-7, "seed": 328, "desc": "ORPO #11: complex_v8/v9 pool 2 + q9r5 traps (Full Eval #1)", "full_eval": True},
    {"id": "r29", "type": "sft", "data": "qwen4_pilot/data_p3_s2", "iters": 1800, "lr": 2.6e-6, "lr_end": 2.6e-7, "warmup": 20, "seed": 329, "desc": "SFT: complex_v9 + data_q9h2 long + schema_v15"},
    {"id": "r30", "type": "orpo", "pools": ["synp_2", "q9r2"], "max_iters": 1200, "lr": 2.4e-6, "lr_end": 2.4e-7, "seed": 330, "desc": "ORPO #12: synth pool 2 (500) + q9r2 (342)"},
    {"id": "r31", "type": "orpo", "pools": ["sp_d", "star"], "max_iters": 1200, "lr": 2.2e-6, "lr_end": 2.2e-7, "seed": 331, "desc": "ORPO #13: classic selfplay D (600) + star_pool"},
    {"id": "r32", "type": "sft", "data": "qwen4_pilot/data_p3_s3", "iters": 1800, "lr": 2.4e-6, "lr_end": 2.4e-7, "warmup": 20, "seed": 332, "desc": "SFT: complex_v17 B + targeted_v11..14 + q9g"},
    {"id": "r33", "type": "orpo", "pools": ["v8p_3", "synp_3"], "max_iters": 1200, "lr": 2.2e-6, "lr_end": 2.2e-7, "seed": 333, "desc": "ORPO #14: complex_v8/v9 pool 3 + synth pool 3 (Full Eval #2)", "full_eval": True, "save_anchor": "r33"},

    # Phase B (r34 -> r43): Broad Self-Play Hardening & Multi-Catalog Polish
    {"id": "r34", "type": "sft", "data": "qwen4_pilot/data_p3_s4", "iters": 1800, "lr": 2.2e-6, "lr_end": 2.2e-7, "warmup": 20, "seed": 334, "desc": "SFT: complex_v8 + complex_v16 + data_q9h2"},
    {"id": "r35", "type": "orpo", "pools": ["sp_e", "q9r3"], "max_iters": 1200, "lr": 2.0e-6, "lr_end": 2.0e-7, "seed": 335, "desc": "ORPO #15: classic selfplay E (600) + q9r3 (346)"},
    {"id": "r36", "type": "orpo", "pools": ["v8p_4", "fix"], "max_iters": 1200, "lr": 2.0e-6, "lr_end": 2.0e-7, "seed": 336, "desc": "ORPO #16: complex_v8/v9 pool 4 + fix_pool"},
    {"id": "r37", "type": "sft", "data": "qwen4_pilot/data_p3_s5", "iters": 1800, "lr": 2.0e-6, "lr_end": 2.0e-7, "warmup": 20, "seed": 337, "desc": "SFT: complex_v17 C + schema_v15 + classic_v10"},
    {"id": "r38", "type": "orpo", "pools": ["synp_4", "r5"], "max_iters": 1200, "lr": 1.8e-6, "lr_end": 1.8e-7, "seed": 338, "desc": "ORPO #17: synth pool 4 + q9r5 traps (Full Eval #3)", "full_eval": True},
    {"id": "r39", "type": "sft", "data": "qwen4_pilot/data_p3_s6", "iters": 1800, "lr": 1.8e-6, "lr_end": 1.8e-7, "warmup": 20, "seed": 339, "desc": "SFT: complex_v9 + complex_v16 + q9g + star"},
    {"id": "r40", "type": "orpo", "pools": ["sp_f", "r6"], "max_iters": 1200, "lr": 1.8e-6, "lr_end": 1.8e-7, "seed": 340, "desc": "ORPO #18: classic selfplay F (600) + q9r6 shift"},
    {"id": "r41", "type": "orpo", "pools": ["v8p_5", "synp_5"], "max_iters": 1200, "lr": 1.6e-6, "lr_end": 1.6e-7, "seed": 341, "desc": "ORPO #19: complex_v8/v9 pool 5 + synth pool 5"},
    {"id": "r42", "type": "sft", "data": "qwen4_pilot/data_p3_s7", "iters": 1600, "lr": 1.6e-6, "lr_end": 1.6e-7, "warmup": 20, "seed": 342, "desc": "SFT: data_q9e + complex_v8 + data_q9h2"},
    {"id": "r43", "type": "orpo", "pools": ["sp_g", "r5", "star"], "max_iters": 1200, "lr": 1.6e-6, "lr_end": 1.6e-7, "seed": 343, "desc": "ORPO #20: classic selfplay G (600) + q9r5 + star (Full Eval #4)", "full_eval": True, "save_anchor": "r43"},

    # Phase C (r44 -> r53): Ultra-Low-LR Convergence, Hard-Revisit ORPO & Final Anchor Blend Sweep
    {"id": "r44", "type": "sft", "data": "qwen4_pilot/data_p3_s8", "iters": 1600, "lr": 1.5e-6, "lr_end": 1.5e-7, "warmup": 20, "seed": 344, "desc": "SFT: complex_v17 D + targeted_v11..14 + schema_v15"},
    {"id": "r45", "type": "orpo", "pools": ["sp_h", "v8p_1"], "max_iters": 1200, "lr": 1.5e-6, "lr_end": 1.5e-7, "seed": 345, "desc": "ORPO #21: classic selfplay H (600) + complex_v8/v9 pool 1 revisit"},
    {"id": "r46", "type": "orpo", "pools": ["synp_1", "q9r1"], "max_iters": 1200, "lr": 1.4e-6, "lr_end": 1.4e-7, "seed": 346, "desc": "ORPO #22: synth pool 1 revisit + q9r1 revisit"},
    {"id": "r47", "type": "sft", "data": "qwen4_pilot/data_p3_s9", "iters": 1600, "lr": 1.4e-6, "lr_end": 1.4e-7, "warmup": 20, "seed": 347, "desc": "SFT: complex_v8 + complex_v9 + complex_v16 + q9h2"},
    {"id": "r48", "type": "orpo", "pools": ["v8p_2", "synp_2"], "max_iters": 1200, "lr": 1.3e-6, "lr_end": 1.3e-7, "seed": 348, "desc": "ORPO #23: complex_v8/v9 pool 2 + synth pool 2 revisit (Full Eval #5)", "full_eval": True},
    {"id": "r49", "type": "sft", "data": "qwen4_pilot/data_p3_s10", "iters": 1600, "lr": 1.2e-6, "lr_end": 1.2e-7, "warmup": 20, "seed": 349, "desc": "SFT: balanced all-source mix A"},
    {"id": "r50", "type": "orpo", "pools": ["r5", "r6", "fix", "star"], "max_iters": 1000, "lr": 1.2e-6, "lr_end": 1.2e-7, "seed": 350, "desc": "ORPO #24: full-trap revisit (q9r5 + q9r6 + fix + star)"},
    {"id": "r51", "type": "sft", "data": "qwen4_pilot/data_p3_s11", "iters": 1400, "lr": 1.0e-6, "lr_end": 1.0e-7, "warmup": 20, "seed": 351, "desc": "SFT: balanced all-source mix B"},
    {"id": "r52", "type": "orpo", "pools": ["v8p_3", "synp_3", "sp_c"], "max_iters": 1000, "lr": 1.0e-6, "lr_end": 1.0e-7, "seed": 352, "desc": "ORPO #25: final multi-catalog sweep (v8 + synth + classic)"},
    {"id": "r53", "type": "sft", "data": "qwen4_pilot/data_p3_s12", "iters": 1200, "lr": 8.0e-7, "lr_end": 8.0e-8, "warmup": 15, "seed": 353, "desc": "SFT: final ultra-low-LR polish + anchor blend sweep + Full Eval #6", "full_eval": True, "final_blend_p3": True},
]


def gate842_total(g: dict[str, int]) -> int:
    return sum(
        g[k]
        for k in (
            "holdout",
            "holdout_v4",
            "star_probe",
            "test_fixed",
            "dev_short",
            "schema_shift",
            "dev_long_25",
            "complex_v8",
            "complex_shift",
        )
    )


def unseen_total(g: dict[str, int]) -> int:
    return sum(g[k] for k in ("holdout", "holdout_v4", "dev_short", "schema_shift", "complex_shift"))


def is_clean_842(g: dict[str, int]) -> bool:
    return (
        g["holdout"] >= 61
        and g["holdout_v4"] >= 23
        and g["dev_short"] >= 98
        and g["schema_shift"] >= 195
        and g["dev_long_25"] >= 24
        and g["star_probe"] >= 27
        and g["test_fixed"] >= 147
        and g["complex_shift"] >= 141
    )


def score_key(g: dict[str, int]) -> tuple[int, int, int]:
    return (gate842_total(g), unseen_total(g), g["dev_long_25"])


def write_sft_yaml_p3(rid: str, resume_dir: Path, data_rel: str, iters: int, lr: float, lr_end: float, warmup: int, seed: int) -> Path:
    n_updates = max(1, iters // 4)
    decay_steps = max(1, n_updates - warmup)
    y = LOGS30 / f"lora_{rid}.yaml"
    keys_yaml = "\n".join(f"    - {k}" for k in r10.LORA_KEYS)
    y.write_text(
        f"""model: {r10.MODEL}
train: true
fine_tune_type: lora
data: {data_rel}
adapter_path: qwen4_pilot/adapters_{rid}
resume_adapter_file: {resume_dir.relative_to(MLX)}/adapters.safetensors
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
  warmup_init: 1.0e-7
  arguments: [{lr}, {decay_steps}, {lr_end}]
"""
    )
    return y


def _expected_count(ds_path: str, limit: int) -> int:
    if limit and limit > 0:
        return limit
    return sum(1 for x in Path(ds_path).read_text().splitlines() if x.strip())


def run_eval_suites_30(tag: str, adapter_dir: Path, suites: list[tuple]) -> dict[str, int]:
    gen_cmd = [r10.PY_Q4, "-u", str(Q4 / "generate_eval.py"), "--model", r10.MODEL, "--adapter", str(adapter_dir)]
    pred_paths: dict[str, Path] = {}
    need_gen = False
    for name, ds_path, _tbl, limit, max_tok, _mode in suites:
        p = LOGS30 / f"preds_{tag}_{name}.jsonl"
        pred_paths[name] = p
        exp_n = _expected_count(ds_path, limit)
        cur_n = sum(1 for x in p.read_text().splitlines() if x.strip()) if p.exists() else 0
        if cur_n == exp_n:
            print(f"  [cache] {tag} | {name}: reusing {cur_n} existing predictions", flush=True)
        else:
            gen_cmd += ["--set", f"{ds_path}:{limit}:{max_tok}", "--out", str(p)]
            need_gen = True
    if need_gen:
        r10.run_cmd(gen_cmd, cwd=ROOT, log_path=LOGS30 / f"gen_{tag}.log", spark=False)

    scores: dict[str, int] = {}
    for name, ds_path, tbl, _limit, _max_tok, mode in suites:
        p = pred_paths[name]
        if mode == "eval":
            cmd = [r10.PY_SPARK, str(Q4 / "score_eval.py"), "--set", ds_path, "--preds", str(p)]
            if tbl:
                cmd += ["--tables", tbl]
            out = r10.run_cmd(cmd, cwd=ROOT, spark=True)
            passed, total = r10.parse_strict_score(out)
        elif mode == "dev_long":
            cmd = [r10.PY_SPARK, str(Q4 / "score_dev_long.py"), "--set", ds_path, "--preds", str(p)]
            out = r10.run_cmd(cmd, cwd=ROOT, spark=True)
            passed, total = r10.parse_strict_score(out)
        elif mode == "harness_v2":
            rows = [json.loads(x) for x in p.read_text().splitlines() if x.strip()]
            tmp_j = LOGS30 / f"tmp_{tag}_harness_v2.json"
            tmp_j.write_text(
                json.dumps({"model": tag, "cases": [{"id": r["id"], "reply": r["reply"], "strict": {"match": False}} for r in rows]})
            )
            cmd = [r10.PY_SPARK, str(ROOT / "eval/harness_strict.py"), "--v2", str(tmp_j)]
            out = r10.run_cmd(cmd, cwd=ROOT, spark=True)
            passed, total = r10.parse_strict_score(out)
            tmp_j.unlink(missing_ok=True)
            Path(str(tmp_j).replace(".json", ".strict.json")).unlink(missing_ok=True)
        else:
            raise ValueError(mode)
        scores[name] = passed
        print(f"  [score] {tag} | {name}: {passed}/{total}", flush=True)
    return scores


def run_orpo_p3(rid: str, resume_dir: Path, pools: list[str], max_iters: int, lr: float, lr_end: float, seed: int) -> tuple[Path, dict]:
    gen_cmd = [r10.PY_Q4, "-u", str(Q4 / "generate_eval.py"), "--model", r10.MODEL, "--adapter", str(resume_dir)]
    pool_map: dict[str, tuple[str, int, str]] = {
        "r5": (str(P35 / "q9r5/pool.jsonl"), 2560, "r5"),
        "r6": (str(P35 / "q9r6/pool.jsonl"), 2048, "r6"),
        "fix": (str(P35 / "selfplay/fix_pool.jsonl"), 2048, "classic"),
        "star": (str(P35 / "selfplay/star_pool.jsonl"), 2048, "classic"),
        "q9r1": (str(P35 / "q9r1/pool.jsonl"), 2048, "classic"),
        "q9r2": (str(P35 / "q9r2/pool.jsonl"), 2048, "classic"),
        "q9r3": (str(P35 / "q9r3/pool.jsonl"), 2048, "classic"),
    }
    for ch in "cdefgh":
        pool_map[f"sp_{ch}"] = (str(Q4 / f"data_sp_{ch}/pool.jsonl"), 2048, "classic")
    for k in range(1, 6):
        pool_map[f"v8p_{k}"] = (str(Q4 / f"data_v8p_{k}/pool.jsonl"), 2048, "v8")
        pool_map[f"synp_{k}"] = (str(Q4 / f"data_synp_{k}/pool.jsonl"), 2048, "synth")

    pred_files: dict[str, Path] = {}
    for pkey in pools:
        ppath, mt, _kind = pool_map[pkey]
        out_p = LOGS30 / f"preds_{rid}_pool_{pkey}.jsonl"
        pred_files[pkey] = out_p
        gen_cmd += ["--set", f"{ppath}:0:{mt}", "--out", str(out_p)]
    r10.run_cmd(gen_cmd, cwd=ROOT, log_path=LOGS30 / f"collect_{rid}.log", spark=False)

    data_dir = Q4 / f"data_{rid}"
    b_cmd = [r10.PY_SPARK, "-u", str(Q4 / "build_orpo_data.py"), "--out", str(data_dir), "--seed", str(3000 + seed)]
    for pkey in pools:
        ppath, _mt, kind = pool_map[pkey]
        rpath = str(pred_files[pkey])
        if kind == "r5":
            b_cmd += ["--r5-pool", ppath, "--r5-preds", rpath]
        elif kind == "r6":
            b_cmd += ["--r6-pool", ppath, "--r6-preds", rpath]
        elif kind == "classic":
            b_cmd += ["--classic-pool", f"{ppath}:{rpath}"]
        elif kind == "synth":
            b_cmd += ["--synth-pool", f"{ppath}:{rpath}"]
        elif kind == "v8":
            b_cmd += ["--v8-pool", f"{ppath}:{rpath}"]
    r10.run_cmd(b_cmd, cwd=ROOT, log_path=LOGS30 / f"build_{rid}.log", spark=True)

    stats = json.loads((data_dir / "stats.json").read_text())
    n_tr = stats["pref_train"]
    out_adp = Q4 / f"adapters_{rid}"
    if n_tr < 8:
        print(f"[{rid}] Only {n_tr} preference failures found — model aced pool! Copying {resume_dir}.", flush=True)
        r10.run_cmd(["cp", "-R", str(resume_dir), str(out_adp)], cwd=ROOT)
        return out_adp, {"skipped_orpo_few_fails": n_tr, "raw_pairs": stats.get("pref_raw_pairs", 0)}

    epochs = 3 if n_tr >= 70 else 4
    n_pref = epochs * n_tr
    actual_max = min(max(max_iters, int(n_pref * 2.5)), 1600)
    replay_ratio = max(1.5, (actual_max - n_pref) / max(n_tr, 1))

    p_cmd = [
        r10.PY_Q4, "-u", str(Q4 / "pref_q4.py"),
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
    r10.run_cmd(p_cmd, cwd=MLX, log_path=LOGS30 / f"train_{rid}.log", spark=False)
    return out_adp, {"pref_train": n_tr, "pref_valid": stats["pref_valid"], "epochs": epochs, "max_iters": actual_max}


def render_scoreboard_30(state: dict) -> str:
    lines = [
        "# Qwen4-35B-A3B-4bit 30-Round Precision Campaign Scoreboard (`r24` → `r53`)",
        "",
        f"Updated: {time.strftime('%Y-%m-%d %H:%M:%S %z')}",
        f"Active best adapter: `{state['active_adapter']}` (842-gate `{state['active_gate_total']}/842`, unseen `{unseen_total(state['active_gate'])}/537`)",
        "",
        "## Per-Round 842-Case Gate Progression (`holdout` 62, `v4` 25, `star` 30, `fixed` 150, `dev_short` 100, `schema_shift` 200, `dev_long_25` 25, `complex_v8` 100, `complex_shift` 150)",
        "",
        "| Round | Type | Decision | `ho` | `v4` | `star` | `fix` | `short` | `sch` | `dl25` | `cv8` | `c_sh` | **Unseen / 537** | **Gate / 842** | Min |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    b = state["baseline_gate"]
    bname = Path(state["baseline_adapter"]).name
    lines.append(
        f"| `start ({bname})` | base | baseline | {b['holdout']} | {b['holdout_v4']} | {b['star_probe']} | {b['test_fixed']} | "
        f"{b['dev_short']} | {b['schema_shift']} | {b['dev_long_25']} | {b['complex_v8']} | {b['complex_shift']} | "
        f"**{unseen_total(b)}** | **{gate842_total(b)}** | — |"
    )
    for h in state["history"]:
        g = h["chosen_gate"]
        lines.append(
            f"| `{h['id']}` | {h['type']} | {h['decision']} | {g['holdout']} | {g['holdout_v4']} | {g['star_probe']} | {g['test_fixed']} | "
            f"{g['dev_short']} | {g['schema_shift']} | {g['dev_long_25']} | {g['complex_v8']} | {g['complex_shift']} | "
            f"**{unseen_total(g)}** | **{gate842_total(g)}** | {h['minutes']:.1f} |"
        )
    lines.append("")
    lines.append("## Full 11-Suite Spark Evaluations (1,088 Queries)")
    lines.append("")
    lines.append("| Checkpoint | `holdout` | `v4` | `dev_short` | `schema_shift` | `complex_shift` | **Unseen / 537** | `h_v1` | `h_v2` | `dev_long` | `fixed` | `cv8` | `star` | **Total / 1,088** |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    lines.append("| `q9r6w32-q4` (prod) | 61 | 21 | 96 | 191 | 136 | **505 (94.0%)** | 8 | 9 | 95 | 150 | 100 | 29 | **896** |")
    lines.append("| `r18 (adapters_r18)` | 62 | 24 | 98 | 196 | 143 | **523 (97.4%)** | 9 | 11 | 99 | 149 | 93 | 29 | **913** |")
    lines.append("| `r23 (adapters_r22)` | 62 | 24 | 99 | 198 | 143 | **526 (98.0%)** | 8 | 12 | 99 | 148 | 91 | 28 | **912** |")
    for tag, fe in state.get("full_evals", {}).items():
        unseen = fe["holdout"] + fe["holdout_v4"] + fe["dev_short"] + fe["schema_shift"] + fe["complex_shift"]
        tot = unseen + fe["harness_v1"] + fe["harness_v2"] + fe["dev_long"] + fe["test_fixed"] + fe["complex_v8"] + fe["star_probe"]
        lines.append(
            f"| `{tag}` | {fe['holdout']} | {fe['holdout_v4']} | {fe['dev_short']} | {fe['schema_shift']} | "
            f"{fe['complex_shift']} | **{unseen} ({100*unseen/537:.1f}%)** | {fe['harness_v1']} | {fe['harness_v2']} | "
            f"{fe['dev_long']} | {fe['test_fixed']} | {fe['complex_v8']} | {fe['star_probe']} | **{tot}** |"
        )
    lines.append("")
    return "\n".join(lines)


def save_state_30(state: dict) -> None:
    STATE30_PATH.write_text(json.dumps(state, indent=2) + "\n")
    BOARD30_PATH.write_text(render_scoreboard_30(state))


def init_state_30() -> dict:
    if STATE30_PATH.exists():
        return json.loads(STATE30_PATH.read_text())

    # Known exact 842-gate scores from Part 2 full evals (r18 and r22)
    r18_dir = Q4 / "adapters_r18"
    r22_dir = Q4 / "adapters_r22"
    g_r18 = {
        "holdout": 62, "holdout_v4": 24, "star_probe": 29, "test_fixed": 149,
        "dev_short": 98, "schema_shift": 196, "dev_long_25": 25,
        "complex_v8": 93, "complex_shift": 143,
    }
    g_r22 = {
        "holdout": 62, "holdout_v4": 24, "star_probe": 28, "test_fixed": 148,
        "dev_short": 99, "schema_shift": 198, "dev_long_25": 25,
        "complex_v8": 91, "complex_shift": 143,
    }

    print("\n=== ROUND 0 PRE-CHECK: comparing adapters_r18 (819/842), adapters_r22 (818/842), and 50/50 blend ===", flush=True)
    blend_dir = Q4 / "adapters_r18_r22_w50"
    r10.run_cmd(
        [r10.PY_Q4, str(Q4 / "blend_adapters.py"), "--a", str(r18_dir), "--b", str(r22_dir), "--w", "0.5", "--out", str(blend_dir)],
        cwd=ROOT,
    )
    g_w50 = run_eval_suites_30("r0_r18_r22_w50", blend_dir, GATE_842_SUITES)
    cands = [
        ("adapters_r22", r22_dir, g_r22),
        ("adapters_r18", r18_dir, g_r18),
        ("adapters_r18_r22_w50", blend_dir, g_w50),
    ]
    clean = [c for c in cands if is_clean_842(c[2])]
    best_name, best_dir, best_g = max(clean or cands, key=lambda c: score_key(c[2]))
    print(f"[Round 0] Winner: {best_name} (gate {gate842_total(best_g)}/842, unseen {unseen_total(best_g)}/537)", flush=True)

    state = {
        "baseline_adapter": str(best_dir),
        "baseline_gate": best_g,
        "round0_candidates": {name: {"gate": g, "total": gate842_total(g), "unseen": unseen_total(g)} for name, _, g in cands},
        "active_adapter": str(best_dir),
        "active_gate": best_g,
        "active_gate_total": gate842_total(best_g),
        "anchors": {"start": str(best_dir), "r22": str(r22_dir), "r18": str(r18_dir)},
        "history": [],
        "full_evals": {},
    }
    save_state_30(state)
    return state


def main() -> None:
    state = init_state_30()
    done_ids = {h["id"] for h in state["history"]}
    print(
        f"Starting Part 3 (r24 -> r53) from active adapter: {state['active_adapter']} "
        f"(842-gate {state['active_gate_total']}/842, unseen {unseen_total(state['active_gate'])}/537)",
        flush=True,
    )

    for r in ROUNDS_P3:
        rid = r["id"]
        if rid in done_ids:
            continue
        t0 = time.time()
        prev_adapter = Path(state["active_adapter"])
        prev_gate = dict(state["active_gate"])
        print(f"\n==================== ROUND {rid.upper()}: {r['desc']} ====================", flush=True)
        print(
            f"Starting from active adapter: {prev_adapter} "
            f"(842-gate {gate842_total(prev_gate)}/842, unseen {unseen_total(prev_gate)}/537)",
            flush=True,
        )

        extra_meta = {}
        if r["type"] == "sft":
            y = write_sft_yaml_p3(rid, prev_adapter, r["data"], r["iters"], r["lr"], r["lr_end"], r["warmup"], r["seed"])
            r10.run_cmd(
                [r10.PY_Q4, "-u", "qwen4_pilot/lora_q4.py", "-c", str(y.relative_to(MLX))],
                cwd=MLX,
                log_path=LOGS30 / f"train_{rid}.log",
                spark=False,
            )
            new_adapter = Q4 / f"adapters_{rid}"
        else:
            new_adapter, extra_meta = run_orpo_p3(rid, prev_adapter, r["pools"], r["max_iters"], r["lr"], r["lr_end"], r["seed"])

        new_gate = run_eval_suites_30(rid, new_adapter, GATE_842_SUITES)
        chosen_adapter, chosen_gate, decision = new_adapter, new_gate, "promote"

        if not (is_clean_842(new_gate) and score_key(new_gate) >= score_key(prev_gate)):
            print(
                f"[{rid}] Raw gate {gate842_total(new_gate)}/842 (unseen {unseen_total(new_gate)}) "
                f"vs prev {gate842_total(prev_gate)}/842 (unseen {unseen_total(prev_gate)}) -> trying 50/50 blend...",
                flush=True,
            )
            blend50_dir = Q4 / f"adapters_{rid}_w50"
            r10.run_cmd(
                [r10.PY_Q4, str(Q4 / "blend_adapters.py"), "--a", str(prev_adapter), "--b", str(new_adapter), "--w", "0.5", "--out", str(blend50_dir)],
                cwd=ROOT,
            )
            b50_gate = run_eval_suites_30(f"{rid}_w50", blend50_dir, GATE_842_SUITES)
            cands = [
                ("keep_prev", prev_adapter, prev_gate),
                ("blend_w50", blend50_dir, b50_gate),
                ("promote_raw", new_adapter, new_gate),
            ]
            # Only probe gentler w=0.30 blend if w=0.50 came within 1 pt of prev (avoids extra 1.9h eval on clear misses)
            if (not (is_clean_842(b50_gate) and score_key(b50_gate) > score_key(prev_gate))) and (
                gate842_total(b50_gate) >= gate842_total(prev_gate) - 1
            ):
                blend30_dir = Q4 / f"adapters_{rid}_w30"
                r10.run_cmd(
                    [r10.PY_Q4, str(Q4 / "blend_adapters.py"), "--a", str(prev_adapter), "--b", str(new_adapter), "--w", "0.3", "--out", str(blend30_dir)],
                    cwd=ROOT,
                )
                b30_gate = run_eval_suites_30(f"{rid}_w30", blend30_dir, GATE_842_SUITES)
                cands.append(("blend_w30", blend30_dir, b30_gate))

            clean_cands = [c for c in cands if is_clean_842(c[2])]
            decision, chosen_adapter, chosen_gate = max(clean_cands or cands, key=lambda c: score_key(c[2]))
            print(
                f"[{rid}] Gate decision: {decision} -> {chosen_adapter.name} "
                f"({gate842_total(chosen_gate)}/842, unseen {unseen_total(chosen_gate)}/537)",
                flush=True,
            )

        if r.get("final_blend_p3"):
            best_adp, best_g = chosen_adapter, chosen_gate
            for aname in ("start", "r33", "r43"):
                apath = state.get("anchors", {}).get(aname)
                if not apath or Path(apath) == chosen_adapter:
                    continue
                for w in (0.50, 0.70):
                    wtag = f"{rid}_vs_{aname}_w{int(w * 100)}"
                    bdir = Q4 / f"adapters_{wtag}"
                    r10.run_cmd(
                        [r10.PY_Q4, str(Q4 / "blend_adapters.py"), "--a", apath, "--b", str(chosen_adapter), "--w", str(w), "--out", str(bdir)],
                        cwd=ROOT,
                    )
                    bg = run_eval_suites_30(wtag, bdir, GATE_842_SUITES)
                    if is_clean_842(bg) and score_key(bg) > score_key(best_g):
                        best_adp, best_g = bdir, bg
                        decision = f"final_blend_{wtag}"
            chosen_adapter, chosen_gate = best_adp, best_g

        state["active_adapter"] = str(chosen_adapter)
        state["active_gate"] = chosen_gate
        state["active_gate_total"] = gate842_total(chosen_gate)
        if r.get("save_anchor"):
            state.setdefault("anchors", {})[r["save_anchor"]] = str(chosen_adapter)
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
        save_state_30(state)

        if r.get("full_eval"):
            ftag = f"{rid}_full"
            print(f"\n=== Running Full 11-Suite Eval for {ftag} ({chosen_adapter.name}) ===", flush=True)
            extra_scores = run_eval_suites_30(ftag, chosen_adapter, FULL_EXTRA_171)
            state["full_evals"][f"{rid} ({chosen_adapter.name})"] = {**chosen_gate, **extra_scores}
            save_state_30(state)

    print("\n=== PART 3 (r24 -> r53) 30-ROUND CAMPAIGN COMPLETE ===", flush=True)
    print(BOARD30_PATH.read_text(), flush=True)


if __name__ == "__main__":
    main()
