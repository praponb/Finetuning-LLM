"""Part 2 of the Qwen4-35B-A3B-4bit campaign: 10 additional rounds (r14 -> r23).

Automatically resumes from the winning active adapter in campaign_10r_state.json (after r13),
runs 6 decaying-LR SFT rounds + 4 on-policy schema-anchored ORPO rounds (tapping the unused
second half of data_q9e, classic_v10, unused complex_v8/v9, and 1,200 fresh self-play queries),
with the exact same 592-case Spark regression gate + automatic 50/50 fallback blending,
midpoint full 11-suite Spark eval at r18, and final multi-weight blend sweep + full 11-suite
Spark eval at r23.

Appends seamlessly to campaign_10r_state.json and campaign_10r_scoreboard.md.

Usage (from repo root):
  caffeinate -s -i /Users/praponb/GitHub/Finetuning-LLM/sql2pyspark-mlx/.venv-qwen4/bin/python -u \
    sql2pyspark-mlx/qwen4_pilot/run_rounds_14_23.py
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import run_10rounds as r10  # noqa: E402

ROUNDS_P2 = [
    {"id": "r14", "type": "sft", "data": "qwen4_pilot/data_r14", "iters": 2400, "lr": 6.0e-6, "lr_end": 6.0e-7, "warmup": 25, "seed": 214, "desc": "SFT: unused data_q9e slice C + classic_v10 + star_pool"},
    {"id": "r15", "type": "sft", "data": "qwen4_pilot/data_r15", "iters": 2400, "lr": 5.0e-6, "lr_end": 5.0e-7, "warmup": 25, "seed": 215, "desc": "SFT: unused complex_v8/v9 + targeted_v11..14 + schema/complex anchor"},
    {"id": "r16", "type": "orpo", "pools": ["sp_a"], "max_iters": 1200, "lr": 3.0e-6, "lr_end": 3.0e-7, "seed": 216, "desc": "ORPO #4: on-policy r15 rollouts on 600 fresh selfplay/pool.jsonl (A)"},
    {"id": "r17", "type": "sft", "data": "qwen4_pilot/data_r17", "iters": 2400, "lr": 4.5e-6, "lr_end": 4.5e-7, "warmup": 25, "seed": 217, "desc": "SFT: nested_v20 + harness_pilot + data_q9h2 long multi-CTE refresh"},
    {"id": "r18", "type": "orpo", "pools": ["r5", "r6", "star"], "max_iters": 1200, "lr": 2.5e-6, "lr_end": 2.5e-7, "seed": 218, "desc": "ORPO #5: on-policy r17 rollouts on q9r5 traps + q9r6 shift + star (Midpoint Full Eval)", "full_eval": True},
    {"id": "r19", "type": "sft", "data": "qwen4_pilot/data_r19", "iters": 2400, "lr": 4.0e-6, "lr_end": 4.0e-7, "warmup": 25, "seed": 219, "desc": "SFT: unused data_q9e slice D + classic_v10 + schema_v15 anchor"},
    {"id": "r20", "type": "sft", "data": "qwen4_pilot/data_r20", "iters": 2400, "lr": 3.5e-6, "lr_end": 3.5e-7, "warmup": 25, "seed": 220, "desc": "SFT: full-diversity hard mix (complex_v8/v16 + nested_v20 + long_v21b)"},
    {"id": "r21", "type": "orpo", "pools": ["sp_b", "fix"], "max_iters": 1200, "lr": 2.0e-6, "lr_end": 2.0e-7, "seed": 221, "desc": "ORPO #6: on-policy r20 rollouts on 600 fresh selfplay/pool.jsonl (B) + fix_pool"},
    {"id": "r22", "type": "orpo", "pools": ["r5", "r6", "star"], "max_iters": 1000, "lr": 1.8e-6, "lr_end": 1.8e-7, "seed": 222, "desc": "ORPO #7: on-policy r21 rollouts on q9r5 traps + q9r6 shift + star"},
    {"id": "r23", "type": "sft", "data": "qwen4_pilot/data_r23", "iters": 1600, "lr": 2.0e-6, "lr_end": 2.0e-7, "warmup": 20, "seed": 223, "desc": "SFT: final ultra-low-LR balanced polish + blend sweep + Full 11-Suite Eval", "full_eval": True, "final_blend_p2": True},
]


def run_orpo_p2(rid: str, resume_dir: Path, pools: list[str], max_iters: int, lr: float, lr_end: float, seed: int) -> tuple[Path, dict]:
    gen_cmd = [r10.PY_Q4, "-u", str(r10.Q4 / "generate_eval.py"), "--model", r10.MODEL, "--adapter", str(resume_dir)]
    pool_map = {
        "r5": (str(r10.P35 / "q9r5/pool.jsonl"), 2560),
        "r6": (str(r10.P35 / "q9r6/pool.jsonl"), 2048),
        "fix": (str(r10.P35 / "selfplay/fix_pool.jsonl"), 2048),
        "star": (str(r10.P35 / "selfplay/star_pool.jsonl"), 2048),
        "sp_a": (str(r10.Q4 / "data_sp_a/pool.jsonl"), 2048),
        "sp_b": (str(r10.Q4 / "data_sp_b/pool.jsonl"), 2048),
    }
    pred_files: dict[str, Path] = {}
    for pkey in pools:
        ppath, mt = pool_map[pkey]
        out_p = r10.LOGS / f"preds_{rid}_pool_{pkey}.jsonl"
        pred_files[pkey] = out_p
        gen_cmd += ["--set", f"{ppath}:0:{mt}", "--out", str(out_p)]
    r10.run_cmd(gen_cmd, cwd=r10.ROOT, log_path=r10.LOGS / f"collect_{rid}.log", spark=False)

    data_dir = r10.Q4 / f"data_{rid}"
    b_cmd = [r10.PY_SPARK, "-u", str(r10.Q4 / "build_orpo_data.py"), "--out", str(data_dir), "--seed", str(2000 + seed)]
    if "r5" in pools:
        b_cmd += ["--r5-pool", pool_map["r5"][0], "--r5-preds", str(pred_files["r5"])]
    if "r6" in pools:
        b_cmd += ["--r6-pool", pool_map["r6"][0], "--r6-preds", str(pred_files["r6"])]
    for ckey in ("fix", "star", "sp_a", "sp_b"):
        if ckey in pools:
            b_cmd += ["--classic-pool", f"{pool_map[ckey][0]}:{pred_files[ckey]}"]
    r10.run_cmd(b_cmd, cwd=r10.ROOT, log_path=r10.LOGS / f"build_{rid}.log", spark=True)

    stats = json.loads((data_dir / "stats.json").read_text())
    n_tr = stats["pref_train"]
    out_adp = r10.Q4 / f"adapters_{rid}"
    if n_tr < 10:
        print(f"[{rid}] Only {n_tr} preference failures found — model already aced pool! Copying {resume_dir}.", flush=True)
        r10.run_cmd(["cp", "-R", str(resume_dir), str(out_adp)], cwd=r10.ROOT)
        return out_adp, {"skipped_orpo_few_fails": n_tr}

    epochs = 3 if n_tr >= 80 else 4
    n_pref = epochs * n_tr
    actual_max = min(max(max_iters, int(n_pref * 2.5)), 1600)
    replay_ratio = max(1.5, (actual_max - n_pref) / max(n_tr, 1))

    p_cmd = [
        r10.PY_Q4, "-u", str(r10.Q4 / "pref_q4.py"),
        "--resume-adapter-dir", str(resume_dir.relative_to(r10.MLX)),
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
    r10.run_cmd(p_cmd, cwd=r10.MLX, log_path=r10.LOGS / f"train_{rid}.log", spark=False)
    return out_adp, {"pref_train": n_tr, "pref_valid": stats["pref_valid"], "epochs": epochs, "max_iters": actual_max}


def main() -> None:
    assert r10.STATE_PATH.exists(), "Run Part 1 (r4-r13) first so campaign_10r_state.json exists."
    state = json.loads(r10.STATE_PATH.read_text())
    done_ids = {h["id"] for h in state["history"]}
    assert "r13" in done_ids, f"Part 1 not finished yet (done: {sorted(done_ids)})"
    r13_adapter = Path(state["active_adapter"])
    print(f"Starting Part 2 (r14 -> r23) from active adapter: {r13_adapter} (gate {state['active_gate_total']}/592)", flush=True)

    for r in ROUNDS_P2:
        rid = r["id"]
        if rid in done_ids:
            continue
        t0 = time.time()
        prev_adapter = Path(state["active_adapter"])
        prev_gate = dict(state["active_gate"])
        print(f"\n==================== ROUND {rid.upper()}: {r['desc']} ====================", flush=True)
        print(f"Starting from active adapter: {prev_adapter} (gate {r10.gate_total(prev_gate)}/592)", flush=True)

        extra_meta = {}
        if r["type"] == "sft":
            y = r10.write_sft_yaml(rid, prev_adapter, r["data"], r["iters"], r["lr"], r["lr_end"], r["warmup"], r["seed"])
            r10.run_cmd([r10.PY_Q4, "-u", "qwen4_pilot/lora_q4.py", "-c", str(y.relative_to(r10.MLX))], cwd=r10.MLX, log_path=r10.LOGS / f"train_{rid}.log", spark=False)
            new_adapter = r10.Q4 / f"adapters_{rid}"
        else:
            new_adapter, extra_meta = run_orpo_p2(rid, prev_adapter, r["pools"], r["max_iters"], r["lr"], r["lr_end"], r["seed"])

        new_gate = r10.run_eval_suites(rid, new_adapter, r10.FAST_SUITES)
        chosen_adapter, chosen_gate, decision = new_adapter, new_gate, "promote"

        if not (r10.is_clean(new_gate) and r10.gate_total(new_gate) >= r10.gate_total(prev_gate)):
            print(f"[{rid}] Raw gate {r10.gate_total(new_gate)}/592 vs prev {r10.gate_total(prev_gate)}/592 -> trying 50/50 blend...", flush=True)
            blend_dir = r10.Q4 / f"adapters_{rid}_w50"
            r10.run_cmd([r10.PY_Q4, str(r10.Q4 / "blend_adapters.py"), "--a", str(prev_adapter), "--b", str(new_adapter), "--w", "0.5", "--out", str(blend_dir)], cwd=r10.ROOT)
            b_gate = r10.run_eval_suites(f"{rid}_w50", blend_dir, r10.FAST_SUITES)
            cands = [
                ("keep_prev", prev_adapter, prev_gate),
                ("blend_w50", blend_dir, b_gate),
                ("promote_raw", new_adapter, new_gate),
            ]
            clean_cands = [c for c in cands if r10.is_clean(c[2])]
            decision, chosen_adapter, chosen_gate = max(clean_cands or cands, key=lambda c: (r10.gate_total(c[2]), c[2]["dev_long_25"]))
            print(f"[{rid}] Gate decision: {decision} -> {chosen_adapter.name} ({r10.gate_total(chosen_gate)}/592)", flush=True)

        if r.get("final_blend_p2"):
            best_adp, best_g = chosen_adapter, chosen_gate
            # Sweep blends against r13 anchor (if different)
            if r13_adapter != chosen_adapter:
                for w in (0.50, 0.70):
                    wtag = f"{rid}_vs_r13_w{int(w*100)}"
                    bdir = r10.Q4 / f"adapters_{wtag}"
                    r10.run_cmd([r10.PY_Q4, str(r10.Q4 / "blend_adapters.py"), "--a", str(r13_adapter), "--b", str(chosen_adapter), "--w", str(w), "--out", str(bdir)], cwd=r10.ROOT)
                    bg = r10.run_eval_suites(wtag, bdir, r10.FAST_SUITES)
                    if r10.is_clean(bg) and r10.gate_total(bg) > r10.gate_total(best_g):
                        best_adp, best_g = bdir, bg
                        decision = f"final_blend_{wtag}"
            chosen_adapter, chosen_gate = best_adp, best_g

        state["active_adapter"] = str(chosen_adapter)
        state["active_gate"] = chosen_gate
        state["active_gate_total"] = r10.gate_total(chosen_gate)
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
        r10.save_state(state)

        if r.get("full_eval"):
            ftag = f"{rid}_full"
            print(f"\n=== Running Full 11-Suite Eval for {ftag} ({chosen_adapter.name}) ===", flush=True)
            extra_scores = r10.run_eval_suites(ftag, chosen_adapter, r10.FULL_EXTRA_SUITES)
            state["full_evals"][f"{rid} ({chosen_adapter.name})"] = {**chosen_gate, **extra_scores}
            r10.save_state(state)

    print("\n=== PART 2 (r14 -> r23) COMPLETE ===", flush=True)
    print(r10.BOARD_PATH.read_text(), flush=True)


if __name__ == "__main__":
    main()
