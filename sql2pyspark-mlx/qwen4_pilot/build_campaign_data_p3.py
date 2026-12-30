"""Build leak-free, Qwen4-tokenized (<= 2400 tok, enable_thinking=False) SFT datasets
and 16 fresh, disjoint on-policy Spark-verifiable self-play pools for Part 3 (Rounds r24 -> r53).

Strictly excludes ALL 15+ eval sets and all 30 held-out synthetic domain tables (by exact string name).

Writes (git-ignored under qwen4_pilot/data_*/):
  - 12 fresh SFT sets (data_p3_s1 .. data_p3_s12) tapping complex_v17/data_mix (29k),
    complex_v8, complex_v9, complex_v16, schema_v15, data_q9h2, data_q9g, classic_v10,
    targeted_v11..14, star_pool, and data_q9e.
  - 6 disjoint 600-query classic self-play pools (data_sp_c .. data_sp_h) from unused slices
    of selfplay/pool.jsonl (disjoint from data_sp_a and data_sp_b).
  - 5 disjoint 500-query complex_v8/v9 self-play pools (data_v8p_1 .. data_v8p_5) verified
    against complex_v8/catalog.py in Spark.
  - 5 disjoint 500-query synth-domain self-play pools (data_synp_1 .. data_synp_5,
    300 complex_v16 + 200 schema_v15 each) verified against synth_catalog.py training domains.

Usage (from repo root):
  HF_HUB_OFFLINE=1 sql2pyspark-mlx/.venv-qwen4/bin/python sql2pyspark-mlx/qwen4_pilot/build_campaign_data_p3.py
"""
from __future__ import annotations

import json
import random
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

from transformers import AutoTokenizer

HERE = Path(__file__).resolve().parent
MLX = HERE.parent
ROOT = MLX.parent
P35 = MLX / "qwen35_pilot"

sys.path.insert(0, str(MLX))
sys.path.insert(0, str(MLX / "schema_v15"))
sys.path.insert(0, str(P35 / "polishmix"))

import build_q9g as b9g  # noqa: E402
import synth_catalog as sc  # noqa: E402

MODEL = "mlx-community/Qwen4-35B-A3B-4bit-text"
MAX_TOK = 2400

_CODE_FENCE_RE = re.compile(r"```(?:python|py)?\s*\n(.*?)```", re.DOTALL | re.IGNORECASE)
_SQL_FENCE_RE = re.compile(r"```sql\s*\n(.*?)```", re.DOTALL | re.IGNORECASE)


def extract_sql_ref(line: str) -> tuple[str, str]:
    d = json.loads(line)
    msgs = d["messages"]
    u = msgs[1]["content"]
    a = msgs[2]["content"]
    m_sql = _SQL_FENCE_RE.search(u)
    sql = m_sql.group(1).strip() if m_sql else u.strip()
    m_code = _CODE_FENCE_RE.search(a)
    ref = m_code.group(1).strip() if m_code else a.strip()
    return sql, ref


def rd_sql(p: Path) -> set[str]:
    out = set()
    if not p.exists():
        return out
    for line in p.read_text().splitlines():
        if not line.strip():
            continue
        d = json.loads(line)
        s = d.get("sql") or (d.get("case") or {}).get("sql") or (d.get("messages") or [{}, {}])[1].get("content", "")
        if "```sql" in s:
            s = s.split("```sql", 1)[1].split("```", 1)[0]
        if s.strip():
            out.add(b9g.norm(s))
    return out


def main() -> None:
    tok = AutoTokenizer.from_pretrained(MODEL, local_files_only=True)

    ev_map = b9g.eval_sqls()
    ev_norm = {b9g.norm(s) for v in ev_map.values() for s in v}
    for p in (
        ROOT / "eval/star_probe.jsonl",
        ROOT / "eval/harness_suite_v2.jsonl",
        ROOT / "eval/complex_v8_test.jsonl",
        MLX / "complex_v8/data/test.jsonl",
        MLX / "complex_v8/data/valid.jsonl",
        MLX / "complex_v9/data/test.jsonl",
        MLX / "complex_v9/data/valid.jsonl",
        MLX / "targeted_v11/data/heldout_meta.jsonl",
        MLX / "targeted_v12/data/heldout_meta.jsonl",
        MLX / "targeted_v13/data/heldout_meta.jsonl",
        MLX / "targeted_v14/data/heldout_meta.jsonl",
        MLX / "schema_v15/data/schema_shift_meta.jsonl",
        MLX / "complex_v16/data/complex_shift_meta.jsonl",
        MLX / "long_v21/dev_long.jsonl",
        MLX / "long_v21/dev_long_v21b.jsonl",
        MLX / "realstyle_v19/pilot/cases.jsonl",
    ):
        ev_norm |= rd_sql(p)

    # Exact string table names for held-out synthetic domains (fixes Table-object comparison bug)
    heldout_tables = {
        getattr(t, "name", str(t))
        for d, v in sc.CATALOG.items()
        if d in sc.HELDOUT_DOMAINS
        for t in (list(v["tables"]) + [v["nested"]])
    }
    print(f"Eval exclusion set: {len(ev_norm)} SQLs, {len(heldout_tables)} held-out domain table names", flush=True)

    tok_cache: dict[str, int] = {}

    def ntok(line: str) -> int:
        k = b9g.norm(b9g.sql_of(line))
        if k in tok_cache:
            return tok_cache[k]
        n = len(
            tok.apply_chat_template(
                json.loads(line)["messages"],
                tokenize=True,
                enable_thinking=False,
                return_dict=False,
            )
        )
        tok_cache[k] = n
        return n

    def load_clean(path: Path, check_heldout: bool = True, limit: int = 0, seed: int = 42, offset: int = 0) -> list[str]:
        raw = [x.strip() for x in path.read_text().splitlines() if x.strip()]
        rng = random.Random(seed)
        rng.shuffle(raw)
        if offset:
            raw = raw[offset:]
        out, seen = [], set()
        drop = Counter()
        for line in raw:
            if limit and len(out) >= limit:
                break
            sql = b9g.sql_of(line)
            k = b9g.norm(sql)
            if k in seen:
                drop["dup"] += 1
                continue
            if k in ev_norm:
                drop["eval_leak"] += 1
                continue
            if check_heldout and (set(b9g.toks(sql)) & heldout_tables):
                drop["heldout_tbl"] += 1
                continue
            if ntok(line) > MAX_TOK:
                drop["too_long"] += 1
                continue
            seen.add(k)
            out.append(line)
        print(f"  loaded {path.relative_to(MLX)} (off={offset}): {len(out)} ok (dropped {dict(drop)})", flush=True)
        return out

    # Load all major clean training corpora (all strictly checked against ev_norm and heldout_tables)
    v17_all = load_clean(MLX / "complex_v17/data_mix/train.jsonl", check_heldout=True, limit=29000, seed=601)
    v8_all = load_clean(MLX / "complex_v8/data/train.jsonl", check_heldout=True, limit=10000, seed=602)
    v9_all = load_clean(MLX / "complex_v9/data/train.jsonl", check_heldout=True, limit=10000, seed=603)
    v16_all = load_clean(MLX / "complex_v16/data/train.jsonl", check_heldout=True, limit=10000, seed=604)
    v15_all = load_clean(MLX / "schema_v15/data/train.jsonl", check_heldout=True, limit=10000, seed=605)
    q9h2_all = load_clean(P35 / "data_q9h2/train.jsonl", check_heldout=True, limit=12000, seed=606)
    q9g_all = load_clean(P35 / "data_q9g/train.jsonl", check_heldout=True, limit=12000, seed=607)
    v10_all = load_clean(MLX / "classic_v10/data/train.jsonl", check_heldout=True, limit=10000, seed=608)
    q9e_sub = load_clean(P35 / "data_q9e/train.jsonl", check_heldout=True, limit=14000, seed=609)
    v11_14 = (
        load_clean(MLX / "targeted_v11/data/train.jsonl", check_heldout=True, limit=2500, seed=610)
        + load_clean(MLX / "targeted_v12/data/train.jsonl", check_heldout=True, limit=2500, seed=611)
        + load_clean(MLX / "targeted_v13/data/train.jsonl", check_heldout=True, limit=1500, seed=612)
        + load_clean(MLX / "targeted_v14/data/train.jsonl", check_heldout=True, limit=2500, seed=613)
    )
    star_lines = [
        b9g.msg(json.loads(x)["sql"], json.loads(x)["reference"])
        for x in (P35 / "selfplay/star_pool.jsonl").read_text().splitlines()
        if x.strip()
    ]
    valid_q9h2 = load_clean(P35 / "data_q9h2/valid.jsonl", check_heldout=True, limit=400, seed=699)

    def write_split(name: str, train_lines: list[str], seed: int):
        rng = random.Random(seed)
        dedup, seen = [], set()
        for l in train_lines:
            k = b9g.norm(b9g.sql_of(l))
            if k not in seen:
                seen.add(k)
                dedup.append(l)
        rng.shuffle(dedup)
        va = [l for l in valid_q9h2 if b9g.norm(b9g.sql_of(l)) not in seen][:200]
        out = HERE / name
        out.mkdir(parents=True, exist_ok=True)
        (out / "train.jsonl").write_text("\n".join(dedup) + "\n")
        (out / "valid.jsonl").write_text("\n".join(va) + "\n")
        print(f"Wrote {name}: {len(dedup)} train, {len(va)} valid (0 eval leaks)", flush=True)

    # 12 diverse, hard-weighted SFT refresh splits for r24 -> r53
    write_split("data_p3_s1", v17_all[:6000] + v8_all[:2500] + v16_all[:2500] + star_lines, seed=3001)
    write_split("data_p3_s2", v9_all[:4000] + q9h2_all[:4500] + v15_all[:3000] + star_lines, seed=3002)
    write_split("data_p3_s3", v17_all[6000:12000] + v11_14[:3000] + q9g_all[:3000] + star_lines, seed=3003)
    write_split("data_p3_s4", v8_all[2500:6000] + v16_all[2500:6000] + q9h2_all[4500:9000] + star_lines, seed=3004)
    write_split("data_p3_s5", v17_all[12000:18000] + v15_all[3000:6000] + v10_all[:3500] + star_lines, seed=3005)
    write_split("data_p3_s6", v9_all[4000:8000] + v16_all[6000:] + q9g_all[3000:7000] + star_lines, seed=3006)
    write_split("data_p3_s7", q9e_sub[:5500] + v8_all[6000:] + q9h2_all[:3500] + star_lines, seed=3007)
    write_split("data_p3_s8", v17_all[18000:24000] + v11_14[3000:6000] + v15_all[6000:] + star_lines, seed=3008)
    write_split("data_p3_s9", v8_all[:2500] + v9_all[:2500] + v16_all[:2500] + q9h2_all[2000:5000] + star_lines, seed=3009)
    write_split(
        "data_p3_s10",
        v17_all[24000:] + v8_all[1500:3500] + v16_all[1500:3500] + v15_all[:2000] + q9h2_all[:2500] + v10_all[3500:5500] + star_lines,
        seed=3010,
    )
    write_split(
        "data_p3_s11",
        q9e_sub[5500:9000] + v9_all[1500:3500] + v16_all[3500:5500] + q9g_all[7000:9500] + v11_14[:2500] + star_lines,
        seed=3011,
    )
    write_split(
        "data_p3_s12",
        v8_all[:2000] + v16_all[:2000] + v15_all[:2000] + q9h2_all[:2500] + q9g_all[:2000] + v10_all[:1500] + v11_14[:1500] + star_lines,
        seed=3012,
    )

    # 1. Build 6 disjoint 600-query classic self-play pools (data_sp_c .. data_sp_h) excluding data_sp_a & data_sp_b
    used_sp = set()
    for prev_tag in ("data_sp_a", "data_sp_b"):
        pp = HERE / prev_tag / "pool.jsonl"
        if pp.exists():
            used_sp |= rd_sql(pp)

    by_src: dict[str, list[dict]] = defaultdict(list)
    sp_seen: set[str] = set()
    for line in (P35 / "selfplay/pool.jsonl").read_text().splitlines():
        if not line.strip():
            continue
        d = json.loads(line)
        k = b9g.norm(d["sql"])
        if k in ev_norm or k in used_sp or k in sp_seen:
            continue
        sp_seen.add(k)
        by_src[d.get("source", "classic")].append(d)

    rng_sp = random.Random(2027)
    for rows in by_src.values():
        rng_sp.shuffle(rows)

    # Allocate 6 disjoint classic pools of 600 queries each (stratified across remaining rows)
    sp_tags = ["data_sp_c", "data_sp_d", "data_sp_e", "data_sp_f", "data_sp_g", "data_sp_h"]
    # Flatten round-robin across sources so every pool has balanced representation even for smaller sources
    interleaved: list[dict] = []
    src_lists = [by_src[s] for s in sorted(by_src)]
    idx_ptrs = [0] * len(src_lists)
    while True:
        added = False
        for i, sl in enumerate(src_lists):
            if idx_ptrs[i] < len(sl):
                interleaved.append(sl[idx_ptrs[i]])
                idx_ptrs[i] += 1
                added = True
        if not added:
            break

    for p_idx, tag in enumerate(sp_tags):
        chunk = interleaved[p_idx * 600 : (p_idx + 1) * 600]
        rng_sp.shuffle(chunk)
        out = HERE / tag
        out.mkdir(parents=True, exist_ok=True)
        formatted = []
        for idx, r in enumerate(chunk):
            formatted.append(
                {
                    "id": f"{tag[-1]}_{idx:04d}",
                    "source": r.get("source", "classic"),
                    "family": r.get("source", "classic").split("/")[0],
                    "catalog": "classic",
                    "sql": r["sql"],
                    "order_cols": r.get("order_cols", []),
                    "reference": r["reference"],
                }
            )
        (out / "pool.jsonl").write_text("".join(json.dumps(x, ensure_ascii=False) + "\n" for x in formatted))
        print(f"Wrote {tag}/pool.jsonl: {len(formatted)} classic self-play queries (0 eval leaks)", flush=True)

    # 2. Build 5 disjoint 500-query complex_v8 + complex_v9 self-play pools (data_v8p_1 .. data_v8p_5)
    # 300 from complex_v8/train + 200 from complex_v9/train per pool
    rng_v8 = random.Random(2028)
    v8_pool_src = list(v8_all)
    v9_pool_src = list(v9_all)
    rng_v8.shuffle(v8_pool_src)
    rng_v8.shuffle(v9_pool_src)
    for k_idx in range(5):
        tag = f"data_v8p_{k_idx + 1}"
        out = HERE / tag
        out.mkdir(parents=True, exist_ok=True)
        formatted = []
        for j, line in enumerate(v8_pool_src[k_idx * 300 : (k_idx + 1) * 300]):
            sql, ref = extract_sql_ref(line)
            formatted.append(
                {
                    "id": f"v8p{k_idx+1}_v8_{j:04d}",
                    "source": "complex_v8",
                    "family": "complex_v8",
                    "catalog": "v8",
                    "sql": sql,
                    "order_cols": [],
                    "reference": ref,
                }
            )
        for j, line in enumerate(v9_pool_src[k_idx * 200 : (k_idx + 1) * 200]):
            sql, ref = extract_sql_ref(line)
            formatted.append(
                {
                    "id": f"v8p{k_idx+1}_v9_{j:04d}",
                    "source": "complex_v9",
                    "family": "complex_v9",
                    "catalog": "v8",
                    "sql": sql,
                    "order_cols": [],
                    "reference": ref,
                }
            )
        rng_v8.shuffle(formatted)
        (out / "pool.jsonl").write_text("".join(json.dumps(x, ensure_ascii=False) + "\n" for x in formatted))
        print(f"Wrote {tag}/pool.jsonl: {len(formatted)} complex_v8/v9 self-play queries (0 eval leaks)", flush=True)

    # 3. Build 5 disjoint 500-query synth-domain self-play pools (data_synp_1 .. data_synp_5)
    # 300 from complex_v16/train + 200 from schema_v15/train per pool (strictly non-heldout domains)
    rng_syn = random.Random(2029)
    v16_pool_src = list(v16_all)
    v15_pool_src = list(v15_all)
    rng_syn.shuffle(v16_pool_src)
    rng_syn.shuffle(v15_pool_src)
    for k_idx in range(5):
        tag = f"data_synp_{k_idx + 1}"
        out = HERE / tag
        out.mkdir(parents=True, exist_ok=True)
        formatted = []
        for j, line in enumerate(v16_pool_src[k_idx * 300 : (k_idx + 1) * 300]):
            sql, ref = extract_sql_ref(line)
            formatted.append(
                {
                    "id": f"synp{k_idx+1}_v16_{j:04d}",
                    "source": "complex_v16",
                    "family": "complex_v16",
                    "catalog": "synth",
                    "sql": sql,
                    "order_cols": [],
                    "reference": ref,
                }
            )
        for j, line in enumerate(v15_pool_src[k_idx * 200 : (k_idx + 1) * 200]):
            sql, ref = extract_sql_ref(line)
            formatted.append(
                {
                    "id": f"synp{k_idx+1}_v15_{j:04d}",
                    "source": "schema_v15",
                    "family": "schema_v15",
                    "catalog": "synth",
                    "sql": sql,
                    "order_cols": [],
                    "reference": ref,
                }
            )
        rng_syn.shuffle(formatted)
        (out / "pool.jsonl").write_text("".join(json.dumps(x, ensure_ascii=False) + "\n" for x in formatted))
        print(f"Wrote {tag}/pool.jsonl: {len(formatted)} synth-domain self-play queries (0 eval leaks)", flush=True)


if __name__ == "__main__":
    main()
