#!/bin/zsh
# nested_v20 full build (q9h/q9h2): 6,000 candidates (seed 20) on schema_v15 training domains, Spark-verified.
# The raw files were deleted in the 2026-11-29 cleanup; this reproduces them for data_q9h2 (full-retrain fallback).
cd /Users/praponb/GitHub/Finetuning-LLM/sql2pyspark-mlx
echo "start $(date '+%F %T')"
.venv/bin/python nested_v20/generate.py --n 6000 --seed 20 --out nested_v20/raw/cands.jsonl
.venv/bin/python nested_v20/verify.py nested_v20/raw/cands.jsonl nested_v20/raw/verified.jsonl --workers 3 2>&1 | grep -vE 'Warning|require_minimum'
echo "end $(date '+%F %T')"
