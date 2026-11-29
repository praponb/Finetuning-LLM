#!/bin/zsh
# long_v21 full build (q9h): train candidates (seed 21) + dev_long candidates (seed 777, longpipe only), Spark-verified.
cd /Users/praponb/GitHub/Finetuning-LLM/sql2pyspark-mlx
echo "start $(date '+%F %T')"
.venv/bin/python long_v21/generate.py --n 7000 --seed 21 --out long_v21/raw/cands.jsonl
.venv/bin/python long_v21/generate.py --n 180 --seed 777 --family longpipe --prefix dv --out long_v21/raw/dev_cands.jsonl
.venv/bin/python nested_v20/verify.py long_v21/raw/dev_cands.jsonl long_v21/raw/dev_verified.jsonl --workers 3 2>&1 | grep -vE 'Warning|require_minimum'
.venv/bin/python nested_v20/verify.py long_v21/raw/cands.jsonl long_v21/raw/verified.jsonl --workers 3 2>&1 | grep -vE 'Warning|require_minimum'
echo "end $(date '+%F %T')"
