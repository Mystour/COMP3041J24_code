#!/usr/bin/env bash
set -euo pipefail
DATASET="${1:?dataset path required}"
cd "$(dirname "$0")"
START=$(python3 -c 'import time; print(time.perf_counter())')
cat "$DATASET" | python3 mapper.py | sort | python3 reducer.py > output.tsv
head -n 10 output.tsv > top10.tsv
END=$(python3 -c 'import time; print(time.perf_counter())')
echo "[Job 3] $(python3 -c "print(f'{$END - $START:.4f}')")s ($(wc -l < output.tsv | tr -d ' ') keys total)"
echo "--- top 10 ---"
cat top10.tsv
