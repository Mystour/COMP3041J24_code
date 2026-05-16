#!/usr/bin/env bash
# COMP3041J Mini-Project 2 — bootstrap, run, validate, time, report
# =================================================================
# Usage:  bash run_all.sh <path-to-Comp3041J-MiniProject-2-Dataset.csv>
# Output: copy everything between '==== START ====' and '==== END ===='
#         markers back into the chat.

set -euo pipefail

DATASET_SRC="${1:?Usage: bash run_all.sh <path-to-dataset.csv>}"
[[ -f "$DATASET_SRC" ]] || { echo "ERROR: dataset not found: $DATASET_SRC" >&2; exit 1; }

WORK="$(pwd)/project2"
mkdir -p "$WORK"/{data,mapreduce/{job1_request_count,job2_error_count,job3_slow_endpoints},ray_task}
cd "$WORK"
cp "$DATASET_SRC" data/
DATASET="$WORK/data/$(basename "$DATASET_SRC")"

# ============================================================
# Write code files (heredocs; overwrites existing)
# ============================================================

# ---- Job 1 ----
cat > mapreduce/job1_request_count/mapper.py <<'PYEOF'
#!/usr/bin/env python3
import sys
for i, line in enumerate(sys.stdin):
    if i == 0 and line.startswith("timestamp,"): continue
    line = line.rstrip("\r\n")
    if not line: continue
    parts = line.split(",")
    if len(parts) != 10: continue
    service = parts[3].strip()
    if not service: continue
    print(f"{service}\t1")
PYEOF

cat > mapreduce/job1_request_count/reducer.py <<'PYEOF'
#!/usr/bin/env python3
import sys
from collections import defaultdict
counts = defaultdict(int)
for line in sys.stdin:
    line = line.rstrip("\n")
    if not line: continue
    try:
        k, v = line.split("\t", 1)
        counts[k] += int(v)
    except ValueError: continue
for s, t in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])):
    print(f"{s}\t{t}")
PYEOF

cat > mapreduce/job1_request_count/run_local.sh <<'BASHEOF'
#!/usr/bin/env bash
set -euo pipefail
DATASET="${1:?dataset path required}"
cd "$(dirname "$0")"
START=$(python3 -c 'import time; print(time.perf_counter())')
cat "$DATASET" | python3 mapper.py | sort | python3 reducer.py > output.tsv
END=$(python3 -c 'import time; print(time.perf_counter())')
echo "[Job 1] $(python3 -c "print(f'{$END - $START:.4f}')")s"
cat output.tsv
BASHEOF

# ---- Job 2 ----
cat > mapreduce/job2_error_count/mapper.py <<'PYEOF'
#!/usr/bin/env python3
import sys
for i, line in enumerate(sys.stdin):
    if i == 0 and line.startswith("timestamp,"): continue
    line = line.rstrip("\r\n")
    if not line: continue
    parts = line.split(",")
    if len(parts) != 10: continue
    service = parts[3].strip()
    if not service: continue
    try: status = int(parts[6])
    except ValueError: continue
    if status >= 500:
        print(f"{service}\t1")
PYEOF

cat > mapreduce/job2_error_count/reducer.py <<'PYEOF'
#!/usr/bin/env python3
import sys
from collections import defaultdict
counts = defaultdict(int)
for line in sys.stdin:
    line = line.rstrip("\n")
    if not line: continue
    try:
        k, v = line.split("\t", 1)
        counts[k] += int(v)
    except ValueError: continue
for s, t in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])):
    print(f"{s}\t{t}")
PYEOF

cat > mapreduce/job2_error_count/run_local.sh <<'BASHEOF'
#!/usr/bin/env bash
set -euo pipefail
DATASET="${1:?dataset path required}"
cd "$(dirname "$0")"
START=$(python3 -c 'import time; print(time.perf_counter())')
cat "$DATASET" | python3 mapper.py | sort | python3 reducer.py > output.tsv
END=$(python3 -c 'import time; print(time.perf_counter())')
echo "[Job 2] $(python3 -c "print(f'{$END - $START:.4f}')")s"
cat output.tsv
BASHEOF

# ---- Job 3 ----
cat > mapreduce/job3_slow_endpoints/mapper.py <<'PYEOF'
#!/usr/bin/env python3
import sys
for i, line in enumerate(sys.stdin):
    if i == 0 and line.startswith("timestamp,"): continue
    line = line.rstrip("\r\n")
    if not line: continue
    parts = line.split(",")
    if len(parts) != 10: continue
    service = parts[3].strip()
    endpoint = parts[4].strip()
    if not service or not endpoint: continue
    try: rt = int(parts[7])
    except ValueError: continue
    if rt > 800:
        print(f"{service},{endpoint}\t1")
PYEOF

cat > mapreduce/job3_slow_endpoints/reducer.py <<'PYEOF'
#!/usr/bin/env python3
import sys
from collections import defaultdict
counts = defaultdict(int)
for line in sys.stdin:
    line = line.rstrip("\n")
    if not line: continue
    try:
        k, v = line.split("\t", 1)
        counts[k] += int(v)
    except ValueError: continue
for k, t in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])):
    print(f"{k}\t{t}")
PYEOF

cat > mapreduce/job3_slow_endpoints/run_local.sh <<'BASHEOF'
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
BASHEOF

# ---- Ray detect ----
cat > ray_task/ray_detect.py <<'PYEOF'
#!/usr/bin/env python3
import sys, time
from collections import defaultdict
import pandas as pd
import ray

SLOW_THRESHOLD    = 0.20
ERR_THRESHOLD     = 0.10
TIMEOUT_THRESHOLD = 5
N_CHUNKS = 8
SLOW_MS  = 800

def _empty_stats():
    return {"total": 0, "slow": 0, "err5xx": 0, "timeout": 0}

@ray.remote
def partial_stats(chunk_df):
    stats = defaultdict(_empty_stats)
    for row in chunk_df.itertuples(index=False):
        s = stats[row.service_name]
        s["total"] += 1
        if row.response_time_ms > SLOW_MS: s["slow"] += 1
        if row.status_code      >= 500   : s["err5xx"] += 1
        if isinstance(row.error_type, str) and row.error_type == "Timeout":
            s["timeout"] += 1
    return dict(stats)

def chunk_dataframe(df, n):
    size = len(df)
    bounds = [(i * size) // n for i in range(n + 1)]
    return [df.iloc[bounds[i]:bounds[i+1]].copy() for i in range(n)]

def merge_partials(partials):
    merged = defaultdict(_empty_stats)
    for p in partials:
        for svc, s in p.items():
            for k, v in s.items(): merged[svc][k] += v
    return dict(merged)

def detect_degraded(merged):
    out = []
    for svc in sorted(merged.keys()):
        s = merged[svc]
        if s["total"] == 0: continue
        reasons = []
        if s["slow"]/s["total"]   > SLOW_THRESHOLD: reasons.append("high slow request rate")
        if s["err5xx"]/s["total"] > ERR_THRESHOLD : reasons.append("high server error rate")
        if s["timeout"]          >= TIMEOUT_THRESHOLD: reasons.append("repeated timeout errors")
        if reasons: out.append((svc, "; ".join(reasons)))
    return out

def main(dataset_path):
    wall_start = time.perf_counter()
    df = pd.read_csv(dataset_path)
    ray.init(num_cpus=N_CHUNKS, ignore_reinit_error=True, log_to_driver=False)
    compute_start = time.perf_counter()
    chunks = chunk_dataframe(df, N_CHUNKS)
    partials = ray.get([partial_stats.remote(c) for c in chunks])
    merged = merge_partials(partials)
    degraded = detect_degraded(merged)
    compute_elapsed = time.perf_counter() - compute_start

    print("==== Per-service statistics ====")
    print(f"{'service':<22} {'total':>7} {'slow':>6} {'err5xx':>7} {'timeout':>8} {'slow%':>7} {'err%':>7}")
    for svc in sorted(merged.keys()):
        s = merged[svc]
        print(f"{svc:<22} {s['total']:>7} {s['slow']:>6} {s['err5xx']:>7} {s['timeout']:>8} "
              f"{s['slow']/s['total']*100:>6.2f}% {s['err5xx']/s['total']*100:>6.2f}%")
    print()
    print("==== Degraded services ====")
    for svc, reason in degraded:
        print(f"{svc},{reason}")
    with open("ray_degraded_services.txt", "w") as f:
        for svc, reason in degraded:
            f.write(f"{svc},{reason}\n")
    ray.shutdown()
    wall_elapsed = time.perf_counter() - wall_start
    print()
    print(f"Pure compute: {compute_elapsed:.4f}s")
    print(f"Wall clock:   {wall_elapsed:.4f}s")

if __name__ == "__main__":
    main(sys.argv[1])
PYEOF

# ---- Ray validate ----
cat > ray_task/ray_validate.py <<'PYEOF'
#!/usr/bin/env python3
import sys
import pandas as pd
import ray
from ray_detect import (
    chunk_dataframe, partial_stats, merge_partials, detect_degraded,
    SLOW_THRESHOLD, ERR_THRESHOLD, TIMEOUT_THRESHOLD, SLOW_MS, N_CHUNKS,
)

def pandas_ground_truth(df):
    truth = {}
    for svc in sorted(df["service_name"].unique()):
        sub = df[df.service_name == svc]
        truth[svc] = {
            "total":   int(len(sub)),
            "slow":    int((sub.response_time_ms > SLOW_MS).sum()),
            "err5xx":  int((sub.status_code >= 500).sum()),
            "timeout": int((sub.error_type == "Timeout").sum()),
        }
    return truth

def pandas_degraded(truth):
    out = []
    for svc in sorted(truth.keys()):
        s = truth[svc]
        reasons = []
        if s["slow"]/s["total"]   > SLOW_THRESHOLD: reasons.append("high slow request rate")
        if s["err5xx"]/s["total"] > ERR_THRESHOLD : reasons.append("high server error rate")
        if s["timeout"]          >= TIMEOUT_THRESHOLD: reasons.append("repeated timeout errors")
        if reasons: out.append((svc, "; ".join(reasons)))
    return out

def read_job2(path):
    d = {}
    with open(path) as f:
        for line in f:
            line = line.rstrip("\n")
            if not line: continue
            k, v = line.split("\t")
            d[k] = int(v)
    return d

def read_job3_total(path):
    t = 0
    with open(path) as f:
        for line in f:
            line = line.rstrip("\n")
            if not line: continue
            _, c = line.split("\t")
            t += int(c)
    return t

def main():
    dataset, j2_path, j3_path = sys.argv[1], sys.argv[2], sys.argv[3]
    df = pd.read_csv(dataset)
    truth = pandas_ground_truth(df)
    truth_deg = pandas_degraded(truth)

    ray.init(num_cpus=N_CHUNKS, ignore_reinit_error=True, log_to_driver=False)
    chunks = chunk_dataframe(df, N_CHUNKS)
    partials = ray.get([partial_stats.remote(c) for c in chunks])
    merged = merge_partials(partials)
    ray_deg = detect_degraded(merged)
    ray.shutdown()

    ok = True
    print("=== CHECK 1: per-service stats (pandas vs Ray) ===")
    for svc in sorted(truth):
        for metric in ("total","slow","err5xx","timeout"):
            p = truth[svc][metric]
            r = merged.get(svc, {}).get(metric, 0)
            match = (p == r)
            if not match: ok = False
            print(f"  {svc:<22} {metric:<8} pandas={p:>6} ray={r:>6}  {'OK' if match else 'DIFF'}")
    print()
    print("=== CHECK 2: degraded lists ===")
    same = truth_deg == ray_deg
    if not same: ok = False
    print(f"  pandas: {truth_deg}")
    print(f"  ray   : {ray_deg}")
    print(f"  result: {'MATCH' if same else 'MISMATCH'}")
    print()

    j2 = read_job2(j2_path)
    print("=== CHECK 3a: Ray err5xx vs Job 2 ===")
    for svc in sorted(set(j2) | set(merged)):
        r = merged.get(svc, {}).get("err5xx", 0)
        j = j2.get(svc, 0)
        match = (r == j)
        if not match: ok = False
        print(f"  {svc:<22} ray={r:>5} job2={j:>5}  {'OK' if match else 'DIFF'}")
    print()

    j3_total = read_job3_total(j3_path)
    ray_total_slow = sum(s["slow"] for s in merged.values())
    print("=== CHECK 3b: Ray total slow vs Job 3 sum ===")
    print(f"  ray_total_slow={ray_total_slow}  job3_total={j3_total}  "
          f"{'MATCH' if ray_total_slow == j3_total else 'MISMATCH'}")
    if ray_total_slow != j3_total: ok = False
    print()
    print("OVERALL:", "ALL CHECKS PASSED" if ok else "AT LEAST ONE CHECK FAILED")
    sys.exit(0 if ok else 1)

if __name__ == "__main__":
    main()
PYEOF

chmod +x mapreduce/*/*.sh mapreduce/*/*.py ray_task/*.py

# ============================================================
# venv + deps
# ============================================================
if [[ ! -d venv ]]; then
    python3 -m venv venv
fi
# shellcheck disable=SC1091
source venv/bin/activate
pip install --quiet --upgrade pip
pip install --quiet pandas ray

# ============================================================
# Run everything
# ============================================================

echo "==== START ===="
echo
echo "===== ENVIRONMENT ====="
uname -a
python3 --version
python3 -c "import pandas; print('pandas', pandas.__version__)"
python3 -c "import ray;    print('ray   ', ray.__version__)"
if command -v lscpu >/dev/null 2>&1; then
    echo "--- lscpu (first 12 lines) ---"
    lscpu | head -12
elif command -v sysctl >/dev/null 2>&1; then
    echo "--- macOS CPU info ---"
    sysctl -n machdep.cpu.brand_string 2>/dev/null || true
    echo "Logical CPUs: $(sysctl -n hw.ncpu 2>/dev/null || echo unknown)"
fi
echo

echo "===== CORRECTNESS RUN ====="
for job in job1_request_count job2_error_count job3_slow_endpoints; do
    echo "--- MR $job ---"
    bash mapreduce/$job/run_local.sh "$DATASET"
    echo
done

echo "--- Ray detect ---"
( cd ray_task && python3 ray_detect.py "$DATASET" )
echo

echo "--- Ray validate ---"
( cd ray_task && python3 ray_validate.py \
    "$DATASET" \
    "$WORK/mapreduce/job2_error_count/output.tsv" \
    "$WORK/mapreduce/job3_slow_endpoints/output.tsv" )
echo "validate exit code: $?"
echo

echo "===== RUNTIME MEASUREMENT (3 runs each) ====="
for run in 1 2 3; do
    echo "--- run $run ---"
    for job in job1_request_count job2_error_count job3_slow_endpoints; do
        job_output="$(bash mapreduce/$job/run_local.sh "$DATASET" 2>&1)"
        printf '%s\n' "$job_output" | head -1
    done
    ( cd ray_task && python3 ray_detect.py "$DATASET" 2>&1 | grep -E "Pure compute|Wall clock" )
done
echo

echo "===== FINAL OUTPUT FILES ====="
for f in \
    mapreduce/job1_request_count/output.tsv \
    mapreduce/job2_error_count/output.tsv \
    mapreduce/job3_slow_endpoints/output.tsv \
    mapreduce/job3_slow_endpoints/top10.tsv \
    ray_task/ray_degraded_services.txt
do
    echo "--- $f ---"
    cat "$WORK/$f"
    echo
done

echo "==== END ===="
