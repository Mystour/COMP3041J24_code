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
