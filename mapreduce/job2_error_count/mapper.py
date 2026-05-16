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
