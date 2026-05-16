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
