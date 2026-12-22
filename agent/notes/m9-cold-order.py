"""
Do cold random reads profit from a warm measurement of the same objects that ran before them?

Usage: python m9-cold-order.py benchmark.jsonl. Why: m9-round5.md, "The benchmark".
"""

import json
import statistics
import sys
from pathlib import Path

warm_done = set()
cold = []
for text in Path(sys.argv[1]).read_text().splitlines():
    line = json.loads(text)
    if "environment" in line or line["suite"] != "random" or "error" in line["result"]:
        continue
    p = line["parameters"]
    case = (line["dataset"], line["system"], p["what"], p["readers"])
    if p["cache"] == "warm":
        warm_done.add((case, p["repetition"]))
    else:
        after = (case, p["repetition"]) in warm_done
        cold.append((case, after, statistics.median(line["result"]["latencies_ms"])))
for case, after, median in sorted(cold):
    print(*case, "after warm" if after else "before warm", f"median {median:.2f} ms")
print(f"{len(cold)} cold measurements, {sum(after for _, after, _ in cold)} after their warm one")
