#!/usr/bin/env python3
"""Sample host memory (/proc/meminfo) every N seconds into a JSON Lines file, for the pilot memory
check. Container memory comes from the collectors' metrics topic.

  python testbed/host_mem.py out.jsonl --every 30 --until-epoch 1797100000
"""
import argparse
import json
import time

ap = argparse.ArgumentParser()
ap.add_argument("out")
ap.add_argument("--every", type=float, default=30)
ap.add_argument("--until-epoch", type=float, required=True)
a = ap.parse_args()
with open(a.out, "a", buffering=1) as f:
    while time.time() < a.until_epoch:
        m = {}
        for line in open("/proc/meminfo"):
            k, v = line.split(":")
            m[k] = int(v.split()[0]) * 1024
        f.write(json.dumps({"t_epoch": round(time.time(), 1), "total": m["MemTotal"], "available": m["MemAvailable"],
                            "used": m["MemTotal"] - m["MemAvailable"]}) + "\n")
        time.sleep(a.every)
