#!/usr/bin/env python3
"""Summarise one IDAF-TB run directory: incidents executed versus planned, label events, workload
operations, injector errors, and HDFS checksum reports. Prints JSON; used for setup checks and the
pilot report, so every figure quoted about a run comes from this script.

  python testbed/summarize_run.py data/idaf_tb/runs/train-dn3-low-01
"""
from __future__ import annotations

import json
import statistics
import sys
from collections import Counter
from pathlib import Path


def jl(p: Path) -> list[dict]:
    return [json.loads(x) for x in open(p) if x.strip()] if p.exists() else []


def summarize(run: Path) -> dict:
    plan = json.load(open(run / "plan.json"))
    meta = json.load(open(run / "run_meta.json"))
    labels = jl(run / "label_log.jsonl")
    ops = jl(run / "workload_oplog.jsonl")
    acts = jl(run / "injector_actions.jsonl")
    planned = [i["incident_id"] for i in plan["incidents"]]
    started = [e["incident_id"] for e in labels if e["event"] == "incident_start"]
    ended = [e["incident_id"] for e in labels if e["event"] == "incident_end"]
    per_inc = {}
    for i in plan["incidents"]:
        ev = Counter(e["event"] for e in labels if e.get("incident_id") == i["incident_id"]
                     and e["event"] not in ("incident_start", "incident_end"))
        per_inc[i["incident_id"]] = {"scenario": i["scenario"], "intensity": i["intensity"], "mode": i["mode"],
                                     "events": dict(ev)}
    lat = {}
    for op in ("read", "create", "append", "overwrite"):
        d = [o["dur_ms"] for o in ops if o.get("op") == op and o.get("ok")]
        if d:
            lat[op] = {"n": len(d), "median_ms": round(statistics.median(d), 1)}
    daemon = run / "logs" / "namenode" / "daemon.log"
    bad = sum(1 for line in open(daemon, errors="replace") if "reportBadBlocks" in line) if daemon.exists() else None
    return {
        "run_id": plan["run_id"], "time_scale": meta["time_scale"], "workload_profile": meta["workload_profile"],
        "n_datanodes": meta["n_datanodes"], "seed_files": meta.get("seed_files"), "seed_bytes": meta.get("seed_bytes"),
        "incidents_planned": len(planned), "incidents_started": len(started), "incidents_ended": len(ended),
        "incidents_overran": sum(1 for e in labels if e["event"] == "incident_end" and e.get("overran")),
        "label_events": dict(Counter(e["event"] for e in labels)),
        "injector_errors": [a.get("error") for a in acts if a["event"] == "error"],
        "workload_ops": len([o for o in ops if o.get("op") != "workload_end"]),
        "workload_failed": dict(Counter(f"{o['op']}:{o.get('status')}" for o in ops if not o.get("ok"))),
        "workload_latency": lat,
        "namenode_reportBadBlocks_lines": bad,
        "per_incident": per_inc,
    }


if __name__ == "__main__":
    print(json.dumps(summarize(Path(sys.argv[1])), indent=1))
