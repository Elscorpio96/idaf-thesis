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


def label_check(labels: list[dict], replica: list[dict], grace_s: float = 120.0, timeline: dict | None = None) -> dict:
    """Do the replica hashes the collectors observed agree with the label log?

    tampered/corrupted replica: seen with a hash before the event and a different one after it
    ("changed"), or after it with a hash that differs from another node's replica of the block
    ("differs_from_peer"); "unseen_after" if no scan reached it afterwards (HDFS may also have
    replaced a replica it found bad, which shows as "changed" back to the peers' hash).
    deleted/overwritten replica: "gone" if no scan sees the old block id on that node after
    t + grace_s (HDFS deletes replicas asynchronously).
    """
    by = {}
    for r in replica:
        by.setdefault((r["block_id"], r["node"]), []).append((r["t_s"], r["sha256"]))
    peers = {}
    for (b, n), v in by.items():
        peers.setdefault(b, {})[n] = v
    out = {"damaged_replicas": 0, "changed": 0, "differs_from_peer": 0, "unseen_after": 0,
           "removed_replicas": 0, "gone": 0, "still_seen": 0}
    for e in labels:
        if e["event"] in ("block_tampered", "block_corrupted"):
            out["damaged_replicas"] += 1
            obs = by.get((e["block_id"], e["node"]), [])
            before = [h for t, h in obs if t < e["t_s"]]
            after = [h for t, h in obs if t > e["t_s"]]
            if not after:
                out["unseen_after"] += 1
                if timeline is not None:
                    # did the replica stop existing before a scan could reach it? (lifecycle.py)
                    from idaf_data.idaf_tb.lifecycle import replica_end
                    end = replica_end(timeline, e["block_id"], e["node"], e["t_s"])
                    k = f"unseen_after_ended_{end[1]}" if end else "unseen_after_unexplained"
                    out[k] = out.get(k, 0) + 1
                continue
            if before and after[0] != before[-1]:
                out["changed"] += 1
            other = {v[-1][1] for n, v in peers.get(e["block_id"], {}).items() if n != e["node"]}
            if other and after[0] not in other:
                out["differs_from_peer"] += 1
        elif e["event"] in ("block_deleted", "block_overwritten"):
            out["removed_replicas"] += 1
            obs = by.get((e["block_id"], e["node"]), [])
            if any(t > e["t_s"] + grace_s for t, _ in obs):
                out["still_seen"] += 1
            else:
                out["gone"] += 1
    return out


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
    replica = jl(run / "telemetry" / "replica.jsonl")
    tele = {p.stem: sum(1 for _ in open(p)) for p in sorted((run / "telemetry").glob("*.jsonl"))} \
        if (run / "telemetry").exists() else {}
    return {
        "telemetry_records": tele,
        "label_check": label_check(labels, replica) if replica else None,
        "kafka": {"topics": meta.get("kafka_topics"), "errors": (meta.get("telemetry") or {}).get("kafka_errors")},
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
