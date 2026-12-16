"""H3 outcomes per run (docs/policy_design.md): tampered replicas created and unavailability minutes.

Both come from the run's own logs: block and replica lifetimes from the NameNode logs
(lifecycle.block_timeline), attacks and node outages from the injector label log.

Tampered replicas created: replica intervals that start outside a block's write pipeline (more than
PIPELINE_S after its first three replicas were stored: re-replication, a factor increase, or a bad
replica replaced) on a block whose content was malicious at that time. A block's content is
malicious from an API attack on its file (file_modified, file_encrypted, records_inserted with
cls = malicious) if the block belonged to the file then (allocated by the attack's end, not ended
before it). Replicas created on blocks that had an on-disk tampered replica at the time are
reported separately (`created_on_disk_tampered_blocks`): HDFS refuses a tampered replica as a source
by checksum, so these copies should be clean under every policy (the methodology's control).

Unavailability minutes: per block, time with no live, undamaged replica during its lifetime (a
replica is live while its node is up; it is damaged after block_tampered or block_corrupted on it,
until HDFS drops it), summed over blocks, in minutes.
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np

from idaf_data.idaf_tb.labels import _down_intervals, read_label_log
from idaf_data.idaf_tb.lifecycle import block_timeline

PIPELINE_S = 5.0
API_ATTACKS = {"file_modified", "file_encrypted", "records_inserted"}


def outcomes(run_dir: Path) -> dict:
    d = Path(run_dir)
    meta = json.load(open(d / "run_meta.json"))
    nn = d / "logs" / "namenode"
    tl = block_timeline(nn / "daemon.log", nn / "hdfs-audit.log", meta["t0_epoch"], meta["ip_to_node"])
    log = read_label_log(d / "label_log.jsonl")
    end = float(meta["duration_s"])
    down = _down_intervals(log, int(end))
    by_path: dict[str, list[str]] = {}
    for b, i in tl["blocks"].items():
        by_path.setdefault(i["path"], []).append(b)
    # malicious content start per block
    mal: dict[str, float] = {}
    unmatched = 0
    for r in log[log.event.isin(API_ATTACKS) & (log.get("cls") == "malicious")].itertuples():
        hit = [b for b in by_path.get(r.path, []) if tl["blocks"][b]["start_s"] <= r.t_s + 1
               and (tl["blocks"][b]["end_s"] is None or tl["blocks"][b]["end_s"] > r.t_s)]
        unmatched += not hit
        for b in hit:
            mal[b] = min(mal.get(b, np.inf), r.t_s)
    disk = {}
    for r in log[log.event.isin({"block_tampered", "block_corrupted"})].itertuples():
        disk.setdefault((r.block_id, r.node), []).append((r.t_s, r.event))
    created = created_mal = created_on_disk = 0
    unavail_s = 0.0
    for b, reps in tl["replicas"].items():
        firsts = sorted(ivs[0][0] for ivs in reps.values())
        if not firsts:
            continue
        written = firsts[min(len(firsts), 3) - 1]
        for n, ivs in reps.items():
            for a, z, _ in ivs:
                if a > written + PIPELINE_S:
                    created += 1
                    if b in mal and a >= mal[b]:
                        created_mal += 1
                    if any(td <= a and ev == "block_tampered" for nn_ in reps for td, ev in disk.get((b, nn_), [])):
                        created_on_disk += 1
        # unavailability: change points within the block's lifetime
        info = tl["blocks"][b]
        lo = max(0.0, info["start_s"], written)
        hi = end if info["end_s"] is None else min(end, info["end_s"])
        if hi <= lo:
            continue
        pts = {lo, hi}
        for n, ivs in reps.items():
            pts |= {x for a, z, _ in ivs for x in (a, z) if x is not None}
            pts |= {x for iv in down.get(n, []) for x in iv}
            pts |= {t for t, _ in disk.get((b, n), [])}
        pts = sorted(p for p in pts if lo <= p <= hi)
        for x, y in zip(pts[:-1], pts[1:]):
            m = (x + y) / 2
            live = 0
            for n, ivs in reps.items():
                cur = next(((a, z) for a, z, _ in ivs if a <= m < (np.inf if z is None else z)), None)
                if cur is None or any(a <= m < z for a, z in down.get(n, [])):
                    continue
                if any(cur[0] - 1e-3 <= t <= m for t, _ in disk.get((b, n), [])):
                    continue
                live += 1
            if live == 0:
                unavail_s += y - x
    return {"run_id": meta["run_id"], "policy": meta.get("policy") or (meta.get("idaf_service") or {}).get("policy"),
            "replicas_created": created, "tampered_replicas_created": created_mal,
            "created_on_disk_tampered_blocks": created_on_disk, "unavailability_minutes": unavail_s / 60,
            "api_attacks_unmatched_to_blocks": unmatched, "malicious_content_blocks": len(mal)}
