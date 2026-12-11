"""Turn an injector label log (ground truth) into per-block, per-window labels for IDAF-TB.

Label log: JSON Lines written by the injector, one event per line, all times in seconds since run
start on the single host clock:
  {"t_s": 1250.0, "event": "incident_start", "incident_id": "...", "scenario": "...", "label": "..."}
  {"t_s": 1251.2, "event": "block_tampered" | "block_corrupted" | "block_overwritten" | "block_deleted"
   | "block_inserted", "incident_id": "...", "block_id": "blk_...", "node": "dn2", "cls": "malicious"}
  {"t_s": 1300.0, "event": "node_down" | "node_up", "incident_id": "...", "node": "dn3"}
  {"t_s": 1500.0, "event": "incident_end", "incident_id": "..."}
The injector (testbed/injector/injector.py) also writes file-level events (file_modified,
file_encrypted, file_deleted, records_inserted), precursor_start and fault_level; the functions
below ignore them. block_overwritten (added 2026-12-11) marks a replica replaced through the HDFS
API by an unauthorised overwrite or ransomware rewrite: the old block is gone, like a deletion.

Block map: {block_id: [nodes holding a replica]} from `hdfs fsck / -files -blocks -locations` at run
start (re-replication during the run is ignored for labelling: a conservative choice, documented).

Block-level label for H1 (methodology): a block is at risk in window w if, within
[w_start, w_start + horizon), it is tampered with, corrupted or deleted, or its live replicas drop
below `min_live_replicas`. A replica is live if its node is up and the replica is not
tampered/corrupted.
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

DAMAGE = {"block_tampered", "block_corrupted", "block_overwritten", "block_deleted", "block_inserted"}


def read_label_log(path: Path) -> pd.DataFrame:
    with open(path) as f:
        return pd.DataFrame([json.loads(line) for line in f if line.strip()])


def incident_windows(log: pd.DataFrame) -> pd.DataFrame:
    s = log[log.event == "incident_start"].set_index("incident_id")
    e = log[log.event == "incident_end"].set_index("incident_id")["t_s"].rename("end_s")
    out = s[["t_s", "scenario", "label"]].rename(columns={"t_s": "start_s"}).join(e)
    if out["end_s"].isna().any():
        raise ValueError(f"incidents without end: {list(out.index[out.end_s.isna()])}")
    return out.reset_index()


def block_window_labels(log: pd.DataFrame, block_map: dict[str, list[str]], run_length_s: int,
                        window_s: int = 60, horizon_s: int = 1800, min_live: int = 2) -> pd.DataFrame:
    n_win = int(np.ceil(run_length_s / window_s))
    w_start = np.arange(n_win) * window_s
    log = log.sort_values("t_s", kind="stable")

    # node down intervals
    down: dict[str, list[list[float]]] = {}
    for r in log[log.event.isin(["node_down", "node_up"])].itertuples():
        iv = down.setdefault(r.node, [])
        if r.event == "node_down":
            iv.append([r.t_s, float(run_length_s)])
        elif iv and iv[-1][1] == float(run_length_s):
            iv[-1][1] = r.t_s
    dmg = log[log.event.isin(DAMAGE)]
    dmg_by_block = {b: g for b, g in dmg.groupby("block_id")}

    # times where the number of live replicas can change: node events + damage events
    change_t = sorted({0.0, *log.loc[log.event.isin(["node_down", "node_up", *DAMAGE]), "t_s"].tolist()})
    rows = []
    for b, replicas in block_map.items():
        g = dmg_by_block.get(b)
        risk_points = g["t_s"].to_numpy() if g is not None else np.empty(0)
        cause_by_t = list(zip(g["t_s"], g["event"], g["incident_id"])) if g is not None else []
        # intervals with live replicas < min_live
        bad_iv = []
        for i, t in enumerate(change_t):
            t_next = change_t[i + 1] if i + 1 < len(change_t) else float(run_length_s)
            damaged = set() if g is None else set(g.loc[(g.t_s <= t) & (g.event != "block_inserted"), "node"])
            live = sum(1 for n in replicas
                       if n not in damaged and not any(a <= t < z for a, z in down.get(n, [])))
            if live < min_live:
                bad_iv.append((t, t_next))
        for w in w_start:
            lo, hi = w, w + horizon_s
            cause = None
            for t, ev, inc in cause_by_t:
                if lo <= t < hi:
                    cause = (ev, inc)
                    break
            low_rep = any(a < hi and z > lo for a, z in bad_iv)
            at_risk = cause is not None or low_rep
            rows.append((b, int(w), int(at_risk), cause[0] if cause else ("low_replicas" if low_rep else None),
                         cause[1] if cause else None))
    return pd.DataFrame(rows, columns=["block_id", "window_start_s", "at_risk", "cause", "incident_id"])


def window_incident_labels(log: pd.DataFrame, run_length_s: int, window_s: int = 60) -> pd.DataFrame:
    """Per 1-minute window: which incident (if any) is active, and its class. Used for event-level scoring."""
    inc = incident_windows(log)
    n_win = int(np.ceil(run_length_s / window_s))
    rows = []
    for k in range(n_win):
        lo, hi = k * window_s, (k + 1) * window_s
        act = inc[(inc.start_s < hi) & (inc.end_s > lo)]
        rows.append((lo, ";".join(act.incident_id) or None, ";".join(act.label) or "benign:normal"))
    return pd.DataFrame(rows, columns=["window_start_s", "incident_ids", "label"])
