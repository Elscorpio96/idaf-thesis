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

Block lifetimes (added 2026-12-15, `lifecycle.block_timeline`): when the NameNode logs are given,
each block gets windows only while it exists, and a replica counts only while HDFS holds it. A
damaged replica that a user's overwrite or delete removes, or that HDFS drops after a read found it
bad, stops counting as damaged once it is gone, and a re-replicated copy counts as live. Without a
timeline the block map is used as before.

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


def _down_intervals(log: pd.DataFrame, run_length_s: int) -> dict[str, list[list[float]]]:
    down: dict[str, list[list[float]]] = {}
    for r in log[log.event.isin(["node_down", "node_up"])].itertuples():
        iv = down.setdefault(r.node, [])
        if r.event == "node_down":
            iv.append([r.t_s, float(run_length_s)])
        elif iv and iv[-1][1] == float(run_length_s):
            iv[-1][1] = r.t_s
    return down


def block_window_labels(log: pd.DataFrame, block_map: dict[str, list[str]], run_length_s: int,
                        window_s: int = 60, horizon_s: int = 1800, min_live: int = 2,
                        timeline: dict | None = None, min_low_s: float = 1.0) -> pd.DataFrame:
    """Per block and window: at_risk, cause, incident_id.

    timeline: output of `lifecycle.block_timeline`. With it, the blocks are those the NameNode
    allocated (seed data included), windows cover only the block's lifetime, replica membership
    follows the logs, and stretches with too few live replicas shorter than `min_low_s` (the
    milliseconds between replicas being stored while a block is written) are ignored. Replica
    counting starts when the first three replicas (or all, if fewer) have been stored; a block that
    was allocated but never stored (an abandoned write) gets no windows.
    """
    n_win = int(np.ceil(run_length_s / window_s))
    w_start = np.arange(n_win) * window_s
    log = log.sort_values("t_s", kind="stable")
    down = _down_intervals(log, run_length_s)
    node_t = log.loc[log.event.isin(["node_down", "node_up"]), "t_s"].tolist()
    dmg = log[log.event.isin(DAMAGE)]
    dmg_by_block = {b: g for b, g in dmg.groupby("block_id")}
    end = float(run_length_s)
    written: dict[str, float] = {}

    if timeline is None:
        change_all = sorted({0.0, *log.loc[log.event.isin(["node_down", "node_up", *DAMAGE]), "t_s"].tolist()})
        blocks = {b: (0.0, end, {n: [(0.0, end)] for n in reps}, change_all) for b, reps in block_map.items()}
    else:
        blocks = {}
        for b, info in timeline["blocks"].items():
            reps = {n: [(a, end if z is None else z) for a, z, _ in ivs]
                    for n, ivs in timeline["replicas"].get(b, {}).items()}
            if not reps:          # allocated but never stored (an abandoned write): no data ever existed
                continue
            life = (max(0.0, info["start_s"]), end if info["end_s"] is None else min(end, info["end_s"]))
            if life[1] <= 0 or life[0] >= end:
                continue
            # replica counting starts once the write pipeline has stored its replicas
            firsts = sorted(ivs[0][0] for ivs in reps.values())
            written[b] = firsts[min(len(firsts), 3) - 1]
            g = dmg_by_block.get(b)
            ts = {life[0], *node_t, *([] if g is None else g["t_s"].tolist())}
            ts |= {x for ivs in reps.values() for iv in ivs for x in iv}
            blocks[b] = (life[0], life[1], reps, sorted(t for t in ts if life[0] <= t < life[1]))

    rows = []
    for b, (b_start, b_end, reps, change_t) in blocks.items():
        g = dmg_by_block.get(b)
        cause_by_t = list(zip(g["t_s"], g["event"], g["incident_id"])) if g is not None else []
        dmg_t: dict[str, list[float]] = {}
        if g is not None:
            for r in g[g.event != "block_inserted"].itertuples():
                dmg_t.setdefault(r.node, []).append(r.t_s)
        # intervals with live replicas < min_live
        bad_iv = []
        for i, t in enumerate(change_t):
            t_next = change_t[i + 1] if i + 1 < len(change_t) else b_end
            live = 0
            for n, ivs in reps.items():
                cur = next(((a, z) for a, z in ivs if a <= t < z), None)
                if cur is None or any(a <= t < z for a, z in down.get(n, [])):
                    continue
                # damage counts against the replica it hit, not a later copy on the same node
                if any(cur[0] - 1e-3 <= td <= t for td in dmg_t.get(n, ())):
                    continue
                live += 1
            if live < min_live:
                if bad_iv and bad_iv[-1][1] == t:
                    bad_iv[-1] = (bad_iv[-1][0], t_next)
                else:
                    bad_iv.append((t, t_next))
        if timeline is not None:
            w0 = written.get(b, b_start)
            bad_iv = [(max(a, w0), z) for a, z in bad_iv if z > w0]
            bad_iv = [(a, z) for a, z in bad_iv if z - a >= min_low_s]
        for w in w_start:
            if timeline is not None and not (w < b_end and w + window_s > b_start):
                continue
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
