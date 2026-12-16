"""Features for IDAF-TB runs (build steps 9 to 11): per node-window and per block-window.

Every feature for the window starting at w uses only telemetry stamped at or before w (the
window start), so a score at w can be compared with the label for [w, w + horizon). Inputs are
the run directory written by testbed/run_plan.py (telemetry/*.jsonl, logs/, label_log.jsonl,
run_meta.json, block maps).

Node-window features (availability side, one row per DataNode and window):
  container state and resource use (Docker stats), DataNode JMX counters and their 5-minute
  deltas, seconds since the DataNode's last JMX answer, NameNode stale/dead/under-replicated
  counts, emulated SMART attributes and their 10-minute change, and DataNode log counts over the
  last 5 minutes (warnings and errors, failed heartbeats, bad-block or checksum lines).
  Label: the node goes down within the horizon (node_down in the injector label log).

Block-window features (one row per live block and window):
  integrity side: replicas whose SHA-256 differs from the majority at their latest scan;
  replica changes between consecutive scans with no audit write to the block's file in between
  ("unexplained"); audit operations on the file in the last 5 and 30 minutes (writes, distinct
  users, users other than the path's owner); DataNode log lines naming the block with bad-block
  or checksum words.
  availability side: holder count and the holders' node features (worst value over holders).
  Labels: at_risk / cause / incident_id from labels.block_window_labels (with lifetimes, as the
  analysis plan fixes), the class of any damage event inside the window (H2 items), and
  damaged_now (a damaged replica still held at the window start; exploratory, not in the plan).

Development code: feature choices are recorded here and may change until the analysis on test
runs starts.
"""
from __future__ import annotations

import json
import re
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd

from idaf_data.idaf_tb.labels import DAMAGE, block_window_labels, read_label_log
from idaf_data.idaf_tb.lifecycle import block_timeline, replica_end

WINDOW_S = 60
HORIZON_S = 1800
WRITE_CMDS = {"create", "append", "delete", "rename", "truncate", "concat", "setPermission", "setOwner",
              "setReplication", "setTimes"}
CONTENT_CMDS = {"create", "append", "truncate", "concat"}     # change a block's bytes legitimately
SMART_COLS = ["smart_5_raw", "smart_187_raw", "smart_188_raw", "smart_197_raw", "smart_198_raw",
              "smart_199_raw", "smart_194_raw"]
JMX_DELTA = ["DatanodeNetworkErrors", "BlockVerificationFailures", "VolumeFailures", "BlocksRead",
             "BlocksWritten", "BlocksRemoved"]
JMX_LEVEL = ["HeartbeatsAvgTime", "ReadBlockOpAvgTime", "WriteBlockOpAvgTime", "NumFailedVolumes"]
BAD_WORDS = re.compile(r"checksum|reportBadBlocks|corrupt|BadBlock", re.I)
HB_FAIL = re.compile(r"IOException in offerService|Retrying connect to server: namenode")
BLK = re.compile(r"blk_\d+")


def _jl(p: Path) -> list[dict]:
    return [json.loads(x) for x in open(p)] if p.exists() else []


class RunData:
    def __init__(self, d: Path):
        self.d = Path(d)
        self.meta = json.load(open(self.d / "run_meta.json"))
        self.t0 = self.meta["t0_epoch"]
        self.run_len = int(round(self.meta["duration_s"]))
        self.nodes = sorted(n for n in self.meta["ip_to_node"].values() if n.startswith("dn"))
        self.log = read_label_log(self.d / "label_log.jsonl")
        tdir = self.d / "telemetry"
        self.metrics = pd.DataFrame(_jl(tdir / "metrics.jsonl"))
        self.replica = pd.DataFrame(_jl(tdir / "replica.jsonl"))
        self.smart = pd.DataFrame(_jl(tdir / "smart.jsonl"))
        self.audit = pd.DataFrame(_jl(tdir / "audit.jsonl"))
        self.dnlog = pd.DataFrame(_jl(tdir / "dnlog.jsonl"))
        nn = self.d / "logs" / "namenode"
        self.timeline = block_timeline(nn / "daemon.log", nn / "hdfs-audit.log", self.t0, self.meta["ip_to_node"])
        self.windows = np.arange(int(np.ceil(self.run_len / WINDOW_S))) * WINDOW_S


def _asof(df: pd.DataFrame, cols: list[str], w: np.ndarray, lag: float = 0.0) -> np.ndarray:
    """Last row with t_s <= w - lag for each w (NaN before the first row). df sorted by t_s."""
    out = np.full((len(w), len(cols)), np.nan)
    if df.empty:
        return out
    i = np.searchsorted(df.t_s.to_numpy(), w - lag, side="right") - 1
    ok = i >= 0
    vals = df[cols].to_numpy(float)
    out[ok] = vals[i[ok]]
    return out


def _count_in(t: np.ndarray, w: np.ndarray, span: float) -> np.ndarray:
    """Number of times t in (w - span, w] for each w. t sorted."""
    return np.searchsorted(t, w, side="right") - np.searchsorted(t, w - span, side="right")


def node_features(r: RunData) -> pd.DataFrame:
    w = r.windows.astype(float)
    m = r.metrics
    out = []
    nnj = m[(m.source == "jmx") & (m.node == "namenode")].sort_values("t_s")
    nn = _asof(nnj, ["NumStaleDataNodes", "NumDeadDataNodes", "UnderReplicatedBlocks"], w)
    log = r.dnlog
    for n in r.nodes:
        f = {"node": n, "window_start_s": r.windows}
        dk = m[(m.source == "docker") & (m.node == n)].sort_values("t_s").copy()
        dk["up"] = dk["up"].astype(float)
        dk["cpu_frac"] = (dk.cpu_total_ns.diff() / dk.system_cpu_ns.diff()).clip(lower=0) * dk.online_cpus
        dk["mem_frac"] = dk.mem_rss / dk.mem_limit
        dk["net_drop"] = dk.net_rx_dropped.fillna(0) + dk.net_tx_dropped.fillna(0)
        cur = _asof(dk, ["up", "cpu_frac", "mem_frac", "pids", "net_drop", "throttled_ns"], w)
        old = _asof(dk, ["net_drop", "throttled_ns"], w, 300)
        f.update(up=cur[:, 0], cpu_frac=cur[:, 1], mem_frac=cur[:, 2], pids=cur[:, 3],
                 net_drop_5m=cur[:, 4] - old[:, 0], throttled_s_5m=(cur[:, 5] - old[:, 1]) / 1e9)
        jx = m[(m.source == "jmx") & (m.node == n)].sort_values("t_s")
        cur = _asof(jx, JMX_DELTA + JMX_LEVEL + ["t_s"], w)
        old = _asof(jx, JMX_DELTA, w, 300)
        for i, c in enumerate(JMX_DELTA):
            f[f"jmx_{c}_5m"] = cur[:, i] - old[:, i]
        for i, c in enumerate(JMX_LEVEL):
            f[f"jmx_{c}"] = cur[:, len(JMX_DELTA) + i]
        f["jmx_age_s"] = w - cur[:, -1]
        f["nn_stale"], f["nn_dead"], f["nn_under_replicated"] = nn[:, 0], nn[:, 1], nn[:, 2]
        sm = r.smart[r.smart.node == n].sort_values("t_s") if not r.smart.empty else r.smart
        cols = [c for c in SMART_COLS if c in sm.columns]
        cur = _asof(sm, cols, w)
        old = _asof(sm, cols, w, 600)
        for i, c in enumerate(cols):
            f[c] = cur[:, i]
            f[f"{c}_d10m"] = cur[:, i] - old[:, i]
        g = log[log.node == n] if not log.empty else log
        t_all = np.sort(g.t_s.to_numpy())
        warn = np.sort(g.loc[g.level.isin(["WARN", "ERROR"]), "t_s"].to_numpy())
        hb = np.sort(g.loc[g.line.str.contains(HB_FAIL), "t_s"].to_numpy())
        bad = np.sort(g.loc[g.line.str.contains(BAD_WORDS), "t_s"].to_numpy())
        f.update(log_lines_5m=_count_in(t_all, w, 300), log_warn_5m=_count_in(warn, w, 300),
                 log_hb_fail_5m=_count_in(hb, w, 300), log_bad_block_5m=_count_in(bad, w, 300))
        out.append(pd.DataFrame(f))
    df = pd.concat(out, ignore_index=True)
    # label: node goes down within the horizon (or is down at the window start)
    ev = r.log[r.log.event.isin(["node_down", "node_up"])]
    lab = np.zeros(len(df), int)
    for i, (n, ws) in enumerate(zip(df.node, df.window_start_s)):
        e = ev[ev.node == n]
        downs = e.loc[e.event == "node_down", "t_s"].to_numpy()
        lab[i] = int(((downs >= ws) & (downs < ws + HORIZON_S)).any())
    df["node_down_within_horizon"] = lab
    return df


def _replica_events(r: RunData) -> dict[str, dict]:
    """Per block: times of unexplained replica changes and the latest-scan mismatch timeline."""
    rep = r.replica.sort_values(["block_id", "node", "t_s"])
    path = {b: v["path"] for b, v in r.timeline["blocks"].items()}
    au = r.audit[r.audit.cmd.isin(CONTENT_CMDS)]
    writes = {p: np.sort(g.t_s.to_numpy()) for p, g in au.groupby("src")}
    res: dict[str, dict] = defaultdict(lambda: {"unexplained": [], "scans": []})
    for (b, n), g in rep.groupby(["block_id", "node"], sort=False):
        t, sha = g.t_s.to_numpy(), g.sha256.to_numpy()
        wt = writes.get(path.get(b), np.array([]))
        for k in range(1, len(t)):
            if sha[k] != sha[k - 1]:
                a, z = t[k - 1] - 5, t[k]                 # only writes known by the time of the scan
                if not ((wt >= a) & (wt <= z)).any():
                    res[b]["unexplained"].append(t[k])
        res[b]["scans"].append((n, t, sha))
    for b in res:
        res[b]["unexplained"] = np.sort(np.asarray(res[b]["unexplained"], float))
    return res


SCAN_FRESH_S = 75          # replica scans run every 30 s; an older last scan means the replica is gone


def _mismatch(scans, w: np.ndarray) -> np.ndarray:
    """Holders whose latest SHA-256 at or before w differs from the most common one, counting only
    replicas scanned within SCAN_FRESH_S before w (a removed replica has no fresh scan)."""
    cur = []
    for n, t, sha in scans:
        i = np.searchsorted(t, w, side="right") - 1
        ic = np.clip(i, 0, None)
        fresh = (i >= 0) & (w - t[ic] <= SCAN_FRESH_S)
        cur.append(np.where(fresh, sha[ic], None))
    cur = np.array(cur, dtype=object)                              # holders x windows
    out = np.zeros(len(w), int)
    for k in range(len(w)):
        v = [x for x in cur[:, k] if x is not None]
        if len(v) >= 2:
            vals, cnt = np.unique(np.array(v, dtype=str), return_counts=True)
            out[k] = len(v) - cnt.max()
    return out


def block_features(r: RunData, nodes: pd.DataFrame | None = None) -> pd.DataFrame:
    nodes = node_features(r) if nodes is None else nodes
    lab = block_window_labels(r.log, {}, r.run_len, window_s=WINDOW_S, horizon_s=HORIZON_S, timeline=r.timeline)
    w_all = r.windows.astype(float)
    nidx = {n: g.set_index("window_start_s") for n, g in nodes.groupby("node")}
    node_cols = ["up", "mem_frac", "cpu_frac", "jmx_age_s", "log_hb_fail_5m", "log_warn_5m",
                 "jmx_DatanodeNetworkErrors_5m", "smart_5_raw", "smart_187_raw", "smart_197_raw", "smart_198_raw",
                 "smart_5_raw_d10m", "smart_197_raw_d10m"]
    node_cols = [c for c in node_cols if c in nodes.columns]
    rep = _replica_events(r)
    au = r.audit
    au_w = au[au.cmd.isin(WRITE_CMDS)]
    by_path = {p: g.sort_values("t_s") for p, g in au.groupby("src")}
    byw_path = {p: np.sort(g.t_s.to_numpy()) for p, g in au_w.groupby("src")}
    blk_bad = defaultdict(list)
    if not r.dnlog.empty:
        for t, line in zip(r.dnlog.t_s, r.dnlog.line):
            if BAD_WORDS.search(line):
                for b in set(BLK.findall(line)):
                    blk_bad[b].append(t)
    dmg = r.log[r.log.event.isin(DAMAGE)]
    out = []
    for b, g in lab.groupby("block_id", sort=False):
        w = g.window_start_s.to_numpy(float)
        info = r.timeline["blocks"][b]
        p = info["path"]
        f = {"block_id": b, "window_start_s": g.window_start_s.to_numpy(), "at_risk": g.at_risk.to_numpy(),
             "cause": g.cause.to_numpy(), "incident_id": g.incident_id.to_numpy()}
        # holders at w (replica intervals from the NameNode logs)
        reps = r.timeline["replicas"].get(b, {})
        hold = {n: np.array([any(a <= x < (np.inf if z is None else z) for a, z, _ in ivs) for x in w])
                for n, ivs in reps.items()}
        f["n_replicas"] = np.sum([h for h in hold.values()], axis=0) if hold else np.zeros(len(w))
        for c in node_cols:
            v = np.full(len(w), np.nan)
            for n, h in hold.items():
                if n not in nidx:
                    continue
                x = nidx[n][c].reindex(g.window_start_s.to_numpy()).to_numpy(float)
                x = np.where(h, x, np.nan)
                v = np.fmin(v, x) if c == "up" else np.fmax(v, x)
            f[f"holders_{'min' if c == 'up' else 'max'}_{c}"] = v
        f["holders_down"] = np.sum([h & (nidx[n]["up"].reindex(g.window_start_s.to_numpy()).to_numpy() < 0.5)
                                    for n, h in hold.items() if n in nidx], axis=0) if hold else np.zeros(len(w))
        e = rep.get(b)
        if e is not None:
            f["replica_mismatch"] = _mismatch(e["scans"], w)
            f["unexplained_changes_5m"] = _count_in(e["unexplained"], w, 300)
            f["unexplained_changes_30m"] = _count_in(e["unexplained"], w, 1800)
        else:
            f["replica_mismatch"] = f["unexplained_changes_5m"] = f["unexplained_changes_30m"] = np.zeros(len(w), int)
        tw = byw_path.get(p, np.array([]))
        f["audit_writes_5m"] = _count_in(tw, w, 300)
        f["audit_writes_30m"] = _count_in(tw, w, 1800)
        a = by_path.get(p)
        owner = p.split("/")[2] if p and p.startswith("/data/u") else None
        if a is not None:
            t = a.t_s.to_numpy()
            user = a.ugi.str.split(" ").str[0].to_numpy()
            other = np.sort(t[(user != owner) & (user != "hadoop")]) if owner else np.array([])
            su = np.sort(t[user == "hadoop"])
            f["audit_ops_other_user_30m"] = _count_in(other, w, 1800)
            f["audit_ops_superuser_30m"] = _count_in(su, w, 1800)
            f["audit_distinct_users_30m"] = [len(set(user[(t > x - 1800) & (t <= x)])) for x in w]
        else:
            f["audit_ops_other_user_30m"] = f["audit_ops_superuser_30m"] = f["audit_distinct_users_30m"] = np.zeros(len(w), int)
        f["log_bad_block_lines_5m"] = _count_in(np.sort(np.asarray(blk_bad.get(b, []), float)), w, 300)
        f["block_age_s"] = w - info["start_s"]
        d = dmg[dmg.block_id == b]
        cls = np.full(len(w), None, dtype=object)
        for t, c in zip(d.t_s, d.cls):
            k = int(t // WINDOW_S)
            idx = np.where(g.window_start_s.to_numpy() == k * WINDOW_S)[0]
            if len(idx):
                cls[idx[0]] = c if cls[idx[0]] in (None, c) else "mixed"
        f["damage_cls_in_window"] = cls
        # damaged_now: a tampered or corrupted replica still held at the window start, or the
        # block carries inserted records (exploratory label, see the 16 Dec note in the README)
        dn_ = np.zeros(len(w), bool)
        for t, ev, n in zip(d.t_s, d.event, d.node):
            if ev in ("block_tampered", "block_corrupted"):
                e_ = replica_end(r.timeline, b, n, t)
                z = np.inf if e_ is None else e_[0]
            elif ev == "block_inserted":
                z = np.inf if info["end_s"] is None else info["end_s"]
            else:
                continue
            dn_ |= (w >= t) & (w < z)
        f["damaged_now"] = dn_.astype(int)
        out.append(pd.DataFrame(f))
    df = pd.concat(out, ignore_index=True)
    df.insert(0, "run_id", r.meta["run_id"])
    return df


def build(run_dir: Path, out_dir: Path | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    r = RunData(run_dir)
    nodes = node_features(r)
    nodes.insert(0, "run_id", r.meta["run_id"])
    blocks = block_features(r, nodes)
    if out_dir:
        out_dir.mkdir(parents=True, exist_ok=True)
        nodes.to_parquet(out_dir / f"{r.meta['run_id']}_nodes.parquet", index=False)
        blocks.to_parquet(out_dir / f"{r.meta['run_id']}_blocks.parquet", index=False)
    return nodes, blocks
