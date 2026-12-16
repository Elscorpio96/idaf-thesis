"""Live IDAF state (build step 11): the features of idaf/features/idaf_tb.py, kept up to date
record by record from the telemetry stream (Kafka topics idaf.metrics, idaf.replica, idaf.smart,
idaf.audit, idaf.dnlog, or the same records replayed from a run's JSON Lines files).

`ingest(topic, rec)` updates the state and returns the blocks and nodes the record touches, so the
service can rescore just those at once (event-driven scoring is what keeps the end-to-end latency
under the 1 s target; a 1-minute tick would not). `node_vector` and `block_vector` compute the
features at any time t from records seen so far; at a window start they match the offline
features (checked by `compare_offline`), except where a log line reached the stream after the
window start although it was stamped before it.
"""
from __future__ import annotations

import bisect
import json
import re
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

from idaf.features import idaf_tb as F
from idaf_data.idaf_tb.lifecycle import Timeline, parse_daemon_line

TS_FMT = "%Y-%m-%d %H:%M:%S,%f"


class Series:
    """Time-ordered samples with as-of lookup (last sample with t <= x)."""

    def __init__(self):
        self.t: list[float] = []
        self.v: list[dict] = []

    def add(self, t: float, v: dict) -> None:
        if self.t and t < self.t[-1]:                 # rare out-of-order record: insert in place
            i = bisect.bisect_right(self.t, t)
            self.t.insert(i, t); self.v.insert(i, v)
        else:
            self.t.append(t); self.v.append(v)

    def asof(self, x: float, k: int = 0):
        """The sample k places before the last one at or before x (k = 1: the one before it)."""
        i = bisect.bisect_right(self.t, x) - 1 - k
        return self.v[i] if i >= 0 else None

    def count(self, lo: float, hi: float) -> int:
        """Samples with lo < t <= hi."""
        return bisect.bisect_right(self.t, hi) - bisect.bisect_right(self.t, lo)


def _g(d, k):
    return np.nan if d is None or d.get(k) is None else float(d[k])


class LiveState:
    def __init__(self, meta: dict):
        self.t0 = meta["t0_epoch"]
        self.ip_to_node = meta["ip_to_node"]
        self.nodes = sorted(n for n in self.ip_to_node.values() if n.startswith("dn"))
        self.tl = Timeline()
        self.docker = defaultdict(Series)
        self.jmx = defaultdict(Series)
        self.smart = defaultdict(Series)
        self.nn = Series()
        self.log_all, self.log_warn, self.log_hb, self.log_bad = (defaultdict(Series) for _ in range(4))
        self.rep_last: dict[tuple[str, str], tuple[float, str]] = {}
        self.rep_scans: dict[str, dict[str, Series]] = defaultdict(lambda: defaultdict(Series))
        self.unexplained = defaultdict(Series)
        self.content_writes = defaultdict(Series)
        self.writes = defaultdict(Series)
        self.ops = defaultdict(Series)
        self.blk_bad = defaultdict(Series)
        self.n_records = 0

    def bootstrap(self, daemon_log: Path, audit_log: Path, before_s: float = 0.0) -> int:
        """Block lifetimes from NameNode log lines stamped before `before_s` (the service reads the
        logs once when it starts; the stream covers everything after)."""
        from idaf_data.idaf_tb.lifecycle import _events
        n = 0
        for t, _, kind, a in _events(Path(daemon_log), Path(audit_log), self.t0, self.ip_to_node):
            if t >= before_s:
                break
            self.tl.feed(t, kind, a); n += 1
        self.bootstrap_until = before_s
        return n

    # ---- ingestion -------------------------------------------------------------------------
    def ingest(self, topic: str, r: dict) -> tuple[set, set]:
        """Update the state; return (blocks, nodes) whose features may have changed."""
        self.n_records += 1
        t = r["t_s"]
        blocks, nodes = set(), set()
        if topic == "metrics":
            n = r.get("node")
            if r.get("source") == "docker":
                prev = self.docker[n].asof(t)
                v = dict(r)
                v["up"] = float(bool(r.get("up")))
                ok = prev is not None and all(x.get(k) is not None for x in (r, prev)
                                              for k in ("cpu_total_ns", "system_cpu_ns")) and r.get("online_cpus") is not None
                if ok:
                    ds = r["system_cpu_ns"] - prev["system_cpu_ns"]
                    v["cpu_frac"] = max(0.0, (r["cpu_total_ns"] - prev["cpu_total_ns"]) / ds) * r["online_cpus"] if ds else np.nan
                else:
                    v["cpu_frac"] = np.nan
                v["mem_frac"] = r["mem_rss"] / r["mem_limit"] if r.get("mem_rss") is not None and r.get("mem_limit") else np.nan
                v["net_drop"] = (r.get("net_rx_dropped") or 0) + (r.get("net_tx_dropped") or 0)
                self.docker[n].add(t, v)
            elif r.get("source") == "jmx":
                (self.nn if n == "namenode" else self.jmx[n]).add(t, r)
            nodes.add(n)
        elif topic == "smart":
            self.smart[r["node"]].add(t, r)
            nodes.add(r["node"])
        elif topic == "replica":
            b, n, sha = r["block_id"], r["node"], r["sha256"]
            last = self.rep_last.get((b, n))
            if last is not None and last[1] != sha:
                p = self.tl.blocks.get(b, {}).get("path")
                cw = self.content_writes.get(p)
                if cw is None or cw.count(last[0] - 5 - 1e-9, t) == 0:
                    self.unexplained[b].add(t, {})
            self.rep_last[(b, n)] = (t, sha)
            self.rep_scans[b][n].add(t, {"sha": sha})
            blocks.add(b)
        elif topic == "audit":
            p, cmd = r.get("src"), r.get("cmd")
            user = str(r.get("ugi", "")).split(" ")[0]
            self.ops[p].add(t, {"user": user})
            if cmd in F.WRITE_CMDS:
                self.writes[p].add(t, {})
            if cmd in F.CONTENT_CMDS:
                self.content_writes[p].add(t, {})
            if str(r.get("allowed")) == "true" and cmd in ("delete", "create", "rename") and r.get("ts"):
                te = datetime.strptime(r["ts"], TS_FMT).replace(tzinfo=timezone.utc).timestamp() - self.t0
                if te >= getattr(self, "bootstrap_until", -np.inf):
                    self.tl.feed(te, cmd, (p, r.get("dst")))
            blocks.update(self.tl.files.get(p, []))
        elif topic == "dnlog":
            n, line = r.get("node"), r.get("line", "")
            if F.BAD_WORDS.search(line):                    # any daemon (NameNode too) naming a block
                for b in set(F.BLK.findall(line)):
                    self.blk_bad[b].add(t, {})
                    blocks.add(b)
            if n == "namenode":
                e = parse_daemon_line(line, self.t0, self.ip_to_node)
                if e is not None and e[0] >= getattr(self, "bootstrap_until", -np.inf):
                    self.tl.feed(*e)
                    b = e[2][0]
                    blocks.add(b)
            else:
                self.log_all[n].add(t, {})
                if r.get("level") in ("WARN", "ERROR"):
                    self.log_warn[n].add(t, {})
                if F.HB_FAIL.search(line):
                    self.log_hb[n].add(t, {})
                if F.BAD_WORDS.search(line):
                    self.log_bad[n].add(t, {})
                nodes.add(n)
        return blocks, nodes

    # ---- features --------------------------------------------------------------------------
    def node_vector(self, n: str, t: float) -> dict:
        f = {}
        dk, dk_old = self.docker[n].asof(t), self.docker[n].asof(t - 300)
        f["up"] = _g(dk, "up"); f["cpu_frac"] = _g(dk, "cpu_frac"); f["mem_frac"] = _g(dk, "mem_frac")
        f["pids"] = _g(dk, "pids")
        f["net_drop_5m"] = _g(dk, "net_drop") - _g(dk_old, "net_drop")
        f["throttled_s_5m"] = (_g(dk, "throttled_ns") - _g(dk_old, "throttled_ns")) / 1e9
        jx, jo = self.jmx[n].asof(t), self.jmx[n].asof(t - 300)
        for c in F.JMX_DELTA:
            f[f"jmx_{c}_5m"] = _g(jx, c) - _g(jo, c)
        for c in F.JMX_LEVEL:
            f[f"jmx_{c}"] = _g(jx, c)
        f["jmx_age_s"] = t - _g(jx, "t_s")
        nn = self.nn.asof(t)
        f["nn_stale"], f["nn_dead"], f["nn_under_replicated"] = (_g(nn, "NumStaleDataNodes"), _g(nn, "NumDeadDataNodes"),
                                                                 _g(nn, "UnderReplicatedBlocks"))
        sm, so = self.smart[n].asof(t), self.smart[n].asof(t - 600)
        for c in F.SMART_COLS:
            f[c] = _g(sm, c)
            f[f"{c}_d10m"] = _g(sm, c) - _g(so, c)
        f["log_lines_5m"] = self.log_all[n].count(t - 300, t)
        f["log_warn_5m"] = self.log_warn[n].count(t - 300, t)
        f["log_hb_fail_5m"] = self.log_hb[n].count(t - 300, t)
        f["log_bad_block_5m"] = self.log_bad[n].count(t - 300, t)
        return f

    def live_blocks(self, t: float) -> list[str]:
        return [b for b, i in self.tl.blocks.items() if i["start_s"] <= t + 60 and (i["end_s"] is None or i["end_s"] > t)
                and self.tl.reps.get(b)]

    def block_vector(self, b: str, t: float, nv: dict[str, dict]) -> dict:
        info = self.tl.blocks[b]
        p = info["path"]
        f = {}
        hold = [n for n, ivs in self.tl.reps.get(b, {}).items()
                if any(a <= t < (np.inf if z is None else z) for a, z, _ in ivs)]
        f["n_replicas"] = len(hold)
        node_cols = ["up", "mem_frac", "cpu_frac", "jmx_age_s", "log_hb_fail_5m", "log_warn_5m",
                     "jmx_DatanodeNetworkErrors_5m", "smart_5_raw", "smart_187_raw", "smart_197_raw", "smart_198_raw",
                     "smart_5_raw_d10m", "smart_197_raw_d10m"]
        for c in node_cols:
            vals = [nv[n][c] for n in hold if n in nv and not np.isnan(nv[n][c])]
            f[f"holders_{'min' if c == 'up' else 'max'}_{c}"] = (min(vals) if c == "up" else max(vals)) if vals else np.nan
        f["holders_down"] = sum(1 for n in hold if n in nv and nv[n]["up"] < 0.5)
        shas = []
        for n, s in self.rep_scans.get(b, {}).items():
            i = bisect.bisect_right(s.t, t) - 1
            if i >= 0 and t - s.t[i] <= F.SCAN_FRESH_S:
                shas.append(s.v[i]["sha"])
        if len(shas) >= 2:
            _, cnt = np.unique(np.array(shas, dtype=str), return_counts=True)
            f["replica_mismatch"] = len(shas) - int(cnt.max())
        else:
            f["replica_mismatch"] = 0
        u = self.unexplained.get(b)
        f["unexplained_changes_5m"] = u.count(t - 300, t) if u else 0
        f["unexplained_changes_30m"] = u.count(t - 1800, t) if u else 0
        w = self.writes.get(p)
        f["audit_writes_5m"] = w.count(t - 300, t) if w else 0
        f["audit_writes_30m"] = w.count(t - 1800, t) if w else 0
        owner = p.split("/")[2] if p and p.startswith("/data/u") else None
        o = self.ops.get(p)
        if o is not None:
            lo = bisect.bisect_right(o.t, t - 1800); hi = bisect.bisect_right(o.t, t)
            users = [x["user"] for x in o.v[lo:hi]]
            f["audit_ops_other_user_30m"] = sum(1 for x in users if owner and x != owner and x != "hadoop")
            f["audit_ops_superuser_30m"] = sum(1 for x in users if x == "hadoop")
            f["audit_distinct_users_30m"] = len(set(users))
        else:
            f["audit_ops_other_user_30m"] = f["audit_ops_superuser_30m"] = f["audit_distinct_users_30m"] = 0
        bb = self.blk_bad.get(b)
        f["log_bad_block_lines_5m"] = bb.count(t - 300, t) if bb else 0
        f["block_age_s"] = t - info["start_s"]
        return f


def stream_run(run_dir: Path):
    """The run's telemetry records in collection order: (t_s, topic, record)."""
    recs = []
    for topic in ("metrics", "smart", "replica", "audit", "dnlog"):
        p = Path(run_dir) / "telemetry" / f"{topic}.jsonl"
        if p.exists():
            for line in open(p):
                r = json.loads(line)
                recs.append((r["t_s"], topic, r))
    recs.sort(key=lambda x: x[0])
    return recs


def compare_offline(run_dir: Path, blocks_offline, windows: list[int] | None = None) -> dict:
    """Replay a run through LiveState and compare features with the offline table at window starts.
    Returns, per feature, the share of compared block-windows that agree (NaN equals NaN)."""
    import pandas as pd
    meta = json.load(open(Path(run_dir) / "run_meta.json"))
    st = LiveState(meta)
    nn = Path(run_dir) / "logs" / "namenode"
    st.bootstrap(nn / "daemon.log", nn / "hdfs-audit.log", 0.0)
    off = blocks_offline.set_index(["block_id", "window_start_s"])
    feats = [c for c in off.columns if c not in F_LABELS]
    ws = sorted(set(blocks_offline.window_start_s)) if windows is None else windows
    agree = defaultdict(list)
    recs = stream_run(run_dir)
    i = 0
    for w in ws:
        while i < len(recs) and recs[i][0] <= w:
            st.ingest(recs[i][1], recs[i][2]); i += 1
        nv = {n: st.node_vector(n, w) for n in st.nodes}
        for b in off.xs(w, level="window_start_s").index:
            if b not in st.tl.blocks:
                continue
            on = st.block_vector(b, float(w), nv)
            row = off.loc[(b, w)]
            for c in feats:
                a, z = float(on[c]), float(row[c])
                agree[c].append((np.isnan(a) and np.isnan(z)) or abs(a - z) <= 1e-6 * max(1, abs(z)))
    return {c: float(np.mean(v)) for c, v in agree.items()} | {"_compared": len(agree[feats[0]]) if feats else 0}


F_LABELS = {"run_id", "block_id", "window_start_s", "at_risk", "cause", "incident_id", "damage_cls_in_window",
            "damaged_now"}
