#!/usr/bin/env python3
"""Validation of one IDAF-TB run directory against independent observations (PR 1 review).

  python testbed/validate_run.py data/idaf_tb/pilot_runs/pilot-dn5-high-01 [--kafka-dump dump.jsonl]

Checks, each reported with counts so a reader can see what passed and what did not:
  scenarios   every incident's label events against what its scenario and intensity require, and
              against evidence the injector did not write: NameNode audit log (attacker IP),
              replica hashes, Docker and JMX metrics, final fsck
  labels      labels.py on the real label log and start block map; event times inside incident
              windows; fields present; damaged blocks missing from the start map
  emulator    every emitted SMART record equals the Backblaze pool row for its drive and day, and
              the day follows the clock (one day per minute, day 0 at replay_end_s)
  timing      host-clock alignment: label events vs audit entries, workload ops vs audit entries,
              audit and daemon-log line times vs collector time, Kafka broker time vs payload time
  kafka       the Kafka copy (kafka_dump.py) holds exactly the JSONL records, topic by topic
  integrity   replica scans vs tampered/corrupted/removed replicas; HDFS's own read-time reports
Prints JSON. Exit code 0 always: the report, not the exit code, carries the verdict.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE / "emulator"))
from summarize_run import jl, label_check  # noqa: E402

from idaf_data.idaf_tb.labels import block_window_labels, read_label_log, window_incident_labels  # noqa: E402
from idaf_data.idaf_tb.lifecycle import block_timeline, replica_end  # noqa: E402

DAMAGE = ["block_tampered", "block_corrupted", "block_overwritten", "block_deleted", "block_inserted"]


def ts_epoch(s: str) -> float:
    """'2026-12-12 16:46:52,997' (container clock, UTC) to epoch seconds."""
    return datetime.strptime(s, "%Y-%m-%d %H:%M:%S,%f").replace(tzinfo=timezone.utc).timestamp()


def pct(a: np.ndarray, qs=(0, 50, 95, 100)) -> dict:
    if len(a) == 0:
        return {}
    return {f"p{q}": round(float(np.percentile(a, q)), 3) for q in qs}


class Run:
    def __init__(self, d: Path):
        self.d = d
        self.plan = json.load(open(d / "plan.json"))
        self.meta = json.load(open(d / "run_meta.json"))
        self.cfg = json.load(open(d / "run_config.json"))
        self.t0 = self.meta["t0_epoch"]
        self.scale = self.meta["time_scale"]
        self.labels = jl(d / "label_log.jsonl")
        self.ops = jl(d / "workload_oplog.jsonl")
        self.actions = jl(d / "injector_actions.jsonl")
        tdir = d / "telemetry"
        self.tele = {p.stem: jl(p) for p in sorted(tdir.glob("*.jsonl"))} if tdir.exists() else {}
        self.audit = self._audit_file()
        self.attacker_ip = None
        ips = {r["ip"] for r in self.audit}
        known = set(self.meta["ip_to_node"])
        # the attacker is the one non-DataNode client IP that issues delete or open as a workload user
        # at times when the workload did not; found from the injector's own agent action log below
        self.inc = {i["incident_id"]: i for i in self.plan["incidents"]}
        self.ip_candidates = sorted(ips - known)
        nn = d / "logs" / "namenode"
        self.timeline = (block_timeline(nn / "daemon.log", nn / "hdfs-audit.log", self.t0, self.meta["ip_to_node"])
                         if (nn / "daemon.log").exists() else None)

    def _audit_file(self) -> list[dict]:
        out = []
        p = self.d / "logs" / "namenode" / "hdfs-audit.log"
        rx = re.compile(r"^(\S+ \S+) INFO FSNamesystem\.audit: (.*)$")
        for line in open(p, errors="replace"):
            m = rx.match(line.rstrip("\n"))
            if not m:
                continue
            rec = {"t": ts_epoch(m.group(1))}
            for kv in m.group(2).split("\t"):
                k, _, v = kv.partition("=")
                rec[k] = v
            rec["ip"] = rec.get("ip", "").lstrip("/")
            rec["user"] = rec.get("ugi", "").split(" ")[0]
            out.append(rec)
        return out

    def ev(self, iid: str, event: str | None = None) -> list[dict]:
        return [e for e in self.labels if e.get("incident_id") == iid and (event is None or e["event"] == event)]

    def wall(self, plan_s: float) -> float:
        return self.t0 + plan_s * self.scale


# ------------------------------------------------------------------------------------------------
def attacker_ip(r: Run) -> str | None:
    """IP of the attacker container: the client IP of audit entries that match agent actions."""
    agent = [a for a in r.actions if a["event"] == "agent"]
    votes = Counter()
    by_src = defaultdict(list)
    for x in r.audit:
        by_src[x.get("src")].append(x)
    for a in agent:
        for x in by_src.get(a["path"], []):
            if a["t_start"] - 1 <= x["t"] <= a["t_end"] + 1 and x.get("proto") == "webhdfs":
                votes[x["ip"]] += 1
    return votes.most_common(1)[0][0] if votes else None


def audit_match(r: Run, ip: str, path: str, t: float, cmds: set, before_s: float = 120, after_s: float = 5):
    best = None
    for x in r.audit:
        if x.get("src", "").startswith(path) and x["cmd"] in cmds and x["ip"] == ip and t - before_s <= x["t"] <= t + after_s:
            if best is None or abs(x["t"] - t) < abs(best["t"] - t):
                best = x
    return best


def check_scenarios(r: Run, ip: str | None) -> dict:
    icfg = r.cfg["injector"]
    metrics = r.tele.get("metrics", [])
    replica = r.tele.get("replica", [])
    out = {}
    for iid, inc in r.inc.items():
        sc, inten = inc["scenario"], inc["intensity"]
        start, end = r.wall(inc["start_s"]), r.wall(inc["end_s"])
        ev = r.ev(iid)
        evc = Counter(e["event"] for e in ev)
        checks: dict[str, object] = {}
        ok = True

        def need(name, cond, detail=None):
            nonlocal ok
            checks[name] = {"pass": bool(cond), **({"detail": detail} if detail is not None else {})}
            ok = ok and bool(cond)

        need("start_and_end_labelled", evc["incident_start"] == 1 and evc["incident_end"] == 1)
        file_events = {"unauthorized_overwrite": ["file_modified"], "compound_attack_on_failing_node": ["file_modified"],
                       "ransomware_rewrite": ["file_encrypted"], "mass_deletion": ["file_deleted"],
                       "malicious_insertion": ["records_inserted"],
                       "compound_fault_masked_corruption": ["file_modified"]}.get(sc, [])
        for fe in file_events:
            fes = [e for e in ev if e["event"] == fe]
            need(f"{fe}_present", len(fes) > 0, len(fes))
            if ip and fes:
                cmds = {"file_deleted": {"delete"}, "file_modified": {"open"}, "file_encrypted": {"open"},
                        "records_inserted": {"open"}}[fe]
                t_of = lambda e: r.t0 + e["t_s"]  # noqa: E731
                m = [audit_match(r, ip, e["path"].rsplit("/", 1)[0] if fe == "file_deleted" else e["path"], t_of(e), cmds)
                     for e in fes]
                hit = [x for x in m if x is not None]
                need(f"{fe}_seen_in_audit_from_attacker_ip", len(hit) == len(fes), f"{len(hit)}/{len(fes)}")
                # API writes: a create/append for the path near the event (audited with a DataNode IP)
                if fe in ("file_modified", "file_encrypted", "records_inserted"):
                    wc = {"records_inserted": {"append"}}.get(fe, {"create"})
                    w = [any(x["src"] == e["path"] and x["cmd"] in wc and abs(x["t"] - t_of(e)) < 30 for x in r.audit) for e in fes]
                    need(f"{fe}_write_in_audit", all(w), f"{sum(w)}/{len(w)}")
        if sc in ("unauthorized_overwrite", "compound_attack_on_failing_node") or sc == "compound_fault_masked_corruption":
            n = evc["file_modified"]
            exp = {"single_file": (1, 1), "directory": (1, 99), "bulk": (2, icfg["overwrite"]["bulk_files"])}
            lo, hi = exp.get(inten if sc != "compound_fault_masked_corruption" else "single_file", (1, 99))
            need("files_overwritten_in_range", lo <= n <= hi, f"{n} (expected {lo}-{hi})")
            need("block_overwritten_per_replica", evc["block_overwritten"] >= n, evc["block_overwritten"])
        if sc == "malicious_insertion":
            rows = [e.get("rows") for e in ev if e["event"] == "records_inserted"]
            need("rows_inserted_positive", all((x or 0) > 0 for x in rows), rows)
            need("block_inserted_present", evc["block_inserted"] > 0, evc["block_inserted"])
        if sc == "ransomware_rewrite":
            ts = [e["t_s"] for e in ev if e["event"] == "file_encrypted"]
            if inten == "burst" and ts:
                lim = r.scale * (inc["start_s"] + (inc["end_s"] - inc["start_s"]) * icfg["ransomware"]["burst_window_frac"])
                need("burst_inside_first_window", max(ts) <= lim + 60 * r.scale + 30, f"last {max(ts):.1f}s vs {lim:.1f}s")
            if inten == "slow" and len(ts) > 1:
                need("slow_spread_over_window", (max(ts) - min(ts)) >= 0.5 * (inc["end_s"] - inc["start_s"]) * r.scale * (len(ts) - 1) / len(ts),
                     f"{max(ts) - min(ts):.1f}s")
        if sc == "mass_deletion":
            n = evc["file_deleted"]
            need("files_deleted", n > 0, n)
            need("block_deleted_per_replica", evc["block_deleted"] >= n, evc["block_deleted"])
            if inten == "slow":
                need("slow_at_most_config", n <= icfg["deletion"]["slow_files"], n)
        if sc in ("silent_tampering", "compound_exhaustion_as_cover"):
            t = [e for e in ev if e["event"] == "block_tampered"]
            k = icfg["tampering"]["many_blocks"] if inten == "many_blocks" else 1
            need("tampered_replica_count", len(t) == k, f"{len(t)} (expected {k})")
            if icfg["tampering"].get("pattern", "region") == "bitflip":
                nb = 1 if inten == "1_byte" else icfg["tampering"]["bits_per_replica"]
                need("bits_per_replica", all(e.get("bits") == nb for e in t), [e.get("bits") for e in t][:3])
            else:
                nb = 1 if inten == "1_byte" else icfg["tampering"]["region_bytes"]
                need("bytes_changed_per_replica", all(e.get("bytes_changed") == nb for e in t), [e.get("bytes_changed") for e in t][:3])
            tgt = inc["targets"][0] if sc == "silent_tampering" else inc["secondary_targets"][0]
            need("on_target_node", all(e["node"] == tgt for e in t))
            if sc == "compound_exhaustion_as_cover" and t:
                need("tampering_inside_window", all(start <= r.t0 + e["t_s"] <= end for e in t))
        if sc in ("accidental_corruption", "compound_fault_masked_corruption"):
            c = [e for e in ev if e["event"] == "block_corrupted"]
            exp = icfg["corruption"][inten]
            need("corrupted_replica_count", len(c) == exp["replicas"], f"{len(c)} (expected {exp['replicas']})")
            need("bits_per_replica", all(e.get("bits") == exp["bits_per_replica"] for e in c))
            need("on_degrading_node", all(e["node"] == inc["targets"][0] for e in c))
            need("class_accidental", all(e.get("cls") == "accidental" for e in c))
            if sc == "compound_fault_masked_corruption":
                fm = [e for e in ev if e["event"] == "file_modified"]
                need("malicious_part_class", all(e.get("cls") == "malicious" for e in fm) and len(fm) > 0)
        if sc == "node_failure":
            downs = [e for e in ev if e["event"] == "node_down"]
            ups = [e for e in ev if e["event"] == "node_up"]
            need("down_and_up_per_target", sorted(e["node"] for e in downs) == sorted(inc["targets"]) == sorted(e["node"] for e in ups))
            for n in inc["targets"]:
                samp = [m for m in metrics if m.get("node") == n and m.get("source") == "docker" and start + 15 < m["t_epoch"] < end - 5]
                need(f"{n}_down_in_metrics", len(samp) > 0 and not any(m.get("up") for m in samp),
                     f"{sum(1 for m in samp if not m.get('up'))}/{len(samp)} samples down")
            if inc.get("mode") == "gradual":
                smart = [s for s in r.tele.get("smart", []) if s["node"] == inc["targets"][0]]
                pre = [s for s in smart if r.wall(inc["precursor_start_s"]) <= s["t_epoch"] <= start]
                need("smart_precursor_from_failed_drive", len(pre) > 0 and all(s["failed_drive"] for s in pre), len(pre))
                last = [s["day_offset"] for s in smart if s["t_epoch"] <= start + 1]
                need("smart_reaches_failure_day_when_node_stops", bool(last) and last[-1] >= -1,
                     f"last day observed {last[-1] if last else None}")
        if sc in ("resource_exhaustion", "compound_exhaustion_as_cover"):
            node = inc["targets"][0]
            fl = [e for e in ev if e["event"] == "fault_level" and e.get("kind") == "resource" and e.get("mem_target_frac")]
            need("fault_level_logged", len(fl) > 0)
            frac = icfg["resource"]["mem_frac"]["95pct" if sc == "compound_exhaustion_as_cover" else inten]
            samp = [m for m in metrics if m.get("node") == node and m.get("source") == "docker" and m.get("mem_rss")
                    and start + 20 < m["t_epoch"] < end - 5]
            if samp:
                peak = max(m["mem_rss"] for m in samp) / samp[0]["mem_limit"]
                need("memory_reached_target", peak >= 0.85 * frac, f"peak rss {peak:.2f} of limit, target {frac}")
            else:
                need("memory_reached_target", False, "no metrics samples in window")
            downs = [e for e in ev if e["event"] == "node_down"]
            checks["node_died_during_pressure"] = {"pass": True, "detail": len(downs)}
        if sc == "network_fault":
            fl = [e for e in ev if e["event"] == "fault_level" and e.get("kind") == "network"]
            loss = icfg["network"]["loss_pct"][inten]
            need("loss_applied", any(e.get("loss_pct") == loss for e in fl), [(e.get("loss_pct"), e.get("method")) for e in fl][-3:])
            need("loss_cleared_at_end", fl and fl[-1].get("loss_pct") == 0)
            if loss >= 100:
                st = [m for m in metrics if m.get("source") == "jmx" and m.get("node") == "namenode" and start + 40 < m["t_epoch"] < end]
                # The NameNode recounts stale nodes only every heartbeat recheck interval (5 min by
                # default), so a partition shorter than that can end before any recount. The
                # DataNode's own log is the second source: failed heartbeats to the NameNode.
                nn_stale = any((m.get("NumStaleDataNodes") or 0) > 0 or (m.get("NumDeadDataNodes") or 0) > 0 for m in st)
                hb = heartbeat_failures(r.d / "logs" / inc["targets"][0] / "daemon.log", start, end + 30)
                need("namenode_sees_stale_node", nn_stale or hb > 0,
                     {"namenode_stale_or_dead": nn_stale, "datanode_heartbeat_failures": hb,
                      "max_stale": max([m.get("NumStaleDataNodes") or 0 for m in st] or [None])})
            else:
                dn = inc["targets"][0]
                win = [m for m in metrics if m.get("node") == dn and m.get("source") == "jmx" and start <= m["t_epoch"] <= end]
                prev = [m for m in metrics if m.get("node") == dn and m.get("source") == "jmx" and m["t_epoch"] < start]
                checks["datanode_network_errors_during_fault"] = {
                    "pass": True, "detail": (win[-1].get("DatanodeNetworkErrors", 0) - prev[-1].get("DatanodeNetworkErrors", 0))
                    if win and prev else None, "note": "informational: loss effect is not independently asserted"}
        out[iid] = {"scenario": sc, "intensity": inten, "mode": inc.get("mode"), "pass": ok, "checks": checks}
    return out


HB_FAIL = ("IOException in offerService", "Retrying connect to server: namenode")


def heartbeat_failures(log: Path, start_epoch: float, end_epoch: float) -> int:
    """DataNode log lines showing failed contact with the NameNode between two epoch times
    (log timestamps are UTC, 'YYYY-MM-DD HH:MM:SS,mmm')."""
    import datetime as _dt
    if not log.exists():
        return 0
    n = 0
    for line in open(log, errors="replace"):
        if not any(k in line for k in HB_FAIL):
            continue
        try:
            t = _dt.datetime.strptime(line[:23], "%Y-%m-%d %H:%M:%S,%f").replace(tzinfo=_dt.timezone.utc).timestamp()
        except ValueError:
            continue
        n += start_epoch <= t <= end_epoch
    return n


def load_block_map(d: Path) -> dict:
    """Block map for block-window labels: block_map_union.json when the run wrote it,
    otherwise the union of the start and end maps (runs before the periodic snapshots)."""
    if (d / "block_map_union.json").exists():
        return json.load(open(d / "block_map_union.json"))
    union: dict = {}
    for name in ("block_map_start.json", "block_map_end.json"):
        if (d / name).exists():
            for b, nodes in json.load(open(d / name)).items():
                union.setdefault(b, [])
                union[b] += [n for n in nodes if n not in union[b]]
    return union


def check_labels(r: Run) -> dict:
    log = read_label_log(r.d / "label_log.jsonl")
    bm_start = json.load(open(r.d / "block_map_start.json"))
    bm = load_block_map(r.d)
    run_len = int(r.plan["run_length_s"] * r.scale) + 1
    out = {}
    win = window_incident_labels(log, run_len, window_s=max(1, int(60 * r.scale)))
    out["windows"] = len(win)
    out["windows_with_incident"] = int(win.incident_ids.notna().sum())
    planned_windows = sum(int(np.ceil((i["end_s"] - i["start_s"]) / 60)) for i in r.plan["incidents"])
    out["planned_incident_minutes"] = planned_windows
    dmg = log[log.event.isin(DAMAGE)]
    out["damage_events"] = int(len(dmg))
    out["damage_fields_complete"] = bool(dmg[["block_id", "node", "cls", "incident_id"]].notna().all().all()) if len(dmg) else True
    inside = 0
    late = []
    for e in dmg.itertuples():
        inc = r.inc[e.incident_id]
        lo, hi = inc["start_s"] * r.scale - 1, inc["end_s"] * r.scale + 5
        if lo <= e.t_s <= hi:
            inside += 1
        else:
            late.append(round(e.t_s - inc["end_s"] * r.scale, 1))
    out["damage_events_inside_incident_window"] = f"{inside}/{len(dmg)}"
    if late:
        out["damage_events_outside_by_s"] = pct(np.array(late))
    ids = set(dmg.block_id)
    out["damaged_blocks"] = len(ids)
    out["damaged_blocks_not_in_start_map"] = len(ids - set(bm_start))
    out["block_map_used"] = "union" if (r.d / "block_map_union.json").exists() else "start+end (no union file: run predates it)"
    out["damaged_blocks_not_in_block_map"] = len(ids - set(bm))
    out["cls_counts"] = dict(Counter(dmg.cls))
    bw = block_window_labels(log, bm, run_len, window_s=max(1, int(60 * r.scale)),
                             horizon_s=int(r.cfg.get("at_risk_horizon_s", 1800) * r.scale))
    out["block_windows"] = int(len(bw))
    out["block_windows_at_risk"] = int(bw.at_risk.sum())
    out["at_risk_causes"] = dict(Counter(bw.loc[bw.at_risk == 1, "cause"].fillna("none")))
    if r.timeline is not None:
        # block lifetimes from the NameNode logs (lifecycle.py): are the labels consistent with them?
        tl = r.timeline
        out["timeline_blocks"] = len(tl["blocks"])
        out["damaged_blocks_not_in_timeline"] = len(ids - set(tl["blocks"]))
        ends = Counter()
        for e in dmg.itertuples():
            end = replica_end(tl, e.block_id, e.node, e.t_s)
            ends[f"{e.event}:{end[1] if end else 'present_at_end'}"] += 1
        out["damaged_replica_end_per_namenode_logs"] = dict(ends)
        bt = block_window_labels(log, bm, run_len, window_s=max(1, int(60 * r.scale)),
                                 horizon_s=int(r.cfg.get("at_risk_horizon_s", 1800) * r.scale), timeline=tl)
        out["with_lifetimes"] = {"block_windows": int(len(bt)), "block_windows_at_risk": int(bt.at_risk.sum()),
                                 "at_risk_causes": dict(Counter(bt.loc[bt.at_risk == 1, "cause"].fillna("none")))}
    # every planned incident has events of the right class
    out["incidents_with_label_events"] = sum(1 for i in r.inc if len(r.ev(i)) > 2)
    return out


def check_emulator(r: Run, pool_path: Path) -> dict:
    smart = r.tele.get("smart", [])
    if not smart or "emulator" not in r.meta:
        return {"skipped": "no emulator in this run"}
    pool = pd.read_parquet(pool_path)
    cols = [c for c in pool.columns if c.startswith("smart_")]
    pool = pool.set_index(["serial_number", "day_offset"]).sort_index()
    out = {"records": len(smart), "value_mismatch": 0, "filled_records": 0, "day_mismatch": 0,
           "role_mismatch": 0, "serial_mismatch": 0, "records_while_container_down": 0}
    em = r.meta["emulator"]
    for s in smart:
        e = em[s["node"]]
        if s["serial_number"] != e["serial_number"]:
            out["serial_mismatch"] += 1
        if s["failed_drive"] != (e["role"] == "failing"):
            out["role_mismatch"] += 1
        plan_s = (s["t_epoch"] - r.t0) / r.scale
        exp_day = int(min(0, max(e["first_day"], np.floor((plan_s - e["replay_end_s"]) / (60 * e["minutes_per_day"])))))
        if abs(exp_day - s["day_offset"]) > 1:      # a record sent on a day boundary may fall either side
            out["day_mismatch"] += 1
        sub = pool.loc[s["serial_number"]]
        avail = sub.index[sub.index <= s["day_offset"]]
        row = sub.loc[avail.max()]
        if s["filled"]:
            out["filled_records"] += 1
            if s["day_offset"] in sub.index:
                out["value_mismatch"] += 1
        for c in cols:
            a, b = s.get(c), row[c]
            if (a is None) != pd.isna(b) or (a is not None and not pd.isna(b) and abs(a - float(b)) > 1e-9):
                out["value_mismatch"] += 1
                break
    # coverage: last emitted day per node
    out["last_day_per_node"] = {n: max(s["day_offset"] for s in smart if s["node"] == n) for n in em}
    out["drives"] = {n: (v["serial_number"], v["model"], v["role"]) for n, v in em.items()}
    return out


def check_timing(r: Run, ip: str | None) -> dict:
    out = {}
    # 1. file-level label events vs the attacker's audit entries
    d = []
    for e in r.labels:
        if e["event"] == "file_deleted" and ip:
            m = audit_match(r, ip, e["path"].rsplit("/", 1)[0], r.t0 + e["t_s"], {"delete"}, 300, 5)
            if m:
                d.append(m["t"] - (r.t0 + e["t_s"]))
    out["file_deleted_vs_audit_delete_s"] = pct(np.array(d))
    # 2. workload op log (time written after the op returns) vs audit entries of the same op
    cmd_for = {"delete": "delete", "rename": "rename", "list": "listStatus", "stat": "getfileinfo"}
    by = defaultdict(list)
    for x in r.audit:
        by[(x.get("src"), x["cmd"])].append(x["t"])
    d = []
    for o in r.ops:
        c = cmd_for.get(o.get("op"))
        if not c or not o.get("ok") or not o.get("path"):
            continue
        ts = by.get((o["path"], c))
        if ts:
            t_end = r.t0 + o["t_s"]
            t_start = t_end - (o.get("dur_ms") or 0) / 1000
            cand = [t for t in ts if t_start - 2 <= t <= t_end + 2]
            if cand:
                d.append(min(cand, key=lambda t: abs(t - t_end)) - t_end)
    out["workload_op_end_vs_audit_s"] = pct(np.array(d))
    out["workload_ops_matched"] = len(d)
    # 3. audit line time vs collector receive time
    a = [r_["t_epoch"] - ts_epoch(r_["ts"]) for r_ in r.tele.get("audit", []) if "ts" in r_]
    out["audit_line_to_collector_s"] = pct(np.array(a))
    # 4. daemon log line time vs collector receive time
    a = [x["t_epoch"] - ts_epoch(x["ts"]) for x in r.tele.get("dnlog", []) if "ts" in x]
    out["daemon_line_to_collector_s"] = pct(np.array(a))
    # 5. incident start label vs plan
    a = [e["t_s"] - e["planned_s"] for e in r.labels if e["event"] == "incident_start"]
    out["incident_start_minus_planned_s"] = pct(np.array(a))
    a = [e["t_s"] - e["planned_s"] for e in r.labels if e["event"] == "incident_end"]
    out["incident_end_minus_planned_s"] = pct(np.array(a))
    return out


def check_kafka(r: Run, dump: Path | None) -> dict:
    if dump is None or not dump.exists():
        return {"skipped": "no kafka dump"}
    k = jl(dump)
    out = {}
    for topic in r.tele:
        hashes = Counter(hashlib.sha1(line.rstrip("\n").encode()).hexdigest()
                         for line in open(r.d / "telemetry" / f"{topic}.jsonl") if line.strip())
        got = Counter(m["sha1"] for m in k if m["topic"] == f"idaf.{topic}")
        lag = np.array([m["kafka_ts_ms"] / 1000 - m["t_epoch"] for m in k if m["topic"] == f"idaf.{topic}" and m["t_epoch"]])
        out[topic] = {"jsonl": sum(hashes.values()), "kafka": sum(got.values()),
                      "missing_in_kafka": sum((hashes - got).values()), "extra_in_kafka": sum((got - hashes).values()),
                      "broker_ts_minus_payload_s": pct(lag)}
    return out


def check_integrity(r: Run) -> dict:
    out = (label_check(r.labels, r.tele.get("replica", []), timeline=r.timeline) if r.tele.get("replica")
           else {"skipped": "no replica scans"})
    daemon = r.d / "logs" / "namenode" / "daemon.log"
    rb = set()
    if daemon.exists():
        for line in open(daemon, errors="replace"):
            m = re.search(r"reportBadBlocks for block: \S+:(blk_\d+)_\d+ on datanode: ([\d.]+)", line)
            if m:
                rb.add((m.group(1), r.meta["ip_to_node"].get(m.group(2), m.group(2))))
    dmg = {(e["block_id"], e["node"]) for e in r.labels if e["event"] in ("block_tampered", "block_corrupted")}
    out["hdfs_reported_bad_on_read"] = f"{len(dmg & rb)}/{len(dmg)}"
    out["hdfs_reports_not_in_labels"] = len(rb - dmg)
    # API overwrite: old block ids gone from scans, i.e. the hash check sees a removal, not a bad hash
    ow = [e for e in r.labels if e["event"] == "block_overwritten"]
    out["overwritten_replicas"] = len(ow)
    # how long until the scanner sees a replica again (bounds how soon the hash check can notice damage)
    seen = defaultdict(list)
    for x in r.tele.get("replica", []):
        seen[(x["node"], x["block_id"])].append(x["t_s"])
    gaps = [b - a for v in seen.values() for a, b in zip(v, v[1:])]
    out["scan_revisit_interval_s"] = pct(np.array(gaps))
    late = [e for e in r.labels if e["event"] in ("block_tampered", "block_corrupted")
            and e["t_s"] > r.plan["run_length_s"] * r.scale - (np.percentile(gaps, 95) if gaps else 0)]
    out["damaged_within_one_revisit_of_run_end"] = len(late)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("run")
    ap.add_argument("--kafka-dump")
    ap.add_argument("--pool", default=str(ROOT / "data" / "processed" / "backblaze" / "emulator_pool.parquet"))
    a = ap.parse_args()
    r = Run(Path(a.run))
    ip = attacker_ip(r)
    res = {"run_id": r.plan["run_id"], "time_scale": r.scale, "attacker_ip": ip,
           "attacker_container_ip_known": ip not in r.meta["ip_to_node"] if ip else None}
    res["scenarios"] = check_scenarios(r, ip)
    res["scenarios_passed"] = f"{sum(v['pass'] for v in res['scenarios'].values())}/{len(res['scenarios'])}"
    res["labels"] = check_labels(r)
    res["emulator"] = check_emulator(r, Path(a.pool))
    res["timing"] = check_timing(r, ip)
    res["kafka"] = check_kafka(r, Path(a.kafka_dump) if a.kafka_dump else None)
    res["integrity"] = check_integrity(r)
    print(json.dumps(res, indent=1, default=str))


if __name__ == "__main__":
    main()
