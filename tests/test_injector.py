"""Injector and workload checks that need no Docker: fsck parsing, seeded choices, and a full plan
executed against a fake cluster at high time compression, with the label log fed to labels.py."""
import json
import sys
import time
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "testbed" / "injector"))
sys.path.insert(0, str(ROOT / "testbed" / "workload"))

import yaml  # noqa: E402
from cluster import FileBlocks, block_map, parse_fsck  # noqa: E402
from injector import Injector, incident_rng  # noqa: E402

from idaf_data.common import load_config  # noqa: E402
from idaf_data.idaf_tb.labels import block_window_labels, read_label_log, window_incident_labels  # noqa: E402
from idaf_data.idaf_tb.schedule import make_schedule  # noqa: E402

FSCK = """FSCK started by hadoop (auth:SIMPLE) from /172.18.0.2 for path / at Fri Dec 11 15:58:27 UTC 2026

/data/u01/p0/d00.csv 4040 bytes, replicated: replication=3, 1 block(s):  OK
0. BP-1-172.18.0.2-1:blk_1073741825_1002 len=4040 Live_repl=3  [DatanodeInfoWithStorage[172.18.0.7:9866,DS-a,DISK], DatanodeInfoWithStorage[172.18.0.3:9866,DS-b,DISK], DatanodeInfoWithStorage[172.18.0.5:9866,DS-c,DISK]]

/data/u01/bin/blob_0.bin 314572800 bytes, replicated: replication=3, 2 block(s):  OK
0. BP-1-172.18.0.2-1:blk_1073741826_1003 len=134217728 Live_repl=3  [DatanodeInfoWithStorage[172.18.0.7:9866,DS-a,DISK], DatanodeInfoWithStorage[172.18.0.3:9866,DS-b,DISK], DatanodeInfoWithStorage[172.18.0.5:9866,DS-c,DISK]]
1. BP-1-172.18.0.2-1:blk_1073741827_1004 len=180355072 Live_repl=2  [DatanodeInfoWithStorage[172.18.0.3:9866,DS-b,DISK], DatanodeInfoWithStorage[172.18.0.5:9866,DS-c,DISK]]

/data/u01/scratch <dir>
Status: HEALTHY
"""
IPS = {"172.18.0.7": "dn1", "172.18.0.3": "dn2", "172.18.0.5": "dn3"}


def test_parse_fsck():
    files = parse_fsck(FSCK, IPS)
    assert set(files) == {"/data/u01/p0/d00.csv", "/data/u01/bin/blob_0.bin"}
    blob = files["/data/u01/bin/blob_0.bin"]
    assert blob.size == 314572800 and len(blob.blocks) == 2
    assert blob.blocks[1] == {"block_id": "blk_1073741827", "genstamp": 1004, "len": 180355072, "nodes": ["dn2", "dn3"]}
    assert block_map(files)["blk_1073741825"] == ["dn1", "dn2", "dn3"]


def test_incident_rng_is_seeded():
    a = [incident_rng(7, "r-i01").random() for _ in range(3)]
    b = [incident_rng(7, "r-i01").random() for _ in range(3)]
    assert a == b and a != [incident_rng(7, "r-i02").random() for _ in range(3)]


class FakeCluster:
    """Stands in for Docker: a fixed namespace, every action succeeds instantly."""

    def __init__(self, nodes):
        self.nodes = nodes
        self.calls = []
        self.files = {}
        k = 0
        for u in ("u01", "u02"):
            for p in range(2):
                for d in range(3):
                    k += 1
                    path = f"/data/{u}/p{p}/d{d:02d}.csv"
                    reps = [nodes[(k + j) % len(nodes)] for j in range(3)]
                    self.files[path] = FileBlocks(path, 5000, [{"block_id": f"blk_{1000 + k}", "genstamp": 1,
                                                                "len": 5000, "nodes": reps}])

    def fsck(self, path="/"):
        return "", {p: f for p, f in self.files.items() if p.startswith(path)}

    def agent(self, actions):
        t = time.time()
        self.calls += [("agent", a["op"], a["path"]) for a in actions]
        return [{"op": a["op"], "path": a["path"], "user": a["user"], "ok": True, "deleted": True,
                 "rows_changed": 3, "rows_inserted": 2, "t_start": t, "t_end": t} for a in actions]

    def block_file(self, node, block_id):
        return f"/x/{block_id}"

    def edit_replica(self, node, path, edits):
        self.calls.append(("edit", node, path))
        return {"size": 5000, "edits": [{"offset": e["offset"], "n": 1} for e in edits]}

    def kill(self, node, signal="KILL"):
        self.calls.append(("kill", node, signal))

    def start(self, node):
        self.calls.append(("start", node))
        return None

    def running(self, node):
        return True

    def mem_limit(self, node):
        return 1 << 30

    def mem_usage(self, node):
        return 300 << 20

    def stress(self, node, vm, cpu, timeout):
        self.calls.append(("stress", node, vm))

    def stress_stop(self, node):
        pass

    def disk_fill(self, node, mb):
        pass

    def disk_unfill(self, node):
        pass

    def netem(self, node, loss, delay_ms=0):
        self.calls.append(("netem", node, loss))
        return "netem"


def _run_fake(tmp_path, run_id, dn):
    ds = load_config()
    cfg = yaml.safe_load(open(ROOT / "configs" / "testbed.yaml"))
    plan = json.loads(json.dumps(make_schedule(run_id, "train", dn, "low", 0, ds["idaf_tb"], ds["seed"]).__dict__))
    cl = FakeCluster([f"dn{i}" for i in range(1, dn + 1)])
    scale = 0.0005            # 2 hours in 3.6 seconds
    t0 = time.time()
    inj = Injector(plan, cfg, cl, tmp_path, t0, scale)
    inj.run()
    return plan, cl, inj, scale


def test_injector_executes_every_incident_and_labels_parse(tmp_path):
    plan, cl, inj, scale = _run_fake(tmp_path, "train-dn5-low-99", 5)
    assert inj.errors == []
    log = read_label_log(tmp_path / "label_log.jsonl")
    starts = log[log.event == "incident_start"]
    assert list(starts.incident_id) == [i["incident_id"] for i in plan["incidents"]]
    assert (log.event == "incident_end").sum() == len(plan["incidents"])
    # incidents start no earlier than planned (allowing for clock rounding)
    for i, row in zip(plan["incidents"], starts.itertuples()):
        assert row.t_s >= i["start_s"] * scale - 0.01
    # every damage event names a block, a node and a class
    dmg = log[log.event.str.startswith("block_")]
    assert len(dmg) and dmg[["block_id", "node", "cls"]].notna().all().all()
    # labels.py builds both label tables from this log
    bm = {b["block_id"]: b["nodes"] for f in cl.files.values() for b in f.blocks}
    run_len = plan["run_length_s"] * scale
    win = window_incident_labels(log, int(run_len) + 1, window_s=1)
    assert len(win) > 0
    bw = block_window_labels(log, bm, int(run_len) + 1, window_s=1, horizon_s=1)
    assert bw.at_risk.sum() > 0


def test_injector_choices_repeat_for_replays(tmp_path):
    a = _run_fake(tmp_path / "a", "test-dn3-high-77", 3)[1].calls
    b = _run_fake(tmp_path / "b", "test-dn3-high-77", 3)[1].calls
    assert sorted(map(str, a)) == sorted(map(str, b))


def test_workload_rows_are_seeded():
    from generator import csv_rows, sub_rng
    assert csv_rows(sub_rng(1, "x"), 50, "u01") == csv_rows(sub_rng(1, "x"), 50, "u01")
    rows = csv_rows(sub_rng(1, "x"), 50, "u01").decode().splitlines()
    assert len(rows) == 50 and all(r.count(",") == 4 for r in rows)


# --- disk-health emulator ------------------------------------------------------------------------
def _pool():
    rows = []
    for serial, failed in [("F1", 1), ("F2", 1), ("H1", 0), ("H2", 0), ("H3", 0)]:
        for d in range(-89, 1):
            if d % 7 == 3:                     # gaps, as in Backblaze
                continue
            rows.append({"serial_number": serial, "model": "M", "failed": failed, "day_offset": d,
                         "smart_5_raw": float(max(0, d + 89) if failed else 0), "smart_9_raw": 1000.0 + d})
    return pd.DataFrame(rows)


def test_emulator_assignment_and_replay(tmp_path):
    sys.path.insert(0, str(ROOT / "testbed" / "emulator"))
    from emulator import DiskHealthEmulator, assign_drives, day_at

    pool = _pool()
    p = tmp_path / "pool.parquet"
    pool.to_parquet(p)
    plan = {"run_length_s": 7200, "emulator": {
        "dn1": {"role": "failing", "degrading_node": True, "trajectory_rank": 7, "replay_end_s": 7200, "minutes_per_day": 1},
        "dn2": {"role": "healthy", "degrading_node": False, "trajectory_rank": 4, "replay_end_s": 7200, "minutes_per_day": 1},
        "dn3": {"role": "healthy", "degrading_node": False, "trajectory_rank": 4, "replay_end_s": 7200, "minutes_per_day": 1}}}
    a = assign_drives(plan, pool)
    assert a == assign_drives(plan, pool)                      # deterministic
    assert a["dn1"].startswith("F") and a["dn2"].startswith("H") and a["dn2"] != a["dn3"]
    # one day per minute, day 0 at replay end, clipped to the first pool day
    assert day_at(7200, 7200, 1, -89) == 0 and day_at(7140, 7200, 1, -89) == -1 and day_at(0, 7200, 1, -89) == -89

    class B:
        def __init__(self):
            self.recs = []

        def publish(self, topic, rec):
            self.recs.append((topic, rec))

    emu = DiskHealthEmulator(plan, p, B(), t0=0, time_scale=1.0)
    r = emu.record("dn1", 7200 - 60 * 10)
    assert r["day_offset"] == -10 and r["failed_drive"] and r["smart_5_raw"] == 79.0
    filled = emu.record("dn1", 7200 - 60 * 4)                   # day -4 is a gap (-4 % 7 == 3)
    assert filled["filled"] and filled["smart_5_raw"] == 84.0  # carried forward from day -5
    assert emu.record("dn2", 0)["smart_5_raw"] == 0.0


class StoppingCluster(FakeCluster):
    """A killed node stays down until started, as a real container does."""

    def __init__(self, nodes):
        super().__init__(nodes)
        self.down = set()

    def kill(self, node, signal="KILL"):
        super().kill(node, signal)
        self.down.add(node)

    def start(self, node):
        self.down.discard(node)
        return super().start(node)

    def running(self, node):
        return node not in self.down

    def netem(self, node, loss, delay_ms=0):
        if node in self.down:
            raise RuntimeError(f"container {node} is not running")
        return super().netem(node, loss, delay_ms)


def test_precursor_ramp_skips_steps_while_its_node_is_down(tmp_path):
    """Seen in train-dn3-low-06: a gradual network precursor on dn1 overlapped a node failure of dn1."""
    cfg = yaml.safe_load(open(ROOT / "configs" / "testbed.yaml"))
    base = dict(label="x", family="availability", secondary_targets=[], targets=["dn1"])
    plan = {"run_id": "t", "seed": 1, "run_length_s": 2000, "incidents": [
        dict(base, incident_id="t-i01", scenario="node_failure", intensity="one_node", mode="sudden",
             start_s=400, end_s=900, precursor_start_s=None),
        dict(base, incident_id="t-i02", scenario="network_fault", intensity="partition", mode="gradual",
             start_s=1500, end_s=1800, precursor_start_s=100)]}
    cl = StoppingCluster(["dn1", "dn2", "dn3"])
    inj = Injector(plan, cfg, cl, tmp_path, time.time(), 0.002)
    inj.run()
    assert inj.errors == []
    log = read_label_log(tmp_path / "label_log.jsonl")
    skipped = log[log.event == "fault_level_skipped"]
    assert len(skipped) > 0 and set(skipped.reason) == {"node_not_running"}
    levels = log[(log.event == "fault_level") & (log.incident_id == "t-i02")]
    assert len(levels) > 0          # the ramp went on before and after the outage
