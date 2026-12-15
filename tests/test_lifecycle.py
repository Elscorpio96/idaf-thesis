"""Block lifetimes from NameNode logs (lifecycle.py) and their use in block-window labels."""
from datetime import datetime, timezone

import pandas as pd

from idaf_data.idaf_tb.labels import block_window_labels
from idaf_data.idaf_tb.lifecycle import block_timeline, replica_end

T0 = datetime(2026, 12, 13, 18, 0, 0, tzinfo=timezone.utc).timestamp()
IPS = {"172.30.0.11": "dn1", "172.30.0.12": "dn2", "172.30.0.13": "dn3", "172.30.0.14": "dn4"}


def ts(s: float) -> str:
    d = datetime.fromtimestamp(T0 + s, tz=timezone.utc)
    return d.strftime("%Y-%m-%d %H:%M:%S,") + f"{d.microsecond // 1000:03d}"


def daemon(t, msg):
    return f"{ts(t)} INFO  x (y.java:z(1)) - {msg}\n"


def audit(t, cmd, src, dst="null"):
    return f"{ts(t)} INFO FSNamesystem.audit: allowed=true\tugi=u01 (auth:SIMPLE)\tip=/172.30.0.50\tcmd={cmd}\tsrc={src}\tdst={dst}\tperm=null\tproto=webhdfs\n"


def stored(t, ip, b):
    return daemon(t, f"BLOCK* addStoredBlock: {ip}:9866 is added to {b}_1001 (size=10)")


def write_logs(tmp_path):
    d = [daemon(10, "BLOCK* allocate blk_1_1001, replicas=172.30.0.11:9866, 172.30.0.12:9866, 172.30.0.13:9866 for /data/a.csv"),
         stored(10.01, "172.30.0.11", "blk_1"), stored(10.01, "172.30.0.12", "blk_1"), stored(10.02, "172.30.0.13", "blk_1"),
         daemon(20, "BLOCK* allocate blk_2_1002, replicas=172.30.0.11:9866, 172.30.0.12:9866, 172.30.0.13:9866 for /data/b.csv"),
         stored(20.01, "172.30.0.11", "blk_2"), stored(20.01, "172.30.0.12", "blk_2"), stored(20.01, "172.30.0.13", "blk_2"),
         # blk_2's replica on dn3 is read and found bad, then re-replicated to dn4
         daemon(700, "*DIR* reportBadBlocks for block: BP-1:blk_2_1002 on datanode: 172.30.0.13:9866"),
         stored(703, "172.30.0.14", "blk_2"),
         # the user overwrites a.csv: a new block replaces blk_1
         daemon(900.001, "BLOCK* allocate blk_3_1003, replicas=172.30.0.11:9866, 172.30.0.12:9866, 172.30.0.13:9866 for /data/a2.csv"),
         stored(900.01, "172.30.0.11", "blk_3"), stored(900.01, "172.30.0.12", "blk_3"), stored(900.01, "172.30.0.13", "blk_3")]
    a = [audit(500, "rename", "/data/a.csv", "/data/a2.csv"), audit(900, "create", "/data/a2.csv"),
         audit(1500, "delete", "/data")]
    (tmp_path / "daemon.log").write_text("".join(d))
    (tmp_path / "audit.log").write_text("".join(a))
    return block_timeline(tmp_path / "daemon.log", tmp_path / "audit.log", T0, IPS)


def test_timeline_follows_renames_overwrites_reports_and_deletes(tmp_path):
    tl = write_logs(tmp_path)
    b = tl["blocks"]
    assert b["blk_1"]["path"] == "/data/a.csv" and b["blk_1"]["end_reason"] == "file_overwritten"
    assert abs(b["blk_1"]["end_s"] - 900) < 0.01           # renamed first, so the overwrite of a2 removes it
    assert b["blk_2"]["end_reason"] == "file_deleted" and abs(b["blk_2"]["end_s"] - 1500) < 0.01  # directory delete
    assert b["blk_3"]["end_reason"] == "file_deleted"
    assert replica_end(tl, "blk_2", "dn3", 650) == (tl["replicas"]["blk_2"]["dn3"][0][1], "reported_bad")
    assert replica_end(tl, "blk_2", "dn4", 800)[1] == "file_deleted"


def test_labels_end_with_the_replica(tmp_path):
    tl = write_logs(tmp_path)
    log = pd.DataFrame([
        {"t_s": 600.0, "event": "block_corrupted", "incident_id": "i1", "block_id": "blk_2", "node": "dn3"},
        {"t_s": 650.0, "event": "node_down", "incident_id": "i2", "node": "dn1"},
        {"t_s": 1400.0, "event": "node_up", "incident_id": "i2", "node": "dn1"},
        {"t_s": 300.0, "event": "block_tampered", "incident_id": "i3", "block_id": "blk_1", "node": "dn2"},
    ])
    bw = block_window_labels(log, {}, 2000, window_s=60, horizon_s=120, timeline=tl)
    w1 = bw[bw.block_id == "blk_1"].window_start_s
    assert w1.min() == 0 and w1.max() == 840              # no windows after the overwrite at 900 s
    w3 = bw[bw.block_id == "blk_3"].window_start_s
    assert w3.min() == 900 and w3.max() == 1440           # windows only while blk_3 exists
    b2 = bw[bw.block_id == "blk_2"].set_index("window_start_s")
    # dn1 down and dn3 corrupted: one live replica from 650 s until dn4 gets a good copy at 703 s
    assert b2.loc[600, "cause"] == "block_corrupted"
    assert b2.loc[660, "cause"] == "low_replicas"
    assert b2.loc[720, "at_risk"] == 0 and b2.loc[780, "at_risk"] == 0     # dn2 + dn4 live again
    # without the timeline the corrupted replica would count as damaged for the rest of the run
    old = block_window_labels(log, {"blk_2": ["dn1", "dn2", "dn3"]}, 2000, window_s=60, horizon_s=120)
    assert old.set_index("window_start_s").loc[780, "at_risk"] == 1
