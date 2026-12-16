import json

from idaf.analysis.h3 import outcomes


def test_outcomes_counts_copies_of_malicious_content(tmp_path):
    t0 = 1_000_000.0
    import datetime as dt

    def ts(t):
        return dt.datetime.fromtimestamp(t0 + t, dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S,%f")[:23]
    ip = {"172.30.0.11": "dn1", "172.30.0.12": "dn2", "172.30.0.13": "dn3", "172.30.0.14": "dn4"}
    (tmp_path / "logs" / "namenode").mkdir(parents=True)
    lines = [f"{ts(1)} INFO x - BLOCK* allocate blk_1_1, replicas=172.30.0.11:9866 for /data/u01/a.csv"]
    lines += [f"{ts(1.1)} INFO x - BLOCK* addStoredBlock: {i}:9866 is added to blk_1_1 (size=1)"
              for i in ("172.30.0.11", "172.30.0.12", "172.30.0.13")]
    lines += [f"{ts(900)} INFO x - BLOCK* addStoredBlock: 172.30.0.14:9866 is added to blk_1_1 (size=1)"]
    (tmp_path / "logs" / "namenode" / "daemon.log").write_text("\n".join(lines) + "\n")
    (tmp_path / "logs" / "namenode" / "hdfs-audit.log").write_text("")
    (tmp_path / "run_meta.json").write_text(json.dumps({"run_id": "x", "t0_epoch": t0, "duration_s": 1200,
                                                        "ip_to_node": ip}))
    ev = [{"t_s": 100, "event": "file_modified", "incident_id": "i1", "path": "/data/u01/a.csv", "cls": "malicious"},
          {"t_s": 500, "event": "node_down", "incident_id": "i2", "node": "dn1"}]
    (tmp_path / "label_log.jsonl").write_text("\n".join(json.dumps(e) for e in ev) + "\n")
    o = outcomes(tmp_path)
    assert o["replicas_created"] == 1 and o["tampered_replicas_created"] == 1
    assert o["unavailability_minutes"] == 0.0
