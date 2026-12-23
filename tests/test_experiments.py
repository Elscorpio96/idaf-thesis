import json

import numpy as np
import pandas as pd

from idaf.analysis import experiments as X


def _run(tmp_path):
    ev = [{"t_s": 100.0, "event": "incident_start", "incident_id": "i1", "scenario": "silent_tampering",
           "family": "malicious", "targets": ["dn1"]},
          {"t_s": 101.0, "event": "block_tampered", "incident_id": "i1", "block_id": "blk_1", "node": "dn1", "path": "/a"},
          {"t_s": 200.0, "event": "incident_end", "incident_id": "i1"},
          {"t_s": 300.0, "event": "precursor_start", "incident_id": "i2", "nodes": ["dn2"]},
          {"t_s": 500.0, "event": "incident_start", "incident_id": "i2", "scenario": "network_fault",
           "family": "availability", "targets": ["dn2"]},
          {"t_s": 700.0, "event": "incident_end", "incident_id": "i2"}]
    (tmp_path / "label_log.jsonl").write_text("\n".join(json.dumps(e) for e in ev))
    return tmp_path


def test_ttd_matches_alerts_to_the_incident_and_counts_precursor_lead(tmp_path):
    d = _run(tmp_path)
    alerts = [{"kind": "R", "block_id": "blk_9", "path": "/z", "t_s": 110.0},      # other block: ignored
              {"kind": "I", "block_id": "blk_1", "path": "/a", "t_s": 130.0},
              {"kind": "node", "node": "dn1", "t_s": 400.0},                       # wrong node
              {"kind": "node", "node": "dn2", "t_s": 450.0}]
    dnlog = [{"t_s": 150.0, "line": "WARN Found Checksum error for BP-1:blk_1_1001 from x"}]
    mon = pd.DataFrame({"node": ["dn2"], "t_s": [520.0]})
    t = X.ttd_rows(d, alerts, dnlog, mon, 1000.0).set_index(["incident_id", "who"])
    assert t.loc[("i1", "idaf"), "ttd_s"] == 30.0 and t.loc[("i1", "baseline"), "ttd_s"] == 50.0
    assert t.loc[("i2", "idaf"), "ttd_s"] == -50.0 and t.loc[("i2", "baseline"), "ttd_s"] == 20.0
    t2 = X.ttd_rows(d, [], [], mon.iloc[:0], 1000.0).set_index(["incident_id", "who"])
    assert not t2.detected.any() and t2.loc[("i1", "idaf"), "ttd_s"] == 900.0   # censored at run end


def test_monitor_fires_on_at_most_the_budget_of_healthy_validation_windows():
    rng = np.random.default_rng(0)
    n = 5000
    df = pd.DataFrame({m: rng.exponential(1, n) for m in X.MONITOR_METRICS})
    df["up"], df["node_down_within_horizon"], df["log_hb_fail_5m"] = 1, 0, 0
    mon = X.fit_monitor(df)
    assert 0.005 < mon["healthy_alert_rate"] <= X.ALERT_BUDGET
    fine = df.assign(node="dn1", window_start_s=np.arange(n) * 10.0)
    assert len(X.monitor_alerts(fine, mon)) / n <= X.ALERT_BUDGET


def test_h3_test_pairs_by_schedule():
    rows = []
    for k in range(6):
        for pol, tam in (("idaf", 0), ("checksum_only", 2 + k), ("hdfs_reactive", 3 + k)):
            rows.append({"schedule": f"s{k}", "policy": pol, "tampered_replicas_created": tam,
                         "unavailability_minutes": 1.0})
    r = X.h3_test(pd.DataFrame(rows))
    assert r["n_schedules"] == 6 and r["superiority"]["checksum_only"]["p"] < 0.05
