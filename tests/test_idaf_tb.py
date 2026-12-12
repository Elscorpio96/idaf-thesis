import json
from dataclasses import asdict

import pandas as pd

from idaf_data.common import load_config
from idaf_data.idaf_tb.labels import block_window_labels, window_incident_labels
from idaf_data.idaf_tb.schedule import check_plan, make_schedule, run_matrix


def test_run_matrix_follows_methodology():
    cfg = load_config()
    plans = run_matrix(cfg)
    assert len(plans) == 83
    counts = pd.Series([p.purpose for p in plans]).value_counts().to_dict()
    assert counts == {"h3_replay": 36, "train": 24, "test": 12, "val": 8, "scalability": 3}
    for p in plans:
        assert check_plan(p, cfg["idaf_tb"]) == [], p.run_id
    # replays repeat their test schedule exactly
    by_id = {p.run_id: p for p in plans}
    for p in plans:
        if p.purpose == "h3_replay":
            assert p.incidents == by_id[p.replay_of].incidents and p.seed == by_id[p.replay_of].seed


def test_schedule_is_deterministic():
    cfg = load_config()
    a = make_schedule("x", "train", 5, "low", 0, cfg["idaf_tb"], cfg["seed"])
    b = make_schedule("x", "train", 5, "low", 0, cfg["idaf_tb"], cfg["seed"])
    assert json.dumps(asdict(a)) == json.dumps(asdict(b))


def test_malicious_targets_have_healthy_disks():
    cfg = load_config()
    for p in run_matrix(cfg):
        deg = [n for n, e in p.emulator.items() if e["degrading_node"]]
        for i in p.incidents:
            if i["family"] == "malicious" and p.n_datanodes > 1:
                assert i["targets"][0] not in deg


def test_block_window_labels():
    log = pd.DataFrame([
        {"t_s": 600, "event": "incident_start", "incident_id": "a", "scenario": "silent_tampering", "label": "malicious:tampering"},
        {"t_s": 610, "event": "block_tampered", "incident_id": "a", "block_id": "b1", "node": "dn1"},
        {"t_s": 700, "event": "incident_end", "incident_id": "a"},
        {"t_s": 3000, "event": "incident_start", "incident_id": "c", "scenario": "node_failure", "label": "availability:node"},
        {"t_s": 3000, "event": "node_down", "incident_id": "c", "node": "dn2"},
        {"t_s": 3000, "event": "node_down", "incident_id": "c", "node": "dn3"},
        {"t_s": 3300, "event": "node_up", "incident_id": "c", "node": "dn2"},
        {"t_s": 3300, "event": "node_up", "incident_id": "c", "node": "dn3"},
        {"t_s": 3300, "event": "incident_end", "incident_id": "c"},
    ])
    bm = {"b1": ["dn1", "dn2", "dn3"], "b2": ["dn1", "dn2", "dn4"], "b3": ["dn1", "dn4", "dn5"]}
    lab = block_window_labels(log, bm, 7200, 60, 1800, 2).set_index(["block_id", "window_start_s"])
    # b1 tampered at 610 s: at risk in windows starting from 610-1800 (clipped at 0) up to 600
    assert lab.loc[("b1", 0), "at_risk"] == 1 and lab.loc[("b1", 600), "at_risk"] == 1
    assert lab.loc[("b1", 660), "at_risk"] == 0 or lab.loc[("b1", 660), "cause"] == "low_replicas"
    # b2 loses dn2 only -> 2 live replicas, not at risk from the outage
    assert lab.loc[("b2", 3000), "at_risk"] == 0
    # b1 has dn1 tampered + dn2, dn3 down -> 0 live replicas during 3000-3300
    assert lab.loc[("b1", 3000), "at_risk"] == 1 and lab.loc[("b1", 3000), "cause"] == "low_replicas"
    # b3 untouched
    assert lab.loc["b3", "at_risk"].sum() == 0
    w = window_incident_labels(log, 7200)
    assert w.loc[w.window_start_s == 600, "label"].item() == "malicious:tampering"
    assert w.loc[w.window_start_s == 1200, "label"].item() == "benign:normal"


def test_gradual_node_failure_drive_fails_when_node_stops():
    """The emulated drive's failure day falls at the node-failure start (fix of 2026-12-12)."""
    cfg = load_config()
    n = 0
    for p in run_matrix(cfg):
        for i in p.incidents:
            if i["scenario"] == "node_failure" and i["mode"] == "gradual":
                assert p.emulator[i["targets"][0]]["replay_end_s"] == i["start_s"]
                assert p.emulator[i["targets"][0]]["role"] == "failing"
                n += 1
    assert n > 0
