from pathlib import Path

import pandas as pd

from idaf_data.common import load_config
from idaf_data.drain import Drain
from idaf_data.loghub_hdfs import parse_log, prepare

FIX = Path(__file__).parent / "fixtures"


def test_drain_groups_hdfs_sample():
    d = Drain()
    gids = [g for _, _, g in parse_log(FIX / "HDFS_2k.log", d)]
    mapping, canon = d.canonical()
    assert len(gids) == 2000
    assert len(canon) == 14          # Loghub lists 14 templates (E1-E14) for this sample
    assert all("blk_" not in t for _, t, _ in canon)


def test_prepare_sessions_and_splits(tmp_path):
    cfg = load_config()
    sessions_blocks = set()
    # artificial labels: every block normal except the first five (tests the join only)
    import re
    for line in open(FIX / "HDFS_2k.log"):
        sessions_blocks.update(re.findall(r"blk_-?\d+", line))
    blocks = sorted(sessions_blocks)
    lab = pd.DataFrame({"BlockId": blocks, "Label": ["Anomaly"] * 5 + ["Normal"] * (len(blocks) - 5)})
    lab.to_csv(tmp_path / "anomaly_label.csv", index=False)
    stats = prepare(cfg, FIX / "HDFS_2k.log", tmp_path / "anomaly_label.csv", out_dir=tmp_path / "out")
    s = pd.read_parquet(tmp_path / "out" / "sessions.parquet")
    assert stats["sessions"] == len(s) == len(blocks)
    assert stats["sessions_without_label"] == 0
    assert s["label"].sum() == 5
    # time split: every train session starts no later than every test session
    assert s.loc[s.split_time == "train", "first_ts"].max() <= s.loc[s.split_time == "test", "first_ts"].min()
    frac = s.split_time.value_counts(normalize=True)
    assert abs(frac["train"] - 0.6) < 0.01 and abs(frac["test"] - 0.2) < 0.01
    assert (s.n_events == s.events.map(len)).all()
