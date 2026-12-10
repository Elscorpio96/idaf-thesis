#!/usr/bin/env python3
"""Compare our Drain event sequences with Loghub's reference Event_traces.csv for HDFS_v1.

Writes data/processed/loghub_hdfs_v1/parser_check.json: share of event positions where our
templates form a refinement of Loghub's 29 events (each of our templates maps to one Loghub event).
"""
import collections
import json
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from idaf_data.common import load_config  # noqa: E402

cfg = load_config()
proc = cfg["_data_root"] / "processed" / "loghub_hdfs_v1"
ref_path = next((cfg["_data_root"] / "raw" / "loghub_hdfs_v1").rglob("Event_traces.csv"))
s = pd.read_parquet(proc / "sessions.parquet", columns=["block_id", "events"])
ref = pd.read_csv(ref_path, usecols=["BlockId", "Features"])
ref["seq"] = ref.Features.str.strip("[]").str.split(",")
m = s.merge(ref[["BlockId", "seq"]], left_on="block_id", right_on="BlockId")
same_len = m.events.map(len) == m.seq.map(len)
pairs = collections.Counter()
for a, b in zip(m.events[same_len], m.seq[same_len]):
    pairs.update(zip(map(int, a), b))
ours = collections.defaultdict(collections.Counter)
theirs = collections.defaultdict(set)
for (x, y), c in pairs.items():
    ours[x][y] += c
    theirs[y].add(x)
total = sum(pairs.values())
out = {
    "blocks_compared": int(len(m)), "blocks_same_length": int(same_len.sum()),
    "event_positions": total, "our_templates": len(ours), "loghub_events": len(theirs),
    "refinement_consistency": sum(c.most_common(1)[0][1] for c in ours.values()) / total,
    "our_templates_spanning_several_loghub_events": {str(x): dict(c) for x, c in ours.items() if len(c) > 1},
    "loghub_events_split_into_our_templates": {y: sorted(v) for y, v in theirs.items() if len(v) > 1},
}
(proc / "parser_check.json").write_text(json.dumps(out, indent=2))
print(json.dumps(out, indent=2))
