#!/usr/bin/env python3
"""Reproducibility check: compare two executions of the same plan (PR 1 review, point 7).

  python testbed/compare_runs.py RUN_A RUN_B

What a fixed seed should make identical, and what it cannot:
  identical   plan, seed, emulator drive per node, seed-data inventory, each user's sequence of
              attempted operations (op and path) up to the shorter run's length, and the injector's
              choices that do not depend on HDFS state (incident order, times, nodes)
  may differ  block ids and replica placement (HDFS allocates them), and therefore the files an
              attack picks when it chooses among files with a replica on the target node; exact
              timing (latency). The script reports how far these agree.
"""
from __future__ import annotations

import json
import sys
from collections import defaultdict
from difflib import SequenceMatcher
from pathlib import Path

from summarize_run import jl


def load(d: Path) -> dict:
    return {"plan": json.load(open(d / "plan.json")), "meta": json.load(open(d / "run_meta.json")),
            "inv": json.load(open(d / "inventory.json")), "ops": jl(d / "workload_oplog.jsonl"),
            "labels": jl(d / "label_log.jsonl")}


def seqs(ops: list[dict]) -> dict[str, list]:
    s = defaultdict(list)
    for o in ops:
        if (o.get("user") or "").startswith("u") and o["op"] not in ("workload_end",):
            s[o["user"]].append((o["op"], o.get("path")))
    return s


def main():
    a, b = load(Path(sys.argv[1])), load(Path(sys.argv[2]))
    out = {"plan_identical": a["plan"] == b["plan"], "seed": [a["meta"]["seed"], b["meta"]["seed"]],
           "emulator_identical": {n: v["serial_number"] for n, v in a["meta"].get("emulator", {}).items()}
           == {n: v["serial_number"] for n, v in b["meta"].get("emulator", {}).items()},
           "inventory_identical": a["inv"] == b["inv"]}
    sa, sb = seqs(a["ops"]), seqs(b["ops"])
    users = {}
    for u in sorted(set(sa) | set(sb)):
        x, y = sa.get(u, []), sb.get(u, [])
        n = min(len(x), len(y))
        # a user's op choice is seeded; a path can differ after the injector deletes a file the
        # user would have picked, so op and path are reported separately
        users[u] = {"n_a": len(x), "n_b": len(y), "same_op_prefix": next((i for i in range(n) if x[i][0] != y[i][0]), n),
                    "same_op_and_path_prefix": next((i for i in range(n) if x[i] != y[i]), n),
                    # entries that line up after the two sequences are aligned (an operation that logs
                    # nothing in one run, e.g. no file left to pick, or a skipped second step after a
                    # failed read, shifts the prefix but not the rest)
                    "aligned_matching_entries": sum(m.size for m in SequenceMatcher(None, x[:n], y[:n], autojunk=False).get_matching_blocks()),
                    "compared": n}
    out["users"] = users
    inc = defaultdict(lambda: [set(), set()])
    for k, run in enumerate((a, b)):
        for e in run["labels"]:
            if e["event"] in ("file_modified", "file_encrypted", "file_deleted", "records_inserted"):
                inc[e["incident_id"]][k].add(e["path"])
            elif e["event"] in ("block_tampered", "block_corrupted"):
                inc[e["incident_id"]][k].add(("replica_of", e["path"], e["node"]))
            elif e["event"] in ("node_down", "fault_level"):
                inc[e["incident_id"]][k].add((e["event"], e.get("node")))
    out["incidents"] = {i: {"a": len(x), "b": len(y), "common": len(x & y)} for i, (x, y) in sorted(inc.items())}
    starts = lambda r: [(e["incident_id"], e["scenario"], e["intensity"], tuple(e["targets"]), e["planned_s"])  # noqa: E731
                        for e in r["labels"] if e["event"] == "incident_start"]
    out["incident_starts_identical"] = starts(a) == starts(b)
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
