#!/usr/bin/env python3
"""Leakage and reproducibility checks on the IDAF-TB run plans and the emulator pool (PR 1 review).

  python testbed/validate_plans.py

- the 83 plans regenerate byte for byte from the configuration (fixed seed)
- run ids are unique; every seed is unique except an H3 replay, which repeats its test plan
- replays exist only for test plans; no run belongs to two sets
- emulator drives: none is replayed in runs of two different sets (pool partition)
- the emulator pool holds only Backblaze test-group drives (no serial in the train or val drive-days)
Prints JSON.
"""
from __future__ import annotations

import hashlib
import json
import sys
from collections import Counter
from dataclasses import asdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(HERE / "emulator"))
import yaml  # noqa: E402
from emulator import assign_drives, load_pool, pool_partition  # noqa: E402

from idaf_data.common import load_config  # noqa: E402
from idaf_data.idaf_tb.schedule import check_plan, run_matrix  # noqa: E402

SET = {"h3_replay": "test", "scalability": "test"}


def main():
    cfg = load_config()
    tcfg = yaml.safe_load(open(ROOT / "configs" / "testbed.yaml"))
    out = {}
    a = run_matrix(cfg)
    b = run_matrix(cfg)
    ha = [hashlib.sha256(json.dumps(asdict(p), sort_keys=True).encode()).hexdigest() for p in a]
    hb = [hashlib.sha256(json.dumps(asdict(p), sort_keys=True).encode()).hexdigest() for p in b]
    out["plans"] = len(a)
    out["regenerated_identically"] = ha == hb
    disk = cfg["_data_root"] / "idaf_tb" / "plans"
    same = 0
    for p in a:
        f = disk / f"{p.run_id}.json"
        if f.exists() and json.load(open(f)) == json.loads(json.dumps(asdict(p))):
            same += 1
    out["identical_to_plans_on_disk"] = f"{same}/{len(a)}"
    out["rule_violations"] = sum(len(check_plan(p, cfg["idaf_tb"])) for p in a)
    ids = [p.run_id for p in a]
    out["run_ids_unique"] = len(set(ids)) == len(ids)
    seeds = Counter(p.seed for p in a if p.purpose != "h3_replay")
    out["seeds_unique_outside_replays"] = all(v == 1 for v in seeds.values())
    by = {p.run_id: p for p in a}
    out["replays_only_of_test_plans"] = all(by[p.replay_of].purpose == "test" for p in a if p.purpose == "h3_replay")
    out["runs_per_set"] = dict(Counter(SET.get(p.purpose, p.purpose) for p in a))

    pool_path = ROOT / tcfg["emulator"]["pool"]
    if pool_path.exists():
        pool = load_pool(pool_path)
        salt = tcfg["emulator"]["partition_salt"]
        for label, s in (("without_partition", None), ("with_partition", salt)):
            drives: dict[str, set] = {}
            for p in a:
                drives.setdefault(SET.get(p.purpose, p.purpose), set()).update(assign_drives(asdict(p), pool, s).values())
            out[f"emulator_drive_overlap_{label}"] = {
                f"{x}&{y}": len(drives[x] & drives[y]) for x in ("train", "val", "test") for y in ("train", "val", "test") if x < y}
        out["emulator_pool_partition"] = dict(Counter(
            f"{pool_partition(s, salt)}:{'failed' if f else 'healthy'}"
            for s, f in pool.groupby("serial_number").failed.first().items()))
        try:
            import duckdb
            dd = cfg["_data_root"] / "processed" / "backblaze" / "drive_days"
            con = duckdb.connect()
            serials = set(pool.serial_number.unique())
            con.register("pool", pool[["serial_number"]].drop_duplicates())
            n = con.execute(f"""SELECT count(DISTINCT d.serial_number) FROM read_parquet('{dd}/split=*/*.parquet',
                hive_partitioning=true) d JOIN pool p USING (serial_number) WHERE d.split <> 'test'""").fetchone()[0]
            out["pool_serials"] = len(serials)
            out["pool_serials_in_backblaze_train_or_val"] = int(n)
        except Exception as e:  # noqa: BLE001
            out["pool_check_error"] = repr(e)
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
