#!/usr/bin/env python3
"""Write the two pilot plans (build step 7) to data/idaf_tb/plans_pilot/.

Pilots use the same schedule generator and rules as the 83 experiment plans but their own run ids,
so they never reuse a train, validation or test schedule. Pilot runs check labels and memory only;
their logs are not part of the IDAF-TB dataset.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from idaf_data.common import load_config  # noqa: E402
from idaf_data.idaf_tb.schedule import check_plan, make_schedule, write_plans  # noqa: E402

cfg = load_config()
plans = [make_schedule("pilot-dn5-high-01", "pilot", 5, "high", 0, cfg["idaf_tb"], cfg["seed"]),
         make_schedule("pilot-dn3-low-01", "pilot", 3, "low", 1, cfg["idaf_tb"], cfg["seed"]),
         # third pilot (13 Dec, after the PR 1 validation): 5 DataNodes, the masked-corruption compound
         # (never run in real time before), a sudden node failure (restart with fixed IPs) and high
         # accidental corruption (lazy replica choice). The schedule pairs this compound with a sudden
         # node failure, so a gradual node failure cannot be in the same plan.
         make_schedule("pilot-dn5-high-02", "pilot", 5, "high", 2, cfg["idaf_tb"], cfg["seed"])]
for p in plans:
    errs = check_plan(p, cfg["idaf_tb"])
    if errs:
        sys.exit(f"{p.run_id}: {errs}")
print(write_plans(plans, cfg["_data_root"] / "idaf_tb" / "plans_pilot"))
