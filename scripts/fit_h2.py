"""Fit the two H2 models (idaf/engines/h2.py) on training runs, tuned on validation runs.

    python scripts/fit_h2.py --features /mnt/project-files/idaf-tb-features --out /mnt/project-files/idaf-tb-models/v2/h2
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from idaf.engines import h2, idaf_tb as E  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--features", type=Path, required=True)
ap.add_argument("--out", type=Path, required=True)
ap.add_argument("--trials", type=int, default=50)
a = ap.parse_args()
if a.out.exists() and any(a.out.iterdir()):
    sys.exit(f"{a.out} is not empty")
log = h2.fit_h2(E.load(a.features, ("train",)), E.load(a.features, ("val",)), a.out, a.trials)
print(json.dumps({k: v for k, v in log.items()}, indent=1, default=str)[:3000])
