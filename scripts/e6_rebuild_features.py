"""E6 sensitivity (EXPLORATORY): rebuild IDAF-TB features at another window or horizon.

Same code as scripts/build_features.py, with idaf.features.idaf_tb.WINDOW_S / HORIZON_S changed
for this process only (the frozen setting is 60 s windows and a 1,800 s horizon).

  python scripts/e6_rebuild_features.py --window 30 --horizon 1800 \
      --out /mnt/project-files/idaf-tb-e6/features-w30-h1800 \
      --archives /mnt/project-files/idaf-tb-runs /mnt/project-files/idaf-tb-test-runs
"""
from __future__ import annotations

import argparse
import shutil
import sys
import tarfile
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from idaf.features import idaf_tb as F  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", type=int, required=True)
    ap.add_argument("--horizon", type=int, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--archives", type=Path, nargs="+", required=True)
    ap.add_argument("--sets", nargs="+", default=["train", "val", "test"])
    a = ap.parse_args()
    F.WINDOW_S, F.HORIZON_S = a.window, a.horizon
    a.out.mkdir(parents=True, exist_ok=True)
    for arch in a.archives:
        for tgz in sorted(arch.glob("*.tar.gz")):
            rid = tgz.name[:-7]
            if rid.split("-")[0] not in a.sets:
                continue
            if (a.out / f"{rid}_nodes.parquet").exists() and (a.out / f"{rid}_blocks.parquet").exists():
                continue
            tmp = Path(tempfile.mkdtemp(prefix="idaf-e6-"))
            try:
                with tarfile.open(tgz) as t:
                    t.extractall(tmp, filter="data")
                n, b = F.build(tmp / rid, a.out)
                print(f"{rid}: {len(b)} block-windows, at-risk {b.at_risk.mean():.4f}", flush=True)
            finally:
                shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
