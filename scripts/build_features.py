"""Build IDAF-TB node-window and block-window features for every archived run.

    python scripts/build_features.py --archive /mnt/project-files/idaf-tb-runs \
        --out /mnt/project-files/idaf-tb-features [--sets train val]

Each run archive (<run_id>.tar.gz from testbed/run_batch.py) is unpacked to a temporary
directory, features are written as <run_id>_nodes.parquet and <run_id>_blocks.parquet, and the
temporary copy is removed. Runs whose two outputs exist are skipped. Test runs are refused unless
--allow-test is given (the analysis plan opens them only once, after the analysis is frozen).
"""
from __future__ import annotations

import argparse
import shutil
import sys
import tarfile
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from idaf.features.idaf_tb import build  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--archive", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--sets", nargs="+", default=["train", "val"])
    ap.add_argument("--allow-test", action="store_true")
    a = ap.parse_args()
    if "test" in a.sets and not a.allow_test:
        sys.exit("test runs are opened only after the analysis is frozen (use --allow-test then)")
    a.out.mkdir(parents=True, exist_ok=True)
    for tgz in sorted(a.archive.glob("*.tar.gz")):
        rid = tgz.name[:-7]
        if rid.split("-")[0] not in a.sets:
            continue
        if (a.out / f"{rid}_nodes.parquet").exists() and (a.out / f"{rid}_blocks.parquet").exists():
            continue
        tmp = Path(tempfile.mkdtemp(prefix="idaf-feat-"))
        try:
            with tarfile.open(tgz) as t:
                t.extractall(tmp, filter="data")
            n, b = build(tmp / rid, a.out)
            print(f"{rid}: {len(n)} node-windows, {len(b)} block-windows, at-risk {b.at_risk.mean():.4f}", flush=True)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
