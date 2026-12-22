"""Fit the IDAF-TB engines (build step 11) on the training runs, tune, calibrate and fuse on the
validation runs, and write the models plus a reproducibility record. Test runs are never read.

    python scripts/fit_idaf_tb.py --features /mnt/project-files/idaf-tb-features \
        --out /mnt/project-files/idaf-tb-models/v1 [--trials 50]

All figures in fit_log.json are validation figures (models are tuned on these runs), never results.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from idaf.engines import idaf_tb as E  # noqa: E402


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--features", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--trials", type=int, default=50)
    ap.add_argument("--expect-train", type=int, default=24)
    ap.add_argument("--expect-val", type=int, default=8)
    a = ap.parse_args()
    if a.out.exists() and any(a.out.iterdir()):
        sys.exit(f"{a.out} is not empty; pick a new version directory")
    tr, va = E.load(a.features, ("train",)), E.load(a.features, ("val",))
    ntr, nva = E.load_nodes(a.features, ("train",)), E.load_nodes(a.features, ("val",))
    n_tr, n_va = tr.run_id.nunique(), va.run_id.nunique()
    if (n_tr, n_va) != (a.expect_train, a.expect_val):
        sys.exit(f"expected {a.expect_train} train and {a.expect_val} val runs, found {n_tr} and {n_va}")
    a.out.mkdir(parents=True, exist_ok=True)
    files = sorted(f for f in a.features.glob("*.parquet") if f.name.split("-")[0] in ("train", "val"))
    commit = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True,
                            cwd=Path(__file__).resolve().parents[1]).stdout.strip()
    (a.out / "inputs.json").write_text(json.dumps(
        {"git_commit": commit, "trials": a.trials, "seed": E.SEED,
         "rows": {"train_blocks": len(tr), "val_blocks": len(va), "train_nodes": len(ntr), "val_nodes": len(nva)},
         "files": {f.name: sha256(f) for f in files}}, indent=1))
    log = E.fit_all(tr, va, a.out, n_trials=a.trials, nodes_tr=ntr, nodes_va=nva)
    print(json.dumps({k: log[k] for k in ("integrity", "availability", "fusion", "thresholds", "seconds")},
                     indent=1, default=str))


if __name__ == "__main__":
    main()
