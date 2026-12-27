"""Leave-one-scenario-out on IDAF-TB (EXPLORATORY, after the test runs were opened).

Question: does IDAF still rank at-risk blocks of a scenario it never saw in training as well as
the full system does? For each of the 12 scenarios X:

- Drop every training and validation block-window whose incident is of scenario X (the incident's
  scenario comes from the run plan), then refit I and A on training runs with the frozen v2
  hyperparameters (no retuning, to keep 12 refits affordable), cross-fit the isotonic calibrators
  and the fusion on the remaining validation windows, exactly as fit_all does.
- On the 12 test runs, score the items "not at risk, or at risk from an incident of scenario X",
  per run, with the per-run PR-AUC of R (H1 metric); compare the left-out model with frozen v2 on
  the same items (two-sided exact Wilcoxon over the runs that contain scenario X, descriptive).

  python scripts/loso_idaf_tb.py --features /mnt/project-files/idaf-tb-features \
      --test-features /mnt/project-files/idaf-tb-test-features \
      --models /mnt/project-files/idaf-tb-models/v2 --plans data/idaf_tb/plans \
      --out /mnt/project-files/idaf-tb-loso/loso.json
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from scipy import stats  # noqa: E402

import e6_ablations as E6  # noqa: E402
from idaf.analysis import stats as S  # noqa: E402
from idaf.engines import idaf_tb as E  # noqa: E402


def scenario_map(plans: Path) -> dict:
    out = {}
    for f in plans.glob("*.json"):
        try:
            p = json.loads(f.read_text())
        except (ValueError, OSError):
            continue
        for i in p.get("incidents", []) if isinstance(p, dict) else []:
            out[i["incident_id"]] = i["scenario"]
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--features", type=Path, required=True)
    ap.add_argument("--test-features", type=Path, required=True)
    ap.add_argument("--models", type=Path, required=True)
    ap.add_argument("--plans", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    a.out.parent.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    smap = scenario_map(a.plans)
    tr, va = E6.read_blocks(a.features, "train"), E6.read_blocks(a.features, "val")
    te = E6.read_blocks(a.test_features, "test").sort_values(["run_id", "window_start_s", "block_id"]).reset_index(drop=True)
    for d in (tr, va, te):
        d["scenario"] = d.incident_id.map(smap)
    v2 = E6.frozen(a.models)
    log = json.loads((a.models / "fit_log.json").read_text())
    _, _, r_full, _ = v2.score(te)
    te["R_full"] = r_full
    commit = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, cwd=ROOT).stdout.strip()
    res = {"exploratory": True, "commit": commit, "hyperparameters": "frozen v2 (no retuning)", "scenarios": {}}
    for X in sorted(s for s in te.scenario.dropna().unique()):
        keep_tr, keep_va = tr[tr.scenario != X], va[va.scenario != X].reset_index(drop=True)
        pos_w = float((keep_tr.at_risk == 0).sum() / max(1, keep_tr.at_risk.sum()))
        mi = E._xgb(log["integrity"]["best_params"], pos_w).fit(keep_tr[v2.icols], keep_tr.at_risk)
        ma = E._xgb(log["availability"]["best_params"], pos_w).fit(keep_tr[v2.acols], keep_tr.at_risk)
        base = E6.Pipe(mi, ma, v2.icols, v2.acols, None, None, None, None)
        p = E6.build_pipe(keep_tr, keep_va, base, v2.icols, v2.acols, n_trials=0)
        _, _, r_loso, _ = p.score(te)
        t = te.assign(R_loso=r_loso)
        items = t[(t.at_risk == 0) | (t.scenario == X)]
        rows = []
        for rid, g in items.groupby("run_id"):
            y = g.at_risk.to_numpy()
            if y.sum() == 0:
                continue
            rows.append({"run_id": rid, "positives": int(y.sum()), "full": S.pr_auc(y, g.R_full.to_numpy()),
                         "left_out": S.pr_auc(y, g.R_loso.to_numpy()), "base_rate": float(y.mean())})
        df = pd.DataFrame(rows)
        dd = (df.left_out - df.full).to_numpy() if len(df) else np.array([])
        nz = dd[dd != 0]
        res["scenarios"][X] = {
            "train_val_windows_dropped": int((tr.scenario == X).sum() + (va.scenario == X).sum()),
            "test_runs_with_scenario": len(df), "median_full": float(df.full.median()) if len(df) else None,
            "median_left_out": float(df.left_out.median()) if len(df) else None,
            "median_base_rate": float(df.base_rate.median()) if len(df) else None,
            "median_diff": float(np.median(dd)) if len(dd) else None,
            "p_two_sided_exact": float(stats.wilcoxon(nz, method="exact").pvalue) if len(nz) else None,
            "per_run": rows}
        print(X, res["scenarios"][X]["median_full"], res["scenarios"][X]["median_left_out"], round(time.time() - t0), flush=True)
        a.out.write_text(json.dumps(res, indent=1, default=float))
    res["seconds"] = round(time.time() - t0, 1)
    a.out.write_text(json.dumps(res, indent=1, default=float))


if __name__ == "__main__":
    main()
