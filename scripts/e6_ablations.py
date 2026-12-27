"""E6 ablation and sensitivity on the IDAF-TB test runs (EXPLORATORY, decides no hypothesis).

Started 27 December 2026, after the registered E3 to E5 analysis had opened the test runs
(docs/results/test_phase_e3_e5.md). Analysis plan section 5 and its Changes entry of 27 December:
only components that ran in the tested system can be removed.

Every variant is refitted on training runs and tuned / calibrated / fused / thresholded on
validation runs exactly as `idaf.engines.idaf_tb.fit_all` does (same 50-trial Optuna budget, same
seed); an engine whose inputs do not change is taken from frozen models v2 unchanged. Test runs
are only scored. The metric is the H1 metric: per-run block-window PR-AUC of R against the at-risk
label, compared with the full system (v2) by a two-sided exact Wilcoxon signed-rank test over the
12 runs (descriptive, no correction).

  python scripts/e6_ablations.py --features /mnt/project-files/idaf-tb-features \
      --test-features /mnt/project-files/idaf-tb-test-features \
      --models /mnt/project-files/idaf-tb-models/v2 --out /mnt/project-files/idaf-tb-e6

Window and horizon sensitivity use `--tag` with feature sets rebuilt at another window or horizon
(scripts/e6_rebuild_features.py); then only the `full_refit` variant is run on them.
"""
from __future__ import annotations

import argparse
import json
import pickle
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
from scipy import stats
from sklearn.isotonic import IsotonicRegression

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from idaf.analysis import stats as S  # noqa: E402
from idaf.engines import calibration as C  # noqa: E402
from idaf.engines import idaf_tb as E  # noqa: E402
from idaf.fusion import fuse  # noqa: E402
from idaf.fusion.fuse import Fusion  # noqa: E402

HASH_LAYER0 = ["replica_mismatch", "unexplained_changes_5m", "unexplained_changes_30m", "log_bad_block_lines_5m"]
AUDIT = ["audit_writes_5m", "audit_writes_30m", "audit_ops_other_user_30m", "audit_ops_superuser_30m",
         "audit_distinct_users_30m"]
BLOCK_MAP_ONLY = ["n_replicas", "holders_min_up", "holders_down"]
FPRS = [0.005, 0.01, 0.02, 0.05]


def read_blocks(d: Path, prefix: str) -> pd.DataFrame:
    fs = sorted(f for f in Path(d).glob(f"{prefix}-*_blocks.parquet"))
    return pd.concat([pd.read_parquet(f) for f in fs], ignore_index=True)


class Pipe:
    """I and A models, calibrators and fusion; mirrors fit_all."""

    def __init__(self, mi, ma, icols, acols, cal, fusion, fusion0, thr_r_val):
        self.mi, self.ma, self.icols, self.acols = mi, ma, icols, acols
        self.cal, self.fusion, self.fusion0, self.val_r = cal, fusion, fusion0, thr_r_val

    def raw(self, df):
        return (self.mi.predict_proba(df[self.icols].to_numpy(float))[:, 1],
                self.ma.predict_proba(df[self.acols].to_numpy(float))[:, 1])

    def score(self, df):
        i, a = self.raw(df)
        if self.cal is not None:
            i, a = self.cal["integrity"].predict(i), self.cal["availability"].predict(a)
        return i, a, self.fusion.prob(i, a), self.fusion0.prob(i, a)


def frozen(models: Path) -> Pipe:
    fz = __import__("idaf.analysis.experiments", fromlist=["Frozen"]).Frozen(models)
    return Pipe(fz.mi, fz.ma, fz.icols, fz.acols, fz.cal, fz.fusion, fz.fusion0, None)


def fit_engine(tr, va, cols, n_trials):
    params, best = E.tune(tr, va, cols, n_trials)
    pos_w = float((tr.at_risk == 0).sum() / max(1, tr.at_risk.sum()))
    return E._xgb(params, pos_w).fit(tr[cols], tr.at_risk), {"best_params": params, "val_mean_run_pr_auc": best}


def build_pipe(tr, va, base: Pipe | None, icols, acols, n_trials, calibrate=True, log=None):
    va = va.reset_index(drop=True)
    log = {} if log is None else log
    if base is not None and icols == base.icols:
        mi = base.mi
    else:
        mi, log["integrity"] = fit_engine(tr, va, icols, n_trials)
    if base is not None and acols == base.acols:
        ma = base.ma
    else:
        ma, log["availability"] = fit_engine(tr, va, acols, n_trials)
    y = va.at_risk.to_numpy()
    ri = mi.predict_proba(va[icols].to_numpy(float))[:, 1]
    ra = ma.predict_proba(va[acols].to_numpy(float))[:, 1]
    if calibrate:
        runs = sorted(va.run_id.unique())
        fold = va.run_id.map({r: k % 2 for k, r in enumerate(runs)}).to_numpy()
        i, a = C.crossfit("isotonic", ri, va.at_risk, fold), C.crossfit("isotonic", ra, va.at_risk, fold)
        cal = {k: IsotonicRegression(out_of_bounds="clip", y_min=0, y_max=1).fit(v, y)
               for k, v in (("integrity", ri), ("availability", ra))}
    else:
        i, a, cal = ri, ra, None
    f, f0 = fuse.fit(i, a, y), fuse.fit(i, a, y, interaction=False)
    log["fusion"] = {"alpha": f.alpha, "beta": f.beta, "gamma": f.gamma, "bias": f.bias}
    return Pipe(mi, ma, icols, acols, cal, f, f0, None)


def per_run_prauc(test: pd.DataFrame, score: np.ndarray) -> pd.Series:
    t = test.assign(_s=score)
    return t.groupby("run_id").apply(lambda g: S.pr_auc(g.at_risk.to_numpy(), g._s.to_numpy()))


def compare(full: pd.Series, var: pd.Series) -> dict:
    d = (var - full).to_numpy()
    nz = d[d != 0]
    p = float(stats.wilcoxon(nz, method="exact").pvalue) if len(nz) else 1.0
    return {"median_full": float(full.median()), "median_variant": float(var.median()),
            "median_diff": float(np.median(d)), "runs_variant_better": int((d > 0).sum()),
            "p_two_sided_exact": p, "per_run": {k: float(v) for k, v in var.items()}}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--features", type=Path, required=True)
    ap.add_argument("--test-features", type=Path, required=True)
    ap.add_argument("--models", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--trials", type=int, default=50)
    ap.add_argument("--tag", default="", help="window/horizon setting of the feature sets (sensitivity)")
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    tr, va = read_blocks(a.features, "train"), read_blocks(a.features, "val")
    te = read_blocks(a.test_features, "test").sort_values(["run_id", "window_start_s", "block_id"]).reset_index(drop=True)
    commit = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True,
                            cwd=Path(__file__).resolve().parents[1]).stdout.strip()
    res = {"exploratory": True, "commit": commit, "tag": a.tag, "n_test_runs": int(te.run_id.nunique()),
           "metric": "per-run block-window PR-AUC of R (H1 label)", "variants": {}, "fit_logs": {}}
    v2 = frozen(a.models)

    if a.tag:                                       # window / horizon sensitivity: one full refit
        lg = {}
        p = build_pipe(tr, va, None, v2.icols, v2.acols, a.trials, log=lg)
        _, _, r, _ = p.score(te)
        pr = per_run_prauc(te, r)
        base_rate = te.groupby("run_id").at_risk.mean()
        res["variants"]["full_refit"] = {"median": float(pr.median()), "median_base_rate": float(base_rate.median()),
                                         "per_run": pr.to_dict(), "per_run_base_rate": base_rate.to_dict()}
        res["fit_logs"]["full_refit"] = lg
        (a.out / f"e6_{a.tag}.json").write_text(json.dumps(res, indent=1, default=float))
        print(json.dumps({k: v["median"] for k, v in res["variants"].items()}), flush=True)
        return

    i, av, r, r0 = v2.score(te)
    full = per_run_prauc(te, r)
    res["full"] = {"median": float(full.median()), "per_run": full.to_dict()}
    res["variants"]["gamma0"] = compare(full, per_run_prauc(te, r0))

    variants = {
        "I_without_layer0_hash_and_checksum": ([c for c in v2.icols if c not in HASH_LAYER0], v2.acols, True),
        "I_without_audit": ([c for c in v2.icols if c not in AUDIT], v2.acols, True),
        "A_block_map_only": (v2.icols, [c for c in v2.acols if c in BLOCK_MAP_ONLY], True),
        "A_without_smart": (v2.icols, [c for c in v2.acols if "smart" not in c], True),
        "no_calibration": (v2.icols, v2.acols, False),
    }
    for name, (ic, ac, cal) in variants.items():
        lg = {"integrity_features": ic, "availability_features": ac, "calibrated": cal}
        p = build_pipe(tr, va, v2, ic, ac, a.trials, calibrate=cal, log=lg)
        vi, va_, vr, vr0 = p.score(te)
        res["variants"][name] = compare(full, per_run_prauc(te, vr))
        res["variants"][name]["gamma0_of_variant"] = compare(full, per_run_prauc(te, vr0))
        res["fit_logs"][name] = lg
        print(name, round(res["variants"][name]["median_variant"], 4), round(time.time() - t0), flush=True)
        (a.out / "e6_ablations.json").write_text(json.dumps(res, indent=1, default=float))

    # fusion weights +-20 % (one weight at a time)
    f = v2.fusion
    sens = {}
    for w in ("alpha", "beta", "gamma"):
        for k in (0.8, 1.2):
            g = Fusion(**{**f.__dict__, w: getattr(f, w) * k})
            sens[f"{w}_x{k}"] = compare(full, per_run_prauc(te, g.prob(i, av)))
    res["fusion_weight_sensitivity"] = sens

    # alert threshold: R alerts at several validation FPR budgets
    vas = va.reset_index(drop=True)
    _, _, rv, _ = v2.score(vas)
    yv = vas.at_risk.to_numpy()
    thr = {}
    for q in FPRS:
        t = fuse.threshold_at_fpr(rv, yv, q)
        rows = []
        for rid, g in te.assign(_r=r).groupby("run_id"):
            al, y = g._r.to_numpy() >= t, g.at_risk.to_numpy().astype(bool)
            rows.append({"run_id": rid, "recall": float(al[y].mean()) if y.any() else np.nan,
                         "precision": float(y[al].mean()) if al.any() else np.nan,
                         "fpr": float(al[~y].mean()) if (~y).any() else np.nan})
        d = pd.DataFrame(rows)
        thr[str(q)] = {"threshold": t, "median_recall": float(d.recall.median()),
                       "median_precision": float(d.precision.median()), "median_test_fpr": float(d.fpr.median()),
                       "per_run": d.to_dict("records")}
    res["alert_threshold_sensitivity"] = thr
    res["seconds"] = round(time.time() - t0, 1)
    (a.out / "e6_ablations.json").write_text(json.dumps(res, indent=1, default=float))
    print("done", res["seconds"], flush=True)


if __name__ == "__main__":
    main()
