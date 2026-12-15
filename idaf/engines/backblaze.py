"""Availability engine, disk part, on Backblaze Drive Stats (build step 9, experiment E2 preparation).

Development only: fitted on the training period and tuned and scored on the validation period. The
test period is not read here; E2 opens it once, after its analysis script is committed.

Rows: drive-days with a label for the horizon (label_h7 / h14 / h30 from idaf_data/backblaze.py).
Features: the prepared SMART columns (raw, normalized, missing flags, 7 and 30 day means and slopes)
plus drive age (SMART 9) as given; the drive model is not a feature, so the predictor generalises
across the 19 models.

Sampling: training keeps every positive row and a 0.5 % seeded sample of negative rows (fitting
rule: imbalance handling on training data only). Validation keeps every positive row and a 10 %
seeded sample of negative rows; because negatives are sampled uniformly, the false alarm rate on the
sample estimates the rate on all validation rows.

Models: XGBoost (Optuna, 50 trials, objective recall at 1 % false alarm rate), Random Forest as in
Botezatu et al. (KDD 2016, from memory, verify before citing), and a SMART-threshold rule: alert when
any of SMART 5, 187, 197 or 198 raw is above 0 (common operator practice).
"""
from __future__ import annotations

import json
import time
from pathlib import Path

import duckdb
import numpy as np
import optuna
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import roc_auc_score
from xgboost import XGBClassifier

from idaf.analysis.stats import pr_auc, recall_at_fpr

SEED = 20261215
ROOT = Path(__file__).resolve().parents[2]
DD = ROOT / "data" / "processed" / "backblaze" / "drive_days"
RULE_ATTRS = ["smart_5_raw", "smart_187_raw", "smart_197_raw", "smart_198_raw"]


def feature_columns() -> list[str]:
    cols = duckdb.sql(f"select * from '{DD}/split=train/bucket=00.parquet' limit 0").columns
    return [c for c in cols if c.startswith("smart_")]


def sample(split: str, h: int, neg_frac: float, cols: list[str], with_serial: bool = False):
    lab = f"label_h{h}"
    sel = ", ".join(f'CAST("{c}" AS FLOAT) AS "{c}"' for c in cols)
    q = f"""select {sel}, {lab} as y, serial_number from '{DD}/split={split}/*.parquet'
            where {lab} is not null and ({lab} = 1 or
                  (hash(serial_number || cast(date as varchar) || '{SEED}') % 1000000) < {int(neg_frac * 1e6)})"""
    con = duckdb.connect()
    con.execute("set memory_limit='4GB'; set threads=2")
    df = con.execute(q).df()
    out = df[cols].to_numpy(np.float32), df["y"].to_numpy().astype(int)
    return (*out, df["serial_number"].to_numpy()) if with_serial else out


def metrics(y, s) -> dict:
    return {"recall_at_1pct_far": recall_at_fpr(y, s, 0.01), "roc_auc": float(roc_auc_score(y, s)),
            "pr_auc_on_sample": pr_auc(y, s)}


def run(horizons=(7, 14, 30), n_trials: int = 50, out: Path | None = None) -> dict:
    cols = feature_columns()
    res = {"features": len(cols), "note": "validation period only; development figures, not E2 results",
           "sampling": {"train_negatives": 0.005, "val_negatives": 0.10}}
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    for h in horizons:
        t0 = time.time()
        Xtr, ytr = sample("train", h, 0.005, cols)
        Xva, yva = sample("val", h, 0.10, cols)
        r = {"rows": {"train": len(ytr), "train_pos": int(ytr.sum()), "val": len(yva), "val_pos": int(yva.sum())}}
        idx = [cols.index(c) for c in RULE_ATTRS]
        alert = (np.nan_to_num(Xva[:, idx]) > 0).any(axis=1)
        # a 0/1 rule has one operating point: report it, since recall at 1 % false alarms is 0 whenever
        # the rule alerts on more than 1 % of healthy drive-days
        r["smart_threshold_rule"] = {**metrics(yva, alert.astype(float)),
                                     "false_alarm_rate": float(alert[yva == 0].mean()),
                                     "recall": float(alert[yva == 1].mean())}
        rf = RandomForestClassifier(n_estimators=200, min_samples_leaf=5, n_jobs=2, random_state=SEED,
                                    class_weight="balanced").fit(np.nan_to_num(Xtr, nan=-1), ytr)
        r["random_forest"] = metrics(yva, rf.predict_proba(np.nan_to_num(Xva, nan=-1))[:, 1])
        pos_w = float((ytr == 0).sum() / max(1, ytr.sum()))

        def obj(trial):
            m = XGBClassifier(n_estimators=trial.suggest_int("n_estimators", 100, 600),
                              max_depth=trial.suggest_int("max_depth", 3, 10),
                              learning_rate=trial.suggest_float("learning_rate", 0.01, 0.3, log=True),
                              subsample=trial.suggest_float("subsample", 0.5, 1.0),
                              colsample_bytree=trial.suggest_float("colsample_bytree", 0.4, 1.0),
                              min_child_weight=trial.suggest_float("min_child_weight", 1, 20, log=True),
                              scale_pos_weight=pos_w, random_state=SEED, n_jobs=2, tree_method="hist")
            m.fit(Xtr, ytr)
            return recall_at_fpr(yva, m.predict_proba(Xva)[:, 1], 0.01)
        st = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=SEED))
        st.optimize(obj, n_trials=n_trials)
        m = XGBClassifier(**st.best_params, scale_pos_weight=pos_w, random_state=SEED, n_jobs=2, tree_method="hist")
        m.fit(Xtr, ytr)
        r["xgboost"] = {"best_params": st.best_params, **metrics(yva, m.predict_proba(Xva)[:, 1])}
        r["seconds"] = round(time.time() - t0, 1)
        res[f"h{h}"] = r
        if out:
            out.write_text(json.dumps(res, indent=1))
    return res


def rule_operating_points(path: Path, horizons=(7, 14, 30)) -> dict:
    """Add the SMART rule's single operating point (false alarm rate, recall) to a run() output
    file, on the same seeded validation sample (added after the 15 Dec development run)."""
    res = json.loads(path.read_text())
    cols = feature_columns()
    idx = [cols.index(c) for c in RULE_ATTRS]
    for h in horizons:
        Xva, yva = sample("val", h, 0.10, cols)
        alert = (np.nan_to_num(Xva[:, idx]) > 0).any(axis=1)
        res[f"h{h}"]["smart_threshold_rule"].update(false_alarm_rate=float(alert[yva == 0].mean()),
                                                    recall=float(alert[yva == 1].mean()))
    path.write_text(json.dumps(res, indent=1))
    return res


def calibrate(dev_json: Path, horizons=(7, 14, 30), out: Path | None = None) -> dict:
    """Calibration check (validation only): refit XGBoost with the tuned parameters from
    backblaze_dev.json, then cross-fit Platt and isotonic calibrators inside the validation sample,
    two folds by drive serial; sampled negatives weighted by 1 / 0.10."""
    from idaf.engines import calibration as C
    dev = json.loads(Path(dev_json).read_text())
    cols = feature_columns()
    res = {"note": "validation period only; development figures, not E2 results",
           "negative_weight": 1 / 0.10, "folds": "2, by drive serial"}
    for h in horizons:
        Xtr, ytr = sample("train", h, 0.005, cols)
        Xva, yva, ser = sample("val", h, 0.10, cols, with_serial=True)
        pos_w = float((ytr == 0).sum() / max(1, ytr.sum()))
        m = XGBClassifier(**dev[f"h{h}"]["xgboost"]["best_params"], scale_pos_weight=pos_w,
                          random_state=SEED, n_jobs=2, tree_method="hist").fit(Xtr, ytr)
        p = m.predict_proba(Xva)[:, 1]
        w = np.where(yva == 1, 1.0, 1 / 0.10)
        res[f"h{h}"] = {"check_recall_at_1pct_far": recall_at_fpr(yva, p, 0.01),
                        **C.report(p, yva, C.group_fold(ser, SEED), w)}
        if out:
            out.write_text(json.dumps(res, indent=1))
    return res


SURV_CAP = 60          # days; survival times are administratively censored here [development choice]


def survival_sample(split: str, cols: list[str], far_frac: float):
    """Drive-days with time to failure: time = last observed day of the drive in this split minus
    the day, event = the drive fails on that last day. Rows whose event falls within SURV_CAP days
    are all kept; the others are sampled at far_frac by the same hash as sample()."""
    sel = ", ".join(f'CAST("{c}" AS FLOAT) AS "{c}"' for c in cols)
    q = f"""with d as (select *, max(date) over (partition by serial_number) as last_date
                       from '{DD}/split={split}/*.parquet')
            select {sel}, cast(last_date - date as integer) as t,
                   (failure_date is not null and failure_date = last_date) as e from d
            where ((failure_date is not null and failure_date = last_date and last_date - date < {SURV_CAP})
                   or (hash(serial_number || cast(date as varchar) || '{SEED}') % 1000000) < {int(far_frac * 1e6)})"""
    con = duckdb.connect()
    con.execute("set memory_limit='4GB'; set threads=2")
    df = con.execute(q).df()
    t = np.minimum(df["t"].to_numpy(), SURV_CAP)
    e = df["e"].to_numpy().astype(bool) & (df["t"].to_numpy() < SURV_CAP)
    return df[cols].to_numpy(np.float32), t, e


def survival_run(horizons=(7, 14, 30), out: Path | None = None, n_estimators: int = 200,
                 max_samples: int = 20000, min_samples_leaf: int = 50) -> dict:
    """Random Survival Forest variant (validation only): one forest for all horizons; risk for
    horizon h is 1 - S(h | x). Scored on the same validation sample and metric as run(). Fixed
    hyperparameters (not tuned): RSF is too slow for 50 Optuna trials here. Training rows are
    case-enriched and unweighted, which shifts the baseline hazard but not the ranking that
    recall at 1 % false alarms depends on; probabilities come from the calibrator instead."""
    from sksurv.ensemble import RandomSurvivalForest
    from sksurv.util import Surv
    cols = feature_columns()
    t0 = time.time()
    Xtr, ttr, etr = survival_sample("train", cols, 0.002)
    rsf = RandomSurvivalForest(n_estimators=n_estimators, max_samples=max_samples,
                               min_samples_leaf=min_samples_leaf, max_features="sqrt", n_jobs=2,
                               random_state=SEED, low_memory=False)
    rsf.fit(np.nan_to_num(Xtr, nan=-1), Surv.from_arrays(etr, ttr))
    res = {"note": "validation period only; development figures, not E2 results",
           "model": {"n_estimators": n_estimators, "max_samples": max_samples,
                     "min_samples_leaf": min_samples_leaf, "cap_days": SURV_CAP, "tuned": False},
           "train_rows": len(ttr), "train_events": int(etr.sum()), "fit_seconds": round(time.time() - t0, 1)}
    times = rsf.unique_times_
    for h in horizons:
        Xva, yva = sample("val", h, 0.10, cols)
        col = int(np.searchsorted(times, h - 1, side="right")) - 1      # S at day h-1: fails within h days
        risk = np.empty(len(yva))
        for i in range(0, len(yva), 50000):
            S = rsf.predict_survival_function(np.nan_to_num(Xva[i:i + 50000], nan=-1), return_array=True)
            risk[i:i + 50000] = 1 - S[:, max(col, 0)]
        res[f"h{h}"] = {"val_rows": len(yva), "val_pos": int(yva.sum()), **metrics(yva, risk)}
        if out:
            out.write_text(json.dumps(res, indent=1))
    return res
