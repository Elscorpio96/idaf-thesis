"""Integrity engine on Loghub HDFS_v1 (build step 9, experiment E1 preparation).

Development only: models are fitted on the time-split training sessions and tuned and scored on the
validation sessions. The test sessions are not read here; E1 opens them once, after its analysis
script is committed (docs/analysis_plan.md).

Features per block session (no future information: each session is scored on its own events):
counts of the 47 Drain templates, total events, session duration, mean and max gap between events.

Models (methodology, Models and tuning):
  Isolation Forest   unsupervised, fitted on normal training sessions only
  XGBoost            supervised, class weights from the training labels
Baseline rule set: "a session containing any template never seen in normal training sessions".
"""
from __future__ import annotations

import json
import time
from pathlib import Path

import numpy as np
import optuna
import pandas as pd
from sklearn.ensemble import IsolationForest
from xgboost import XGBClassifier

from idaf.analysis.stats import fpr_at_recall, pr_auc, recall_at_fpr
from sklearn.metrics import roc_auc_score

SEED = 20261215
ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data" / "processed" / "loghub_hdfs_v1" / "sessions.parquet"


def load(splits=("train", "val")) -> pd.DataFrame:
    d = pd.read_parquet(DATA)
    return d[d.split_time.isin(splits)].reset_index(drop=True)


def features(d: pd.DataFrame, n_templates: int) -> np.ndarray:
    X = np.zeros((len(d), n_templates + 4), dtype=np.float32)
    for i, (ev, dt) in enumerate(zip(d.events, d.dt_s)):
        X[i, :n_templates] = np.bincount(ev, minlength=n_templates)[:n_templates]
        dt = np.asarray(dt, float)
        X[i, n_templates] = len(ev)
        X[i, n_templates + 1] = dt.sum()
        X[i, n_templates + 2] = dt.mean() if len(dt) else 0
        X[i, n_templates + 3] = dt.max() if len(dt) else 0
    return X


def metrics(y, s) -> dict:
    return {"pr_auc": pr_auc(y, s), "roc_auc": float(roc_auc_score(y, s)),
            "recall_at_1pct_fpr": recall_at_fpr(y, s, 0.01), "fpr_at_90pct_recall": fpr_at_recall(y, s, 0.9)}


def run(n_trials: int = 50, out: Path | None = None) -> dict:
    t0 = time.time()
    d = load()
    n_t = int(max(e.max() for e in d.events)) + 1
    X, y = features(d, n_t), d.label.to_numpy().astype(int)
    tr, va = (d.split_time == "train").to_numpy(), (d.split_time == "val").to_numpy()
    res = {"rows": {"train": int(tr.sum()), "val": int(va.sum())},
           "anomaly_rate": {"train": float(y[tr].mean()), "val": float(y[va].mean())}, "templates": n_t}

    # rule baseline: any template unseen in normal training sessions
    seen = (X[tr & (y == 0), :n_t] > 0).any(axis=0)
    rule = (X[va, :n_t][:, ~seen] > 0).any(axis=1).astype(float)
    res["rule_unseen_template"] = metrics(y[va], rule)

    optuna.logging.set_verbosity(optuna.logging.WARNING)
    norm = X[tr & (y == 0)]

    def if_obj(trial):
        m = IsolationForest(n_estimators=trial.suggest_int("n_estimators", 50, 400),
                            max_samples=trial.suggest_int("max_samples", 64, 4096, log=True),
                            max_features=trial.suggest_float("max_features", 0.3, 1.0),
                            random_state=SEED, n_jobs=2).fit(norm)
        return pr_auc(y[va], -m.score_samples(X[va]))
    st = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=SEED))
    st.optimize(if_obj, n_trials=n_trials)
    m = IsolationForest(**st.best_params, random_state=SEED, n_jobs=2).fit(norm)
    res["isolation_forest"] = {"best_params": st.best_params, **metrics(y[va], -m.score_samples(X[va]))}

    pos_w = float((y[tr] == 0).sum() / max(1, (y[tr] == 1).sum()))

    def xgb_obj(trial):
        m = XGBClassifier(n_estimators=trial.suggest_int("n_estimators", 50, 500),
                          max_depth=trial.suggest_int("max_depth", 2, 8),
                          learning_rate=trial.suggest_float("learning_rate", 0.01, 0.3, log=True),
                          subsample=trial.suggest_float("subsample", 0.5, 1.0),
                          colsample_bytree=trial.suggest_float("colsample_bytree", 0.5, 1.0),
                          scale_pos_weight=pos_w, random_state=SEED, n_jobs=2, tree_method="hist")
        m.fit(X[tr], y[tr])
        return pr_auc(y[va], m.predict_proba(X[va])[:, 1])
    st = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=SEED))
    st.optimize(xgb_obj, n_trials=n_trials)
    m = XGBClassifier(**st.best_params, scale_pos_weight=pos_w, random_state=SEED, n_jobs=2, tree_method="hist")
    m.fit(X[tr], y[tr])
    res["xgboost"] = {"best_params": st.best_params, **metrics(y[va], m.predict_proba(X[va])[:, 1])}
    res["seconds"] = round(time.time() - t0, 1)
    res["note"] = "validation split only (time split); development figures, not E1 results"
    if out:
        out.write_text(json.dumps(res, indent=1))
    return res


def calibrate(dev_json: Path, out: Path | None = None) -> dict:
    """Calibration check (validation only): refit Isolation Forest and XGBoost with the tuned
    parameters from loghub_dev.json, then cross-fit Platt and isotonic calibrators inside the
    validation split, two folds by block id (one session per block)."""
    from idaf.engines import calibration as C
    dev = json.loads(Path(dev_json).read_text())
    d = load()
    n_t = int(max(e.max() for e in d.events)) + 1
    X, y = features(d, n_t), d.label.to_numpy().astype(int)
    tr, va = (d.split_time == "train").to_numpy(), (d.split_time == "val").to_numpy()
    fold = C.group_fold(d.block_id[va], SEED)
    res = {"note": "validation split only (time split); development figures, not E1 results",
           "folds": "2, by block id"}
    m = IsolationForest(**dev["isolation_forest"]["best_params"], random_state=SEED, n_jobs=2).fit(X[tr & (y == 0)])
    s = -m.score_samples(X[va])
    res["isolation_forest"] = {"check_pr_auc": pr_auc(y[va], s), **C.report(s, y[va], fold, prob_input=False)}
    pos_w = float((y[tr] == 0).sum() / max(1, (y[tr] == 1).sum()))
    m = XGBClassifier(**dev["xgboost"]["best_params"], scale_pos_weight=pos_w, random_state=SEED,
                      n_jobs=2, tree_method="hist").fit(X[tr], y[tr])
    p = m.predict_proba(X[va])[:, 1]
    res["xgboost"] = {"check_pr_auc": pr_auc(y[va], p), **C.report(p, y[va], fold)}
    if out:
        out.write_text(json.dumps(res, indent=1))
    return res
