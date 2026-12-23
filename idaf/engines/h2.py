"""H2 models (E3): does adding availability features to the integrity model lower false alarms on
accidental corruption? (docs/analysis_plan.md, H2.)

Items of a run [plan: fixed there]: block-windows in which a damage event occurs, labelled with the
event's class (malicious or accidental), plus an equal-size seeded sample of benign block-windows
of the same run. Operational details fixed here before any test run is opened (22-23 Dec 2026):
  - a window whose damage events have both classes ("mixed") is left out;
  - the benign sample is drawn without replacement from the windows with no damage event, seed
    SEED + the run's position in sorted run ids (so it is the same every time);
  - classes 0 benign, 1 accidental, 2 malicious; the score is p(malicious);
  - both models are multiclass XGBoost with balanced class weights, tuned with Optuna (50 trials
    each, same search space as the I and A engines) on the mean per-run validation FPR at 90 %
    recall on the malicious class (the H2 primary metric), lower is better;
  - the decision threshold for McNemar and macro-F1 is fixed on validation items: the largest
    p(malicious) threshold reaching 90 % recall on the pooled validation malicious items; the
    predicted class for macro-F1 is malicious at or above it, else the more likely of benign and
    accidental.
Trained on training runs, tuned on validation runs; test runs are never read here.
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import optuna
import pandas as pd
from sklearn.utils.class_weight import compute_sample_weight
from xgboost import XGBClassifier

from idaf.analysis.stats import fpr_at_recall
from idaf.engines.idaf_tb import INTEGRITY, SEED, availability_cols

CLASSES = {"benign": 0, "accidental": 1, "malicious": 2}


def items(df: pd.DataFrame, seed: int = SEED) -> pd.DataFrame:
    out = []
    for k, (rid, g) in enumerate(sorted(df.groupby("run_id"), key=lambda x: x[0])):
        dmg = g[g.damage_cls_in_window.isin(["malicious", "accidental"])]
        ben = g[g.damage_cls_in_window.isna()]
        n = min(len(dmg), len(ben))
        ben = ben.sample(n=n, random_state=seed + k, replace=False)
        out += [dmg.assign(cls=dmg.damage_cls_in_window.map(CLASSES)), ben.assign(cls=0)]
    return pd.concat(out, ignore_index=True) if out else df.iloc[:0].assign(cls=[])


def _model(params) -> XGBClassifier:
    return XGBClassifier(**params, objective="multi:softprob", num_class=3, random_state=SEED, n_jobs=2,
                         tree_method="hist")


def p_malicious(m: XGBClassifier, X) -> np.ndarray:
    return m.predict_proba(X)[:, 2]


def per_run_fpr90(va: pd.DataFrame, p: np.ndarray) -> float:
    vals = []
    for _, g in va.assign(p=p).groupby("run_id"):
        y = (g.cls == 2).to_numpy()
        if 0 < y.sum() < len(y):
            vals.append(fpr_at_recall(y, g.p.to_numpy(), 0.9))
    return float(np.mean(vals)) if vals else float("nan")


def threshold_at_recall(y, p, recall: float = 0.9) -> float:
    s = np.sort(np.asarray(p, float)[np.asarray(y, bool)])[::-1]
    k = int(np.ceil(recall * len(s))) - 1
    return float(s[max(k, 0)])


def fit_one(tr: pd.DataFrame, va: pd.DataFrame, cols: list[str], n_trials: int = 50):
    w = compute_sample_weight("balanced", tr.cls)

    def obj(t):
        m = _model(dict(n_estimators=t.suggest_int("n_estimators", 50, 400), max_depth=t.suggest_int("max_depth", 2, 8),
                        learning_rate=t.suggest_float("learning_rate", 0.01, 0.3, log=True),
                        subsample=t.suggest_float("subsample", 0.5, 1.0),
                        colsample_bytree=t.suggest_float("colsample_bytree", 0.5, 1.0)))
        m.fit(tr[cols], tr.cls, sample_weight=w)
        return per_run_fpr90(va, p_malicious(m, va[cols]))
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    st = optuna.create_study(direction="minimize", sampler=optuna.samplers.TPESampler(seed=SEED))
    st.optimize(obj, n_trials=n_trials)
    m = _model(st.best_params).fit(tr[cols], tr.cls, sample_weight=w)
    p = p_malicious(m, va[cols])
    return m, {"features": cols, "best_params": st.best_params, "val_mean_run_fpr_at_90_recall": st.best_value,
               "threshold": threshold_at_recall(va.cls == 2, p)}


def fit_h2(tr_blocks: pd.DataFrame, va_blocks: pd.DataFrame, out: Path, n_trials: int = 50) -> dict:
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    tr, va = items(tr_blocks), items(va_blocks)
    log = {"train_items": tr.cls.value_counts().to_dict(), "val_items": va.cls.value_counts().to_dict(), "trials": n_trials}
    for name, cols in (("with_availability", INTEGRITY + availability_cols(tr_blocks)), ("integrity_only", list(INTEGRITY))):
        m, info = fit_one(tr, va, cols, n_trials)
        m.save_model(out / f"h2_{name}.json")
        log[name] = info
    (out / "h2_fit_log.json").write_text(json.dumps(log, indent=1, default=str))
    return log
