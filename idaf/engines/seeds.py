"""Seed repeats for the tuned engine models (build step 9; protocol for E1/E2).

Each model is refitted with its tuned parameters (from the *_dev.json files) under 10 seeds,
SEED + 0 .. SEED + 9, and scored on the validation split. The spread shows how much of a
difference between models could come from the seed alone. Validation only: development
figures, not E1/E2 results; the same 10 seeds are reused when E1/E2 are run on the test splits.
"""
from __future__ import annotations

import json
import time
from pathlib import Path

import numpy as np

SEED = 20261215
N_SEEDS = 10
DEV = Path(__file__).resolve().parents[2] / "docs" / "engines"


def _summ(v: list[float]) -> dict:
    a = np.asarray(v, float)
    return {"values": [float(x) for x in a], "mean": float(a.mean()), "sd": float(a.std(ddof=1)),
            "min": float(a.min()), "max": float(a.max())}


def loghub(res: dict) -> None:
    from sklearn.ensemble import IsolationForest
    from xgboost import XGBClassifier
    from idaf.analysis.stats import pr_auc
    from idaf.engines import loghub as L
    dev = json.loads((DEV / "loghub_dev.json").read_text())
    d = L.load()
    n_t = int(max(e.max() for e in d.events)) + 1
    X, y = L.features(d, n_t), d.label.to_numpy().astype(int)
    tr, va = (d.split_time == "train").to_numpy(), (d.split_time == "val").to_numpy()
    pos_w = float((y[tr] == 0).sum() / max(1, (y[tr] == 1).sum()))
    iso, xgb = [], []
    for i in range(N_SEEDS):
        m = IsolationForest(**dev["isolation_forest"]["best_params"], random_state=SEED + i, n_jobs=2).fit(X[tr & (y == 0)])
        iso.append(pr_auc(y[va], -m.score_samples(X[va])))
        m = XGBClassifier(**dev["xgboost"]["best_params"], scale_pos_weight=pos_w, random_state=SEED + i,
                          n_jobs=2, tree_method="hist").fit(X[tr], y[tr])
        xgb.append(pr_auc(y[va], m.predict_proba(X[va])[:, 1]))
    res["loghub_pr_auc"] = {"isolation_forest": _summ(iso), "xgboost": _summ(xgb)}


def backblaze(res: dict, horizons=(7, 14, 30)) -> None:
    from sklearn.ensemble import RandomForestClassifier
    from xgboost import XGBClassifier
    from idaf.analysis.stats import recall_at_fpr
    from idaf.engines import backblaze as B
    dev = json.loads((DEV / "backblaze_dev.json").read_text())
    cols = B.feature_columns()
    out = {}
    for h in horizons:
        Xtr, ytr = B.sample("train", h, 0.005, cols)
        Xva, yva = B.sample("val", h, 0.10, cols)
        pos_w = float((ytr == 0).sum() / max(1, ytr.sum()))
        rf, xgb = [], []
        for i in range(N_SEEDS):
            m = XGBClassifier(**dev[f"h{h}"]["xgboost"]["best_params"], scale_pos_weight=pos_w,
                              random_state=SEED + i, n_jobs=2, tree_method="hist").fit(Xtr, ytr)
            xgb.append(recall_at_fpr(yva, m.predict_proba(Xva)[:, 1], 0.01))
            m = RandomForestClassifier(n_estimators=200, min_samples_leaf=5, n_jobs=2, random_state=SEED + i,
                                       class_weight="balanced").fit(np.nan_to_num(Xtr, nan=-1), ytr)
            rf.append(recall_at_fpr(yva, m.predict_proba(np.nan_to_num(Xva, nan=-1))[:, 1], 0.01))
        out[f"h{h}"] = {"xgboost": _summ(xgb), "random_forest": _summ(rf)}
    res["backblaze_recall_at_1pct_far"] = out


def alibaba(res: dict, h_list=(10, 30), cols=("cpu", "mem")) -> None:
    from xgboost import XGBRegressor
    from idaf.engines import alibaba as A
    dev = json.loads((DEV / "alibaba_dev.json").read_text())
    d = A.load()
    out = {}
    for col in cols:
        S = A.series(d, col)
        scale = {m: np.nanmean(np.abs(np.diff(s[:7200]))) for m, s in S.items()}
        for h in h_list:
            Xtr, ytr, Xva, yva, base, mase = A.build(S, scale, h)
            v = []
            for i in range(N_SEEDS):
                m = XGBRegressor(**dev[f"{col}_h{h}"]["xgboost_best_params"], objective="reg:absoluteerror",
                                 random_state=SEED + i, n_jobs=2, tree_method="hist").fit(Xtr, ytr - Xtr[:, 0])
                v.append(mase(Xva[:, 0] + m.predict(Xva)))
            out[f"{col}_h{h}"] = {"xgboost": _summ(v), "persistence_check": mase(base["persistence"])}
    res["alibaba_mase"] = out


def run(out: Path, parts=("loghub", "alibaba", "backblaze")) -> dict:
    res = {"note": "validation only; development figures, not E1/E2 results",
           "seeds": [SEED + i for i in range(N_SEEDS)], "seconds": {}}
    for p in parts:
        t0 = time.time()
        globals()[p](res)
        res["seconds"][p] = round(time.time() - t0, 1)
        out.write_text(json.dumps(res, indent=1))
    return res
