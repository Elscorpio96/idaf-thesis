"""IDAF-TB engines (build step 11): integrity score I(b) and availability score A(b) per block-window,
then fusion R(b). Trained on training runs, tuned, calibrated and fused on validation runs only;
test runs are never read here.

I(b): XGBoost on the integrity features of a block-window (idaf/features/idaf_tb.py).
A(b): XGBoost on the availability features (holder count and the holders' node features).
Both predict the registered H1 label (at_risk); each is calibrated with isotonic regression on
validation runs, fitted on one half of the validation runs (split by run) and checked on the other
[development choice]. Fusion weights and alert thresholds come from idaf/fusion/fuse.py, fitted on
the validation runs.
"""
from __future__ import annotations

import json
import time
from pathlib import Path

import numpy as np
import optuna
import pandas as pd
from xgboost import XGBClassifier

from idaf.analysis.stats import pr_auc
from idaf.engines import calibration as C
from idaf.features import idaf_tb as F
from idaf.fusion import fuse

SEED = 20261215
INTEGRITY = ["replica_mismatch", "unexplained_changes_5m", "unexplained_changes_30m", "audit_writes_5m",
             "audit_writes_30m", "audit_ops_other_user_30m", "audit_ops_superuser_30m",
             "audit_distinct_users_30m", "log_bad_block_lines_5m", "block_age_s"]
LABELS = {"run_id", "block_id", "window_start_s", "at_risk", "cause", "incident_id",
          "damage_cls_in_window", "damaged_now"}


def availability_cols(df: pd.DataFrame) -> list[str]:
    return [c for c in df.columns if c not in LABELS and c not in INTEGRITY]


def load(feat_dir: Path, sets: tuple[str, ...]) -> pd.DataFrame:
    if "test" in sets:
        raise ValueError("test runs are not read during development")
    fs = sorted(f for f in Path(feat_dir).glob("*_blocks.parquet") if f.name.split("-")[0] in sets)
    return pd.concat([pd.read_parquet(f) for f in fs], ignore_index=True) if fs else pd.DataFrame()


def _xgb(params, pos_w):
    return XGBClassifier(**params, scale_pos_weight=pos_w, random_state=SEED, n_jobs=2, tree_method="hist")


def tune(tr: pd.DataFrame, va: pd.DataFrame, cols: list[str], n_trials: int = 50) -> tuple[dict, float]:
    """Optuna on the mean per-run validation PR-AUC (the H1 metric is per run)."""
    pos_w = float((tr.at_risk == 0).sum() / max(1, tr.at_risk.sum()))
    va = va.reset_index(drop=True)

    def per_run(m):
        p = m.predict_proba(va[cols])[:, 1]
        return float(np.mean([pr_auc(g.at_risk, p[g.index]) for _, g in va.groupby("run_id")
                              if 0 < g.at_risk.sum() < len(g)]))

    def obj(t):
        m = _xgb(dict(n_estimators=t.suggest_int("n_estimators", 50, 400), max_depth=t.suggest_int("max_depth", 2, 8),
                      learning_rate=t.suggest_float("learning_rate", 0.01, 0.3, log=True),
                      subsample=t.suggest_float("subsample", 0.5, 1.0),
                      colsample_bytree=t.suggest_float("colsample_bytree", 0.5, 1.0)), pos_w)
        return per_run(m.fit(tr[cols], tr.at_risk))
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    st = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=SEED))
    st.optimize(obj, n_trials=n_trials)
    return st.best_params, st.best_value


NODE_LABEL = "node_down_within_horizon"


def load_nodes(feat_dir: Path, sets: tuple[str, ...]) -> pd.DataFrame:
    if "test" in sets:
        raise ValueError("test runs are not read during development")
    fs = sorted(f for f in Path(feat_dir).glob("*_nodes.parquet") if f.name.split("-")[0] in sets)
    return pd.concat([pd.read_parquet(f) for f in fs], ignore_index=True) if fs else pd.DataFrame()


# Node features [development choice, 22 Dec 2026, before any test run]. The first fit (v1) used
# every node column and had no skill on validation (pooled PR-AUC 0.115 at a base rate of 0.10; its
# top calibrated value never cleared the 1 % FPR threshold, so the proactive policies never acted in
# the live pilot). Absolute levels (SMART values, latencies, load) differ between drives, clusters
# and workloads, so the model learnt run-specific levels. It now sees each node relative to the other
# up nodes at the same moment (a slow node stands out under any workload), SMART changes over 10
# minutes rather than SMART levels, and the cluster's own view of the node.
REL_COLS = ["jmx_HeartbeatsAvgTime", "jmx_WriteBlockOpAvgTime", "jmx_ReadBlockOpAvgTime", "cpu_frac",
            "log_warn_5m", "log_lines_5m", "throttled_s_5m", "jmx_BlocksWritten_5m", "jmx_BlocksRead_5m"]
NODE_FEATURES = ([f"rel_{c}" for c in REL_COLS] + [f"{c}_d10m" for c in F.SMART_COLS]
                 + ["up", "nn_stale", "nn_dead", "log_hb_fail_5m", "net_drop_5m"])


def add_relative(df: pd.DataFrame, keys: tuple[str, ...] = ("run_id", "window_start_s")) -> pd.DataFrame:
    """rel_<c> = log1p(c) of the node minus the mean log1p(c) of the other up nodes at the same
    window (0 when no other node is up). Used offline (fit_node) and live (Scorer) alike."""
    out = df.copy()
    grp = [out[k] for k in keys]
    for c in REL_COLS:
        x = np.log1p(pd.to_numeric(out[c], errors="coerce").astype(float).clip(lower=0).fillna(0.0))
        xu = x.where(out["up"] == 1)
        g = xu.groupby(grp)
        s, n = g.transform("sum"), g.transform("count")
        others = (s - xu.fillna(0.0)) / (n - xu.notna().astype(int)).replace(0, np.nan)
        out[f"rel_{c}"] = (x - others).fillna(0.0)
    return out


def node_cols(df: pd.DataFrame) -> list[str]:
    return list(NODE_FEATURES)


def fit_node(tr: pd.DataFrame, va: pd.DataFrame, out: Path) -> dict:
    """Node availability model A(node): will this DataNode go down within the horizon? Used by the
    proactive policies (docs/policy_design.md). XGBoost with fixed parameters [development choice:
    too few node failures per run to tune], isotonic calibration and a 1 % FPR alert threshold, both
    on validation runs."""
    import pickle
    from sklearn.isotonic import IsotonicRegression
    tr, va = add_relative(tr), add_relative(va)
    cols = node_cols(tr)
    pos_w = float((tr[NODE_LABEL] == 0).sum() / max(1, tr[NODE_LABEL].sum()))
    m = _xgb(dict(n_estimators=200, max_depth=3, learning_rate=0.05, subsample=0.8, colsample_bytree=0.8), pos_w)
    m.fit(tr[cols], tr[NODE_LABEL])
    m.save_model(out / "node_xgb.json")
    raw = m.predict_proba(va[cols])[:, 1]
    iso = IsotonicRegression(out_of_bounds="clip", y_min=0, y_max=1).fit(raw, va[NODE_LABEL])
    with open(out / "node_calibrator.pkl", "wb") as fh:
        pickle.dump(iso, fh)
    p = iso.predict(raw)
    y = va[NODE_LABEL].to_numpy()
    return {"features": cols, "val_pr_auc_raw": pr_auc(y, raw) if 0 < y.sum() < len(y) else None,
            "threshold": fuse.threshold_at_fpr(p, y), "val_positives": int(y.sum())}


def fit_all(tr: pd.DataFrame, va: pd.DataFrame, out: Path, n_trials: int = 50,
            nodes_tr: pd.DataFrame | None = None, nodes_va: pd.DataFrame | None = None) -> dict:
    """Fit I and A on training runs, tune on validation runs, calibrate, fuse, set thresholds, and
    write models and a JSON log to `out` (before any test run is opened)."""
    t0 = time.time()
    va = va.reset_index(drop=True)
    out.mkdir(parents=True, exist_ok=True)
    av = availability_cols(tr)
    log = {"train_runs": sorted(tr.run_id.unique()), "val_runs": sorted(va.run_id.unique()),
           "integrity_features": INTEGRITY, "availability_features": av}
    raw = {}
    for name, cols in (("integrity", INTEGRITY), ("availability", av)):
        params, best = tune(tr, va, cols, n_trials)
        pos_w = float((tr.at_risk == 0).sum() / max(1, tr.at_risk.sum()))
        m = _xgb(params, pos_w).fit(tr[cols], tr.at_risk)
        m.save_model(out / f"{name}_xgb.json")
        raw[name] = m.predict_proba(va[cols])[:, 1]
        log[name] = {"best_params": params, "val_mean_run_pr_auc": best}
    import pickle
    runs = sorted(va.run_id.unique())                       # alternate runs so both folds are used
    fold = va.run_id.map({r: k % 2 for k, r in enumerate(runs)}).to_numpy()
    cal = {k: C.crossfit("isotonic", v, va.at_risk, fold) for k, v in raw.items()}
    # calibrators applied at test time: fitted on all validation runs
    with open(out / "calibrators.pkl", "wb") as fh:
        from sklearn.isotonic import IsotonicRegression
        pickle.dump({k: IsotonicRegression(out_of_bounds="clip", y_min=0, y_max=1).fit(v, va.at_risk.to_numpy())
                     for k, v in raw.items()}, fh)
    i, a, y = cal["integrity"], cal["availability"], va.at_risk.to_numpy()
    f = fuse.fit(i, a, y)
    f0 = fuse.fit(i, a, y, interaction=False)
    r = f.prob(i, a)
    log["fusion"] = {"alpha": f.alpha, "beta": f.beta, "gamma": f.gamma, "bias": f.bias}
    log["fusion_gamma0"] = {"alpha": f0.alpha, "beta": f0.beta, "bias": f0.bias}
    log["thresholds"] = {"fpr": fuse.ALERT_FPR, "R": fuse.threshold_at_fpr(r, y),
                         "I": fuse.threshold_at_fpr(i, y), "A": fuse.threshold_at_fpr(a, y)}
    log["calibration_check"] = {k: C.scores(y, v) for k, v in cal.items()}
    if nodes_tr is not None and nodes_va is not None:
        log["node"] = fit_node(nodes_tr, nodes_va, out)
    log["seconds"] = round(time.time() - t0, 1)
    f.save(out / "fusion.json")
    (out / "fit_log.json").write_text(json.dumps(log, indent=1, default=str))
    return log
