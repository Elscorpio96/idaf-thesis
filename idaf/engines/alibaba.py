"""Availability engine, resource part: usage forecasting on Alibaba cluster-trace-v2018 (build step 9,
experiment E2 preparation). Alibaba is used for resource forecasting only (no failure labels).

Development only: fitted on days 0-5 and scored on day 6 (validation); days 7-8 (test) are not
read here.

Task: forecast a machine's CPU and memory utilisation (%) `h` minutes ahead from data up to the
forecast origin (rolling origin, one origin per minute of the validation day). h = 30 minutes is the
testbed's run-scale horizon; 10 minutes is reported alongside [development choice, recorded in
docs/engines/README.md].

Metric: MASE, the mean absolute error divided by the in-sample one-step naive MAE of the same
machine on the training days (Hyndman and Koehler 2006, from memory, verify before citing),
averaged over machines. Baselines: persistence (last value) and seasonal naive (value one day
before the target time). Model: XGBoost on lagged features, Optuna 50 trials, objective MASE.
The model predicts the change from the last observed value (target y[t+h] - y[t], features taken
relative to y[t]), so it learns dynamics shared by machines rather than each machine's level; a
first version that predicted the level was worse than persistence on validation (15 Dec 2026).
"""
from __future__ import annotations

import json
import time
from pathlib import Path

import numpy as np
import optuna
import pandas as pd
from xgboost import XGBRegressor

SEED = 20261215
ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data" / "processed" / "alibaba_v2018" / "machine_usage_1min"
LAGS = [0, 1, 2, 5, 10, 15, 30, 45, 60]
DAY = 1440


def load() -> pd.DataFrame:
    d = pd.concat([pd.read_parquet(DATA / f"split={s}.parquet") for s in ("train", "val")])
    return d.sort_values(["machine_id", "minute"])


def series(d: pd.DataFrame, col: str) -> dict[str, np.ndarray]:
    """Per machine, a dense array over minutes 0..8639 (val end); gaps forward-filled (already
    flagged upstream), leading gaps left NaN."""
    out = {}
    for m, g in d.groupby("machine_id"):
        s = pd.Series(g[col].to_numpy(float), index=g.minute.to_numpy()).reindex(range(0, 8640)).ffill()
        out[m] = s.to_numpy()
    return out


def rows(s: np.ndarray, origins: np.ndarray, h: int):
    X = [s[origins - L] for L in LAGS]
    X += [pd.Series(s).rolling(w, min_periods=1).mean().to_numpy()[origins] for w in (15, 60)]
    X += [pd.Series(s).rolling(60, min_periods=2).std().to_numpy()[origins]]
    X += [np.where(origins + h - DAY >= 0, s[np.clip(origins + h - DAY, 0, None)], np.nan)]
    X += [(origins + h) % DAY]
    X = np.column_stack(X).astype(np.float32)
    rel = list(range(1, len(LAGS) + 2)) + [len(LAGS) + 3]     # lags, rolling means, seasonal value
    X[:, rel] -= X[:, :1]                                      # relative to the level y[t] (column 0)
    return X, s[origins + h]


def build(S: dict, scale: dict, h: int):
    """Training rows (origins every 5 min in days 1-5) and validation rows (every minute of day 6),
    with the persistence and seasonal naive forecasts for the validation rows."""
    tr_o = np.arange(DAY, 7200 - h, 5)                         # training origins, targets inside days 0-5
    va_o = np.arange(7200, 8640 - h)                           # validation origins (every minute)
    Xtr, ytr, Xva, yva, mva, base = [], [], [], [], [], {"persistence": [], "seasonal_naive": []}
    for m, s in S.items():
        if not np.isfinite(scale[m]) or scale[m] == 0:
            continue
        a, b = rows(s, tr_o, h)
        ok = np.isfinite(b)
        Xtr.append(a[ok]); ytr.append(b[ok])
        a, b = rows(s, va_o, h)
        ok = np.isfinite(b) & np.isfinite(a[:, 0])
        Xva.append(a[ok]); yva.append(b[ok]); mva += [m] * int(ok.sum())
        base["persistence"].append(a[ok][:, 0])
        base["seasonal_naive"].append(a[ok][:, 0] + a[ok][:, len(LAGS) + 3])
    Xtr, ytr, Xva, yva = map(np.concatenate, (Xtr, ytr, Xva, yva))
    mva = np.array(mva)
    sc = np.array([scale[m] for m in mva])

    def mase(pred):
        return float(pd.Series(np.abs(pred - yva) / sc).groupby(mva).mean().mean())
    return Xtr, ytr, Xva, yva, {k: np.concatenate(v) for k, v in base.items()}, mase


def run(h_list=(10, 30), cols=("cpu", "mem"), n_trials: int = 50, out: Path | None = None) -> dict:
    d = load()
    res = {"note": "validation day only; development figures, not E2 results", "machines": int(d.machine_id.nunique())}
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    for col in cols:
        S = series(d, col)
        scale = {m: np.nanmean(np.abs(np.diff(s[:7200]))) for m, s in S.items()}
        for h in h_list:
            t0 = time.time()
            Xtr, ytr, Xva, yva, base, mase = build(S, scale, h)
            r = {"rows": {"train": len(ytr), "val": len(yva)},
                 "persistence_mase": mase(base["persistence"]),
                 "seasonal_naive_mase": mase(np.nan_to_num(base["seasonal_naive"], nan=np.nanmean(ytr)))}

            def obj(trial):
                m = XGBRegressor(n_estimators=trial.suggest_int("n_estimators", 100, 600),
                                 max_depth=trial.suggest_int("max_depth", 3, 10),
                                 learning_rate=trial.suggest_float("learning_rate", 0.01, 0.3, log=True),
                                 subsample=trial.suggest_float("subsample", 0.5, 1.0),
                                 colsample_bytree=trial.suggest_float("colsample_bytree", 0.5, 1.0),
                                 objective="reg:absoluteerror", random_state=SEED, n_jobs=2, tree_method="hist")
                m.fit(Xtr, ytr - Xtr[:, 0])
                return mase(Xva[:, 0] + m.predict(Xva))
            st = optuna.create_study(direction="minimize", sampler=optuna.samplers.TPESampler(seed=SEED))
            st.optimize(obj, n_trials=n_trials)
            r["xgboost_mase"] = st.best_value
            r["xgboost_best_params"] = st.best_params
            r["seconds"] = round(time.time() - t0, 1)
            res[f"{col}_h{h}"] = r
            if out:
                out.write_text(json.dumps(res, indent=1))
    return res


ARIMA_ORDERS = [(1, 1, 0), (2, 1, 0), (0, 1, 1), (1, 1, 1)]
ARIMA_FIT_DAYS = 2


def _arima_forecasts(s: np.ndarray, origins: np.ndarray, h: int):
    """Fit ARIMA orders on the last ARIMA_FIT_DAYS training days (minutes up to 7200), pick the
    lowest AIC, then filter the whole series with the fitted parameters and return the h-step
    forecast made at each origin: Z T^h a(t|t), using only data up to the origin."""
    import warnings
    from statsmodels.tsa.statespace.sarimax import SARIMAX
    fit_y = s[7200 - ARIMA_FIT_DAYS * DAY:7200]
    best = None
    for order in ARIMA_ORDERS:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            try:
                r = SARIMAX(fit_y, order=order, trend="n").fit(disp=False, maxiter=100)
            except Exception:                                    # noqa: BLE001
                continue
        if np.isfinite(r.aic) and (best is None or r.aic < best[1].aic):
            best = (order, r)
    if best is None:
        return None, None
    order, r = best
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        full = r.apply(s[:int(origins.max()) + 1])
    fr = full.filter_results
    T = np.asarray(fr.transition[:, :, 0]); Z = np.asarray(fr.design[:, :, 0])
    a = fr.filtered_state[:, origins]                           # state given data up to the origin
    return (Z @ np.linalg.matrix_power(T, h) @ a).ravel(), order


def arima_baseline(h_list=(10, 30), cols=("cpu", "mem"), out: Path | None = None) -> dict:
    """ARIMA baseline on the same validation rows and MASE as run(); persistence is recomputed as
    a check that the rows match alibaba_dev.json."""
    from collections import Counter
    d = load()
    res = {"note": "validation day only; development figures, not E2 results",
           "orders": [list(o) for o in ARIMA_ORDERS], "fit_days": ARIMA_FIT_DAYS}
    for col in cols:
        S = series(d, col)
        scale = {m: np.nanmean(np.abs(np.diff(s[:7200]))) for m, s in S.items()}
        for h in h_list:
            t0 = time.time()
            va_o = np.arange(7200, 8640 - h)
            err_a, err_p, mids, chosen, failed = [], [], [], Counter(), 0
            for m, s in S.items():
                if not np.isfinite(scale[m]) or scale[m] == 0:
                    continue
                a, b = rows(s, va_o, h)
                ok = np.isfinite(b) & np.isfinite(a[:, 0])
                if not ok.any():
                    continue
                f, order = _arima_forecasts(s, va_o, h)
                if f is None:                                    # fall back to persistence
                    f, order, failed = a[:, 0], None, failed + 1
                chosen[str(order)] += 1
                err_a.append(np.abs(f[ok] - b[ok]) / scale[m])
                err_p.append(np.abs(a[ok][:, 0] - b[ok]) / scale[m])
                mids += [m] * int(ok.sum())
            mids = np.array(mids)
            mase = lambda e: float(pd.Series(np.concatenate(e)).groupby(mids).mean().mean())  # noqa: E731
            res[f"{col}_h{h}"] = {"val_rows": len(mids), "persistence_mase": mase(err_p),
                                  "arima_mase": mase(err_a), "orders_chosen": dict(chosen),
                                  "fit_failures_persistence_used": failed,
                                  "seconds": round(time.time() - t0, 1)}
            if out:
                out.write_text(json.dumps(res, indent=1))
    return res
