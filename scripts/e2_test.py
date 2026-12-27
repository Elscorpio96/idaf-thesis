"""E2: availability engine on the Backblaze and Alibaba test periods (engine check, decides no
hypothesis). Alibaba is used for resource forecasting only.

Protocol: analysis plan section 4 and its Changes entry of 27 December 2026. Committed before
either test period is opened; refuses to run on a dirty tree. Models are fitted on the training
period only, with the settings frozen in docs/engines/*_dev.json (step 9); nothing is refitted or
tuned on test data.

Backblaze (horizons 7, 14, 30 days):
- Test rows: every positive drive-day and a 10 % seeded sample of negatives (the same hash as
  development; uniform negative sampling keeps false-alarm rates unbiased).
- Models: XGBoost (IDAF's disk predictor, frozen params), Random Forest (Botezatu-style, fixed
  params), Random Survival Forest (fixed params, one seed: too slow for 10), SMART rule (any of
  SMART 5/187/197/198 raw > 0; one operating point). XGBoost and Random Forest: 10 seeds.
- Metrics: recall at 1 % false alarm rate (primary), ROC-AUC, PR-AUC on the sample; recall and false
  alarm rate at the threshold that gives 1 % false alarms on the validation sample.
- Tests (seed 0): DeLong ROC-AUC XGBoost vs each other model, Holm over 3, per horizon. Two-sided
  exact Wilcoxon on recall at 1 % FAR over the 10 seeds, XGBoost vs Random Forest.
- Lead time (30-day horizon, validation threshold): for each failed test drive, days before its
  failure of the first alert in its last 30 days; share of failed drives alerted.

Alibaba (CPU and memory, 10 and 30 minutes ahead):
- Test origins: every minute of days 7 and 8 counted from 1 (minutes 8640 to 11519; rolling origin). MASE scaled by each machine's
  one-step naive MAE on training days 0-4, as in development.
- Models: XGBoost (frozen params, trained on days 0-5 origins, 10 seeds), ARIMA (orders chosen by
  AIC on the last 2 training days, then filtered forward), persistence, seasonal naive (1 day).
- Test: Friedman over machines (rows) of per-machine MASE, then Nemenyi critical difference.

  python scripts/e2_test.py --out /mnt/project-files/idaf-e1e2 [--parts backblaze alibaba]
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

import duckdb  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from sklearn.ensemble import RandomForestClassifier  # noqa: E402
from sklearn.metrics import roc_auc_score  # noqa: E402
from xgboost import XGBClassifier, XGBRegressor  # noqa: E402

from idaf.analysis import stats as S  # noqa: E402
from idaf.engines import alibaba as A  # noqa: E402
from idaf.engines import backblaze as B  # noqa: E402
from idaf.fusion.fuse import threshold_at_fpr  # noqa: E402

SEED, N_SEEDS = 20261215, 10
# smoke mode (development check of the code path only): validation data stand in for test, 2 seeds
SMOKE = bool(__import__("os").environ.get("IDAF_SMOKE"))
if SMOKE:
    N_SEEDS = 2
TEST = "val" if SMOKE else "test"
DEV = ROOT / "docs" / "engines"


def git_state() -> dict:
    rev = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=ROOT,
                           capture_output=True, text=True).stdout.strip()
    return {"commit": rev, "dirty": bool(dirty)}


# ------------------------------------------------------------------------------------- Backblaze
def bb_sample(split: str, h: int, neg_frac: float, cols: list[str]):
    """B.sample plus serial number and days to failure (NULL for drives that do not fail)."""
    lab = f"label_h{h}"
    sel = ", ".join(f'CAST("{c}" AS FLOAT) AS "{c}"' for c in cols)
    q = f"""select {sel}, {lab} as y, serial_number,
                   cast(failure_date - date as integer) as dtf from '{B.DD}/split={split}/*.parquet'
            where {lab} is not null and ({lab} = 1 or
                  (hash(serial_number || cast(date as varchar) || '{SEED}') % 1000000) < {int(neg_frac * 1e6)})"""
    con = duckdb.connect()
    con.execute("set memory_limit='4GB'; set threads=2")
    df = con.execute(q).df()
    return df[cols].to_numpy(np.float32), df["y"].to_numpy().astype(int), df["serial_number"].to_numpy(), df["dtf"].to_numpy()


def bb_metrics(y, s, thr) -> dict:
    al = s >= thr
    return {"recall_at_1pct_far": S.recall_at_fpr(y, s, 0.01), "roc_auc": float(roc_auc_score(y, s)),
            "pr_auc_on_sample": S.pr_auc(y, s), "recall_at_val_threshold": float(al[y == 1].mean()),
            "far_at_val_threshold": float(al[y == 0].mean()), "threshold": float(thr)}


def lead_time(y, s, thr, ser, dtf) -> dict:
    d = pd.DataFrame({"y": y, "a": s >= thr, "ser": ser, "dtf": dtf})
    d = d[(d.y == 1) & d.dtf.notna()]
    first = d[d.a].groupby("ser").dtf.max()                   # earliest alert = most days before failure
    n = d.ser.nunique()
    return {"failed_drives": int(n), "alerted": int(len(first)), "share_alerted": float(len(first) / n) if n else None,
            "median_lead_days": float(first.median()) if len(first) else None,
            "lead_days_quartiles": [float(x) for x in first.quantile([0.25, 0.75])] if len(first) else None}


def backblaze(res: dict, out: Path) -> None:
    dev = json.loads((DEV / "backblaze_dev.json").read_text())
    rsf_dev = json.loads((DEV / "backblaze_rsf_dev.json").read_text())["model"]
    cols = B.feature_columns()
    idx = [cols.index(c) for c in B.RULE_ATTRS]
    r = {"sampling": {"train_negatives": 0.005, "val_negatives": 0.10, "test_negatives": 0.10}}
    from sksurv.ensemble import RandomSurvivalForest
    from sksurv.util import Surv
    Xs, ts, es = B.survival_sample("train", cols, 0.002)
    rsf = RandomSurvivalForest(n_estimators=rsf_dev["n_estimators"], max_samples=rsf_dev["max_samples"],
                               min_samples_leaf=rsf_dev["min_samples_leaf"], max_features="sqrt", n_jobs=2,
                               random_state=SEED, low_memory=False).fit(np.nan_to_num(Xs, nan=-1), Surv.from_arrays(es, ts))
    times = rsf.unique_times_

    def rsf_risk(X, h):
        col = max(int(np.searchsorted(times, h - 1, side="right")) - 1, 0)
        out_ = np.empty(len(X))
        for i in range(0, len(X), 50000):
            out_[i:i + 50000] = 1 - rsf.predict_survival_function(np.nan_to_num(X[i:i + 50000], nan=-1), return_array=True)[:, col]
        return out_

    for h in (7, 14, 30):
        t0 = time.time()
        Xtr, ytr = B.sample("train", h, 0.005, cols)
        Xva, yva = B.sample("val", h, 0.10, cols)
        Xte, yte, ser, dtf = bb_sample(TEST, h, 0.10, cols)
        pos_w = float((ytr == 0).sum() / max(1, ytr.sum()))
        hr = {"rows": {"test": len(yte), "test_pos": int(yte.sum()), "test_failed_drives": int(pd.Series(ser[yte == 1]).nunique())},
              "per_seed": {"xgboost": [], "random_forest": []}}
        s0 = {}
        for k in range(N_SEEDS):
            sd = SEED + k
            m = XGBClassifier(**dev[f"h{h}"]["xgboost"]["best_params"], scale_pos_weight=pos_w, random_state=sd,
                              n_jobs=2, tree_method="hist").fit(Xtr, ytr)
            sv, st = m.predict_proba(Xva)[:, 1], m.predict_proba(Xte)[:, 1]
            thr = threshold_at_fpr(sv, yva, 0.01)
            hr["per_seed"]["xgboost"].append({"seed": sd, **bb_metrics(yte, st, thr)})
            if k == 0:
                s0["xgboost"] = (st, thr)
            m = RandomForestClassifier(n_estimators=200, min_samples_leaf=5, n_jobs=2, random_state=sd,
                                       class_weight="balanced").fit(np.nan_to_num(Xtr, nan=-1), ytr)
            sv, st = (m.predict_proba(np.nan_to_num(Z, nan=-1))[:, 1] for Z in (Xva, Xte))
            thr = threshold_at_fpr(sv, yva, 0.01)
            hr["per_seed"]["random_forest"].append({"seed": sd, **bb_metrics(yte, st, thr)})
            if k == 0:
                s0["random_forest"] = (st, thr)
        sv, st = rsf_risk(Xva, h), rsf_risk(Xte, h)
        s0["random_survival_forest"] = (st, threshold_at_fpr(sv, yva, 0.01))
        hr["random_survival_forest"] = bb_metrics(yte, *s0["random_survival_forest"])
        rule = (np.nan_to_num(Xte[:, idx]) > 0).any(axis=1).astype(float)
        s0["smart_rule"] = (rule, 0.5)
        hr["smart_rule"] = bb_metrics(yte, rule, 0.5)
        others = ["random_forest", "random_survival_forest", "smart_rule"]
        dl = {b: S.delong(yte, s0["xgboost"][0], s0[b][0]) for b in others}
        ph = S.holm({b: v["p"] for b, v in dl.items()})
        hr["delong_xgboost_vs"] = {b: {**dl[b], "p_holm": ph[b]} for b in others}
        rec = np.array([[x["recall_at_1pct_far"] for x in hr["per_seed"][m]] for m in ("xgboost", "random_forest")]).T
        dd = rec[:, 0] - rec[:, 1]
        hr["wilcoxon_xgb_vs_rf_recall_over_seeds"] = {
            "median_diff": float(np.median(dd)),
            "p_two_sided_exact": float(__import__("scipy.stats", fromlist=["wilcoxon"]).wilcoxon(dd[dd != 0], method="exact").pvalue)
            if (dd != 0).sum() else 1.0}
        hr["summary"] = {m: {k: {"mean": float(np.mean([x[k] for x in v])), "sd": float(np.std([x[k] for x in v], ddof=1))}
                             for k in ("recall_at_1pct_far", "roc_auc", "pr_auc_on_sample")}
                         for m, v in hr["per_seed"].items()}
        if h == 30:
            hr["lead_time"] = {m: lead_time(yte, *s0[m], ser, dtf) for m in s0}
        hr["seconds"] = round(time.time() - t0, 1)
        r[f"h{h}"] = hr
        res["backblaze"] = r
        out.write_text(json.dumps(res, indent=1, default=float))
        print(f"backblaze h{h} done", flush=True)


# --------------------------------------------------------------------------------------- Alibaba
TEST_START, END = (7200, 8640) if SMOKE else (8640, 11520)   # minutes; days 7-8 counted from 1


def ali_series(d: pd.DataFrame, col: str) -> dict:
    out = {}
    for m, g in d.groupby("machine_id"):
        s = pd.Series(g[col].to_numpy(float), index=g.minute.to_numpy()).reindex(range(0, END)).ffill()
        out[m] = s.to_numpy()
    return out


def alibaba(res: dict, out: Path) -> None:
    dev = json.loads((DEV / "alibaba_dev.json").read_text())
    d = pd.concat([pd.read_parquet(A.DATA / f"split={s}.parquet") for s in (("train", "val") if SMOKE else ("train", "val", "test"))])
    d = d.sort_values(["machine_id", "minute"])
    r = {"test_minutes": [TEST_START, END], "machines": int(d.machine_id.nunique())}
    for col in ("cpu", "mem"):
        Sx = ali_series(d, col)
        scale = {m: np.nanmean(np.abs(np.diff(s[:7200]))) for m, s in Sx.items()}
        for h in (10, 30):
            t0 = time.time()
            tr_o = np.arange(A.DAY, 7200 - h, 5)
            te_o = np.arange(TEST_START, END - h)
            Xtr, ytr, Xte, yte, mids, ar = [], [], [], [], [], []
            for m, s in Sx.items():
                if not np.isfinite(scale[m]) or scale[m] == 0:
                    continue
                a_, b_ = A.rows(s, tr_o, h)
                ok = np.isfinite(b_)
                Xtr.append(a_[ok]); ytr.append(b_[ok])
                a_, b_ = A.rows(s, te_o, h)
                ok = np.isfinite(b_) & np.isfinite(a_[:, 0])
                if not ok.any():
                    continue
                f, _ = A._arima_forecasts(s, te_o, h)
                ar.append((f if f is not None else a_[:, 0])[ok])
                Xte.append(a_[ok]); yte.append(b_[ok]); mids += [m] * int(ok.sum())
            Xtr, ytr, Xte, yte, ar = map(np.concatenate, (Xtr, ytr, Xte, yte, ar))
            mids = np.array(mids)
            sc = np.array([scale[m] for m in mids])
            per_m = lambda p: pd.Series(np.abs(p - yte) / sc).groupby(mids).mean()  # noqa: E731
            preds = {"persistence": Xte[:, 0], "seasonal_naive": np.nan_to_num(Xte[:, 0] + Xte[:, len(A.LAGS) + 3], nan=np.nanmean(ytr)),
                     "arima": ar}
            xs = []
            for k in range(N_SEEDS):
                m = XGBRegressor(**dev[f"{col}_h{h}"]["xgboost_best_params"], objective="reg:absoluteerror",
                                 random_state=SEED + k, n_jobs=2, tree_method="hist").fit(Xtr, ytr - Xtr[:, 0])
                p = Xte[:, 0] + m.predict(Xte)
                xs.append(float(per_m(p).mean()))
                if k == 0:
                    preds["xgboost"] = p
            names = ["xgboost", "arima", "persistence", "seasonal_naive"]
            M = pd.concat([per_m(preds[n]).rename(n) for n in names], axis=1)
            r[f"{col}_h{h}"] = {"test_rows": len(yte), "mase": {n: float(M[n].mean()) for n in names},
                                "xgboost_mase_seeds": {"values": xs, "mean": float(np.mean(xs)), "sd": float(np.std(xs, ddof=1))},
                                "friedman_nemenyi_over_machines": {"models": names,
                                                                   **S.friedman_nemenyi(M.to_numpy(), higher_is_better=False)},
                                "seconds": round(time.time() - t0, 1)}
            res["alibaba"] = r
            out.write_text(json.dumps(res, indent=1, default=float))
            print(f"alibaba {col} h{h} done", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--parts", nargs="+", default=["alibaba", "backblaze"])
    a = ap.parse_args()
    g = git_state()
    if g["dirty"] and not SMOKE:
        sys.exit("E2 runs only on a clean, committed tree")
    a.out.mkdir(parents=True, exist_ok=True)
    for p in a.parts:
        res = {"experiment": "E2", "part": p, "decides_hypothesis": False, "git": g,
               "seeds": [SEED + i for i in range(N_SEEDS)]}
        t0 = time.time()
        globals()[p](res, a.out / f"e2_{p}_test.json")
        res["seconds"] = round(time.time() - t0, 1)
        (a.out / f"e2_{p}_test.json").write_text(json.dumps(res, indent=1, default=float))


if __name__ == "__main__":
    main()
