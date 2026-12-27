"""E2 Alibaba, post-hoc check (EXPLORATORY, written after the test period was opened).

The registered MASE is the mean over machines (scripts/e2_test.py). On test it is dominated by
machines that were almost idle during the training days (tiny naive scale) and busy in the test
days. This script recomputes each model's per-machine MASE with exactly the same forecasts and
reports the median over machines and the mean without machines whose training-day naive scale
is below 0.1 percentage points. It changes nothing in the registered figures.

  python scripts/e2_alibaba_posthoc.py --out /mnt/project-files/idaf-e1e2/e2_alibaba_posthoc.json
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from xgboost import XGBRegressor  # noqa: E402

import e2_test as T  # noqa: E402
from idaf.engines import alibaba as A  # noqa: E402

MIN_SCALE = 0.1


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    dev = json.loads((T.DEV / "alibaba_dev.json").read_text())
    d = pd.concat([pd.read_parquet(A.DATA / f"split={s}.parquet") for s in ("train", "val", "test")])
    d = d.sort_values(["machine_id", "minute"])
    res = {"exploratory": True, "post_hoc": True, "min_scale": MIN_SCALE}
    for col in ("cpu", "mem"):
        Sx = T.ali_series(d, col)
        scale = {m: np.nanmean(np.abs(np.diff(s[:7200]))) for m, s in Sx.items()}
        for h in (10, 30):
            tr_o, te_o = np.arange(A.DAY, 7200 - h, 5), np.arange(T.TEST_START, T.END - h)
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
            m0 = XGBRegressor(**dev[f"{col}_h{h}"]["xgboost_best_params"], objective="reg:absoluteerror",
                              random_state=T.SEED, n_jobs=2, tree_method="hist").fit(Xtr, ytr - Xtr[:, 0])
            preds = {"xgboost": Xte[:, 0] + m0.predict(Xte), "arima": ar, "persistence": Xte[:, 0],
                     "seasonal_naive": np.nan_to_num(Xte[:, 0] + Xte[:, len(A.LAGS) + 3], nan=np.nanmean(ytr))}
            M = pd.concat([pd.Series(np.abs(p - yte) / sc).groupby(mids).mean().rename(n) for n, p in preds.items()], axis=1)
            keep = pd.Series({m: scale[m] for m in M.index}) >= MIN_SCALE
            res[f"{col}_h{h}"] = {"machines": len(M), "machines_below_min_scale": int((~keep).sum()),
                                  "mean_registered": M.mean().to_dict(), "median": M.median().to_dict(),
                                  "mean_without_low_scale": M[keep].mean().to_dict()}
            print(col, h, {k: round(v, 3) for k, v in M.median().items()}, flush=True)
    a.out.write_text(json.dumps(res, indent=1, default=float))


if __name__ == "__main__":
    main()
