"""E1: integrity engine on the Loghub HDFS_v1 test split (engine check, decides no hypothesis).

Protocol: analysis plan section 4 and its Changes entry of 27 December 2026. Committed before
the Loghub test split is opened; the script refuses to run on a dirty tree.

- Fit on the training split only, with the hyperparameters frozen in docs/engines/loghub_dev.json
  (tuned on validation in step 9). LSTM models use their fixed published/default settings and the
  same 60,000-session normal training sample (loghub_lstm.py), one sample per seed.
- Models: XGBoost (IDAF's integrity model family, the detector under test), rule "template unseen
  in normal training sessions", Isolation Forest, DeepLog-style LSTM, LSTM autoencoder.
- 10 seeds (20261215 + 0..9) for every learned model; the rule is deterministic.
- Metrics on the test split: PR-AUC (primary), ROC-AUC, recall at 1 % FPR, F1 at the threshold that
  gives 1 % FPR on the validation split (fixed before test).
- Tests (seed 0 models): DeLong ROC-AUC XGBoost vs each baseline, Holm over 4; exact McNemar on the
  test decisions at the validation thresholds (XGBoost right more often), Holm over 4. Across seeds:
  Friedman test on PR-AUC (rows = seeds, columns = models), Nemenyi critical difference.

  python scripts/e1_loghub_test.py --out /mnt/project-files/idaf-e1e2/e1_loghub_test.json
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

os.environ.setdefault("KERAS_BACKEND", "jax")
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import keras  # noqa: E402
import numpy as np  # noqa: E402
from sklearn.ensemble import IsolationForest  # noqa: E402
from sklearn.metrics import f1_score, roc_auc_score  # noqa: E402
from xgboost import XGBClassifier  # noqa: E402

from idaf.analysis import stats as S  # noqa: E402
from idaf.engines import loghub as L  # noqa: E402
from idaf.engines import loghub_lstm as LL  # noqa: E402
from idaf.fusion.fuse import threshold_at_fpr  # noqa: E402

SEED, N_SEEDS = 20261215, 10
# smoke mode (development check of the code path only): validation data stand in for test
SMOKE = bool(os.environ.get("IDAF_SMOKE"))
if SMOKE:
    N_SEEDS = 2
MODELS = ["xgboost", "rule_unseen_template", "isolation_forest", "deeplog", "lstm_autoencoder"]


def git_state() -> dict:
    rev = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=ROOT,
                           capture_output=True, text=True).stdout.strip()
    return {"commit": rev, "dirty": bool(dirty)}


def deeplog_scores(n_t, tr, seqs_list, seed):
    keras.utils.set_random_seed(seed)
    X, y, _ = LL.windows(tr, n_t)
    m = keras.Sequential([keras.Input((LL.H,), dtype="int32"), keras.layers.Embedding(n_t + 1, 16),
                          keras.layers.LSTM(64, return_sequences=True), keras.layers.LSTM(64),
                          keras.layers.Dense(n_t, activation="softmax")])
    m.compile(keras.optimizers.Adam(1e-3), "sparse_categorical_crossentropy")
    m.fit(X, y, batch_size=1024, epochs=3, verbose=0, shuffle=True)
    out = []
    for seqs in seqs_list:
        Xv, yv, sid = LL.windows(seqs, n_t)
        sc = np.zeros(len(seqs))
        for i in range(0, len(yv), 200000):
            P = m.predict(Xv[i:i + 200000], batch_size=8192, verbose=0)
            nll = -np.log(np.clip(P[np.arange(len(P)), yv[i:i + 200000]], 1e-12, 1))
            np.maximum.at(sc, sid[i:i + 200000], nll)
        out.append(sc)
    return out


def autoencoder_scores(n_t, tr, seqs_list, seed):
    keras.utils.set_random_seed(seed)
    X = LL.pad(tr, n_t)
    inp = keras.Input((LL.MAXLEN,), dtype="int32")
    e = keras.layers.Embedding(n_t + 1, 16)(inp)
    z = keras.layers.LSTM(64)(e)
    r = keras.layers.RepeatVector(LL.MAXLEN)(z)
    r = keras.layers.LSTM(64, return_sequences=True)(r)
    o = keras.layers.Dense(n_t + 1, activation="softmax")(r)
    m = keras.Model(inp, o)
    m.compile(keras.optimizers.Adam(1e-3), "sparse_categorical_crossentropy")
    m.fit(X, X, sample_weight=(X > 0).astype("float32"), batch_size=256, epochs=5, verbose=0, shuffle=True)
    out = []
    for seqs in seqs_list:
        Xv = LL.pad(seqs, n_t)
        sc = np.empty(len(Xv))
        for i in range(0, len(Xv), 8192):
            P = m.predict(Xv[i:i + 8192], batch_size=8192, verbose=0)
            x = Xv[i:i + 8192]
            ce = -np.log(np.clip(np.take_along_axis(P, x[..., None], -1)[..., 0], 1e-12, 1))
            mk = x > 0
            sc[i:i + 8192] = (ce * mk).sum(1) / mk.sum(1)
        out.append(sc)
    return out


def metrics(y, s, thr) -> dict:
    pred = s >= thr
    return {"pr_auc": S.pr_auc(y, s), "roc_auc": float(roc_auc_score(y, s)),
            "recall_at_1pct_fpr": S.recall_at_fpr(y, s, 0.01), "f1_at_val_threshold": float(f1_score(y, pred)),
            "test_fpr_at_val_threshold": float(pred[y == 0].mean()), "threshold": float(thr)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--allow-dirty", action="store_true", help="development smoke only; never for E1")
    a = ap.parse_args()
    g = git_state()
    if g["dirty"] and not (a.allow_dirty and SMOKE):
        sys.exit("E1 runs only on a clean, committed tree")
    a.out.parent.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    dev = json.loads((ROOT / "docs" / "engines" / "loghub_dev.json").read_text())
    d = L.load(("train", "val") if SMOKE else ("train", "val", "test"))
    n_t = int(max(e.max() for e in d.events)) + 1
    X, y = L.features(d, n_t), d.label.to_numpy().astype(int)
    tr, va, te = [(d.split_time == s).to_numpy() for s in ("train", "val", "val" if SMOKE else "test")]
    res = {"experiment": "E1", "decides_hypothesis": False, "git": g, "seeds": [SEED + i for i in range(N_SEEDS)],
           "rows": {"train": int(tr.sum()), "val": int(va.sum()), "test": int(te.sum())},
           "anomaly_rate": {"val": float(y[va].mean()), "test": float(y[te].mean())}, "templates": n_t,
           "per_seed": {m: [] for m in MODELS}}
    seen = (X[tr & (y == 0), :n_t] > 0).any(axis=0)
    rule = lambda Z: (Z[:, :n_t][:, ~seen] > 0).any(axis=1).astype(float)  # noqa: E731
    pos_w = float((y[tr] == 0).sum() / max(1, (y[tr] == 1).sum()))
    normal_tr = d[tr & (y == 0)]
    seqs_va, seqs_te = list(d.events[va]), list(d.events[te])
    seed0 = {}
    for k in range(N_SEEDS):
        sd = SEED + k
        sc = {}
        m = XGBClassifier(**dev["xgboost"]["best_params"], scale_pos_weight=pos_w, random_state=sd,
                          n_jobs=2, tree_method="hist").fit(X[tr], y[tr])
        sc["xgboost"] = (m.predict_proba(X[va])[:, 1], m.predict_proba(X[te])[:, 1])
        sc["rule_unseen_template"] = (rule(X[va]), rule(X[te]))
        m = IsolationForest(**dev["isolation_forest"]["best_params"], random_state=sd, n_jobs=2).fit(X[tr & (y == 0)])
        sc["isolation_forest"] = (-m.score_samples(X[va]), -m.score_samples(X[te]))
        trs = list(normal_tr.sample(n=LL.TRAIN_SESSIONS, random_state=sd).events)
        sc["deeplog"] = tuple(deeplog_scores(n_t, trs, [seqs_va, seqs_te], sd))
        sc["lstm_autoencoder"] = tuple(autoencoder_scores(n_t, trs, [seqs_va, seqs_te], sd))
        for name, (sv, st) in sc.items():
            thr = threshold_at_fpr(sv, y[va], 0.01)
            res["per_seed"][name].append({"seed": sd, **metrics(y[te], st, thr)})
            if k == 0:
                seed0[name] = (st, st >= thr)
        print(f"seed {sd} done {round(time.time() - t0)} s", flush=True)
        a.out.write_text(json.dumps(res, indent=1))
    yt = y[te]
    base = [m for m in MODELS if m != "xgboost"]
    dl = {b: S.delong(yt, seed0["xgboost"][0], seed0[b][0]) for b in base}
    ph = S.holm({b: v["p"] for b, v in dl.items()})
    mc = {b: S.mcnemar_exact(seed0["xgboost"][1] == yt.astype(bool), seed0[b][1] == yt.astype(bool)) for b in base}
    pm = S.holm({b: v["p"] for b, v in mc.items()})
    res["delong_xgboost_vs"] = {b: {**dl[b], "p_holm": ph[b]} for b in base}
    res["mcnemar_xgboost_vs"] = {b: {**mc[b], "p_holm": pm[b]} for b in base}
    pr = np.array([[r["pr_auc"] for r in res["per_seed"][m]] for m in MODELS]).T
    res["friedman_nemenyi_pr_auc"] = {"models": MODELS, **S.friedman_nemenyi(pr)}
    res["summary"] = {m: {k: {"mean": float(np.mean([r[k] for r in res["per_seed"][m]])),
                              "sd": float(np.std([r[k] for r in res["per_seed"][m]], ddof=1))}
                          for k in ("pr_auc", "roc_auc", "recall_at_1pct_fpr", "f1_at_val_threshold")}
                      for m in MODELS}
    res["seconds"] = round(time.time() - t0, 1)
    a.out.write_text(json.dumps(res, indent=1))
    print("done", res["seconds"], flush=True)


if __name__ == "__main__":
    main()
