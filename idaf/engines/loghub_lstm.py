"""Integrity engine, sequence models on Loghub HDFS_v1 (build step 9, E1 preparation).

Two LSTM models over a session's template sequence, both trained on normal training sessions only
(unsupervised with respect to the anomaly labels), scored on the validation split:

- DeepLog-style next-template model (Du et al., CCS 2017, from memory, verify before citing):
  2 LSTM layers of 64 units, window h = 10, predicts the next template; a session's score is its
  largest negative log-probability of an observed template. The paper's decision rule (anomaly if
  an observed template is outside the top g = 9 predictions) is reported as one operating point.
- LSTM autoencoder: embedding, LSTM encoder (64), repeated code, LSTM decoder (64), per-step
  softmax; the session's score is its mean reconstruction cross-entropy. Sessions are cut at 64
  templates (the longest 0.1 % lose their tail).

Development only, validation split, one seed, fixed published or default hyperparameters (not
tuned), a seeded sample of normal training sessions (TRAIN_SESSIONS) to fit on CPU. Runs on Keras 3
with the JAX backend because PyTorch from PyPI needs CUDA libraries the cloud container lacks.
Inter-event timing is not used by these two models (the XGBoost and Isolation Forest features do
use it).
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

os.environ.setdefault("KERAS_BACKEND", "jax")
import keras  # noqa: E402
import numpy as np  # noqa: E402

from idaf.engines import loghub as L  # noqa: E402

SEED = 20261215
H = 10
TOP_G = 9
MAXLEN = 64
TRAIN_SESSIONS = 60000


def _data():
    d = L.load()
    n_t = int(max(e.max() for e in d.events)) + 1
    tr = d[(d.split_time == "train") & (d.label == 0)].sample(n=TRAIN_SESSIONS, random_state=SEED)
    va = d[d.split_time == "val"]
    return n_t, list(tr.events), list(va.events), va.label.to_numpy().astype(int)


def windows(seqs, n_t: int):
    """Next-template windows; start padding uses token n_t."""
    X, y, sid = [], [], []
    for k, s in enumerate(seqs):
        p = np.concatenate([np.full(H, n_t), np.asarray(s)])
        for i in range(len(s)):
            X.append(p[i:i + H]); y.append(s[i]); sid.append(k)
    return np.asarray(X, np.int32), np.asarray(y, np.int32), np.asarray(sid)


def deeplog(n_t, tr, va, yva, epochs: int = 3) -> dict:
    keras.utils.set_random_seed(SEED)
    X, y, _ = windows(tr, n_t)
    m = keras.Sequential([keras.Input((H,), dtype="int32"), keras.layers.Embedding(n_t + 1, 16),
                          keras.layers.LSTM(64, return_sequences=True), keras.layers.LSTM(64),
                          keras.layers.Dense(n_t, activation="softmax")])
    m.compile(keras.optimizers.Adam(1e-3), "sparse_categorical_crossentropy")
    t0 = time.time()
    hist = m.fit(X, y, batch_size=1024, epochs=epochs, verbose=0, shuffle=True)
    fit_s = time.time() - t0
    Xv, yv, sid = windows(va, n_t)
    P = m.predict(Xv, batch_size=8192, verbose=0)
    p_obs = P[np.arange(len(yv)), yv]
    rank = (P > p_obs[:, None]).sum(1)                         # 0 = top prediction
    nll = -np.log(np.clip(p_obs, 1e-12, 1))
    score = np.zeros(len(va)); np.maximum.at(score, sid, nll)
    miss = np.zeros(len(va), bool); np.logical_or.at(miss, sid, rank >= TOP_G)
    return {"train_windows": len(y), "epochs": epochs, "final_train_loss": float(hist.history["loss"][-1]),
            "fit_seconds": round(fit_s, 1), "score_max_nll": L.metrics(yva, score),
            "top_g_rule": {"g": TOP_G, "recall": float(miss[yva == 1].mean()),
                           "false_positive_rate": float(miss[yva == 0].mean())}}


def pad(seqs, n_t):
    """Tokens shifted by 1 so 0 is padding; cut at MAXLEN."""
    X = np.zeros((len(seqs), MAXLEN), np.int32)
    for i, s in enumerate(seqs):
        s = np.asarray(s[:MAXLEN]) + 1
        X[i, :len(s)] = s
    return X


def autoencoder(n_t, tr, va, yva, epochs: int = 5) -> dict:
    keras.utils.set_random_seed(SEED)
    X = pad(tr, n_t)
    inp = keras.Input((MAXLEN,), dtype="int32")
    e = keras.layers.Embedding(n_t + 1, 16)(inp)
    z = keras.layers.LSTM(64)(e)
    r = keras.layers.RepeatVector(MAXLEN)(z)
    r = keras.layers.LSTM(64, return_sequences=True)(r)
    out = keras.layers.Dense(n_t + 1, activation="softmax")(r)
    m = keras.Model(inp, out)
    m.compile(keras.optimizers.Adam(1e-3), "sparse_categorical_crossentropy")
    w = (X > 0).astype("float32")                               # ignore padding in the loss
    t0 = time.time()
    hist = m.fit(X, X, sample_weight=w, batch_size=256, epochs=epochs, verbose=0, shuffle=True)
    fit_s = time.time() - t0
    Xv = pad(va, n_t)
    score = np.empty(len(Xv))
    for i in range(0, len(Xv), 8192):
        P = m.predict(Xv[i:i + 8192], batch_size=8192, verbose=0)
        x = Xv[i:i + 8192]
        ce = -np.log(np.clip(np.take_along_axis(P, x[..., None], -1)[..., 0], 1e-12, 1))
        mk = x > 0
        score[i:i + 8192] = (ce * mk).sum(1) / mk.sum(1)
    return {"epochs": epochs, "maxlen": MAXLEN, "final_train_loss": float(hist.history["loss"][-1]),
            "fit_seconds": round(fit_s, 1), "score_mean_reconstruction_ce": L.metrics(yva, score)}


def run(out: Path | None = None) -> dict:
    n_t, tr, va, yva = _data()
    res = {"note": "validation split only (time split); development figures, not E1 results; one seed, not tuned",
           "train_sessions_normal_sample": len(tr), "val_sessions": len(va), "backend": keras.backend.backend()}
    res["deeplog"] = deeplog(n_t, tr, va, yva)
    if out:
        out.write_text(json.dumps(res, indent=1))
    res["lstm_autoencoder"] = autoencoder(n_t, tr, va, yva)
    if out:
        out.write_text(json.dumps(res, indent=1))
    return res
