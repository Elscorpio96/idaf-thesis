"""Probability calibration for the engine scores (build step 9; feeds I(b) and A(b) in step 11).

Fusion R(b) = a*I + b*A + c*I*A needs I and A on a probability scale, but the engines' raw scores
are not probabilities: XGBoost is trained with scale_pos_weight on negative-subsampled data, and
Isolation Forest gives an anomaly score. A calibrator maps a score to P(y = 1).

Development check only (validation data): the calibrator is cross-fitted inside the validation
split, two folds split by group (drive serial or session), fitted on one fold and scored on the
other, so no calibrated probability is scored on the rows that fitted it. Subsampled negatives
are weighted by 1 / sampling fraction so the probabilities refer to the full population.

Metrics, all weighted: Brier score, Brier skill score against the constant base rate, log loss, and
expected calibration error (ECE) over 10 equal-mass bins of the predicted probability [development
choice: equal-mass because positives are rare, so equal-width bins above 0.1 are nearly empty].
"""
from __future__ import annotations

import numpy as np
from sklearn.isotonic import IsotonicRegression
from sklearn.linear_model import LogisticRegression

EPS = 1e-7


def _w(y, w):
    return np.ones(len(y)) if w is None else np.asarray(w, float)


def brier(y, p, w=None) -> float:
    w = _w(y, w)
    return float(np.sum(w * (p - y) ** 2) / w.sum())


def log_loss(y, p, w=None) -> float:
    w = _w(y, w)
    p = np.clip(p, EPS, 1 - EPS)
    return float(-np.sum(w * (y * np.log(p) + (1 - y) * np.log(1 - p))) / w.sum())


def ece(y, p, w=None, bins: int = 10) -> float:
    """Weighted ECE over equal-mass bins: sum over bins of (bin weight share) x |mean p - mean y|."""
    w = _w(y, w)
    o = np.argsort(p, kind="stable")
    cw = np.cumsum(w[o]) / w.sum()
    b = np.minimum((cw * bins).astype(int), bins - 1)           # bin of each sorted row
    out = 0.0
    for k in range(bins):
        s = o[b == k]
        if len(s):
            ws = w[s]
            out += ws.sum() / w.sum() * abs(np.sum(ws * p[s]) / ws.sum() - np.sum(ws * y[s]) / ws.sum())
    return float(out)


def scores(y, p, w=None) -> dict:
    w = _w(y, w)
    base = np.sum(w * y) / w.sum()
    b0 = brier(y, np.full(len(y), base), w)
    b = brier(y, p, w)
    return {"brier": b, "brier_skill": float(1 - b / b0) if b0 > 0 else float("nan"),
            "log_loss": log_loss(y, p, w), "ece_10_equal_mass": ece(y, p, w), "mean_p": float(np.sum(w * p) / w.sum()),
            "base_rate": float(base)}


def _logit(s):
    s = np.clip(s, EPS, 1 - EPS)
    return np.log(s / (1 - s))


def fit(method: str, s, y, w=None, prob_input: bool = True):
    """Return a function score -> probability. method: 'platt' (logistic on the logit of a
    probability score, or on the raw score) or 'isotonic'."""
    w = _w(y, w)
    if method == "platt":
        x = (_logit(s) if prob_input else np.asarray(s, float)).reshape(-1, 1)
        lr = LogisticRegression(C=1e6, max_iter=1000).fit(x, y, sample_weight=w)
        return lambda t: lr.predict_proba((_logit(t) if prob_input else np.asarray(t, float)).reshape(-1, 1))[:, 1]
    if method == "isotonic":
        iso = IsotonicRegression(out_of_bounds="clip", y_min=0, y_max=1).fit(s, y, sample_weight=w)
        return lambda t: iso.predict(t)
    raise ValueError(method)


def crossfit(method: str, s, y, fold, w=None, prob_input: bool = True) -> np.ndarray:
    """Two-fold cross-fitted calibrated probabilities; fold is a 0/1 array (by group)."""
    s, y, fold = np.asarray(s, float), np.asarray(y, int), np.asarray(fold, int)
    w = _w(y, w)
    p = np.empty(len(y))
    for k in (0, 1):
        a, b = fold != k, fold == k
        p[b] = fit(method, s[a], y[a], w[a], prob_input)(s[b])
    return p


def report(s, y, fold, w=None, prob_input: bool = True) -> dict:
    """Raw (if the score is a probability), Platt and isotonic, all on the same rows."""
    s, y = np.asarray(s, float), np.asarray(y, int)
    r = {"raw": scores(y, s, w)} if prob_input else {}
    for m in ("platt", "isotonic"):
        r[m] = scores(y, crossfit(m, s, y, fold, w, prob_input), w)
    return r


def group_fold(ids, seed: int) -> np.ndarray:
    """Deterministic 0/1 fold per group id (stable across runs and platforms)."""
    import hashlib
    u, inv = np.unique(np.asarray(ids).astype(str), return_inverse=True)
    f = np.array([int(hashlib.sha256(f"{seed}:{x}".encode()).hexdigest()[:8], 16) & 1 for x in u])
    return f[inv]
