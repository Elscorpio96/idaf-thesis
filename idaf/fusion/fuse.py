"""Risk fusion for IDAF (build step 11): R(b) = alpha * I(b) + beta * A(b) + gamma * I(b) * A(b).

I(b) and A(b) are calibrated probabilities from the integrity and availability engines (isotonic,
idaf/engines/calibration.py). The weights are fitted on validation runs only, by logistic
regression of the H1 label on (I, A, I*A); the linear part gives R(b), and the logistic link makes
R a probability without changing its ranking. gamma = 0 (no interaction term) is one of the H1
baselines; the OR of the two engines' separate alerts is another (analysis plan, H1).

Alert thresholds are fixed on validation runs as well: the smallest threshold whose false positive
rate on validation block-windows is at most ALERT_FPR [development choice, logged with the fitted
weights before any test run is opened].
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np
from sklearn.linear_model import LogisticRegression

ALERT_FPR = 0.01


@dataclass
class Fusion:
    alpha: float
    beta: float
    gamma: float
    bias: float

    def linear(self, i, a):
        i, a = np.asarray(i, float), np.asarray(a, float)
        return self.alpha * i + self.beta * a + self.gamma * i * a

    def prob(self, i, a):
        return 1 / (1 + np.exp(-(self.bias + self.linear(i, a))))

    def save(self, path: Path, **extra) -> None:
        Path(path).write_text(json.dumps({**asdict(self), **extra}, indent=1))

    @classmethod
    def load(cls, path: Path) -> "Fusion":
        d = json.loads(Path(path).read_text())
        return cls(d["alpha"], d["beta"], d["gamma"], d["bias"])


def fit(i, a, y, interaction: bool = True, sample_weight=None) -> Fusion:
    i, a, y = np.asarray(i, float), np.asarray(a, float), np.asarray(y, int)
    X = np.column_stack([i, a, i * a]) if interaction else np.column_stack([i, a])
    lr = LogisticRegression(C=1e4, max_iter=2000).fit(X, y, sample_weight=sample_weight)
    c = lr.coef_[0]
    return Fusion(float(c[0]), float(c[1]), float(c[2]) if interaction else 0.0, float(lr.intercept_[0]))


def threshold_at_fpr(score, y, fpr: float = ALERT_FPR) -> float:
    """Smallest threshold t with FPR(score >= t) <= fpr on these items."""
    s0 = np.sort(np.asarray(score, float)[np.asarray(y) == 0])[::-1]
    k = int(np.floor(fpr * len(s0)))                  # negatives allowed at or above t
    if k >= len(s0):
        return float(s0[-1])
    return float(np.nextafter(s0[k], np.inf))


def or_alert(i, a, t_i: float, t_a: float) -> np.ndarray:
    """OR baseline: 1 if either engine's own alert fires."""
    return ((np.asarray(i, float) >= t_i) | (np.asarray(a, float) >= t_a)).astype(float)
