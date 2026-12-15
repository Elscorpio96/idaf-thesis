"""Statistical tests and metrics of the frozen analysis plan (docs/analysis_plan.md).

Every hypothesis test in the article goes through this module, so the tests cannot change after the
test data is seen. Each function states the definition it implements. Inputs are plain arrays;
nothing here reads data files.

Paired comparisons use an exact sign-flip (permutation) version of the Wilcoxon signed-rank test:
with n = 12 pairs there are 4,096 sign assignments, so the exact null distribution is enumerated,
and ties keep average ranks (zero differences are dropped, Wilcoxon's convention). Without ties
this equals scipy's exact Wilcoxon p-value (checked in tests/test_analysis_stats.py).
"""
from __future__ import annotations

from itertools import product

import numpy as np
from scipy import stats
from sklearn.metrics import average_precision_score, roc_curve

ALPHA = 0.05
N_BOOT = 10_000
SEED = 20261215


# ---------------------------------------------------------------------------- paired tests
def _signed_rank_stat(d: np.ndarray) -> tuple[float, np.ndarray]:
    ranks = stats.rankdata(np.abs(d))            # average ranks for ties
    return float(ranks[d > 0].sum()), ranks


def wilcoxon_exact(idaf, base, higher_is_better: bool = True) -> dict:
    """One-sided exact signed-rank test that IDAF is better than the baseline on paired units.

    d_i = idaf_i - base_i (or base_i - idaf_i when lower is better), zeros dropped.
    H0: d symmetric about 0; H1: shifted above 0. p = P(W+ >= observed) over all 2^n sign flips."""
    idaf, base = np.asarray(idaf, float), np.asarray(base, float)
    d = idaf - base if higher_is_better else base - idaf
    d = d[d != 0]
    n = len(d)
    if n == 0:
        return {"n": 0, "w_plus": 0.0, "p": 1.0}
    w, ranks = _signed_rank_stat(d)
    if n > 20:                                     # 2^20 is enough for this design (12 pairs)
        raise ValueError("exact enumeration limited to 20 non-zero pairs")
    signs = np.array(list(product([0, 1], repeat=n)), dtype=float)
    null = signs @ ranks
    p = float(np.mean(null >= w - 1e-9))
    return {"n": n, "w_plus": w, "p": p}


def rank_biserial(idaf, base, higher_is_better: bool = True) -> float:
    """Matched-pairs rank-biserial correlation r = (W+ - W-) / (W+ + W-), in [-1, 1]; > 0 favours IDAF."""
    d = np.asarray(idaf, float) - np.asarray(base, float)
    if not higher_is_better:
        d = -d
    d = d[d != 0]
    if len(d) == 0:
        return 0.0
    ranks = stats.rankdata(np.abs(d))
    wp, wm = ranks[d > 0].sum(), ranks[d < 0].sum()
    return float((wp - wm) / (wp + wm))


def bootstrap_ci(fn, *arrays, n_boot: int = N_BOOT, seed: int = SEED, level: float = 0.95) -> tuple[float, float]:
    """Percentile bootstrap CI of fn(*arrays), resampling the paired units (rows) together."""
    rng = np.random.default_rng(seed)
    arrays = [np.asarray(a, float) for a in arrays]
    n = len(arrays[0])
    vals = np.array([fn(*[a[idx] for a in arrays]) for idx in rng.integers(0, n, size=(n_boot, n))])
    lo, hi = np.percentile(vals, [100 * (1 - level) / 2, 100 * (1 + level) / 2])
    return float(lo), float(hi)


def holm(pvals: dict[str, float]) -> dict[str, float]:
    """Holm-Bonferroni adjusted p-values (step-down, monotone, capped at 1)."""
    keys = sorted(pvals, key=pvals.get)
    m, out, run = len(keys), {}, 0.0
    for i, k in enumerate(keys):
        run = max(run, min(1.0, (m - i) * pvals[k]))
        out[k] = run
    return out


def compare_paired(idaf, baselines: dict[str, np.ndarray], higher_is_better: bool = True) -> dict:
    """The plan's rule for one hypothesis: IDAF vs each baseline on the same paired units.

    Supported against a baseline when the Holm-adjusted p < 0.05 and the bootstrap 95% CI of the
    median paired difference excludes zero in IDAF's favour."""
    idaf = np.asarray(idaf, float)
    raw, out = {}, {}
    for name, base in baselines.items():
        base = np.asarray(base, float)
        t = wilcoxon_exact(idaf, base, higher_is_better)
        raw[name] = t["p"]
        sign = 1 if higher_is_better else -1
        diff = sign * (idaf - base)
        out[name] = {"n": len(idaf), "n_nonzero": t["n"], "w_plus": t["w_plus"], "p": t["p"],
                     "median_diff": float(np.median(diff)),
                     "median_diff_ci": bootstrap_ci(lambda a, b: np.median(sign * (a - b)), idaf, base),
                     "rank_biserial": rank_biserial(idaf, base, higher_is_better)}
    adj = holm(raw)
    for name in out:
        out[name]["p_holm"] = adj[name]
        out[name]["supported"] = bool(adj[name] < ALPHA and out[name]["median_diff_ci"][0] > 0)
    return out


def noninferiority(idaf_minutes, base_minutes, margin: float = 0.05) -> dict:
    """H3 unavailability: IDAF is non-inferior if its minutes exceed the baseline's by less than
    `margin` (5 % of the baseline's minutes). d_i = idaf_i - (1 + margin) * base_i; one-sided exact
    signed-rank test of H1: d shifted below 0. Effect: total-minutes ratio with bootstrap CI."""
    a, b = np.asarray(idaf_minutes, float), np.asarray(base_minutes, float)
    t = wilcoxon_exact((1 + margin) * b, a, higher_is_better=True)
    ratio = float(a.sum() / b.sum()) if b.sum() > 0 else float("nan")
    ci = bootstrap_ci(lambda x, y: x.sum() / y.sum() if y.sum() > 0 else np.nan, a, b)
    return {"p": t["p"], "ratio": ratio, "ratio_ci": ci, "margin": margin,
            "non_inferior": bool(t["p"] < ALPHA)}


def mcnemar_exact(idaf_correct, base_correct, alternative: str = "greater") -> dict:
    """Exact McNemar test on the same items: b = IDAF right and baseline wrong, c = the reverse.
    alternative 'greater': IDAF is right more often (binomial test of b out of b + c at 0.5)."""
    x, y = np.asarray(idaf_correct, bool), np.asarray(base_correct, bool)
    b, c = int(np.sum(x & ~y)), int(np.sum(~x & y))
    p = 1.0 if b + c == 0 else float(stats.binomtest(b, b + c, 0.5, alternative=alternative).pvalue)
    odds = float("inf") if c == 0 else b / c
    return {"b": b, "c": c, "p": p, "odds_ratio": odds}


# ---------------------------------------------------------------------------- AUC comparisons
def delong(y, s1, s2) -> dict:
    """DeLong test for two correlated ROC-AUCs on the same items (fast midrank form).
    Two-sided p-value; auc_diff = AUC(s1) - AUC(s2)."""
    y = np.asarray(y).astype(bool)
    pos, neg = np.where(y)[0], np.where(~y)[0]
    m, n = len(pos), len(neg)
    aucs, v10, v01 = [], [], []
    for s in (np.asarray(s1, float), np.asarray(s2, float)):
        x, z = s[pos], s[neg]
        tx, tz = stats.rankdata(x), stats.rankdata(z)
        txz = stats.rankdata(np.concatenate([x, z]))
        auc = (txz[:m].sum() - m * (m + 1) / 2) / (m * n)
        aucs.append(auc)
        v10.append((txz[:m] - tx) / n)
        v01.append(1 - (txz[m:] - tz) / m)
    s10, s01 = np.cov(np.vstack(v10)), np.cov(np.vstack(v01))
    cov = s10 / m + s01 / n
    var = cov[0, 0] + cov[1, 1] - 2 * cov[0, 1]
    diff = aucs[0] - aucs[1]
    z = diff / np.sqrt(var) if var > 0 else 0.0
    half = stats.norm.ppf(0.975) * np.sqrt(max(var, 0))
    return {"auc1": float(aucs[0]), "auc2": float(aucs[1]), "auc_diff": float(diff),
            "ci": (float(diff - half), float(diff + half)), "z": float(z),
            "p": float(2 * stats.norm.sf(abs(z)))}


def friedman_nemenyi(scores: np.ndarray, higher_is_better: bool = True, alpha: float = ALPHA) -> dict:
    """Friedman test over N datasets/seeds (rows) x k models (columns), then the Nemenyi critical
    difference CD = q_alpha * sqrt(k (k + 1) / (6 N)), q_alpha from the studentized range / sqrt(2)."""
    s = np.asarray(scores, float)
    n, k = s.shape
    ranks = np.vstack([stats.rankdata(-r if higher_is_better else r) for r in s])
    avg = ranks.mean(axis=0)
    chi = stats.friedmanchisquare(*s.T)
    q = stats.studentized_range.ppf(1 - alpha, k, np.inf) / np.sqrt(2)
    cd = q * np.sqrt(k * (k + 1) / (6 * n))
    return {"friedman_stat": float(chi.statistic), "p": float(chi.pvalue), "avg_ranks": avg.tolist(),
            "q_alpha": float(q), "cd": float(cd)}


# ---------------------------------------------------------------------------- metrics
def pr_auc(y, score) -> float:
    """PR-AUC as average precision (sklearn), the plan's primary detection metric."""
    y = np.asarray(y)
    return float(average_precision_score(y, score)) if y.any() else float("nan")


def fpr_at_recall(y, score, recall: float = 0.9) -> float:
    """False positive rate at the first threshold whose recall reaches `recall` on this item set."""
    fpr, tpr, _ = roc_curve(np.asarray(y), np.asarray(score, float))
    return float(fpr[np.argmax(tpr >= recall - 1e-12)])


def recall_at_fpr(y, score, fpr_max: float = 0.01) -> float:
    fpr, tpr, _ = roc_curve(np.asarray(y), np.asarray(score, float))
    ok = fpr <= fpr_max + 1e-12
    return float(tpr[ok].max()) if ok.any() else 0.0


def time_to_detect(incident_start_s: float, alert_times_s, window_end_s: float, censor_s: float) -> dict:
    """Seconds from incident start to the first alert inside [start, window_end]. An incident with no
    such alert is censored: its time is `censor_s - start` (run end), and detected = False."""
    a = [t for t in alert_times_s if incident_start_s <= t <= window_end_s]
    if a:
        return {"detected": True, "ttd_s": float(min(a) - incident_start_s)}
    return {"detected": False, "ttd_s": float(censor_s - incident_start_s)}


def block_bootstrap_ci(y, score, metric=pr_auc, block_len: int = 30, n_boot: int = 1000,
                       seed: int = SEED, level: float = 0.95) -> tuple[float, float]:
    """Moving-block bootstrap CI for a metric on time-ordered items (rows already in time order)."""
    y, score = np.asarray(y), np.asarray(score, float)
    n = len(y)
    rng = np.random.default_rng(seed)
    nb = int(np.ceil(n / block_len))
    vals = []
    for _ in range(n_boot):
        starts = rng.integers(0, max(1, n - block_len + 1), size=nb)
        idx = np.concatenate([np.arange(s, min(n, s + block_len)) for s in starts])[:n]
        if y[idx].any() and not y[idx].all():
            vals.append(metric(y[idx], score[idx]))
    lo, hi = np.percentile(vals, [100 * (1 - level) / 2, 100 * (1 + level) / 2])
    return float(lo), float(hi)
