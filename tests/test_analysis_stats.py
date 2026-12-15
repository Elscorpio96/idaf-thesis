"""Checks of the frozen analysis plan's statistics (idaf/analysis/stats.py) against scipy and
hand-computed values."""
import numpy as np
import pytest
from scipy import stats
from sklearn.metrics import roc_auc_score

from idaf.analysis import stats as S


def test_exact_wilcoxon_matches_scipy_without_ties():
    rng = np.random.default_rng(1)
    for _ in range(20):
        a = rng.normal(0.3, 1, 12)
        b = rng.normal(0, 1, 12)
        ours = S.wilcoxon_exact(a, b)["p"]
        ref = stats.wilcoxon(a, b, alternative="greater", method="exact").pvalue
        assert ours == pytest.approx(ref, abs=1e-12)


def test_wilcoxon_floor_with_five_pairs_and_twelve_pairs():
    # all differences favour IDAF: p = 1 / 2^n, the floor the methodology cites
    assert S.wilcoxon_exact([2, 3, 4, 5, 6], [1, 1, 1, 1, 1])["p"] == pytest.approx(1 / 32)
    assert S.wilcoxon_exact(np.arange(12) + 2, np.ones(12))["p"] == pytest.approx(1 / 4096)


def test_lower_is_better_direction():
    idaf, base = np.array([1, 2, 1, 0, 1, 2.0]), np.array([5, 6, 4, 3, 5, 7.0])
    assert S.wilcoxon_exact(idaf, base, higher_is_better=False)["p"] == pytest.approx(1 / 64)
    assert S.rank_biserial(idaf, base, higher_is_better=False) == 1.0


def test_holm():
    adj = S.holm({"a": 0.01, "b": 0.04, "c": 0.03})
    assert adj == pytest.approx({"a": 0.03, "c": 0.06, "b": 0.06})


def test_compare_paired_decision_rule():
    rng = np.random.default_rng(2)
    base = rng.uniform(0.2, 0.4, 12)
    idaf = base + np.array([0.01, -0.01] * 6)          # no better than base on average
    res = S.compare_paired(idaf, {"same": base, "worse": base - 0.05})
    assert res["worse"]["supported"] and not res["same"]["supported"]
    assert res["worse"]["p_holm"] == pytest.approx(2 / 4096)


def test_noninferiority():
    base = np.full(12, 100.0)
    assert S.noninferiority(base * 1.01, base)["non_inferior"]       # 1 % more: inside the 5 % margin
    assert not S.noninferiority(base * 1.10, base)["non_inferior"]   # 10 % more: outside


def test_mcnemar_exact():
    x = np.array([1] * 10 + [0] * 2 + [1] * 50, bool)
    y = np.array([0] * 10 + [1] * 2 + [1] * 50, bool)
    r = S.mcnemar_exact(x, y)
    assert (r["b"], r["c"]) == (10, 2)
    assert r["p"] == pytest.approx(stats.binomtest(10, 12, 0.5, alternative="greater").pvalue)


def test_delong_aucs_and_symmetry():
    rng = np.random.default_rng(3)
    y = rng.integers(0, 2, 400)
    s1 = y + rng.normal(0, 0.8, 400)
    s2 = y + rng.normal(0, 1.5, 400)
    r = S.delong(y, s1, s2)
    assert r["auc1"] == pytest.approx(roc_auc_score(y, s1))
    assert r["auc2"] == pytest.approx(roc_auc_score(y, s2))
    assert r["p"] < 0.05 and r["auc_diff"] > 0
    assert S.delong(y, s1, s1)["p"] == pytest.approx(1.0)


def test_friedman_nemenyi_cd():
    rng = np.random.default_rng(4)
    s = rng.uniform(size=(10, 4)) + np.array([0.3, 0.2, 0.1, 0])
    r = S.friedman_nemenyi(s)
    q = stats.studentized_range.ppf(0.95, 4, np.inf) / np.sqrt(2)
    assert r["cd"] == pytest.approx(q * np.sqrt(4 * 5 / 60))
    assert len(r["avg_ranks"]) == 4


def test_metrics():
    y = np.array([0, 0, 1, 1, 0, 1])
    s = np.array([0.1, 0.4, 0.35, 0.8, 0.2, 0.9])
    assert S.fpr_at_recall(y, s, 1.0) == pytest.approx(1 / 3)
    assert S.recall_at_fpr(y, s, 0.0) == pytest.approx(2 / 3)
    assert S.time_to_detect(100, [90, 130, 150], 400, 7200) == {"detected": True, "ttd_s": 30.0}
    assert S.time_to_detect(100, [500], 400, 7200) == {"detected": False, "ttd_s": 7100.0}
    lo, hi = S.block_bootstrap_ci(np.tile(y, 50), np.tile(s, 50), block_len=6, n_boot=200)
    assert lo <= S.pr_auc(y, s) <= hi
