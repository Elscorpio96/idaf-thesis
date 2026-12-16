import numpy as np

from idaf.fusion.fuse import fit, or_alert, threshold_at_fpr


def test_fit_recovers_interaction_sign_and_ranks():
    rng = np.random.default_rng(0)
    i, a = rng.uniform(size=20000), rng.uniform(size=20000)
    z = -4 + 1.0 * i + 1.0 * a + 4.0 * i * a
    y = (rng.uniform(size=len(z)) < 1 / (1 + np.exp(-z))).astype(int)
    f = fit(i, a, y)
    assert f.gamma > 2 and abs(f.alpha - 1) < 0.8
    g = fit(i, a, y, interaction=False)
    assert g.gamma == 0.0
    p = f.prob(i, a)
    assert np.all((p > 0) & (p < 1))


def test_threshold_and_or():
    y = np.array([0] * 100 + [1] * 10)
    s = np.r_[np.linspace(0, 1, 100), np.ones(10) * 2]
    t = threshold_at_fpr(s, y, 0.05)
    assert ((s >= t) & (y == 0)).sum() <= 5 and ((s >= t) & (y == 1)).sum() == 10
    assert or_alert([0.1, 0.9], [0.9, 0.1], 0.5, 0.5).tolist() == [1.0, 1.0]
    assert or_alert([0.1], [0.1], 0.5, 0.5).tolist() == [0.0]
