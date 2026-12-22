"""Feature builders of the step-9 engines: shapes and no look-ahead."""
import numpy as np
import pandas as pd

from idaf.engines import alibaba, loghub


def test_loghub_features_counts_and_timing():
    d = pd.DataFrame({"events": [np.array([0, 1, 1, 2]), np.array([3])],
                      "dt_s": [np.array([0, 2, 0, 5]), np.array([0])]})
    X = loghub.features(d, 4)
    assert X.shape == (2, 8)
    assert X[0, :4].tolist() == [1, 2, 1, 0] and X[0, 4] == 4 and X[0, 5] == 7 and X[0, 7] == 5
    assert X[1, 3] == 1 and X[1, 4] == 1


def test_alibaba_rows_use_only_the_past_and_one_day_back():
    s = np.arange(8640, dtype=float)               # value = minute, so every feature is checkable
    origins = np.array([7200, 8000])
    X, y = alibaba.rows(s, origins, h=30)
    assert y.tolist() == [7230, 8030]
    cur = X[:, 0]
    assert cur.tolist() == [7200, 8000]
    lags = cur[:, None] + X[:, 1:len(alibaba.LAGS)]
    assert (lags <= origins[:, None]).all()        # no lag reaches past the forecast origin
    seasonal = cur + X[:, len(alibaba.LAGS) + 3]
    assert seasonal.tolist() == [7230 - 1440, 8030 - 1440]


def test_calibration_crossfit_improves_miscalibrated_scores():
    import numpy as np
    from idaf.engines import calibration as C
    rng = np.random.default_rng(0)
    n = 20000
    p_true = rng.uniform(0, 0.2, n)
    y = (rng.uniform(size=n) < p_true).astype(int)
    raw = np.sqrt(p_true)                                   # monotone but miscalibrated
    fold = C.group_fold(np.arange(n), 1)
    r = C.report(raw, y, fold)
    assert r["platt"]["ece_10_equal_mass"] < r["raw"]["ece_10_equal_mass"]
    assert r["isotonic"]["brier"] < r["raw"]["brier"]
    assert abs(C.ece(y, p_true) ) < 0.01
    w = np.where(y == 1, 1.0, 10.0)                         # weights shift the base rate
    assert C.scores(y, p_true, w)["base_rate"] < y.mean()
    assert set(np.unique(fold)) == {0, 1}


def test_deeplog_windows_pad_start():
    import numpy as np
    from idaf.engines.loghub_lstm import H, windows, pad
    X, y, sid = windows([np.array([3, 4, 5])], n_t=7)
    assert X.shape == (3, H) and list(y) == [3, 4, 5] and list(sid) == [0, 0, 0]
    assert (X[0] == 7).all() and X[2, -2:].tolist() == [3, 4]
    P = pad([np.array([0, 1])], n_t=7)
    assert P[0, :3].tolist() == [1, 2, 0]


def test_add_relative_compares_each_node_with_the_other_up_nodes():
    import numpy as np
    import pandas as pd
    from idaf.engines.idaf_tb import REL_COLS, add_relative
    rows = []
    for n, hb, up in (("dn1", 1.0, 1), ("dn2", 1.0, 1), ("dn3", 50.0, 1), ("dn4", 999.0, 0)):
        r = {c: 1.0 for c in REL_COLS}
        r.update(run_id="r", window_start_s=60, node=n, up=up, jmx_HeartbeatsAvgTime=hb)
        rows.append(r)
    out = add_relative(pd.DataFrame(rows)).set_index("node")["rel_jmx_HeartbeatsAvgTime"]
    assert out["dn3"] > 3 and out["dn1"] < 0            # the slow node stands out
    assert np.isclose(out["dn4"], np.log1p(999) - np.mean(np.log1p([1, 1, 50])))   # down node: vs all up
    assert (add_relative(pd.DataFrame(rows[:1])).filter(like="rel_") == 0).all().all()  # alone: 0
