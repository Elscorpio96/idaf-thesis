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
