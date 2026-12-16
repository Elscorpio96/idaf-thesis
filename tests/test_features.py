import numpy as np

from idaf.features.idaf_tb import _count_in, _mismatch


def test_count_in_uses_past_only():
    t = np.array([10.0, 50.0, 70.0])
    assert _count_in(t, np.array([60.0, 70.0, 400.0]), 300).tolist() == [2, 3, 0]


def test_mismatch_ignores_stale_scans():
    t = np.array([0.0, 30.0, 60.0])
    scans = [("dn1", t, np.array(["a", "a", "a"], dtype=object)),
             ("dn2", t, np.array(["a", "b", "b"], dtype=object)),
             ("dn3", t[:1], np.array(["c"], dtype=object))]          # removed after the first scan
    assert _mismatch(scans, np.array([0.0, 30.0, 200.0])).tolist() == [1, 2, 0]   # at 30 s dn3 is still fresh (75 s rule)
