import time
from types import SimpleNamespace

from idaf.service.policy import BOOST, NORMAL, RESTORE_S, Policy
from idaf_data.idaf_tb.lifecycle import Timeline


def _scorer():
    tl = Timeline()
    for b, p in (("blk_1", "/data/u01/a.csv"), ("blk_2", "/data/u01/b.csv")):
        tl.feed(0.0, "allocate", (b, p))
        for n in ("dn1", "dn2", "dn3"):
            tl.feed(0.1, "stored", (b, n))
    up = {"dn1": 1, "dn2": 1, "dn3": 1}
    st = SimpleNamespace(tl=tl, up=up, node_vector=lambda n, t: {"up": up[n], "log_hb_fail_5m": 0})
    return SimpleNamespace(state=st, thr={"I": 0.5}, node_thr=0.3, node=object(),
                           node_latest={}, latest={"blk_1": {"I": 0.1, "t_s": 0}, "blk_2": {"I": 0.9, "t_s": 0}})


def _run(name):
    sc, done, log = _scorer(), [], []
    pol = Policy(name, sc, lambda p, f: done.append((p, f)), log.append)
    sc.node_latest["dn1"] = 0.8
    pol.step(10.0)
    sc.state.up["dn1"] = 0                     # the at-risk node goes down
    pol.step(16.0)
    sc.node_latest["dn1"] = 0.0
    pol.step(20.0)
    pol.step(20.0 + RESTORE_S)
    pol.close()
    # decisions, in order (the worker may coalesce a boost and its restore queued together)
    return [(d["path"], d["factor"]) for d in log if d["event"] == "setrep"], log


def test_checksum_only_boosts_all_files_then_restores():
    done, _ = _run("checksum_only")
    assert ("/data/u01/a.csv", BOOST) in done and ("/data/u01/b.csv", BOOST) in done
    assert ("/data/u01/a.csv", NORMAL) in done and ("/data/u01/b.csv", NORMAL) in done


def test_idaf_holds_suspect_file():
    done, log = _run("idaf")
    assert ("/data/u01/a.csv", BOOST) in done
    assert ("/data/u01/b.csv", 2) in done
    assert not any(p == "/data/u01/b.csv" and f == BOOST for p, f in done)
    assert any(e.get("reason", "").startswith("hold") for e in log)


def test_reactive_does_nothing():
    done, log = _run("reactive")
    assert done == [] and log == []


def test_scorer_edge_compares_float32_scores_in_float64():
    import numpy as np
    from idaf.service.scorer import Scorer
    s = np.float32(0.14634146)                     # an isotonic plateau value
    thr = float(np.nextafter(float(s), np.inf))    # validation threshold sits just above it
    sc = SimpleNamespace(armed={})
    assert not Scorer._edge(sc, ("node", "dn1"), s, thr)
    assert Scorer._edge(sc, ("node", "dn1"), np.float32(0.2), thr)


def test_queued_decisions_are_applied_in_one_call_per_factor():
    import threading
    sc, calls, log = _scorer(), [], []
    gate = threading.Event()

    def many(paths, f):
        gate.wait(5)
        calls.append((sorted(paths), f))
    pol = Policy("checksum_only", sc, lambda p, f: None, log.append, execute_many=many)
    sc.node_latest["dn1"] = 0.8
    pol.step(10.0)            # two files boosted while the worker is blocked on nothing yet
    gate.set()
    pol.close()
    assert calls == [(["/data/u01/a.csv", "/data/u01/b.csv"], BOOST)]
    assert any(d["event"] == "applied" and d["n_paths"] == 2 for d in log)


def test_idaf_lowers_a_held_file_only_once_its_node_is_down():
    sc, log = _scorer(), []
    pol = Policy("idaf", sc, lambda p, f: None, log.append)
    sc.node_latest["dn1"] = 0.8
    pol.step(10.0)
    pol.step(30.0)
    held = [d for d in log if d.get("path") == "/data/u01/b.csv"]
    assert [d["event"] for d in held] == ["hold"]          # not boosted, factor untouched while dn1 is up
    sc.state.up["dn1"] = 0
    pol.step(40.0)
    pol.close()
    assert [(d["path"], d["factor"]) for d in log if d["event"] == "setrep" and d["path"].endswith("b.csv")] \
        == [("/data/u01/b.csv", 2)]                        # 2 replicas outside dn1, never below HOLD_MIN


def test_idaf_never_holds_below_two():
    sc, log = _scorer(), []
    sc.state.tl.feed(1.0, "bad", ("blk_2", "dn2"))          # blk_2 only on dn1 and dn3 now
    pol = Policy("idaf", sc, lambda p, f: None, log.append)
    sc.node_latest["dn1"] = 0.8
    pol.step(10.0)
    sc.state.up["dn1"] = 0
    pol.step(20.0)
    pol.close()
    assert [d["factor"] for d in log if d["event"] == "setrep" and d["path"].endswith("b.csv")] == [2]  # 1 outside -> 2


def test_renamed_files_are_acted_on_under_their_current_name():
    sc, log = _scorer(), []
    sc.state.tl.feed(1.0, "rename", ("/data/u01/a.csv", "/data/u01/archive/a.csv"))
    pol = Policy("checksum_only", sc, lambda p, f: None, log.append)
    sc.node_latest["dn1"] = 0.8
    pol.step(10.0)
    pol.close()
    paths = {d["path"] for d in log if d["event"] == "setrep"}
    assert "/data/u01/archive/a.csv" in paths and "/data/u01/a.csv" not in paths
