import numpy as np

from idaf.service.live import LiveState, Series

META = {"t0_epoch": 1000.0, "ip_to_node": {"172.30.0.2": "namenode", "172.30.0.11": "dn1",
                                           "172.30.0.12": "dn2", "172.30.0.13": "dn3"}}


def _nn(t, msg):
    import datetime as dt
    ts = dt.datetime.fromtimestamp(1000.0 + t, dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S,%f")[:23]
    return {"t_s": t, "node": "namenode", "line": f"{ts} INFO  x - {msg}", "level": "INFO"}


def test_series_asof_and_count():
    s = Series()
    for t in (1.0, 2.0, 5.0):
        s.add(t, {"v": t})
    assert s.asof(4.9)["v"] == 2.0 and s.asof(0.5) is None and s.asof(5.0, 1)["v"] == 2.0
    assert s.count(1.0, 5.0) == 2


def test_live_block_features():
    st = LiveState(META)
    st.ingest("dnlog", _nn(1.0, "BLOCK* allocate blk_1_1001, replicas=172.30.0.11:9866 for /data/u01/f.csv"))
    for ip in ("172.30.0.11", "172.30.0.12", "172.30.0.13"):
        st.ingest("dnlog", _nn(1.1, f"BLOCK* addStoredBlock: {ip}:9866 is added to blk_1_1001 (size=5)"))
    for t, shas in ((10.0, "aaa"), (40.0, "aab")):
        for n, sha in zip(("dn1", "dn2", "dn3"), shas):
            b, _ = st.ingest("replica", {"t_s": t, "node": n, "block_id": "blk_1", "sha256": sha})
    assert b == {"blk_1"}
    nv = {n: st.node_vector(n, 50.0) for n in st.nodes}
    f = st.block_vector("blk_1", 50.0, nv)
    assert f["n_replicas"] == 3 and f["replica_mismatch"] == 1 and f["unexplained_changes_5m"] == 1
    # an audit append on the file explains a later change
    st.ingest("audit", {"t_s": 60.0, "cmd": "append", "src": "/data/u01/f.csv", "ugi": "u01 (auth:SIMPLE)",
                        "allowed": "true", "ts": None})
    for n in ("dn1", "dn2", "dn3"):
        st.ingest("replica", {"t_s": 70.0, "node": n, "block_id": "blk_1", "sha256": "ccc"})
    f = st.block_vector("blk_1", 70.0, nv)
    assert f["replica_mismatch"] == 0 and f["unexplained_changes_5m"] == 1   # only the earlier dn3 change
