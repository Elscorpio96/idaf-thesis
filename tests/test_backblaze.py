"""Backblaze logic on an artificial table in the Backblaze schema (values are made up for testing)."""
from datetime import date, timedelta

import duckdb
import pandas as pd

from idaf_data.backblaze import prepare
from idaf_data.common import load_config


def _cfg(tmp_path):
    cfg = load_config()
    c = cfg["backblaze"]
    c["periods"] = {"train": ["2025-01-01", "2025-01-31"], "val": ["2025-02-01", "2025-02-14"],
                    "test": ["2025-02-15", "2025-02-28"]}
    c["min_failures_per_model_in_train"] = 1
    c["hash_buckets"] = 2
    c["emulator_pool"] = {"days_before_end": 5, "n_failed": 10, "n_healthy": 10}
    return cfg


def _fixture(tmp_path, cfg):
    rows = []
    d0 = date(2025, 1, 1)
    attrs = cfg["backblaze"]["smart_attributes"]
    for k in range(300):
        serial = f"S{k:04d}"
        fail_day = 20 + (k % 30) if k % 10 == 0 else None          # every 10th drive fails
        for day in range(59):
            if fail_day is not None and day > fail_day + 2:         # rows after failure must be dropped
                break
            r = {"date": d0 + timedelta(days=day), "serial_number": serial, "model": "MODEL_A",
                 "capacity_bytes": 1, "failure": int(fail_day == day)}
            for a in attrs:
                r[f"smart_{a}_normalized"] = 100.0
                r[f"smart_{a}_raw"] = float(day if fail_day is not None else 0)
            rows.append(r)
            if day == 3:
                rows.append(dict(r))                                 # duplicate drive-day
    df = pd.DataFrame(rows)
    df.loc[df.index[:5], "serial_number"] = None                     # missing identifiers
    p = tmp_path / "q.parquet"
    df.to_parquet(p, index=False)
    return p, df


def test_backblaze_rules(tmp_path):
    cfg = _cfg(tmp_path)
    p, df = _fixture(tmp_path, cfg)
    stats = prepare(cfg, [p], out_dir=tmp_path / "out")
    con = duckdb.connect()
    dd = con.execute(f"SELECT * FROM read_parquet('{tmp_path}/out/drive_days/*/*.parquet', hive_partitioning=true)").df()
    # one row per drive-day
    assert not dd.duplicated(["serial_number", "date"]).any()
    # no drive-day after the failure date
    assert (dd.failure_date.isna() | (dd.date <= dd.failure_date)).all()
    # each serial in exactly one set, and only inside that set's period
    assert dd.groupby("serial_number").grp.nunique().max() == 1
    per = cfg["backblaze"]["periods"]
    for s, (a, b) in per.items():
        x = dd[dd.grp == s]
        assert x.date.min() >= pd.Timestamp(a) and x.date.max() <= pd.Timestamp(b)
    # labels: positive iff failure within 0..h-1 days; NULL when t+h-1 passes the period end
    for h in cfg["backblaze"]["horizons_days"]:
        col = f"label_h{h}"
        ends = dd.grp.map({k: pd.Timestamp(v[1]) for k, v in per.items()})
        observable = dd.date + pd.Timedelta(days=h - 1) <= ends
        assert dd.loc[~observable, col].isna().all()
        o = dd[observable]
        dtf = (o.failure_date - o.date).dt.days
        expect = ((dtf >= 0) & (dtf <= h - 1)).fillna(False).astype(int)
        assert (o[col].astype(int).values == expect.values).all()
    assert stats["rows_dropped_missing_id"] == 5


def test_acquire_converts_daily_csvs(tmp_path, monkeypatch):
    """Two artificial daily files with different columns, zipped like a Backblaze quarter."""
    import zipfile

    import idaf_data.backblaze as bb
    cfg = load_config()
    cfg["_data_root"] = tmp_path
    cfg["backblaze"]["quarters"] = ["Q1_2099"]
    d1 = "date,serial_number,model,capacity_bytes,failure,smart_5_raw,smart_5_normalized\n2099-01-01,S1,M,10,0,3,100\n"
    d2 = "date,serial_number,model,capacity_bytes,failure,smart_5_raw\n2099-01-02,S1,M,10,1,4\n"
    z = tmp_path / "src.zip"
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("data_Q1_2099/2099-01-01.csv", d1)
        zf.writestr("data_Q1_2099/2099-01-02.csv", d2)
        zf.writestr("__MACOSX/data_Q1_2099/._2099-01-02.csv", "junk")
    monkeypatch.setattr(bb, "download", lambda url, dest, md5=None: z)
    (pq,) = bb.acquire(cfg)
    df = pd.read_parquet(pq).sort_values("date")
    assert len(df) == 2 and df.failure.tolist() == [0, 1]
    assert df.smart_5_raw.tolist() == [3.0, 4.0]
    assert pd.isna(df.smart_5_normalized.iloc[1]) and df.smart_197_raw.isna().all()
    assert not (tmp_path / "raw" / "backblaze" / "csv" / "Q1_2099").exists()
