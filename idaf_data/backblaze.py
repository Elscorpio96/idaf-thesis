"""Backblaze Drive Stats: download quarters, clean, label failure within 7/14/30 days, split, features.

Processing runs in DuckDB, one bucket of serial numbers at a time, so two years of daily snapshots
fit in 16 GB of RAM.

Output (data/processed/backblaze/):
  drive_days/split=<s>/bucket=<b>.parquet  one row per drive-day: SMART raw/normalized, rolling 7/30-day
                                           mean and slope, ffill flags, label_h7/h14/h30 (NULL where
                                           the label is not observable inside the set's period)
  models.csv                               drive models kept and their train-period failure counts
  emulator_pool.parquet                    test-group trajectories for the testbed disk-health emulator
  stats.json                               measured counts used by the data card
"""
from __future__ import annotations

import logging
import zipfile
from pathlib import Path

import duckdb


def _sql_list(paths) -> str:
    return "[" + ", ".join("'" + str(p).replace("'", "''") + "'" for p in paths) + "]"

from .common import download, processed_dir, raw_dir, record_provenance, write_stats

log = logging.getLogger(__name__)

ID_COLS = ["date", "serial_number", "model", "capacity_bytes", "failure"]


def smart_cols(cfg: dict) -> list[str]:
    out = []
    for a in cfg["backblaze"]["smart_attributes"]:
        out += [f"smart_{a}_normalized", f"smart_{a}_raw"]
    return out


def _safe_extract(zip_path: Path, dest: Path) -> None:
    with zipfile.ZipFile(zip_path) as zf:
        for m in zf.namelist():
            if m.startswith("/") or ".." in Path(m).parts:
                raise ValueError(f"unsafe path in archive: {m}")
        zf.extractall(dest)


def acquire(cfg: dict, keep_csv: bool = False) -> list[Path]:
    """Download each configured quarter and convert its daily CSVs to one column-subset parquet."""
    c = cfg["backblaze"]
    rd = raw_dir(cfg, "backblaze")
    out = []
    for q in c["quarters"]:
        pq = rd / "parquet" / f"{q}.parquet"
        if pq.exists():
            out.append(pq)
            continue
        z = download(c["base_url"] + f"data_{q}.zip", rd / "zip" / f"data_{q}.zip")
        record_provenance(cfg, "backblaze", [z], {"source": c["base_url"] + f"data_{q}.zip"})
        tmp = rd / "csv" / q
        if not tmp.exists():
            _safe_extract(z, tmp)
        csvs = [p for p in tmp.rglob("*.csv") if not p.name.startswith("._") and "__MACOSX" not in p.parts]
        log.info("%s: %d daily files", q, len(csvs))
        pq.parent.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect()
        con.execute("SET preserve_insertion_order=false")
        # union_by_name copes with schema changes between days; missing columns become NULL.
        con.execute(f"CREATE VIEW d AS SELECT * FROM read_csv({_sql_list(csvs)}, union_by_name=true, "
                    "header=true, all_varchar=true, ignore_errors=false)")
        have = {r[0] for r in con.execute("DESCRIBE d").fetchall()}
        sel = ["CAST(date AS DATE) AS date", "serial_number", "model",
               "TRY_CAST(capacity_bytes AS BIGINT) AS capacity_bytes", "CAST(failure AS INTEGER) AS failure"]
        for col in smart_cols(cfg):
            sel.append(f"TRY_CAST({col} AS DOUBLE) AS {col}" if col in have else f"CAST(NULL AS DOUBLE) AS {col}")
        con.execute(f"COPY (SELECT {', '.join(sel)} FROM d) TO '{pq}' (FORMAT parquet, COMPRESSION zstd)")
        con.close()
        if not keep_csv:
            for p in sorted(tmp.rglob("*"), reverse=True):
                p.unlink() if p.is_file() else p.rmdir()
            tmp.rmdir()
        out.append(pq)
    return out


def _group_case(cfg: dict) -> str:
    g = cfg["backblaze"]["serial_groups"]
    a = int(round(g["train"] * 1000))
    b = a + int(round(g["val"] * 1000))
    seed = cfg["seed"]
    h = f"(hash(serial_number || '{seed}') % 1000)"
    return f"CASE WHEN {h} < {a} THEN 'train' WHEN {h} < {b} THEN 'val' ELSE 'test' END"


def _period_case(cfg: dict) -> str:
    p = cfg["backblaze"]["periods"]
    parts = [f"WHEN date BETWEEN DATE '{v[0]}' AND DATE '{v[1]}' THEN '{k}'" for k, v in p.items()]
    return "CASE " + " ".join(parts) + " ELSE NULL END"


def prepare(cfg: dict, parquet_files: list[Path] | None = None, out_dir: Path | None = None,
            threads: int | None = None) -> dict:
    c = cfg["backblaze"]
    files = parquet_files if parquet_files is not None else acquire(cfg)
    out = out_dir or processed_dir(cfg, "backblaze")
    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    if threads:
        con.execute(f"SET threads={threads}")
    con.execute("SET preserve_insertion_order=false")
    con.execute(f"CREATE VIEW raw AS SELECT * FROM read_parquet({_sql_list(files)}, union_by_name=true)")
    stats: dict = {"raw_rows": con.execute("SELECT count(*) FROM raw").fetchone()[0]}

    # 1. Cleaning: drop rows without identifiers, one row per drive-day (failure flag wins),
    #    first failure date per drive, drop drive-days after it.
    con.execute(f"""
        CREATE TEMP TABLE clean AS
        WITH r AS (
            SELECT * FROM raw WHERE serial_number IS NOT NULL AND model IS NOT NULL AND date IS NOT NULL
        ), dedup AS (
            SELECT * EXCLUDE (rn) FROM (
                SELECT *, row_number() OVER (PARTITION BY serial_number, date ORDER BY failure DESC) AS rn FROM r
            ) WHERE rn = 1
        ), fail AS (
            SELECT serial_number, min(date) AS failure_date FROM dedup WHERE failure = 1 GROUP BY 1
        )
        SELECT d.*, f.failure_date,
               {_group_case(cfg)} AS grp,
               {_period_case(cfg)} AS period
        FROM dedup d LEFT JOIN fail f USING (serial_number)
        WHERE f.failure_date IS NULL OR d.date <= f.failure_date
    """)
    stats["rows_after_cleaning"] = con.execute("SELECT count(*) FROM clean").fetchone()[0]
    stats["rows_dropped_missing_id"] = con.execute(
        "SELECT count(*) FROM raw WHERE serial_number IS NULL OR model IS NULL OR date IS NULL").fetchone()[0]
    stats["serials_in_two_models"] = con.execute(
        "SELECT count(*) FROM (SELECT serial_number FROM clean GROUP BY 1 HAVING count(DISTINCT model) > 1)").fetchone()[0]

    # 2. Keep each serial only inside its own set's period.
    con.execute("CREATE TEMP TABLE kept AS SELECT * FROM clean WHERE period = grp")

    # 3. Drive models with enough failures in the train set.
    con.execute(f"""
        CREATE TEMP TABLE models AS
        SELECT model, count(DISTINCT serial_number) FILTER (WHERE failure = 1) AS train_failures,
               count(DISTINCT serial_number) AS train_drives
        FROM kept WHERE grp = 'train' GROUP BY 1
        HAVING train_failures >= {int(c['min_failures_per_model_in_train'])}
        ORDER BY train_failures DESC
    """)
    con.execute(f"COPY models TO '{out / 'models.csv'}' (HEADER)")
    stats["models_kept"] = con.execute("SELECT count(*) FROM models").fetchone()[0]

    # 4. Labels and features, bucket by bucket.
    ends = {k: v[1] for k, v in c["periods"].items()}
    end_case = "CASE grp " + " ".join(f"WHEN '{k}' THEN DATE '{v}'" for k, v in ends.items()) + " END"
    label_sql = []
    for h in c["horizons_days"]:
        # positive if the drive fails on day t .. t+h-1; NULL if t+h-1 is past the set's period end,
        # because the outcome would come from outside the set (this is the gap between sets)
        label_sql.append(f"""CASE WHEN date + INTERVAL {h - 1} DAY > {end_case} THEN NULL
             WHEN failure_date IS NOT NULL AND failure_date - date BETWEEN 0 AND {h - 1} THEN 1 ELSE 0 END
             AS label_h{h}""")
    feat_sql = []
    gap = int(c["max_gap_fill_days"])
    for a in c["smart_attributes"]:
        for kind in ("raw", "normalized"):
            col = f"smart_{a}_{kind}"
            feat_sql.append(f"""coalesce({col}, last_value({col} IGNORE NULLS) OVER (
                PARTITION BY serial_number ORDER BY date RANGE BETWEEN INTERVAL {gap} DAY PRECEDING AND CURRENT ROW))
                AS {col}""")
            feat_sql.append(f"({col} IS NULL) AS {col}_missing")
    roll_sql = []
    for a in c["smart_attributes"]:
        col = f"smart_{a}_raw"
        for w in c["rolling_windows_days"]:
            win = (f"(PARTITION BY serial_number ORDER BY date RANGE BETWEEN INTERVAL {w - 1} DAY PRECEDING "
                   f"AND CURRENT ROW)")
            roll_sql.append(f"avg({col}) OVER {win} AS {col}_mean{w}d")
            roll_sql.append(f"regr_slope({col}, epoch(date) / 86400.0) OVER {win} AS {col}_slope{w}d")
    nb = int(c["hash_buckets"])
    smart_list = ", ".join(smart_cols(cfg))
    for b in range(nb):
        sub = f"""
            WITH base AS (
                SELECT date, serial_number, model, capacity_bytes, failure, failure_date, grp, {smart_list}
                FROM kept WHERE model IN (SELECT model FROM models) AND hash(serial_number) % {nb} = {b}
            ), filled AS (
                SELECT date, serial_number, model, capacity_bytes, failure, failure_date, grp,
                       {', '.join(feat_sql)},
                       date - lag(date) OVER (PARTITION BY serial_number ORDER BY date) AS days_since_prev
                FROM base
            )
            SELECT *, {', '.join(roll_sql)}, {', '.join(label_sql)} FROM filled
        """
        for s in ("train", "val", "test"):
            p = out / "drive_days" / f"split={s}" / f"bucket={b:02d}.parquet"
            p.parent.mkdir(parents=True, exist_ok=True)
            con.execute(f"COPY (SELECT * FROM ({sub}) WHERE grp = '{s}') TO '{p}' (FORMAT parquet, COMPRESSION zstd)")
        log.info("bucket %d/%d done", b + 1, nb)

    con.execute(f"CREATE VIEW dd AS SELECT * FROM read_parquet('{out}/drive_days/*/*.parquet', hive_partitioning=true)")
    per = {}
    for s, rows, drives, fails, first, last in con.execute("""
            SELECT grp, count(*), count(DISTINCT serial_number),
                   count(DISTINCT serial_number) FILTER (WHERE failure = 1), min(date), max(date)
            FROM dd GROUP BY 1 ORDER BY 1""").fetchall():
        per[s] = {"drive_days": rows, "drives": drives, "failed_drives": fails, "dates": [str(first), str(last)]}
        for h in c["horizons_days"]:
            pos, n_obs = con.execute(f"SELECT sum(label_h{h}), count(label_h{h}) FROM dd WHERE grp = ?", [s]).fetchone()
            per[s][f"h{h}"] = {"labelled_rows": n_obs, "positive_rows": int(pos or 0),
                               "positive_rate": (float(pos) / n_obs) if n_obs else None}
    stats["splits"] = per

    # 5. Disk-health emulator pool: test-group drives only, never seen in training.
    ep = c["emulator_pool"]
    smart_raw = ", ".join(f"smart_{a}_raw" for a in c["smart_attributes"])
    con.execute(f"""
        COPY (
            WITH t AS (SELECT * FROM dd WHERE grp = 'test'),
            ends AS (SELECT serial_number, max(date) AS end_date, max(failure) AS failed, count(*) AS n
                     FROM t GROUP BY 1),
            pick AS (
                SELECT *, row_number() OVER (PARTITION BY failed ORDER BY hash(serial_number || '{cfg['seed']}')) AS k
                FROM ends WHERE n >= {int(ep['days_before_end'])}
                  AND (failed = 1 OR end_date = DATE '{ends['test']}')
            )
            SELECT t.serial_number, t.model, p.failed, CAST(t.date - p.end_date AS INTEGER) AS day_offset,
                   {smart_raw}
            FROM t JOIN pick p USING (serial_number)
            WHERE ((p.failed = 1 AND p.k <= {int(ep['n_failed'])}) OR (p.failed = 0 AND p.k <= {int(ep['n_healthy'])}))
              AND t.date > p.end_date - INTERVAL {int(ep['days_before_end'])} DAY
            ORDER BY t.serial_number, t.date
        ) TO '{out / 'emulator_pool.parquet'}' (FORMAT parquet)
    """)
    stats["emulator_pool"] = dict(zip(["failed_drives", "healthy_drives"], con.execute(f"""
        SELECT count(DISTINCT serial_number) FILTER (WHERE failed = 1),
               count(DISTINCT serial_number) FILTER (WHERE failed = 0)
        FROM read_parquet('{out / 'emulator_pool.parquet'}')""").fetchone()))
    write_stats(out / "stats.json", stats)
    con.close()
    return stats
