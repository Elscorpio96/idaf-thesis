"""Alibaba cluster-trace-v2018 (machine tables): sample machines, resample to 1 minute, split by day.

Column order follows the schema in github.com/alibaba/clusterdata (cluster-trace-v2018/schema.txt);
the files have no header row. Output (data/processed/alibaba_v2018/):
  machine_usage_1min/split=<s>.parquet  per machine-minute means, sample counts, gap flag
  machine_meta.parquet                  status events (used, with care, as a failure proxy)
  stats.json
"""
from __future__ import annotations

import logging
import tarfile
from pathlib import Path

import duckdb

from .common import download, processed_dir, raw_dir, record_provenance, write_stats

log = logging.getLogger(__name__)

USAGE_COLS = ["machine_id", "time_stamp", "cpu_util_percent", "mem_util_percent", "mem_gps", "mkpi",
              "net_in", "net_out", "disk_io_percent"]
META_COLS = ["machine_id", "time_stamp", "failure_domain_1", "failure_domain_2", "cpu_num", "mem_size", "status"]


def acquire(cfg: dict) -> dict[str, Path]:
    c = cfg["alibaba_v2018"]
    rd = raw_dir(cfg, "alibaba_v2018")
    out = {}
    for name, url in c["urls"].items():
        tgz = download(url, rd / f"{name}.tar.gz")
        record_provenance(cfg, "alibaba_v2018", [tgz], {"source": url})
        csv = rd / f"{name}.csv"
        if not csv.exists():
            with tarfile.open(tgz) as tf:
                tf.extractall(rd, filter="data")          # 'data' filter blocks unsafe paths and links
        out[name] = csv
    return out


def prepare(cfg: dict, files: dict[str, Path] | None = None, out_dir: Path | None = None) -> dict:
    c = cfg["alibaba_v2018"]
    files = files or acquire(cfg)
    out = out_dir or processed_dir(cfg, "alibaba_v2018")
    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET enable_progress_bar=false")
    cols = "{" + ", ".join(f"'{n}': '{'VARCHAR' if n == 'machine_id' else 'DOUBLE'}'" for n in USAGE_COLS) + "}"
    con.execute(f"CREATE VIEW u AS SELECT * FROM read_csv('{files['machine_usage']}', header=false, columns={cols})")
    mcols = "{" + ", ".join(f"'{n}': '{'DOUBLE' if n in ('time_stamp', 'cpu_num', 'mem_size') else 'VARCHAR'}'"
                            for n in META_COLS) + "}"
    con.execute(f"CREATE VIEW m AS SELECT * FROM read_csv('{files['machine_meta']}', header=false, columns={mcols})")
    con.execute(f"COPY m TO '{out / 'machine_meta.parquet'}' (FORMAT parquet)")
    stats: dict = {"null_mem_gps_rows": con.execute("SELECT count(*) FROM u WHERE mem_gps IS NULL").fetchone()[0],
                   "null_mkpi_rows": con.execute("SELECT count(*) FROM u WHERE mkpi IS NULL").fetchone()[0],
                   "negative_disk_io_rows": con.execute("SELECT count(*) FROM u WHERE disk_io_percent < 0").fetchone()[0],
                   "usage_rows": con.execute("SELECT count(*) FROM u").fetchone()[0],
                   "machines_total": con.execute("SELECT count(DISTINCT machine_id) FROM u").fetchone()[0],
                   "time_stamp_range_s": con.execute("SELECT min(time_stamp), max(time_stamp) FROM u").fetchone(),
                   "meta_status_values": dict(con.execute("SELECT status, count(*) FROM m GROUP BY 1").fetchall())}
    con.execute(f"""CREATE TEMP TABLE pick AS SELECT machine_id FROM (SELECT DISTINCT machine_id FROM u)
                    ORDER BY hash(machine_id || '{cfg['seed']}') LIMIT {int(c['n_machines'])}""")
    if c["resample"] != "1min":
        raise ValueError("only 1min resampling is implemented")
    # Negative values (for example disk_io_percent = -1) are missing-value sentinels: set to NULL.
    # mem_gps and mkpi are dropped: they are empty for the sampled machines (checked 2026-12-10).
    con.execute("CREATE MACRO nullif_neg(x) AS CASE WHEN x < 0 THEN NULL ELSE x END")
    con.execute("""
        CREATE TEMP TABLE res AS
        SELECT machine_id, CAST(floor(time_stamp / 60) AS BIGINT) AS minute,
               avg(nullif_neg(cpu_util_percent)) AS cpu, avg(nullif_neg(mem_util_percent)) AS mem,
               avg(nullif_neg(net_in)) AS net_in, avg(nullif_neg(net_out)) AS net_out,
               avg(nullif_neg(disk_io_percent)) AS disk_io, count(*) AS samples,
               count(*) FILTER (WHERE disk_io_percent < 0 OR cpu_util_percent < 0 OR mem_util_percent < 0
                                OR net_in < 0 OR net_out < 0) AS negative_values
        FROM u WHERE machine_id IN (SELECT machine_id FROM pick) AND time_stamp >= 0
        GROUP BY 1, 2
    """)
    con.execute("""CREATE TEMP TABLE res2 AS SELECT *,
                   minute - lag(minute) OVER (PARTITION BY machine_id ORDER BY minute) > 1 AS gap_before
                   FROM res""")
    split = {}
    for s, (d0, d1) in c["split_days"].items():
        p = out / "machine_usage_1min" / f"split={s}.parquet"
        p.parent.mkdir(parents=True, exist_ok=True)
        q = f"SELECT * FROM res2 WHERE minute >= {d0 * 1440} AND minute < {d1 * 1440} ORDER BY machine_id, minute"
        con.execute(f"COPY ({q}) TO '{p}' (FORMAT parquet)")
        n, mach, gaps = con.execute(f"SELECT count(*), count(DISTINCT machine_id), sum(gap_before::INT) FROM ({q})").fetchone()
        split[s] = {"machine_minutes": n, "machines": mach, "gaps": int(gaps or 0), "days": [d0, d1]}
    stats["splits"] = split
    write_stats(out / "stats.json", stats)
    con.close()
    return stats
