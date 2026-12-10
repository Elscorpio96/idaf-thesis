"""CERT Insider Threat Test Dataset r4.2: logon, file and device logs -> labelled user-days.

The dataset is on KiltHub (Carnegie Mellon University), article 12841247. Its files are large
(r4.2.tar.bz2 plus answers.tar.bz2) and served through the figshare file service, so acquisition is
manual: put both archives in data/raw/cert_r42/ and run prepare.

Labels come from the answer key: an event is malicious if its id appears in an answer file for r4.2;
a user-day is malicious if it contains at least one malicious event (logon, file or device).
Output (data/processed/cert_r42/):
  user_days.parquet   per user-day counts (all, after-hours, distinct PCs, file copies, USB) + label + split
  stats.json
"""
from __future__ import annotations

import csv
import logging
import tarfile
from pathlib import Path

import duckdb

from .common import processed_dir, raw_dir, record_provenance, write_stats

log = logging.getLogger(__name__)


def acquire(cfg: dict) -> Path:
    rd = raw_dir(cfg, "cert_r42")
    need = [rd / "r4.2.tar.bz2", rd / "answers.tar.bz2"]
    missing = [p.name for p in need if not p.exists()]
    if missing:
        raise FileNotFoundError(
            f"Place {', '.join(missing)} from https://kilthub.cmu.edu/articles/dataset/"
            f"Insider_Threat_Test_Dataset/12841247 in {rd} (manual download, see docs/data_cards/cert_r42.md)")
    record_provenance(cfg, "cert_r42", need, {"source": "kilthub.cmu.edu article 12841247"})
    ext = rd / "extracted"
    if not ext.exists():
        for p in need:
            with tarfile.open(p) as tf:
                tf.extractall(ext, filter="data")
    return ext


def malicious_ids(answers_root: Path, release: str = "r4.2") -> set[str]:
    ids: set[str] = set()
    for p in answers_root.rglob("*.csv"):
        if not p.parent.name.startswith(release + "-"):
            continue
        with open(p, newline="", errors="replace") as f:
            for row in csv.reader(f):
                if len(row) >= 2 and row[1].startswith("{"):
                    ids.add(row[1])
    return ids


def prepare(cfg: dict, root: Path | None = None, out_dir: Path | None = None) -> dict:
    c = cfg["cert_r42"]
    root = root or acquire(cfg)
    out = out_dir or processed_dir(cfg, "cert_r42")
    out.mkdir(parents=True, exist_ok=True)
    data_dir = next(p.parent for p in root.rglob("logon.csv"))
    bad = malicious_ids(root, c["release"])
    con = duckdb.connect()
    con.execute("CREATE TEMP TABLE bad(id VARCHAR)")
    con.executemany("INSERT INTO bad VALUES (?)", [(i,) for i in bad])
    parts = []
    for src in c["sources"]:
        f = data_dir / f"{src}.csv"
        extra = {"logon": "activity", "device": "activity", "file": "'file'"}[src]
        parts.append(f"""SELECT id, strptime(date, '%m/%d/%Y %H:%M:%S') AS ts, "user", pc,
                         '{src}' AS source, {extra} AS activity
                         FROM read_csv('{f}', header=true, all_varchar=true)""")
    con.execute("CREATE TEMP TABLE ev AS " + " UNION ALL ".join(parts))
    con.execute("CREATE TEMP TABLE evl AS SELECT ev.*, (ev.id IN (SELECT id FROM bad)) AS malicious FROM ev")
    con.execute("""
        CREATE TEMP TABLE ud AS
        SELECT "user", CAST(ts AS DATE) AS day,
               count(*) AS n_events,
               count(*) FILTER (WHERE hour(ts) < 7 OR hour(ts) >= 19) AS n_after_hours,
               count(DISTINCT pc) AS n_pcs,
               count(*) FILTER (WHERE source = 'logon' AND activity = 'Logon') AS n_logon,
               count(*) FILTER (WHERE source = 'file') AS n_file,
               count(*) FILTER (WHERE source = 'device' AND activity = 'Connect') AS n_usb_connect,
               max(malicious::INT) AS label
        FROM evl GROUP BY 1, 2
    """)
    d0, d1 = con.execute("SELECT min(day), max(day) FROM ud").fetchone()
    span = (d1 - d0).days + 1
    a = c["split"]["train"]
    b = a + c["split"]["val"]
    con.execute(f"""COPY (SELECT *, CASE WHEN (day - DATE '{d0}') < {span * a} THEN 'train'
                                      WHEN (day - DATE '{d0}') < {span * b} THEN 'val' ELSE 'test' END AS split
                       FROM ud ORDER BY day, "user") TO '{out / 'user_days.parquet'}' (FORMAT parquet)""")
    stats = {"malicious_ids_in_answer_key": len(bad),
             "events": con.execute("SELECT count(*) FROM evl").fetchone()[0],
             "malicious_events_matched": con.execute("SELECT count(*) FROM evl WHERE malicious").fetchone()[0],
             "days": [str(d0), str(d1)], "splits": {}}
    for s, n, pos, users in con.execute(f"""SELECT split, count(*), sum(label), count(DISTINCT "user")
                                           FROM read_parquet('{out / 'user_days.parquet'}') GROUP BY 1""").fetchall():
        stats["splits"][s] = {"user_days": n, "malicious_user_days": int(pos or 0), "users": users}
    write_stats(out / "stats.json", stats)
    con.close()
    return stats
