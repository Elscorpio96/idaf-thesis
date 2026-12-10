#!/usr/bin/env python3
"""Recompute dataset statistics from the processed files and compare them with stats.json and with
the numbers written in the data cards. Writes data/processed/verification.json and exits non-zero
on any mismatch.

The recomputation reads the processed parquet files directly (not the prep code's own counters),
so it is an independent check that the published figures match the data on disk.
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from idaf_data.common import load_config  # noqa: E402


def fmt(n: int) -> str:
    return f"{n:,}"


def main() -> int:
    cfg = load_config()
    proc = cfg["_data_root"] / "processed"
    con = duckdb.connect()
    con.execute("SET enable_progress_bar=false")
    checks: list[dict] = []

    def check(dataset, name, recomputed, published, card_file=None):
        ok = recomputed == published
        in_card = None
        if card_file is not None and isinstance(recomputed, int):
            in_card = fmt(recomputed) in (ROOT / "docs" / "data_cards" / card_file).read_text()
            ok = ok and in_card
        checks.append({"dataset": dataset, "check": name, "recomputed": recomputed, "stats_json": published,
                       "in_data_card": in_card, "ok": ok})

    # Loghub HDFS_v1
    if (proc / "loghub_hdfs_v1" / "sessions.parquet").exists():
        st = json.loads((proc / "loghub_hdfs_v1" / "stats.json").read_text())
        s = f"read_parquet('{proc / 'loghub_hdfs_v1' / 'sessions.parquet'}')"
        n, anom, lines = con.execute(f"SELECT count(*), sum(label), sum(n_events) FROM {s}").fetchone()
        check("loghub", "sessions", n, st["sessions"], "loghub_hdfs_v1.md")
        check("loghub", "anomalies", int(anom), st["anomalies_total"], "loghub_hdfs_v1.md")
        check("loghub", "event lines (sum over sessions)", int(lines), st["lines_parsed"], "loghub_hdfs_v1.md")
        for split, cnt, a in con.execute(f"SELECT split_time, count(*), sum(label) FROM {s} GROUP BY 1").fetchall():
            check("loghub", f"{split} sessions", cnt, st["split_time"][split]["sessions"], "loghub_hdfs_v1.md")
            check("loghub", f"{split} anomalies", int(a), st["split_time"][split]["anomalies"], "loghub_hdfs_v1.md")
        # time split order: no train session starts after a test session
        bad = con.execute(f"""SELECT (SELECT max(first_ts) FROM {s} WHERE split_time='train') >
                                     (SELECT min(first_ts) FROM {s} WHERE split_time='test')""").fetchone()[0]
        check("loghub", "train precedes test in time", not bad, True)

    # Backblaze
    if (proc / "backblaze" / "stats.json").exists():
        st = json.loads((proc / "backblaze" / "stats.json").read_text())
        con.execute(f"CREATE VIEW dd AS SELECT * FROM read_parquet('{proc}/backblaze/drive_days/*/*.parquet', hive_partitioning=true)")
        for g, rows, drives, fails in con.execute("""SELECT grp, count(*), count(DISTINCT serial_number),
                count(DISTINCT serial_number) FILTER (WHERE failure = 1) FROM dd GROUP BY 1""").fetchall():
            ref = st["splits"][g]
            check("backblaze", f"{g} drive-days", rows, ref["drive_days"], "backblaze.md")
            check("backblaze", f"{g} drives", drives, ref["drives"], "backblaze.md")
            check("backblaze", f"{g} failed drives", fails, ref["failed_drives"], "backblaze.md")
            for h in cfg["backblaze"]["horizons_days"]:
                pos, lab = con.execute(f"SELECT sum(label_h{h}), count(label_h{h}) FROM dd WHERE grp = ?", [g]).fetchone()
                check("backblaze", f"{g} h{h} positives", int(pos), ref[f"h{h}"]["positive_rows"],
                      "backblaze.md" if h == 30 else None)
                check("backblaze", f"{g} h{h} labelled rows", lab, ref[f"h{h}"]["labelled_rows"],
                      "backblaze.md" if h == 30 else None)
        check("backblaze", "serials in two sets",
              con.execute("SELECT count(*) FROM (SELECT serial_number FROM dd GROUP BY 1 HAVING count(DISTINCT grp) > 1)").fetchone()[0], 0)
        check("backblaze", "drive-days after failure", con.execute("SELECT count(*) FROM dd WHERE date > failure_date").fetchone()[0], 0)
        check("backblaze", "models kept", con.execute("SELECT count(DISTINCT model) FROM dd").fetchone()[0], st["models_kept"])

    # Alibaba
    if (proc / "alibaba_v2018" / "stats.json").exists():
        st = json.loads((proc / "alibaba_v2018" / "stats.json").read_text())
        for f in sorted((proc / "alibaba_v2018" / "machine_usage_1min").glob("split=*.parquet")):
            sp = f.stem.split("=")[1]
            n, m = con.execute(f"SELECT count(*), count(DISTINCT machine_id) FROM read_parquet('{f}')").fetchone()
            check("alibaba", f"{sp} machine-minutes", n, st["splits"][sp]["machine_minutes"], "alibaba_v2018.md")
            check("alibaba", f"{sp} machines", m, st["splits"][sp]["machines"])
        statuses = dict(con.execute(f"SELECT status, count(*) FROM read_parquet('{proc}/alibaba_v2018/machine_meta.parquet') GROUP BY 1").fetchall())
        check("alibaba", "machine_meta has no failure-like status", sorted(statuses) == ["IMPORT_INSTALLING", "USING"], True)

    failed = [c for c in checks if not c["ok"]]
    out = {"verified_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "checks": len(checks), "failed": len(failed), "results": checks}
    (proc / "verification.json").write_text(json.dumps(out, indent=2, default=str))
    for c in checks:
        print(("OK   " if c["ok"] else "FAIL ") + f"{c['dataset']:9s} {c['check']}: {c['recomputed']}")
    print(f"{len(checks) - len(failed)}/{len(checks)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
