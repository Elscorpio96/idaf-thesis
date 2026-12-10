"""Loghub HDFS_v1: download, parse with Drain, build per-block sessions, label, split.

Output (data/processed/loghub_hdfs_v1/):
  templates.csv      Drain template id, template text, line count
  sessions.parquet   one row per block: first/last timestamp, event-id sequence, inter-event seconds,
                     label (1 = anomaly), split_time (60/20/20 by first timestamp), split_random
  stats.json         measured counts used by the data card
"""
from __future__ import annotations

import logging
import re
import zipfile
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

from .common import download, processed_dir, raw_dir, record_provenance, write_stats
from .drain import Drain

log = logging.getLogger(__name__)

LINE_RE = re.compile(r"^(\d{6}) (\d{6}) (\d+) (\w+) ([^:]+): (.*)$")
BLOCK_RE = re.compile(r"blk_-?\d+")


def acquire(cfg: dict) -> Path:
    c = cfg["loghub_hdfs_v1"]
    rd = raw_dir(cfg, "loghub_hdfs_v1")
    z = download(c["url"], rd / c["archive"], md5=c["md5"])
    record_provenance(cfg, "loghub_hdfs_v1", [z], {"source": c["url"]})
    out = rd / "extracted"
    if not out.exists():
        with zipfile.ZipFile(z) as zf:
            for m in zf.namelist():                      # refuse path traversal in the archive
                if m.startswith("/") or ".." in Path(m).parts:
                    raise ValueError(f"unsafe path in archive: {m}")
            zf.extractall(out)
    return out


def _find(root: Path, name: str) -> Path:
    hits = sorted(root.rglob(name))
    if not hits:
        raise FileNotFoundError(f"{name} not found under {root}")
    return hits[0]


def parse_log(log_path: Path, drain: Drain, limit: int | None = None):
    """Yield (timestamp, [block ids], template id) per parseable line; count unparseable lines."""
    bad = 0
    with open(log_path, errors="replace") as f:
        for i, line in enumerate(f):
            if limit is not None and i >= limit:
                break
            m = LINE_RE.match(line.rstrip("\n"))
            if not m:
                bad += 1
                continue
            date, time_, _pid, _level, _comp, content = m.groups()
            ts = datetime.strptime(date + time_, "%y%m%d%H%M%S")
            blocks = list(dict.fromkeys(BLOCK_RE.findall(content)))
            yield ts, blocks, drain.add(content)
            if (i + 1) % 1_000_000 == 0:
                log.info("parsed %d lines, %d templates", i + 1, len(drain.groups))
    parse_log.bad_lines = bad


def build_sessions(log_path: Path, cfg: dict, limit: int | None = None):
    dc = cfg["loghub_hdfs_v1"]["drain"]
    drain = Drain(depth=dc["depth"], similarity_threshold=dc["similarity_threshold"],
                  max_children=dc["max_children"])
    seqs: dict[str, list[int]] = {}
    times: dict[str, list[datetime]] = {}
    n_lines = n_no_block = 0
    for ts, blocks, gid in parse_log(log_path, drain, limit):
        n_lines += 1
        if not blocks:
            n_no_block += 1
        for b in blocks:
            seqs.setdefault(b, []).append(gid)
            times.setdefault(b, []).append(ts)
    mapping, canon = drain.canonical()
    rows = []
    for b, seq in seqs.items():
        seq = [mapping[g] for g in seq]
        t = times[b]                                  # lines are in file order; keep it, record dt
        dt = np.diff(np.array(t, dtype="datetime64[s]")).astype(int).tolist()
        rows.append((b, min(t), max(t), len(seq), seq, [0] + dt))
    sessions = pd.DataFrame(rows, columns=["block_id", "first_ts", "last_ts", "n_events", "events", "dt_s"])
    templates = pd.DataFrame(canon, columns=["template_id", "template", "lines"])
    info = {"lines_parsed": n_lines, "lines_unparseable": getattr(parse_log, "bad_lines", 0),
            "lines_without_block": n_no_block, "templates": len(templates)}
    return sessions, templates, info


def time_split(first_ts: pd.Series, fractions: dict) -> pd.Series:
    """Assign train/val/test by the rank of the session's first timestamp (ties broken by order)."""
    order = first_ts.rank(method="first").to_numpy() / len(first_ts)
    a = fractions["train"]
    b = a + fractions["val"]
    return pd.Series(np.where(order <= a, "train", np.where(order <= b, "val", "test")), index=first_ts.index)


def random_split(n: int, fractions: dict, seed: int) -> np.ndarray:
    rng = np.random.default_rng(seed)
    u = rng.random(n)
    a = fractions["train"]
    b = a + fractions["val"]
    return np.where(u < a, "train", np.where(u < b, "val", "test"))


def prepare(cfg: dict, log_path: Path | None = None, label_path: Path | None = None,
            limit: int | None = None, out_dir: Path | None = None) -> dict:
    c = cfg["loghub_hdfs_v1"]
    if log_path is None:
        ext = acquire(cfg)
        log_path = _find(ext, "HDFS.log")
        label_path = _find(ext, "anomaly_label.csv")
    out = out_dir or processed_dir(cfg, "loghub_hdfs_v1")
    out.mkdir(parents=True, exist_ok=True)

    sessions, templates, info = build_sessions(log_path, cfg, limit)

    if label_path is not None:
        lab = pd.read_csv(label_path)
        lab.columns = [x.strip() for x in lab.columns]
        lab = lab.rename(columns={"BlockId": "block_id", "Label": "label_text"})
        sessions = sessions.merge(lab[["block_id", "label_text"]], on="block_id", how="left")
        info["sessions_without_label"] = int(sessions["label_text"].isna().sum())
        info["labels_without_session"] = int((~lab["block_id"].isin(sessions["block_id"])).sum())
        sessions["label"] = sessions["label_text"].map({"Normal": 0, "Anomaly": 1}).astype("Int8")
        sessions = sessions.drop(columns="label_text")
    else:
        sessions["label"] = pd.array([pd.NA] * len(sessions), dtype="Int8")

    sessions = sessions.sort_values(["first_ts", "block_id"]).reset_index(drop=True)
    sessions["split_time"] = time_split(sessions["first_ts"], c["split"])
    if c.get("random_split_for_comparison"):
        sessions["split_random"] = random_split(len(sessions), c["split"], cfg["seed"])

    sessions.to_parquet(out / "sessions.parquet", index=False)
    templates.to_csv(out / "templates.csv", index=False)

    stats = {"source_log": str(log_path.name), **info, "sessions": len(sessions),
             "time_span": [str(sessions["first_ts"].min()), str(sessions["last_ts"].max())],
             "timestamps_note": "source time zone not documented by Loghub; kept as recorded"}
    for split_col in [c for c in ("split_time", "split_random") if c in sessions]:
        g = sessions.groupby(split_col)
        stats[split_col] = {
            k: {"sessions": int(len(v)),
                "anomalies": int(v["label"].sum()) if v["label"].notna().any() else None,
                "first_ts": [str(v["first_ts"].min()), str(v["first_ts"].max())]}
            for k, v in g}
    if sessions["label"].notna().any():
        stats["anomalies_total"] = int(sessions["label"].sum())
        stats["anomaly_rate"] = float(sessions["label"].mean())
    write_stats(out / "stats.json", stats)
    return stats
