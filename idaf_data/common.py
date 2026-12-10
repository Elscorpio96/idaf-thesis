"""Shared helpers: configuration, downloads with checksums, and the provenance manifest."""
from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
log = logging.getLogger("idaf_data")


def load_config(path: str | os.PathLike | None = None) -> dict:
    path = Path(path) if path else REPO_ROOT / "configs" / "datasets.yaml"
    with open(path) as f:
        cfg = yaml.safe_load(f)
    root = Path(cfg["data_root"])
    cfg["_data_root"] = root if root.is_absolute() else REPO_ROOT / root
    return cfg


def raw_dir(cfg: dict, name: str) -> Path:
    p = cfg["_data_root"] / "raw" / name
    p.mkdir(parents=True, exist_ok=True)
    return p


def processed_dir(cfg: dict, name: str) -> Path:
    p = cfg["_data_root"] / "processed" / name
    p.mkdir(parents=True, exist_ok=True)
    return p


def file_hash(path: Path, algo: str = "sha256", chunk: int = 1 << 20) -> str:
    h = hashlib.new(algo)
    with open(path, "rb") as f:
        while block := f.read(chunk):
            h.update(block)
    return h.hexdigest()


def download(url: str, dest: Path, md5: str | None = None, retries: int = 3) -> Path:
    """Download url to dest (resumable via .part), verify md5 if given. Skips if dest exists and verifies."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists():
        if md5 is None or file_hash(dest, "md5") == md5:
            log.info("exists, skipping: %s", dest)
            return dest
        log.warning("checksum mismatch on existing %s, downloading again", dest)
        dest.unlink()
    part = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(1, retries + 1):
        try:
            have = part.stat().st_size if part.exists() else 0
            req = urllib.request.Request(url, headers={"User-Agent": "idaf-data/0.1"})
            if have:
                req.add_header("Range", f"bytes={have}-")
            with urllib.request.urlopen(req, timeout=60) as r, open(part, "ab" if have else "wb") as out:
                if have and r.status != 206:      # server ignored the range: restart
                    out.truncate(0)
                shutil.copyfileobj(r, out, 1 << 20)
            break
        except Exception as e:  # noqa: BLE001 - network errors are retried
            log.warning("download attempt %d/%d failed for %s: %s", attempt, retries, url, e)
            if attempt == retries:
                raise
            time.sleep(5 * attempt)
    if md5 is not None:
        got = file_hash(part, "md5")
        if got != md5:
            raise ValueError(f"md5 mismatch for {url}: expected {md5}, got {got}")
    part.rename(dest)
    return dest


def record_provenance(cfg: dict, dataset: str, files: list[Path], extra: dict | None = None) -> Path:
    """Append SHA-256, size and time of every raw file to data/MANIFEST.jsonl (the provenance log)."""
    manifest = cfg["_data_root"] / "MANIFEST.jsonl"
    manifest.parent.mkdir(parents=True, exist_ok=True)
    with open(manifest, "a") as f:
        for p in files:
            f.write(json.dumps({
                "dataset": dataset,
                "file": str(Path(p).resolve().relative_to(cfg["_data_root"].resolve())),
                "bytes": Path(p).stat().st_size,
                "sha256": file_hash(Path(p)),
                "recorded_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                **(extra or {}),
            }) + "\n")
    return manifest


def write_stats(path: Path, stats: dict) -> None:
    """Write measured dataset statistics as JSON. Data cards quote these files, never typed numbers."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        json.dump(stats, f, indent=2, default=str)
    log.info("stats written: %s", path)


def setup_logging(level: str = "INFO") -> None:
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
