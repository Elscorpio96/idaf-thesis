"""Disk-health emulator: each DataNode replays one Backblaze drive's SMART history (build step 5).

The testbed's disks are container directories on one host disk, so they have no SMART data of
their own. The emulator gives each DataNode a real drive's trajectory from the Backblaze emulator
pool (`data/processed/backblaze/emulator_pool.parquet`, test-group drives only, never used to
train the disk model):

- role "failing" (the plan's degrading node, and a node with a gradual node failure): a drive
  that failed; role "healthy": a drive that survived to the end of the test period.
- the drive is the plan's `trajectory_rank` modulo the number of pool drives of that class,
  sorted by serial number, so the seeded plan fixes it; two nodes never get the same drive.
- the pool is split 60/20/20 by a seeded hash of the serial number, and train, validation and
  test runs (H3 replays and scalability runs count as test) only draw from their own part, so no
  drive's history is replayed in two sets.
- time: one Backblaze day per `minutes_per_day` testbed minutes (1 in the frozen plan). Day 0, the
  drive's last day (failure day for a failed drive), falls at the node's `replay_end_s`; earlier
  times map to earlier days, clipped to the pool's first available day (90 days before the end).
- one SMART record per node and emulated day, published on the telemetry bus (topic `smart`).
  Days with no Backblaze row repeat the previous row (`filled: true`). A node whose container is
  not running sends nothing, as a real collector could not read it.
"""
from __future__ import annotations

import hashlib
import math
import threading
import time
from pathlib import Path

import pandas as pd


def load_pool(path: Path) -> pd.DataFrame:
    df = pd.read_parquet(path)
    return df.sort_values(["serial_number", "day_offset"], kind="stable").reset_index(drop=True)


# Which pool partition each run purpose draws from (added 2026-12-12 after the leakage check found
# 4 drives replayed in both training and test runs). H3 replays and scalability runs are test runs.
PURPOSE_PARTITION = {"train": "train", "val": "val", "test": "test", "h3_replay": "test",
                     "scalability": "test", "pilot": "train"}


def pool_partition(serial: str, salt: int) -> str:
    """Seeded split of the pool's drives: 60% train, 20% val, 20% test, by hash of serial + salt."""
    k = int(hashlib.sha256(f"{serial}|{salt}".encode()).hexdigest(), 16) % 10
    return "train" if k < 6 else ("val" if k < 8 else "test")


def assign_drives(plan: dict, pool: pd.DataFrame, salt: int | None = None) -> dict[str, str]:
    """{node: serial_number}, deterministic from the plan. With a salt, a run only draws drives from
    its purpose's partition of the pool, so no drive is replayed in runs of two different sets."""
    if salt is not None:
        part = PURPOSE_PARTITION.get(plan.get("purpose"), "train")
        pool = pool[[pool_partition(s, salt) == part for s in pool.serial_number]]
    serials = {f: sorted(pool.loc[pool.failed == f, "serial_number"].unique()) for f in (0, 1)}
    used: set[str] = set()
    out = {}
    for node in sorted(plan["emulator"]):
        e = plan["emulator"][node]
        cls = 1 if e["role"] == "failing" else 0
        cand = serials[cls]
        if not cand:
            raise ValueError(f"emulator pool has no drives with failed={cls}")
        k = e["trajectory_rank"] % len(cand)
        while cand[k] in used:
            k = (k + 1) % len(cand)
        used.add(cand[k])
        out[node] = cand[k]
    return out


def trajectory(pool: pd.DataFrame, serial: str) -> tuple[pd.DataFrame, list[int]]:
    """Rows indexed by every day from the drive's first to its last pool day; `filled` marks
    days carried forward from the previous Backblaze row."""
    t = pool[pool.serial_number == serial].set_index("day_offset")
    days = list(range(int(t.index.min()), int(t.index.max()) + 1))
    full = t.reindex(days)
    full["filled"] = full["serial_number"].isna()
    full = full.ffill()
    return full, days


def day_at(plan_s: float, replay_end_s: float, minutes_per_day: float, first_day: int) -> int:
    d = math.floor((plan_s - replay_end_s) / (60.0 * minutes_per_day))
    return int(min(0, max(first_day, d)))


class DiskHealthEmulator(threading.Thread):
    def __init__(self, plan: dict, pool_path: Path, bus, t0: float, time_scale: float = 1.0,
                 is_running=None, partition_salt: int | None = None):
        super().__init__(name="emulator", daemon=True)
        self.plan, self.bus, self.t0, self.scale = plan, bus, t0, time_scale
        self.is_running = is_running or (lambda node: True)
        pool = load_pool(pool_path)
        self.drives = assign_drives(plan, pool, partition_salt)
        self.traj = {n: trajectory(pool, s) for n, s in self.drives.items()}
        self.smart_cols = [c for c in pool.columns if c.startswith("smart_")]
        self.stop_ev = threading.Event()

    def assignment(self) -> dict:
        return {n: {"serial_number": s, "model": str(self.traj[n][0]["model"].iloc[-1]),
                    "failed_drive": bool(self.traj[n][0]["failed"].iloc[-1]),
                    "first_day": self.traj[n][1][0], **self.plan["emulator"][n]} for n, s in self.drives.items()}

    def record(self, node: str, plan_s: float) -> dict:
        e = self.plan["emulator"][node]
        rows, days = self.traj[node]
        d = day_at(plan_s, e["replay_end_s"], e["minutes_per_day"], days[0])
        r = rows.loc[d]
        rec = {"node": node, "serial_number": self.drives[node], "model": r["model"],
               "failed_drive": bool(r["failed"]), "day_offset": d, "filled": bool(r["filled"])}
        for c in self.smart_cols:
            v = r[c]
            rec[c] = None if pd.isna(v) else float(v)
        return rec

    def run(self) -> None:
        mpd = min(e["minutes_per_day"] for e in self.plan["emulator"].values())
        step = 60.0 * mpd * self.scale            # wall seconds per emulated day
        end = self.t0 + self.plan["run_length_s"] * self.scale
        k = 0
        while not self.stop_ev.is_set():
            wall = self.t0 + k * step
            if wall > end:
                break
            if self.stop_ev.wait(max(0.0, wall - time.time())):
                break
            plan_s = (time.time() - self.t0) / self.scale
            for node in sorted(self.drives):
                if self.is_running(node):
                    self.bus.publish("smart", self.record(node, plan_s))
            k += 1

    def stop(self) -> None:
        self.stop_ev.set()
