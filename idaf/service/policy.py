"""Response policy actuator for the H3 replays (docs/policy_design.md).

Policies:
  "reactive"       do nothing (HDFS default re-replication)
  "checksum_only"  on a node alert, raise the replication factor of every file with a block on that
                   node to 4; restore 3 when the node alert has been off for RESTORE_S
  "idaf"           the same, but a file with any block at or above the integrity threshold is held
                   instead: its replication factor is set to the number of replicas it has outside
                   the at-risk node (at least 1), so HDFS makes no new copy of it when that node fails; released (factor 3) once every
                   block of the file is below the threshold again, or the file is rewritten
                   (its old blocks end)

The actuator only decides; `execute(path, factor)` applies a decision (in the testbed:
`hdfs dfs -setrep` in the NameNode container) and is run in a worker thread so scoring never waits
for HDFS. Every decision is logged with its reason.
"""
from __future__ import annotations

import queue
import threading
from typing import Callable

import numpy as np

RESTORE_S = 1800
BOOST = 4
NORMAL = 3


class Policy:
    def __init__(self, name: str, scorer, execute: Callable[[str, int], None], log: Callable[[dict], None]):
        if name not in ("reactive", "checksum_only", "idaf"):
            raise ValueError(name)
        self.name, self.sc, self.execute, self.log = name, scorer, execute, log
        self.node_on: dict[str, bool] = {}
        self.node_off_since: dict[str, float] = {}
        self.factor: dict[str, int] = {}          # path -> factor we set (absent = HDFS default 3)
        self.reason: dict[str, str] = {}
        self.q: queue.Queue = queue.Queue()
        self.worker = threading.Thread(target=self._work, daemon=True)
        self.worker.start()

    def _work(self):
        while True:
            item = self.q.get()
            if item is None:
                return
            path, f = item
            try:
                self.execute(path, f)
            except Exception as e:                    # noqa: BLE001
                self.log({"event": "policy_error", "path": path, "factor": f, "error": str(e)})

    def close(self):
        self.q.put(None)
        self.worker.join(timeout=60)

    def _set(self, t, path, f, why):
        if self.factor.get(path, NORMAL) == f:
            return
        if f == NORMAL:
            self.factor.pop(path, None)
        else:
            self.factor[path] = f
        self.reason[path] = why
        self.log({"event": "setrep", "t_s": t, "path": path, "factor": f, "reason": why, "policy": self.name})
        self.q.put((path, f))

    def _files_on(self, node: str, t: float) -> set[str]:
        tl = self.sc.state.tl
        out = set()
        for b, reps in tl.reps.items():
            info = tl.blocks.get(b)
            if info is None or (info["end_s"] is not None and info["end_s"] <= t) or node not in reps:
                continue
            if any(a <= t < (np.inf if z is None else z) for a, z, _ in reps[node]):
                out.add(info["path"])
        return out

    def _file_blocks(self, path: str) -> list[str]:
        return self.sc.state.tl.files.get(path, [])

    def _suspect(self, path: str) -> bool:
        thr = self.sc.thr["I"]
        return any(self.sc.latest.get(b, {}).get("I", 0.0) >= thr for b in self._file_blocks(path))

    def _live(self, path: str, t: float, exclude: str | None = None) -> int:
        """Smallest number of replicas a block of the file has, not counting the at-risk node."""
        tl = self.sc.state.tl
        counts = []
        for b in self._file_blocks(path):
            reps = tl.reps.get(b, {})
            counts.append(sum(1 for n, ivs in reps.items() if n != exclude
                              and any(a <= t < (np.inf if z is None else z) for a, z, _ in ivs)))
        return max(1, min(counts)) if counts else 1

    def step(self, t: float) -> None:
        """Call after each scored record (cheap when nothing changed)."""
        if self.name == "reactive":
            return
        thr = self.sc.node_thr if self.sc.node is not None else None
        for n, p in self.sc.node_latest.items():
            on = thr is not None and p >= thr
            if on and not self.node_on.get(n):
                for path in self._files_on(n, t):
                    if self.name == "idaf" and self._suspect(path):
                        self._set(t, path, self._live(path, t, exclude=n), f"hold: integrity alert, node {n} at risk")
                    else:
                        self._set(t, path, BOOST, f"proactive: node {n} at risk")
                self.node_off_since.pop(n, None)
            elif not on and self.node_on.get(n):
                self.node_off_since[n] = t
            self.node_on[n] = on
        for n, since in list(self.node_off_since.items()):
            if t - since >= RESTORE_S:
                for path in [p for p, why in self.reason.items() if why == f"proactive: node {n} at risk"]:
                    self._set(t, path, NORMAL, f"restore: node {n} alert off {RESTORE_S} s")
                del self.node_off_since[n]
        if self.name == "idaf":
            for path, why in list(self.reason.items()):
                if why.startswith("hold") and (not self._file_blocks(path) or not self._suspect(path)):
                    self._set(t, path, NORMAL, "release: integrity alert cleared or file rewritten")
            for b, s in self.sc.latest.items():                # new integrity alerts on boosted files
                if s.get("I", 0.0) >= self.sc.thr["I"] and abs(s.get("t_s", -1) - t) < 1e-9:
                    path = self.sc.state.tl.blocks.get(b, {}).get("path")
                    if path and self.factor.get(path) == BOOST:
                        self._set(t, path, self._live(path, t), "hold: integrity alert on a boosted file")
