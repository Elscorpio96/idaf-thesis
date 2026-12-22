"""Response policy actuator for the H3 replays (docs/policy_design.md).

Policies:
  "reactive"       do nothing (HDFS default re-replication)
  "checksum_only"  on a node alert, raise the replication factor of every file with a block on that
                   node to 4; restore 3 when the node alert has been off for RESTORE_S
  "idaf"           the same, but a file with any block at or above the integrity threshold is not
                   boosted (held). When the at-risk node then goes down (container down, or the
                   node's own heartbeat failures), a held file's replication factor is lowered to
                   the number of replicas it has outside that node (never below HOLD_MIN = 2), so
                   HDFS makes no new copy of possibly tampered content. The factor is lowered only
                   once the node is down: HDFS then removes the stale replica first, so no live
                   replica is deleted. A boosted file that gets an integrity alert goes back to 3
                   and is held. Holds end (factor 3) when every block of the file is below the
                   threshold again, or the file is rewritten (its old blocks end).

The actuator only decides; `execute(path, factor)` (or `execute_many(paths, factor)`) applies a decision (in the testbed:
`hdfs dfs -setrep` in the NameNode container) and is run in a worker thread so scoring never waits
for HDFS. Every decision is logged with its reason.
"""
from __future__ import annotations

import queue
import threading
import time
from typing import Callable

import numpy as np

RESTORE_S = 1800
DOWN_CHECK_S = 5.0
HOLD_MIN = 2
BOOST = 4
NORMAL = 3


class Policy:
    def __init__(self, name: str, scorer, execute: Callable[[str, int], None], log: Callable[[dict], None],
                 execute_many: Callable[[list[str], int], None] | None = None, clock=time.time):
        if name not in ("reactive", "checksum_only", "idaf"):
            raise ValueError(name)
        self.name, self.sc, self.execute, self.log = name, scorer, execute, log
        self.execute_many, self.clock = execute_many, clock
        self.node_on: dict[str, bool] = {}
        self.node_off_since: dict[str, float] = {}
        self.factor: dict[str, int] = {}          # path -> factor we set (absent = HDFS default 3)
        self.reason: dict[str, str] = {}
        self.held: dict[str, str] = {}             # path -> at-risk node it is held for
        self.down_checked: dict[str, tuple[float, bool]] = {}
        self.q: queue.Queue = queue.Queue()
        self.worker = threading.Thread(target=self._work, daemon=True)
        self.worker.start()

    def _work(self):
        """Apply queued decisions. With execute_many, everything queued so far is applied in one call
        per factor (a `hdfs dfs -setrep` call costs seconds of JVM start-up, so one call per file
        let a node alert's few hundred decisions lag by most of an hour in the live pilot)."""
        done = False
        while not done:
            items = [self.q.get()]
            while True:
                try:
                    items.append(self.q.get_nowait())
                except queue.Empty:
                    break
            if None in items:
                done = True
                items = items[:items.index(None)]
            latest: dict[str, tuple[int, float]] = {}
            for path, f, tq in items:                  # a later decision for a path replaces an earlier one
                latest.pop(path, None)
                latest[path] = (f, tq)
            by_f: dict[int, list[str]] = {}
            for path, (f, _) in latest.items():
                by_f.setdefault(f, []).append(path)
            for f, paths in by_f.items():
                t0 = self.clock()
                try:
                    if self.execute_many is not None:
                        self.execute_many(paths, f)
                    else:
                        for path in paths:
                            self.execute(path, f)
                except Exception as e:                    # noqa: BLE001
                    self.log({"event": "policy_error", "factor": f, "n_paths": len(paths), "error": str(e)[-2000:]})
                wait = [t0 - latest[p][1] for p in paths]
                self.log({"event": "applied", "factor": f, "n_paths": len(paths), "t_epoch": self.clock(),
                          "call_s": round(self.clock() - t0, 3), "max_wait_s": round(max(wait), 3)})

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
        self.q.put((path, f, self.clock()))

    def _current_path(self) -> dict[str, str]:
        """block -> the file's current name. A block's own "path" is the name it was written under
        and goes stale when the file is renamed (the workload moves scratch files to archive/)."""
        return {b: p for p, bs in self.sc.state.tl.files.items() for b in bs}

    def _files_on(self, node: str, t: float) -> set[str]:
        tl = self.sc.state.tl
        cur = self._current_path()
        out = set()
        for b, reps in tl.reps.items():
            info = tl.blocks.get(b)
            if info is None or (info["end_s"] is not None and info["end_s"] <= t) or node not in reps or b not in cur:
                continue
            if any(a <= t < (np.inf if z is None else z) for a, z, _ in reps[node]):
                out.add(cur[b])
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

    def _node_down(self, n: str, t: float) -> bool:
        """The node has stopped (container down) or cannot reach the NameNode (its own heartbeat
        failures): HDFS will soon re-replicate its blocks from the other replicas."""
        last = self.down_checked.get(n)
        if last is not None and t - last[0] < DOWN_CHECK_S:
            return last[1]
        v = self.sc.state.node_vector(n, t)
        down = v.get("up") == 0 or (v.get("log_hb_fail_5m") or 0) > 0
        self.down_checked[n] = (t, down)
        return down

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
                        if path not in self.held:
                            self.held[path] = n
                            self.log({"event": "hold", "t_s": t, "path": path, "node": n, "policy": self.name,
                                      "reason": f"integrity alert, node {n} at risk: not boosted"})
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
        if self.name != "idaf":
            return
        for b in getattr(self.sc, "scored_now", ()):          # new integrity alerts on boosted files
            s = self.sc.latest.get(b, {})
            if s.get("I", 0.0) >= self.sc.thr["I"]:
                path = self._current_path().get(b)
                if path and self.factor.get(path) == BOOST:
                    n = self.reason[path].split("node ")[1].split(" ")[0]
                    self._set(t, path, NORMAL, f"hold: integrity alert on a file boosted for node {n}")
                    self.held[path] = n
        for path, n in list(self.held.items()):
            if not self._file_blocks(path) or not self._suspect(path):
                del self.held[path]
                if self.factor.get(path, NORMAL) != NORMAL:
                    self._set(t, path, NORMAL, "release: integrity alert cleared or file rewritten")
                else:
                    self.log({"event": "release", "t_s": t, "path": path, "policy": self.name})
            elif self.factor.get(path, NORMAL) == NORMAL and self._node_down(n, t):
                # no new copy from the remaining (possibly tampered) replicas; never below HOLD_MIN
                f = max(HOLD_MIN, min(NORMAL, self._live(path, t, exclude=n)))
                if f < NORMAL:
                    self._set(t, path, f, f"hold: integrity alert, node {n} down")
