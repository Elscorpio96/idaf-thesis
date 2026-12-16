"""Block and replica lifetimes in an IDAF-TB run, rebuilt from the NameNode's own logs.

Why: the label log says when the injector damaged a replica, but not when that replica stopped
existing. A user may overwrite or delete the file a minute later, and HDFS drops a replica that a
client read found bad and re-replicates the block from a good copy. Without lifetimes, a block
keeps getting labelled after it is gone, and a dropped bad replica keeps counting as damaged.

Sources (both written by the NameNode, so independent of the injector):
  daemon log  "BLOCK* allocate blk_N_GS, replicas=... for /path"        block created for /path
              "BLOCK* addStoredBlock: IP:PORT is added to blk_N_GS"     replica stored on a node
              "updatePipeline(blk_N_GS, ..., newNodes=[IP:PORT, ...])"  replicas outside newNodes end
              "reportBadBlocks for block: ...:blk_N_GS on datanode: IP"  replica found bad, HDFS drops it
  audit log   cmd=delete src=P (allowed=true)    every block of P, or of files under directory P, ends
              cmd=create src=P                   an existing file P is overwritten: its blocks end
              cmd=rename src=P dst=Q             blocks follow the file (and a directory's files)
HDFS does not log block deletion itself at INFO level, so the end of a block is taken from the
namespace operation that removes it. Times are seconds since run start (t0), on the host clock that
all containers share; the logs are in UTC with millisecond resolution.
"""
from __future__ import annotations

import re
from datetime import datetime, timezone
from pathlib import Path

TS = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3})")
ALLOC = re.compile(r"BLOCK\* allocate (blk_\d+)_\d+, replicas=.* for (\S+)")
STORED = re.compile(r"addStoredBlock: ([\d.]+):\d+ is added to (blk_\d+)_\d+")
PIPE = re.compile(r"updatePipeline\((blk_\d+)_\d+, newGS=\d+, newLength=\d+, newNodes=\[([^\]]*)\]")
BAD = re.compile(r"reportBadBlocks for block: \S+:(blk_\d+)_\d+ on datanode: ([\d.]+)")
AUDIT = re.compile(r"allowed=true\t.*\tcmd=(delete|create|rename)\tsrc=(\S+)\tdst=(\S+)")


def _epoch(line: str) -> float | None:
    m = TS.match(line)
    if not m:
        return None
    return datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S,%f").replace(tzinfo=timezone.utc).timestamp()


def _events(daemon_log: Path, audit_log: Path, t0: float, ip_to_node: dict[str, str]):
    ev = []   # (t_s, order, kind, args); audit before daemon at the same millisecond (create precedes allocate)
    if audit_log.exists():
        for line in open(audit_log, errors="replace"):
            m = AUDIT.search(line)
            t = _epoch(line)
            if m and t is not None:
                ev.append((t - t0, 0, m.group(1), (m.group(2), m.group(3))))
    for line in open(daemon_log, errors="replace"):
        e = parse_daemon_line(line, t0, ip_to_node)
        if e is not None:
            ev.append((e[0], 1, e[1], e[2]))
    ev.sort(key=lambda e: (e[0], e[1]))
    return ev


class Timeline:
    """Incremental block and replica lifetimes: feed events in time order (offline from the log
    files via block_timeline, or live from the telemetry stream)."""

    def __init__(self):
        self.blocks: dict[str, dict] = {}
        self.reps: dict[str, dict[str, list]] = {}
        self.files: dict[str, list[str]] = {}      # current path -> its blocks

    def _close_rep(self, b, n, t, why):
        iv = self.reps.get(b, {}).get(n)
        if iv and iv[-1][1] is None:
            iv[-1][1], iv[-1][2] = t, why

    def _close_block(self, b, t, why):
        info = self.blocks.get(b)
        if info and info["end_s"] is None:
            info["end_s"], info["end_reason"] = t, why
            for n in list(self.reps.get(b, {})):
                self._close_rep(b, n, t, why)

    def _drop_path(self, p, t, why):
        for q in [q for q in self.files if q == p or q.startswith(p.rstrip("/") + "/")]:
            # a block allocated after this operation's time belongs to the new file (live streams
            # can deliver the audit line after the NameNode's allocate line)
            keep = [b for b in self.files[q] if self.blocks[b]["start_s"] > t]
            for b in self.files.pop(q):
                if b not in keep:
                    self._close_block(b, t, why)
            if keep:
                self.files[q] = keep

    def feed(self, t: float, kind: str, a) -> None:
        if kind == "allocate":
            b, p = a
            self.blocks.setdefault(b, {"path": p, "start_s": t, "end_s": None, "end_reason": None})
            self.files.setdefault(p, []).append(b)
        elif kind == "stored":
            b, n = a
            if b in self.blocks and self.blocks[b]["end_s"] is None:
                iv = self.reps.setdefault(b, {}).setdefault(n, [])
                if not iv or iv[-1][1] is not None:
                    iv.append([t, None, None])
        elif kind == "pipeline":
            b, keep = a
            for n in list(self.reps.get(b, {})):
                if n not in keep:
                    self._close_rep(b, n, t, "left_pipeline")
        elif kind == "bad":
            self._close_rep(a[0], a[1], t, "reported_bad")
        elif kind == "delete":
            self._drop_path(a[0], t, "file_deleted")
        elif kind == "create":
            if a[0] in self.files:
                self._drop_path(a[0], t, "file_overwritten")
        elif kind == "rename":
            src, dst = a
            for q in [q for q in self.files if q == src or q.startswith(src.rstrip("/") + "/")]:
                self.files[dst + q[len(src):]] = self.files.pop(q)

    def as_dict(self) -> dict:
        return {"blocks": self.blocks, "replicas": self.reps}


def parse_daemon_line(line: str, t0: float, ip_to_node: dict[str, str]):
    """(t_s, kind, args) for a NameNode daemon log line that changes block lifetimes, else None."""
    if "BLOCK*" not in line and "updatePipeline(" not in line and "reportBadBlocks" not in line:
        return None
    t = _epoch(line)
    if t is None:
        return None
    t -= t0
    if m := ALLOC.search(line):
        return t, "allocate", (m.group(1), m.group(2))
    if m := STORED.search(line):
        return t, "stored", (m.group(2), ip_to_node.get(m.group(1), m.group(1)))
    if m := PIPE.search(line):
        nodes = {ip_to_node.get(x.split(":")[0].strip(), x.split(":")[0].strip())
                 for x in m.group(2).split(",") if x.strip()}
        return t, "pipeline", (m.group(1), nodes)
    if m := BAD.search(line):
        return t, "bad", (m.group(1), ip_to_node.get(m.group(2), m.group(2)))
    return None


def block_timeline(daemon_log: Path, audit_log: Path, t0_epoch: float, ip_to_node: dict[str, str]) -> dict:
    """{"blocks": {blk: {"path", "start_s", "end_s", "end_reason"}},
        "replicas": {blk: {node: [[start_s, end_s, end_reason], ...]}}}; end_s None = still there."""
    tl = Timeline()
    for t, _, kind, a in _events(daemon_log, audit_log, t0_epoch, ip_to_node):
        tl.feed(t, kind, a)
    return tl.as_dict()


def replica_end(timeline: dict, block: str, node: str, at_s: float) -> tuple[float, str] | None:
    """End (time, reason) of the replica of `block` on `node` that was stored most recently before
    `at_s`; None if it still existed at the end of the logs (or was never seen). The injector logs an
    API rewrite when the write finishes, which can be seconds after HDFS removed the old block, so
    the end may come before `at_s`."""
    ivs = [iv for iv in timeline["replicas"].get(block, {}).get(node, []) if iv[0] <= at_s + 1e-3]
    if not ivs or ivs[-1][1] is None:
        return None
    return ivs[-1][1], ivs[-1][2]
