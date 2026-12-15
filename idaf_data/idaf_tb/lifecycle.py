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
        if "BLOCK*" not in line and "updatePipeline(" not in line and "reportBadBlocks" not in line:
            continue
        t = _epoch(line)
        if t is None:
            continue
        t -= t0
        if m := ALLOC.search(line):
            ev.append((t, 1, "allocate", (m.group(1), m.group(2))))
        elif m := STORED.search(line):
            ev.append((t, 1, "stored", (m.group(2), ip_to_node.get(m.group(1), m.group(1)))))
        elif m := PIPE.search(line):
            nodes = {ip_to_node.get(x.split(":")[0].strip(), x.split(":")[0].strip())
                     for x in m.group(2).split(",") if x.strip()}
            ev.append((t, 1, "pipeline", (m.group(1), nodes)))
        elif m := BAD.search(line):
            ev.append((t, 1, "bad", (m.group(1), ip_to_node.get(m.group(2), m.group(2)))))
    ev.sort(key=lambda e: (e[0], e[1]))
    return ev


def block_timeline(daemon_log: Path, audit_log: Path, t0_epoch: float, ip_to_node: dict[str, str]) -> dict:
    """{"blocks": {blk: {"path", "start_s", "end_s", "end_reason"}},
        "replicas": {blk: {node: [[start_s, end_s, end_reason], ...]}}}; end_s None = still there."""
    blocks: dict[str, dict] = {}
    reps: dict[str, dict[str, list]] = {}
    files: dict[str, list[str]] = {}      # current path -> its blocks

    def close_rep(b, n, t, why):
        iv = reps.get(b, {}).get(n)
        if iv and iv[-1][1] is None:
            iv[-1][1], iv[-1][2] = t, why

    def close_block(b, t, why):
        info = blocks.get(b)
        if info and info["end_s"] is None:
            info["end_s"], info["end_reason"] = t, why
            for n in list(reps.get(b, {})):
                close_rep(b, n, t, why)

    def drop_path(p, t, why):
        for q in [q for q in files if q == p or q.startswith(p.rstrip("/") + "/")]:
            for b in files.pop(q):
                close_block(b, t, why)

    for t, _, kind, a in _events(daemon_log, audit_log, t0_epoch, ip_to_node):
        if kind == "allocate":
            b, p = a
            blocks.setdefault(b, {"path": p, "start_s": t, "end_s": None, "end_reason": None})
            files.setdefault(p, []).append(b)
        elif kind == "stored":
            b, n = a
            if b in blocks and blocks[b]["end_s"] is None:
                iv = reps.setdefault(b, {}).setdefault(n, [])
                if not iv or iv[-1][1] is not None:
                    iv.append([t, None, None])
        elif kind == "pipeline":
            b, keep = a
            for n in list(reps.get(b, {})):
                if n not in keep:
                    close_rep(b, n, t, "left_pipeline")
        elif kind == "bad":
            close_rep(a[0], a[1], t, "reported_bad")
        elif kind == "delete":
            drop_path(a[0], t, "file_deleted")
        elif kind == "create":
            if a[0] in files:
                drop_path(a[0], t, "file_overwritten")
        elif kind == "rename":
            src, dst = a
            for q in [q for q in files if q == src or q.startswith(src.rstrip("/") + "/")]:
                files[dst + q[len(src):]] = files.pop(q)
    return {"blocks": blocks, "replicas": reps}


def replica_end(timeline: dict, block: str, node: str, at_s: float) -> tuple[float, str] | None:
    """End (time, reason) of the replica of `block` on `node` that was stored most recently before
    `at_s`; None if it still existed at the end of the logs (or was never seen). The injector logs an
    API rewrite when the write finishes, which can be seconds after HDFS removed the old block, so
    the end may come before `at_s`."""
    ivs = [iv for iv in timeline["replicas"].get(block, {}).get(node, []) if iv[0] <= at_s + 1e-3]
    if not ivs or ivs[-1][1] is None:
        return None
    return ivs[-1][1], ivs[-1][2]
