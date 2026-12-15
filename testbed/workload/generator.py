#!/usr/bin/env python3
"""IDAF-TB normal workload: 5 to 10 simulated HDFS users plus batch and scan jobs.

Runs inside the `client` container (standard library only). Two commands:

  python3 generator.py seed --config /opt/idaf/run/run_config.json
      creates users' directories and seed datasets before t = 0 and writes inventory.json
  python3 generator.py run  --config /opt/idaf/run/run_config.json
      runs the workload from t0 for duration_s and writes workload_oplog.jsonl

Every user has their own random generator derived from the run seed, so the sequence of
operations a user attempts is the same in a run and its H3 replays (timing can differ slightly
because it depends on HDFS latency). The op log records what really happened, including errors
(for example a read of a file the injector has deleted).

Operations per user: read own file, read shared reference data, write a new dataset, append
records, list a directory, legitimate overwrite of an own file (a benign modification),
move to archive, delete a scratch file, stat. A batch service user runs a TestDFSIO-style job
(write then read N files) and a scan service user reads a whole project directory, HiBench-style.
These are emulations of those benchmarks' I/O patterns, not the benchmarks themselves (the
testbed has no YARN).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import random
import threading
import time
from pathlib import Path

from webhdfs import WebHDFS, WebHDFSError

CATEGORIES = ["retail", "travel", "grocery", "fuel", "utilities", "health", "online", "transfer"]
CHUNK = 32 * 1024 * 1024


def sub_rng(seed: int, *names) -> random.Random:
    h = hashlib.sha256(("|".join([str(seed), *map(str, names)])).encode()).digest()
    return random.Random(int.from_bytes(h[:8], "big"))


def csv_rows(rng: random.Random, n: int, owner: str, start_id: int = 0, t_base: int = 1_780_000_000) -> bytes:
    """Synthetic transaction-like records: record_id,ts,account,amount,category."""
    out = []
    for i in range(start_id, start_id + n):
        out.append(f"{i},{t_base + i * 7 + rng.randrange(7)},{owner}-acc{rng.randrange(500):03d},"
                   f"{rng.lognormvariate(3.5, 1.0):.2f},{CATEGORIES[rng.randrange(len(CATEGORIES))]}\n")
    return "".join(out).encode()


def put_large(h: WebHDFS, path: str, rng: random.Random, n_bytes: int, user: str) -> None:
    first = True
    left = n_bytes
    while left > 0 or first:
        n = min(CHUNK, left)
        data = rng.randbytes(n)
        if first:
            h.create(path, data, user=user)
            first = False
        else:
            h.append(path, data, user=user)
        left -= n


def put_bytes(h: WebHDFS, path: str, data: bytes, user: str) -> None:
    h.create(path, data[:CHUNK], user=user)
    for i in range(CHUNK, len(data), CHUNK):
        h.append(path, data[i:i + CHUNK], user=user)


class OpLog:
    def __init__(self, path: Path, t0: float):
        self.f = open(path, "a", buffering=1)
        self.t0 = t0
        self.lock = threading.Lock()

    def write(self, **rec):
        rec = {"t_s": round(time.time() - self.t0, 3), **rec}
        with self.lock:
            self.f.write(json.dumps(rec) + "\n")


# ---------------------------------------------------------------------------------------------
def retry(fn, attempts: int = 5, wait_s: float = 5.0):
    """Seed-phase writes right after cluster start can hit a DataNode that is not ready yet
    (seen in the PR 1 review: broken pipe on the first create). Retry a few times."""
    for k in range(attempts):
        try:
            return fn()
        except (WebHDFSError, OSError):
            if k == attempts - 1:
                raise
            time.sleep(wait_s)


def seed(cfg: dict) -> dict:
    w = cfg["workload"]
    sd = w["seed_data"]
    prof = w["profiles"][cfg["workload_profile"]]
    scale = sd["smoke_scale"] if cfg["workload_profile"] == "smoke" else 1.0
    su = cfg["cluster"]["superuser"]
    h = WebHDFS(cfg["cluster"]["namenode_url"], user=su)
    h.wait_ready()
    users = [f"u{i:02d}" for i in range(1, prof["users"] + 1)]
    inv = {"users": users, "files": {}, "shared": [], "service_users": ["svc_batch", "svc_scan"]}
    h.mkdirs("/data", permission="755")
    h.mkdirs("/shared/reference", permission="755")
    h.mkdirs("/benchmarks", permission="777")
    rng = sub_rng(cfg["seed"], "shared")
    for k in range(sd["shared_csv_files"]):
        p = f"/shared/reference/ref_{k:02d}.csv"
        data = csv_rows(rng, max(100, int(rng.randint(*sd["csv_rows"]) * scale)), "ref")
        retry(lambda: h.create(p, data))
        inv["shared"].append(p)
    for u in users:
        rng = sub_rng(cfg["seed"], "seed", u)
        home = f"/data/{u}"
        for d in ("", "/scratch", "/archive", "/bin"):
            h.mkdirs(home + d, permission="750")
            h.chown(home + d, u, "users")
        files = []
        for p in range(sd["projects_per_user"]):
            pdir = f"{home}/p{p}"
            h.mkdirs(pdir, permission="750")
            h.chown(pdir, u, "users")
            for k in range(rng.randint(*sd["csv_files_per_project"])):
                path = f"{pdir}/d{k:02d}.csv"
                rows = max(100, int(rng.randint(*sd["csv_rows"]) * scale))
                data = csv_rows(rng, rows, u)
                retry(lambda: h.create(path, data, user=u))
                files.append(path)
        for b in range(sd["binary_files_per_user"]):
            path = f"{home}/bin/blob_{b}.bin"
            size = int(rng.randint(*sd["binary_mb"]) * scale * 1024 * 1024)
            brng = random.Random(rng.random())                         # fixed content, so a retry writes the same bytes
            blob = b"".join(brng.randbytes(min(CHUNK, size - i)) for i in range(0, size, CHUNK))
            retry(lambda: put_bytes(h, path, blob, u))
            files.append(path)
        inv["files"][u] = files
    return inv


# ---------------------------------------------------------------------------------------------
class User(threading.Thread):
    def __init__(self, name: str, cfg: dict, inv: dict, log: OpLog, stop: threading.Event):
        super().__init__(name=name, daemon=True)
        self.u, self.cfg, self.log, self.stop_ev = name, cfg, log, stop
        self.w = cfg["workload"]
        self.prof = self.w["profiles"][cfg["workload_profile"]]
        # think times and op types come from their own stream, so an operation that fails (and so
        # draws fewer numbers) does not shift the rest of the user's schedule; each operation's own
        # choices (file, rows, values) come from a generator keyed by the operation's index
        self.sched = sub_rng(cfg["seed"], "user", name, "schedule")
        self.rng = sub_rng(cfg["seed"], "user", name, "op", 0)
        self.k = 0
        self.h = WebHDFS(cfg["cluster"]["namenode_url"], user=name)
        self.files = [f for f in inv["files"].get(name, []) if f.endswith(".csv")]
        self.blobs = [f for f in inv["files"].get(name, []) if f.endswith(".bin")]
        self.shared = list(inv["shared"])
        self.scratch: list[str] = []
        self.n_new = 0
        ops = self.w["op_weights"]
        self.op_names, self.op_w = list(ops), list(ops.values())

    def run(self):
        while not self.stop_ev.is_set():
            if self.stop_ev.wait(self.sched.expovariate(1.0 / self.prof["think_time_s"])):
                break
            op = self.sched.choices(self.op_names, self.op_w)[0]
            self.k += 1
            self.rng = sub_rng(self.cfg["seed"], "user", self.u, "op", self.k)
            getattr(self, "op_" + op)()

    def _do(self, op: str, path: str, fn, nbytes: int | None = None):
        t = time.time()
        try:
            res = fn()
            n = nbytes if nbytes is not None else (len(res) if isinstance(res, (bytes, bytearray)) else None)
            self.log.write(user=self.u, op=op, path=path, bytes=n, dur_ms=round((time.time() - t) * 1000, 1), ok=True)
            return True, res
        except (WebHDFSError, OSError) as e:
            status = getattr(e, "status", None)
            self.log.write(user=self.u, op=op, path=path, dur_ms=round((time.time() - t) * 1000, 1), ok=False,
                           status=status, err=str(e)[:200])
            if status == 404:
                for lst in (self.files, self.blobs, self.scratch):
                    if path in lst:
                        lst.remove(path)
            return False, None

    def _pick(self, lst):
        return lst[self.rng.randrange(len(lst))] if lst else None

    def op_read_own(self):
        p = self._pick(self.files + self.blobs)
        if p:
            self._do("read", p, lambda: self.h.open(p))

    def op_read_shared(self):
        p = self._pick(self.shared)
        if p:
            self._do("read_shared", p, lambda: self.h.open(p))

    def op_write_new(self):
        self.n_new += 1
        p = f"/data/{self.u}/scratch/new_{self.n_new:05d}.csv"
        data = csv_rows(self.rng, self.rng.randint(*self.w["new_file_rows"]), self.u, start_id=10**7 + self.n_new * 10**5)
        if self._do("create", p, lambda: self.h.create(p, data), nbytes=len(data))[0]:
            self.scratch.append(p)

    def op_append_records(self):
        p = self._pick(self.files)
        if p:
            data = csv_rows(self.rng, self.rng.randint(*self.w["append_rows"]), self.u, start_id=2 * 10**7 + self.rng.randrange(10**6))
            self._do("append", p, lambda: self.h.append(p, data), nbytes=len(data))

    def op_list_dir(self):
        d = self._pick([f"/data/{self.u}/p{k}" for k in range(self.cfg["workload"]["seed_data"]["projects_per_user"])] + [f"/data/{self.u}/scratch", "/shared/reference"])
        self._do("list", d, lambda: self.h.list(d), nbytes=0)

    def op_overwrite_own(self):
        """Legitimate modification: the owner rewrites a dataset with some rows corrected."""
        p = self._pick(self.files)
        if not p:
            return
        ok, data = self._do("read", p, lambda: self.h.open(p))
        if not ok:
            return
        lines = data.split(b"\n")
        for _ in range(max(1, len(lines) // 100)):
            i = self.rng.randrange(len(lines))
            parts = lines[i].split(b",")
            if len(parts) == 5:
                parts[3] = f"{self.rng.lognormvariate(3.5, 1.0):.2f}".encode()
                lines[i] = b",".join(parts)
        new = b"\n".join(lines)
        self._do("overwrite", p, lambda: self.h.create(p, new), nbytes=len(new))

    def op_rename_archive(self):
        p = self._pick(self.scratch)
        if p:
            dst = p.replace("/scratch/", "/archive/")
            if self._do("rename", p, lambda: self.h.rename(p, dst), nbytes=0)[0]:
                self.scratch.remove(p)

    def op_delete_scratch(self):
        p = self._pick(self.scratch)
        if p:
            self._do("delete", p, lambda: self.h.delete(p), nbytes=0)
            if p in self.scratch:
                self.scratch.remove(p)

    def op_stat(self):
        p = self._pick(self.files + self.shared)
        if p:
            self._do("stat", p, lambda: self.h.status(p), nbytes=0)


class Batch(threading.Thread):
    """TestDFSIO-style write-then-read job, and HiBench-style scan of a project directory."""

    def __init__(self, kind: str, cfg: dict, inv: dict, log: OpLog, stop: threading.Event):
        super().__init__(name=kind, daemon=True)
        self.kind, self.cfg, self.inv, self.log, self.stop_ev = kind, cfg, inv, log, stop
        self.w = cfg["workload"]
        self.prof = self.w["profiles"][cfg["workload_profile"]]
        self.rng = sub_rng(cfg["seed"], "batch", kind)
        # the scan job reads with the superuser (an analytics service with read access to all data)
        self.user = "svc_batch" if kind == "batch" else cfg["cluster"]["superuser"]
        self.h = WebHDFS(cfg["cluster"]["namenode_url"], user=self.user)
        self.k = 0

    def run(self):
        every = self.prof["batch_every_s" if self.kind == "batch" else "scan_every_s"]
        # stagger first start
        if self.stop_ev.wait(self.rng.uniform(0.2, 1.0) * every):
            return
        while not self.stop_ev.is_set():
            self.k += 1
            t = time.time()
            try:
                n = self.batch() if self.kind == "batch" else self.scan()
                self.log.write(user=self.user, op=f"{self.kind}_job", path=None, bytes=n,
                               dur_ms=round((time.time() - t) * 1000, 1), ok=True, job=self.k)
            except (WebHDFSError, OSError) as e:
                self.log.write(user=self.user, op=f"{self.kind}_job", path=None, ok=False, job=self.k,
                               dur_ms=round((time.time() - t) * 1000, 1), err=str(e)[:200])
            if self.stop_ev.wait(every):
                break

    def batch(self) -> int:
        base = f"/benchmarks/io_{self.k:04d}"
        n = 0
        size = self.w["batch_file_mb"] * 1024 * 1024
        if self.cfg["workload_profile"] == "smoke":
            size //= 8
        for i in range(self.w["batch_files"]):
            put_large(self.h, f"{base}/f{i}", self.rng, size, self.user)
            n += size
        for i in range(self.w["batch_files"]):
            n += len(self.h.open(f"{base}/f{i}"))
        self.h.delete(base, recursive=True)
        return n

    def scan(self) -> int:
        u = self.inv["users"][self.rng.randrange(len(self.inv["users"]))]
        d = f"/data/{u}/p{self.rng.randrange(self.cfg['workload']['seed_data']['projects_per_user'])}"
        n = 0
        for st in self.h.list(d):
            if st["type"] == "FILE":
                p = f"{d}/{st['pathSuffix']}"
                t = time.time()
                try:
                    data = self.h.open(p)
                    n += len(data)
                    self.log.write(user=self.user, op="scan_read", path=p, bytes=len(data),
                                   dur_ms=round((time.time() - t) * 1000, 1), ok=True)
                except WebHDFSError as e:
                    self.log.write(user=self.user, op="scan_read", path=p, ok=False, status=e.status,
                                   dur_ms=round((time.time() - t) * 1000, 1), err=str(e)[:200])
        return n


def run(cfg: dict, inv: dict, out: Path) -> None:
    t0, dur = cfg["t0_epoch"], cfg["duration_s"]
    log = OpLog(out, t0)
    if time.time() < t0:
        time.sleep(t0 - time.time())
    stop = threading.Event()
    threads = [User(u, cfg, inv, log, stop) for u in inv["users"]]
    threads += [Batch("batch", cfg, inv, log, stop), Batch("scan", cfg, inv, log, stop)]
    for t in threads:
        t.start()
    stop.wait(max(0.0, t0 + dur - time.time()))
    stop.set()
    for t in threads:
        t.join(timeout=120)
    log.write(user=None, op="workload_end", path=None, ok=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["seed", "run"])
    ap.add_argument("--config", required=True)
    a = ap.parse_args()
    cfg = json.load(open(a.config))
    run_dir = Path(a.config).parent
    if a.cmd == "seed":
        inv = seed(cfg)
        json.dump(inv, open(run_dir / "inventory.json", "w"), indent=1)
        print(json.dumps({"users": len(inv["users"]), "files": sum(map(len, inv["files"].values()))}))
    else:
        run(cfg, json.load(open(run_dir / "inventory.json")), run_dir / "workload_oplog.jsonl")


if __name__ == "__main__":
    main()
