"""Telemetry collectors for the IDAF testbed (build step 6). All run on the host and publish to the
telemetry bus (JSON Lines per topic, plus Kafka when a broker is configured).

Topics:
  audit     NameNode audit log, one record per line, parsed (allowed, ugi, ip, cmd, src, dst, perm, proto)
  dnlog     DataNode and NameNode daemon log lines (docker logs), raw text plus node, level, logger
  metrics   every `metrics_every_s`: per container CPU, memory, network and block I/O (Docker API),
            NameNode FSNamesystem gauges and per-DataNode activity counters (JMX over HTTP)
  replica   replica scanner: SHA-256 of finalized block replica files on each DataNode, read
            straight from disk at a bounded rate, rotating through all replicas
  smart     disk-health emulator (testbed/emulator/emulator.py)

The replica scanner is an observation the IDAF integrity engine can use (replicas of one block
that disagree, or a replica whose hash changed without a write). It reads files directly, so it
does not trigger HDFS's own checksum reporting, which stays the `checksum_only` baseline.
"""
from __future__ import annotations

import http.client
import json
import re
import socket
import subprocess
import threading
import time
import urllib.request
from pathlib import Path

AUDIT_RE = re.compile(r"^(\S+ \S+) INFO FSNamesystem\.audit: (.*)$")
LOG_RE = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3})\s+(\w+)\s+(\S+)")

SCAN_SCRIPT = r'''
import hashlib, json, os, sys
root, start, budget, maxn = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
files = []
for d, _, fs in os.walk(root):
    if "finalized" in d:
        files += [os.path.join(d, f) for f in fs if f.startswith("blk_") and not f.endswith(".meta")]
files.sort()
out, used, k = [], 0, 0
n = len(files)
while n and used < budget and k < min(n, maxn):
    p = files[(start + k) % n]; k += 1
    try:
        st = os.stat(p); h = hashlib.sha256()
        with open(p, "rb") as f:
            for b in iter(lambda: f.read(1 << 20), b""):
                h.update(b)
        used += st.st_size
        out.append({"block_id": os.path.basename(p), "len": st.st_size, "mtime": st.st_mtime, "sha256": h.hexdigest()})
    except OSError:
        pass
print(json.dumps({"n_replicas": n, "next": (start + k) % max(1, n), "hashes": out}))
'''


class _UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path: str):
        super().__init__("localhost", timeout=30)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(30)
        self.sock.connect(self.path)


def docker_stats(container: str, sock: str = "/var/run/docker.sock") -> dict | None:
    c = _UnixHTTP(sock)
    try:
        c.request("GET", f"/containers/{container}/stats?stream=false&one-shot=true")
        r = c.getresponse()
        if r.status != 200:
            return None
        s = json.loads(r.read())
    except OSError:
        return None
    finally:
        c.close()
    mem = s.get("memory_stats", {})
    st = mem.get("stats", {})
    net = s.get("networks", {}) or {}
    blk = (s.get("blkio_stats", {}) or {}).get("io_service_bytes_recursive") or []
    return {
        "cpu_total_ns": s.get("cpu_stats", {}).get("cpu_usage", {}).get("total_usage"),
        "system_cpu_ns": s.get("cpu_stats", {}).get("system_cpu_usage"),
        "online_cpus": s.get("cpu_stats", {}).get("online_cpus"),
        "throttled_ns": s.get("cpu_stats", {}).get("throttling_data", {}).get("throttled_time"),
        "mem_usage": mem.get("usage"), "mem_limit": mem.get("limit"),
        "mem_rss": st.get("total_rss", st.get("rss", st.get("anon"))),
        "mem_cache": st.get("total_cache", st.get("cache", st.get("file"))),
        "net_rx_bytes": sum(v.get("rx_bytes", 0) for v in net.values()),
        "net_tx_bytes": sum(v.get("tx_bytes", 0) for v in net.values()),
        "net_rx_dropped": sum(v.get("rx_dropped", 0) for v in net.values()),
        "net_tx_dropped": sum(v.get("tx_dropped", 0) for v in net.values()),
        "blk_read_bytes": sum(b.get("value", 0) for b in blk if b.get("op", "").lower() == "read"),
        "blk_write_bytes": sum(b.get("value", 0) for b in blk if b.get("op", "").lower() == "write"),
        "pids": s.get("pids_stats", {}).get("current"),
    }


def jmx(url: str) -> list[dict]:
    try:
        with urllib.request.urlopen(url, timeout=5) as r:
            return json.loads(r.read()).get("beans", [])
    except (OSError, ValueError):
        return []


NN_KEYS = ["CapacityTotal", "CapacityUsed", "CapacityRemaining", "BlocksTotal", "FilesTotal", "MissingBlocks",
           "CorruptBlocks", "UnderReplicatedBlocks", "LowRedundancyBlocks", "PendingReplicationBlocks",
           "PendingDeletionBlocks", "ExcessBlocks", "NumLiveDataNodes", "NumDeadDataNodes", "NumStaleDataNodes",
           "VolumeFailuresTotal", "TotalLoad", "ScheduledReplicationBlocks"]
DN_ACT_KEYS = ["BytesWritten", "BytesRead", "BlocksWritten", "BlocksRead", "BlocksReplicated", "BlocksRemoved",
               "BlocksVerified", "BlockVerificationFailures", "ReadsFromLocalClient", "ReadsFromRemoteClient",
               "WritesFromRemoteClient", "VolumeFailures", "DatanodeNetworkErrors", "ReadBlockOpAvgTime",
               "WriteBlockOpAvgTime", "BlockChecksumOpNumOps", "HeartbeatsAvgTime", "IncrementalBlockReportsNumOps"]


class Collectors:
    def __init__(self, cluster, bus, run_dir: Path, cfg: dict, t0: float, time_scale: float = 1.0):
        self.cl, self.bus, self.run_dir, self.cfg = cluster, bus, Path(run_dir), cfg
        self.t0, self.scale = t0, time_scale
        self.stop_ev = threading.Event()
        self.threads: list[threading.Thread] = []
        self.procs: list[subprocess.Popen] = []
        self.ips = {n: ip for ip, n in cluster.ip_map().items()}
        self.nn_ip = subprocess.run(["docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                                     cluster.nn], capture_output=True, text=True).stdout.strip()

    def start(self) -> None:
        targets = [(self.audit, ())]
        for node in ["namenode", *self.cl.nodes]:
            targets.append((self.daemon_log, (node,)))
        targets.append((self.metrics, ()))
        for node in self.cl.nodes:
            targets.append((self.scanner, (node,)))
        for fn, args in targets:
            t = threading.Thread(target=fn, args=args, daemon=True, name=f"{fn.__name__}{args}")
            t.start()
            self.threads.append(t)

    def stop(self) -> None:
        self.stop_ev.set()
        for p in self.procs:
            p.terminate()
        for t in self.threads:
            t.join(timeout=30)

    # --- audit log --------------------------------------------------------------------------
    def audit(self) -> None:
        path = self.run_dir / "logs" / "namenode" / "hdfs-audit.log"
        while not path.exists() and not self.stop_ev.wait(1):
            pass
        with open(path, errors="replace") as f:
            f.seek(0, 2)                        # from t0 on; the full file stays in the run directory
            buf = ""
            while True:
                chunk = f.read()
                if chunk:
                    buf += chunk
                    *lines, buf = buf.split("\n")
                    for line in lines:
                        m = AUDIT_RE.match(line)
                        if m:
                            rec = {"ts": m.group(1)}
                            for kv in m.group(2).split("\t"):
                                k, _, v = kv.partition("=")
                                rec[k] = v
                            rec["ip"] = rec.get("ip", "").lstrip("/")
                            self.bus.publish("audit", rec)
                elif self.stop_ev.wait(0.2):
                    break

    # --- daemon logs ------------------------------------------------------------------------
    def daemon_log(self, node: str) -> None:
        since = str(int(self.t0))
        container = f"idaf-{node}"
        while not self.stop_ev.is_set():
            p = subprocess.Popen(["docker", "logs", "-f", "--since", since, container], stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, text=True, errors="replace")
            self.procs.append(p)
            for line in p.stdout:
                line = line.rstrip("\n")
                m = LOG_RE.match(line)
                rec = {"node": node, "line": line}
                if m:
                    rec.update(ts=m.group(1), level=m.group(2), logger=m.group(3))
                self.bus.publish("dnlog", rec)
                if self.stop_ev.is_set():
                    break
            p.wait()
            since = str(int(time.time()))       # container stopped (node failure): follow it again after restart
            if self.stop_ev.wait(2):
                break

    # --- metrics ----------------------------------------------------------------------------
    def metrics(self) -> None:
        every = self.cfg["collectors"]["metrics_every_s"]
        containers = ["namenode", *self.cl.nodes]
        extra = ["client", "attacker", "kafka"]   # testbed services, monitored for the memory budget
        while not self.stop_ev.is_set():
            t = time.time()
            for n in containers + extra:
                s = docker_stats(f"idaf-{n}")
                if s is None and n in extra:
                    continue
                self.bus.publish("metrics", {"node": n, "source": "docker", "up": s is not None and self.cl.running(n),
                                             **(s or {})})
            beans = jmx(f"http://{self.nn_ip}:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem*")
            nn = {}
            for b in beans:
                nn.update({k: b[k] for k in NN_KEYS if k in b})
            if nn:
                self.bus.publish("metrics", {"node": "namenode", "source": "jmx", **nn})
            for n in self.cl.nodes:
                beans = jmx(f"http://{self.ips.get(n, n)}:9864/jmx?qry=Hadoop:service=DataNode,name=*")
                rec = {}
                for b in beans:
                    if "DataNodeActivity" in b.get("name", ""):
                        rec.update({k: b[k] for k in DN_ACT_KEYS if k in b})
                    elif b.get("name", "").endswith("FSDatasetState"):
                        rec.update({k: b.get(k) for k in ("Capacity", "DfsUsed", "Remaining", "NumFailedVolumes",
                                                          "NumBlocksCached") if k in b})
                if rec:
                    self.bus.publish("metrics", {"node": n, "source": "jmx", **rec})
            self.stop_ev.wait(max(0.5, every - (time.time() - t)))

    # --- replica scanner --------------------------------------------------------------------
    def scanner(self, node: str) -> None:
        c = self.cfg["collectors"]["replica_scan"]
        nxt = 0
        while not self.stop_ev.is_set():
            t = time.time()
            if self.cl.running(node):
                r = subprocess.run(["docker", "exec", f"idaf-{node}", "python3", "-c", SCAN_SCRIPT,
                                    "/tmp/hadoop-hadoop/dfs/data", str(nxt), str(c["mb_per_round"] << 20),
                                    str(c["max_replicas_per_round"])], capture_output=True, text=True, timeout=300)
                try:
                    out = json.loads(r.stdout)
                    nxt = out["next"]
                    for h in out["hashes"]:
                        self.bus.publish("replica", {"node": node, "n_replicas": out["n_replicas"], **h})
                except (ValueError, KeyError):
                    pass
            self.stop_ev.wait(max(1.0, c["every_s"] - (time.time() - t)))
