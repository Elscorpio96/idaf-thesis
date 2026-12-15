"""Host-side control of the Docker HDFS testbed for the injector and the run orchestrator.

Everything goes through the `docker` CLI so the injector needs no extra Python packages. Container
names follow testbed/gen_compose.py: idaf-namenode, idaf-dn1..N, idaf-client, idaf-attacker.
"""
from __future__ import annotations

import json
import re
import subprocess
import time
from dataclasses import dataclass, field

DATA_DIR = "/tmp/hadoop-hadoop/dfs/data"

_FILE_RE = re.compile(r"^(/\S*) (\d+) bytes, replicated: replication=(\d+), (\d+) block\(s\)")
_BLOCK_RE = re.compile(r"^\d+\. (\S+):(blk_\d+)_(\d+) len=(\d+)( Live_repl=(\d+))?.*?\[(.*)\]\s*$")
_LOC_RE = re.compile(r"DatanodeInfoWithStorage\[([\d.]+):\d+,")


def sh(args: list[str], check: bool = True, timeout: float = 600, input: str | None = None) -> str:
    r = subprocess.run(args, capture_output=True, text=True, timeout=timeout, input=input)
    if check and r.returncode != 0:
        raise RuntimeError(f"{' '.join(args[:6])} ... failed ({r.returncode}): {r.stderr.strip()[-500:]}")
    return r.stdout


def dexec(container: str, cmd: list[str], user: str | None = None, check: bool = True, detach: bool = False,
          timeout: float = 600, input: str | None = None) -> str:
    args = ["docker", "exec"]
    if input is not None:
        args.append("-i")
    if detach:
        args.append("-d")
    if user:
        args += ["-u", user]
    return sh(args + [container, *cmd], check=check, timeout=timeout, input=input)


@dataclass
class FileBlocks:
    path: str
    size: int
    blocks: list = field(default_factory=list)   # [{"block_id", "genstamp", "len", "nodes": [...]}]


def parse_fsck(text: str, ip_to_node: dict[str, str]) -> dict[str, FileBlocks]:
    """Parse `hdfs fsck <path> -files -blocks -locations` into {path: FileBlocks}."""
    files: dict[str, FileBlocks] = {}
    cur: FileBlocks | None = None
    for line in text.splitlines():
        m = _FILE_RE.match(line)
        if m:
            cur = FileBlocks(m.group(1), int(m.group(2)))
            files[cur.path] = cur
            continue
        m = _BLOCK_RE.match(line.strip())
        if m and cur is not None:
            nodes = [ip_to_node.get(ip, ip) for ip in _LOC_RE.findall(m.group(7))]
            cur.blocks.append({"block_id": m.group(2), "genstamp": int(m.group(3)), "len": int(m.group(4)),
                               "nodes": nodes})
    return files


def block_map(files: dict[str, FileBlocks]) -> dict[str, list[str]]:
    """{block_id: [nodes]} in the format idaf_data.idaf_tb.labels expects."""
    return {b["block_id"]: list(b["nodes"]) for f in files.values() for b in f.blocks}


class Cluster:
    def __init__(self, n_datanodes: int, prefix: str = "idaf"):
        self.prefix = prefix
        self.nodes = [f"dn{i}" for i in range(1, n_datanodes + 1)]
        self.nn = f"{prefix}-namenode"
        self._ips: dict[str, str] = {}

    def c(self, node: str) -> str:
        return f"{self.prefix}-{node}"

    # --- discovery ------------------------------------------------------------------------
    def ip_map(self, refresh: bool = False) -> dict[str, str]:
        """{ip: node}. IPs are recorded once (a stopped container keeps its address on restart
        in practice, but the first mapping is what the block map was built with)."""
        if refresh or not self._ips:
            for n in self.nodes:
                out = sh(["docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                          self.c(n)], check=False).strip()
                if out:
                    self._ips[out] = n
        return dict(self._ips)

    def live_datanodes(self) -> int:
        out = dexec(self.nn, ["hdfs", "dfsadmin", "-report", "-live"], check=False, timeout=120)
        m = re.search(r"Live datanodes \((\d+)\)", out)
        return int(m.group(1)) if m else 0

    def wait_live(self, n: int, timeout_s: float = 240) -> None:
        t0 = time.time()
        while self.live_datanodes() < n:
            if time.time() - t0 > timeout_s:
                raise TimeoutError(f"fewer than {n} live DataNodes after {timeout_s} s")
            time.sleep(3)

    def fsck(self, path: str = "/") -> tuple[str, dict[str, FileBlocks]]:
        text = dexec(self.nn, ["hdfs", "fsck", path, "-files", "-blocks", "-locations"], check=False, timeout=600)
        return text, parse_fsck(text, self.ip_map())

    def running(self, node: str) -> bool:
        out = sh(["docker", "inspect", "-f", "{{.State.Running}}", self.c(node)], check=False).strip()
        return out == "true"

    def mem_limit(self, node: str) -> int:
        return int(sh(["docker", "inspect", "-f", "{{.HostConfig.Memory}}", self.c(node)]).strip())

    def mem_usage(self, node: str) -> int:
        """Anonymous (non-cache) memory of the container: cgroup v2 `anon`, cgroup v1 `total_rss`.
        Page cache is left out because the kernel reclaims it under pressure."""
        out = dexec(self.c(node), ["sh", "-c", "cat /sys/fs/cgroup/memory.stat 2>/dev/null || "
                                   "cat /sys/fs/cgroup/memory/memory.stat"], check=False)
        stat = dict(line.split()[:2] for line in out.splitlines() if len(line.split()) >= 2)
        for key in ("anon", "total_rss", "rss"):
            if key in stat:
                return int(stat[key])
        return 0

    # --- block replica files --------------------------------------------------------------
    def block_file(self, node: str, block_id: str) -> str | None:
        out = dexec(self.c(node), ["find", DATA_DIR, "-path", "*finalized*", "-name", block_id], check=False)
        paths = [p for p in out.split() if p.endswith(block_id)]
        return paths[0] if paths else None

    def edit_replica(self, node: str, path: str, edits: list[dict]) -> dict:
        """Apply byte edits to a replica file inside the DataNode, keeping its size and mtime.

        edits: [{"offset": int, "xor": int}] (bit flips) or [{"offset": int, "data_hex": str}] (overwrite).
        The .meta checksum file is left untouched, so HDFS can detect the change only when a client
        or the block scanner reads the replica.
        """
        script = r'''
import json, os, sys
p = sys.argv[1]; edits = json.loads(sys.stdin.read())
st = os.stat(p); out = []
with open(p, "r+b") as f:
    for e in edits:
        off = e["offset"] % max(1, st.st_size)
        f.seek(off)
        if "xor" in e:
            old = f.read(1)
            new = bytes([old[0] ^ e["xor"]]); f.seek(off); f.write(new)
            out.append({"offset": off, "old": old.hex(), "new": new.hex()})
        else:
            data = bytes.fromhex(e["data_hex"])[: st.st_size - off]
            f.write(data)
            out.append({"offset": off, "n": len(data)})
os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))
print(json.dumps({"size": st.st_size, "edits": out}))
'''
        out = dexec(self.c(node), ["python3", "-c", script, path], user="root", input=json.dumps(edits))
        return json.loads(out)

    # --- availability faults ----------------------------------------------------------------
    def kill(self, node: str, signal: str = "KILL") -> None:
        if signal == "KILL":
            sh(["docker", "kill", self.c(node)], check=False)
        else:
            sh(["docker", "stop", "-t", "20", self.c(node)], check=False)

    def start(self, node: str) -> str | None:
        """Start a stopped DataNode. Returns its new IP if Docker gave it a different one (it should
        not: gen_compose.py pins every address); the IP map is updated either way."""
        sh(["docker", "start", self.c(node)], check=False)
        ip = sh(["docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                 self.c(node)], check=False).strip()
        old = [k for k, v in self._ips.items() if v == node]
        if ip and old and old[0] != ip:
            del self._ips[old[0]]
            self._ips[ip] = node
            return ip
        return None

    def netem_supported(self, node: str) -> bool:
        """True if the kernel has sch_netem (tc netem). Some kernels (for example the cloud sandbox
        used for the setup checks) lack it; the injector then falls back to iptables."""
        if not hasattr(self, "_netem_ok"):
            r = subprocess.run(["docker", "exec", "-u", "root", self.c(node), "tc", "qdisc", "add", "dev", "eth0",
                                "root", "netem", "delay", "0ms"], capture_output=True, text=True)
            self._netem_ok = r.returncode == 0
            if self._netem_ok:
                dexec(self.c(node), ["tc", "qdisc", "del", "dev", "eth0", "root"], user="root", check=False)
        return self._netem_ok

    def netem(self, node: str, loss_pct: float | None, delay_ms: float = 0) -> str:
        """Packet loss on the DataNode's egress (and, for a partition, both directions).
        Returns the method used: "netem" (loss and delay) or "iptables" (loss only, statistic match)."""
        c = self.c(node)
        dexec(c, ["tc", "qdisc", "del", "dev", "eth0", "root"], user="root", check=False)
        for chain in ("OUTPUT", "INPUT"):
            dexec(c, ["iptables", "-F", chain], user="root", check=False)
        if loss_pct is None or loss_pct <= 0:
            return "cleared"
        if loss_pct >= 100:      # partition: drop everything on eth0 in both directions
            dexec(c, ["iptables", "-A", "OUTPUT", "-o", "eth0", "-j", "DROP"], user="root")
            dexec(c, ["iptables", "-A", "INPUT", "-i", "eth0", "-j", "DROP"], user="root")
            return "iptables"
        if self.netem_supported(node):
            cmd = ["tc", "qdisc", "replace", "dev", "eth0", "root", "netem", "loss", f"{loss_pct}%"]
            if delay_ms:
                cmd += ["delay", f"{delay_ms}ms"]
            dexec(c, cmd, user="root")
            return "netem"
        dexec(c, ["iptables", "-A", "OUTPUT", "-o", "eth0", "-m", "statistic", "--mode", "random",
                  "--probability", f"{loss_pct / 100:.4f}", "-j", "DROP"], user="root")
        return "iptables"

    def stress(self, node: str, vm_bytes: int, cpu_workers: int, timeout_s: int) -> None:
        """stress-ng inside the DataNode container, so it counts against that container's memory
        and CPU limits (cgroup), as a co-located noisy process would."""
        self.stress_stop(node)
        cmd = ["stress-ng", "--timeout", f"{max(1, int(timeout_s))}s", "--quiet"]
        if cpu_workers:
            cmd += ["--cpu", str(cpu_workers)]
        if vm_bytes > 0:
            cmd += ["--vm", "1", "--vm-bytes", str(int(vm_bytes)), "--vm-keep"]
        dexec(self.c(node), cmd, detach=True, check=False)

    def stress_stop(self, node: str, wait_s: float = 10.0) -> None:
        """Stop stress-ng and wait until its processes have exited (and freed their memory)."""
        dexec(self.c(node), ["pkill", "-f", "stress-ng"], check=False)
        t0 = time.time()
        while time.time() - t0 < wait_s and dexec(self.c(node), ["pgrep", "-f", "stress-ng"], check=False).strip():
            time.sleep(0.2)

    def disk_fill(self, node: str, mb: int) -> None:
        dexec(self.c(node), ["fallocate", "-l", f"{int(mb)}M", f"{DATA_DIR}/idaf_fill.bin"], check=False)

    def disk_unfill(self, node: str) -> None:
        dexec(self.c(node), ["rm", "-f", f"{DATA_DIR}/idaf_fill.bin"], check=False)

    # --- attacker container (WebHDFS API actions) -------------------------------------------
    def agent(self, actions: list[dict], container: str | None = None) -> list[dict]:
        out = dexec(container or f"{self.prefix}-attacker",
                    ["python3", "/opt/idaf/injector/agent.py"], input=json.dumps(actions), timeout=1800)
        return json.loads(out)
