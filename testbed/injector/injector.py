"""IDAF-TB injector: executes one run plan's incidents on the Docker HDFS testbed and writes the
label log (ground truth).

The run plan (idaf_data/idaf_tb/schedule.py) fixes what happens and when: scenario, intensity,
target nodes, start, end, gradual or sudden, precursor start. The injector fixes how, using
configs/testbed.yaml, and draws every remaining choice (which file, which block, which byte) from a
random generator seeded by the plan seed and the incident id, so a replay of the same plan makes
the same choices as far as the cluster state allows (the files that exist and where their replicas
are can differ slightly between runs because they depend on HDFS placement).

Label log: JSON Lines, schema in idaf_data/idaf_tb/labels.py. `t_s` is seconds since t0 on the
host clock (the one clock every container shares). Events written here:
  incident_start / incident_end          planned and actual times, scenario, label, intensity, targets
  precursor_start                        gradual faults only
  block_tampered | block_corrupted | block_overwritten | block_deleted | block_inserted
                                         one event per damaged replica (block_id, node, path, cls)
  file_modified | file_encrypted | file_deleted | records_inserted   file-level ground truth
  node_down / node_up                    DataNode stopped or unreachable, and back
  fault_level                            resource or network pressure level (gradual ramps)
`cls` on damage events is malicious, accidental or (for low replicas) availability, so compound
incidents keep the class of each part (needed for H2).

The detailed action record (agent results, byte offsets, commands) goes to injector_actions.jsonl.
"""
from __future__ import annotations

import hashlib
import json
import random
import threading
import time
import traceback
from pathlib import Path

from cluster import Cluster, FileBlocks


def incident_rng(seed: int, incident_id: str, *extra) -> random.Random:
    h = hashlib.sha256("|".join([str(seed), incident_id, *map(str, extra)]).encode()).digest()
    return random.Random(int.from_bytes(h[:8], "big"))


class JsonlLog:
    def __init__(self, path: Path, t0: float):
        self.f = open(path, "a", buffering=1)
        self.t0 = t0
        self.lock = threading.Lock()

    def emit(self, event: str, t_wall: float | None = None, **fields) -> None:
        t = time.time() if t_wall is None else t_wall
        rec = {"t_s": round(t - self.t0, 3), "event": event, **fields}
        with self.lock:
            self.f.write(json.dumps(rec, default=str) + "\n")


class Injector:
    def __init__(self, plan: dict, cfg: dict, cluster: Cluster, run_dir: Path, t0: float, time_scale: float = 1.0):
        self.plan, self.cfg, self.cl = plan, cfg, cluster
        self.icfg = cfg["injector"]
        self.su = cfg["cluster"]["superuser"]
        self.t0, self.scale = t0, time_scale
        run_dir.mkdir(parents=True, exist_ok=True)
        self.run_dir = run_dir
        self.labels = JsonlLog(run_dir / "label_log.jsonl", t0)
        self.actions = JsonlLog(run_dir / "injector_actions.jsonl", t0)
        self.errors: list[str] = []

    # --- time -------------------------------------------------------------------------------
    def wall(self, plan_s: float) -> float:
        return self.t0 + plan_s * self.scale

    def sleep_until(self, plan_s: float) -> None:
        d = self.wall(plan_s) - time.time()
        if d > 0:
            time.sleep(d)

    # --- main loop --------------------------------------------------------------------------
    def run(self) -> None:
        threads = []
        for inc in self.plan["incidents"]:
            t = threading.Thread(target=self._incident, args=(inc,), name=inc["incident_id"], daemon=True)
            t.start()
            threads.append(t)
        for t in threads:
            t.join()

    def _incident(self, inc: dict) -> None:
        iid = inc["incident_id"]
        rng = incident_rng(self.plan["seed"], iid)
        if inc.get("precursor_start_s") is not None:
            self.sleep_until(inc["precursor_start_s"])
            self.labels.emit("precursor_start", incident_id=iid, scenario=inc["scenario"],
                             nodes=inc["targets"], planned_s=inc["precursor_start_s"] * self.scale)
            pre = getattr(self, f"_pre_{inc['scenario']}", None)
            if pre:
                try:
                    pre(inc, rng)
                except Exception as e:  # noqa: BLE001 - recorded, run continues
                    self._fail(iid, "precursor", e)
        self.sleep_until(inc["start_s"])
        self.labels.emit("incident_start", incident_id=iid, scenario=inc["scenario"], label=inc["label"],
                         family=inc["family"], intensity=inc["intensity"], mode=inc.get("mode"),
                         targets=inc["targets"], secondary_targets=inc.get("secondary_targets", []),
                         planned_s=inc["start_s"] * self.scale)
        try:
            getattr(self, f"_do_{inc['scenario']}")(inc, rng)
        except Exception as e:  # noqa: BLE001
            self._fail(iid, "execute", e)
        late = time.time() > self.wall(inc["end_s"]) + 1
        self.sleep_until(inc["end_s"])
        self.labels.emit("incident_end", incident_id=iid, planned_s=inc["end_s"] * self.scale, overran=late)

    def _fail(self, iid: str, stage: str, e: Exception) -> None:
        msg = f"{iid} {stage}: {e!r}"
        self.errors.append(msg)
        self.actions.emit("error", incident_id=iid, stage=stage, error=repr(e), tb=traceback.format_exc()[-2000:])

    # --- helpers ----------------------------------------------------------------------------
    def _files_on(self, node: str | None, under: str = "/data") -> tuple[dict[str, FileBlocks], list[FileBlocks]]:
        """User data files (not scratch output) and those with at least one replica on `node`."""
        _, files = self.cl.fsck(under)
        self._snapshot(files)
        files = {p: f for p, f in files.items() if p.startswith("/data/u") and f.blocks}
        on = [f for f in files.values() if node is None or any(node in b["nodes"] for b in f.blocks)]
        # prefer the users' datasets (project and binary directories) over workload scratch output
        ds = [f for f in on if "/p" in f.path or "/bin/" in f.path]
        return files, sorted(ds or on or files.values(), key=lambda f: f.path)

    def _snapshot(self, files: dict) -> None:
        """Keep every block map the injector sees, so blocks created after t0 can be labelled."""
        d = self.run_dir / "block_maps"
        d.mkdir(exist_ok=True)
        t = round(time.time() - self.t0, 1)
        with open(d / f"injector_{t:09.1f}.json", "w") as f:
            json.dump({b["block_id"]: b["nodes"] for fb in files.values() for b in fb.blocks}, f)

    def _emit_blocks(self, iid: str, event: str, fb: FileBlocks, cls: str, t_wall: float,
                     only: set | None = None) -> None:
        for b in fb.blocks:
            if only is not None and b["block_id"] not in only:
                continue
            for n in b["nodes"]:
                self.labels.emit(event, t_wall=t_wall, incident_id=iid, block_id=b["block_id"], node=n,
                                 path=fb.path, cls=cls)

    def _cred(self, rng: random.Random, victim: str, force_su: bool = False) -> str:
        return self.su if force_su or rng.random() < self.icfg["stolen_superuser_prob"] else victim

    @staticmethod
    def _victim(path: str) -> str:
        return path.split("/")[2]

    def _paced(self, inc: dict, items: list, fn, frac: float = 1.0) -> None:
        """Run fn(item) for each item, spread evenly over the first `frac` of the incident window."""
        span = (inc["end_s"] - inc["start_s"]) * frac
        for k, it in enumerate(items):
            self.sleep_until(inc["start_s"] + span * k / max(1, len(items)))
            fn(it)

    def _agent(self, iid: str, actions: list[dict]) -> list[dict]:
        res = self.cl.agent(actions)
        for r in res:
            self.actions.emit("agent", incident_id=iid, **{k: v for k, v in r.items() if k != "files"})
        return res

    # --- API-level malicious actions --------------------------------------------------------
    def _overwrite(self, inc: dict, rng: random.Random, node: str, intensity: str, cls: str = "malicious") -> None:
        iid = inc["incident_id"]
        files, cand = self._files_on(node)
        f0 = cand[rng.randrange(len(cand))]
        victim = self._victim(f0.path)
        if intensity in ("single_file",):
            targets = [f0]
        elif intensity == "directory":
            d = f0.path.rsplit("/", 1)[0]
            targets = [f for f in files.values() if f.path.rsplit("/", 1)[0] == d]
        else:   # bulk, across users
            targets = rng.sample(cand, min(self.icfg["overwrite"]["bulk_files"], len(cand)))
        user = self._cred(rng, victim, force_su=(intensity == "bulk"))
        res = self._agent(iid, [{"op": "overwrite_modify", "path": f.path, "user": user, "seed": rng.randrange(2**31),
                                 "row_change_frac": self.icfg["overwrite"]["row_change_frac"]} for f in targets])
        for f, r in zip(targets, res):
            if r["ok"]:
                self.labels.emit("file_modified", t_wall=r["t_end"], incident_id=iid, path=f.path, user=user,
                                 client="attacker", rows_changed=r.get("rows_changed"), cls=cls)
                self._emit_blocks(iid, "block_overwritten", f, cls, r["t_end"])

    def _do_unauthorized_overwrite(self, inc, rng):
        self._overwrite(inc, rng, inc["targets"][0], inc["intensity"])

    def _do_malicious_insertion(self, inc, rng):
        iid = inc["incident_id"]
        files, cand = self._files_on(inc["targets"][0])
        csvs = [f for f in cand if f.path.endswith(".csv")]
        f0 = csvs[rng.randrange(len(csvs))]
        d = f0.path.rsplit("/", 1)[0]
        same = sorted([f for f in files.values() if f.path.rsplit("/", 1)[0] == d and f.path.endswith(".csv")],
                      key=lambda f: f.path)
        others = [f for f in same if f.path != f0.path]
        targets = [f0] + rng.sample(others, min(len(others), self.icfg["insertion"]["files"] - 1))
        user = self._cred(rng, self._victim(f0.path))
        frac = self.icfg["insertion"]["pct"][inc["intensity"]]
        res = self._agent(iid, [{"op": "insert_rows", "path": f.path, "user": user, "frac": frac,
                                 "seed": rng.randrange(2**31)} for f in targets])
        _, after = self.cl.fsck(d)
        self._snapshot(after)
        for f, r in zip(targets, res):
            if not r["ok"] or f.path not in after:
                continue
            before = {b["block_id"]: b["genstamp"] for b in f.blocks}
            changed = {b["block_id"] for b in after[f.path].blocks
                       if b["block_id"] not in before or before[b["block_id"]] != b["genstamp"]}
            self.labels.emit("records_inserted", t_wall=r["t_end"], incident_id=iid, path=f.path, user=user,
                             client="attacker", rows=r.get("rows_inserted"), cls="malicious")
            self._emit_blocks(iid, "block_inserted", after[f.path], "malicious", r["t_end"], only=changed)

    def _do_ransomware_rewrite(self, inc, rng):
        iid = inc["incident_id"]
        files, cand = self._files_on(inc["targets"][0])
        f0 = cand[rng.randrange(len(cand))]
        victim = self._victim(f0.path)
        if inc["intensity"] == "slow":
            d = f0.path.rsplit("/", 1)[0]
            targets = sorted([f for f in files.values() if f.path.rsplit("/", 1)[0] == d], key=lambda f: f.path)
            frac = 1.0
        else:
            targets = sorted([f for f in files.values() if f.path.startswith(f"/data/{victim}/p")], key=lambda f: f.path)
            frac = self.icfg["ransomware"]["burst_window_frac"]
        user = self._cred(rng, victim)
        key = rng.randbytes(16).hex()

        def one(f):
            r = self._agent(iid, [{"op": "encrypt", "path": f.path, "user": user, "key_hex": key}])[0]
            if r["ok"]:
                self.labels.emit("file_encrypted", t_wall=r["t_end"], incident_id=iid, path=f.path, user=user,
                                 client="attacker", cls="malicious")
                self._emit_blocks(iid, "block_overwritten", f, "malicious", r["t_end"])

        if inc["intensity"] == "slow":
            self._paced(inc, targets, one, frac)
        else:
            for f in targets:
                one(f)

    def _do_mass_deletion(self, inc, rng):
        iid = inc["incident_id"]
        files, cand = self._files_on(inc["targets"][0])
        f0 = cand[rng.randrange(len(cand))]
        victim = self._victim(f0.path)
        user = self._cred(rng, victim)
        own = sorted([f for f in files.values() if f.path.startswith(f"/data/{victim}/")], key=lambda f: f.path)

        def delete(path: str, recursive: bool, affected: list[FileBlocks]):
            r = self._agent(iid, [{"op": "delete", "path": path, "user": user, "recursive": recursive}])[0]
            if r["ok"] and r.get("deleted"):
                for f in affected:
                    self.labels.emit("file_deleted", t_wall=r["t_end"], incident_id=iid, path=f.path, user=user,
                                     client="attacker", cls="malicious")
                    self._emit_blocks(iid, "block_deleted", f, "malicious", r["t_end"])

        if inc["intensity"] == "slow":
            pick = sorted(rng.sample(own, min(self.icfg["deletion"]["slow_files"], len(own))), key=lambda f: f.path)
            self._paced(inc, pick, lambda f: delete(f.path, False, [f]))
        else:
            dirs = sorted({f.path.rsplit("/", 1)[0] for f in own if "/p" in f.path})
            for d in rng.sample(dirs, min(self.icfg["deletion"]["burst_projects"], len(dirs))):
                delete(d, True, [f for f in own if f.path.startswith(d + "/")])

    # --- block-file actions (bypass the HDFS API) -------------------------------------------
    def _replicas_on(self, node: str, rng: random.Random) -> list[tuple[dict, FileBlocks]]:
        """All replicas on `node` in a seeded random order. Callers take them in order and skip
        any whose file has gone (the block was rewritten or deleted since the fsck)."""
        _, cand = self._files_on(node)
        reps = [(b, f) for f in cand for b in f.blocks if node in b["nodes"] and b["len"] > 0]
        reps.sort(key=lambda x: x[0]["block_id"])
        rng.shuffle(reps)
        return reps

    def _take(self, iid: str, node: str, reps: list, max_skips: int = 50):
        """Next replica from `reps` whose file exists on `node`: (block, file, path) or None."""
        skips = 0
        while reps and skips <= max_skips:
            b, f = reps.pop(0)
            p = self.cl.block_file(node, b["block_id"])
            if p:
                return b, f, p
            skips += 1
            self.actions.emit("skip", incident_id=iid, reason="replica file not found", block_id=b["block_id"], node=node)
        return None

    def _tamper(self, inc: dict, rng: random.Random, node: str, intensity: str) -> None:
        """Silent tampering on a healthy disk. pattern "bitflip" (default, methodology H2: the same
        byte-level pattern as accidental corruption): 1_byte = 1 bit flip in 1 replica, 1_block = 8
        flips in 1 replica, many_blocks = 8 flips in each of 10 replicas. pattern "region": a
        contiguous region of `region_bytes` replaced instead (kept for an ablation)."""
        iid = inc["incident_id"]
        tc = self.icfg["tampering"]
        k = tc["many_blocks"] if intensity == "many_blocks" else 1
        reps = self._replicas_on(node, rng)
        for _ in range(k):
            got = self._take(iid, node, reps)
            if got is None:
                break
            b, f, p = got
            if tc.get("pattern", "bitflip") == "bitflip":
                n = 1 if intensity == "1_byte" else tc["bits_per_replica"]
                edits = [{"offset": rng.randrange(b["len"]), "xor": 1 << rng.randrange(8)} for _ in range(n)]
            else:
                region = tc["region_bytes"]
                edits = [{"offset": rng.randrange(max(1, b["len"] - region)), "data_hex": rng.randbytes(region).hex()}]
            out = self.cl.edit_replica(node, p, edits)
            t = time.time()
            self.actions.emit("tamper", incident_id=iid, node=node, block_id=b["block_id"], file=p, result=out)
            self.labels.emit("block_tampered", t_wall=t, incident_id=iid, block_id=b["block_id"], node=node,
                             path=f.path, cls="malicious", bits=sum(1 for e in edits if "xor" in e),
                             bytes_changed=sum(e.get("n", 1) for e in out["edits"]))

    def _do_silent_tampering(self, inc, rng):
        self._tamper(inc, rng, inc["targets"][0], inc["intensity"])

    def _corrupt(self, inc: dict, rng: random.Random, node: str, level: str) -> None:
        """Accidental corruption: a few bit flips per replica, spread over the incident window."""
        iid = inc["incident_id"]
        c = self.icfg["corruption"][level]
        reps = self._replicas_on(node, rng)

        def flip(_k):
            got = self._take(iid, node, reps)
            if got is None:
                return
            b, f, p = got
            edits = [{"offset": rng.randrange(b["len"]), "xor": 1 << rng.randrange(8)} for _ in range(c["bits_per_replica"])]
            out = self.cl.edit_replica(node, p, edits)
            self.actions.emit("bitflip", incident_id=iid, node=node, block_id=b["block_id"], file=p, result=out)
            self.labels.emit("block_corrupted", incident_id=iid, block_id=b["block_id"], node=node, path=f.path,
                             cls="accidental", bits=len(edits))

        self._paced(inc, list(range(c["replicas"])), flip, frac=0.9)

    def _do_accidental_corruption(self, inc, rng):
        self._corrupt(inc, rng, inc["targets"][0], inc["intensity"])

    # --- availability faults ----------------------------------------------------------------
    def _do_node_failure(self, inc, rng):
        iid = inc["incident_id"]
        sig = self.icfg["node_failure"]["gradual_signal" if inc.get("mode") == "gradual" else "sudden_signal"]
        for n in inc["targets"]:
            self.cl.kill(n, sig)
            self.labels.emit("node_down", incident_id=iid, node=n, cause=f"node_failure:{sig.lower()}", cls="availability")
        self.sleep_until(inc["end_s"])
        for n in inc["targets"]:
            changed = self.cl.start(n)
            if changed:
                self.actions.emit("ip_changed", incident_id=iid, node=n, new_ip=changed)
            self.labels.emit("node_up", incident_id=iid, node=n, cls="availability")

    def _stress_level(self, inc: dict, node: str, frac: float, until_s: float, disk_mb: int = 0) -> None:
        limit = self.cl.mem_limit(node)
        self.cl.stress_stop(node)          # measure the DataNode's own memory, without an earlier stress level
        used = self.cl.mem_usage(node)
        vm = max(0, int(frac * limit) - used)
        timeout = max(1, int(self.wall(until_s) - time.time()) + 5)
        self.cl.stress(node, vm, self.icfg["resource"]["cpu_workers"], timeout)
        if disk_mb:
            self.cl.disk_fill(node, disk_mb)
        self.labels.emit("fault_level", incident_id=inc["incident_id"], node=node, kind="resource",
                         mem_target_frac=round(frac, 3), vm_bytes=vm, mem_limit=limit, mem_used_before=used,
                         disk_fill_mb=disk_mb)

    def _watch(self, inc: dict, nodes: list[str], until_s: float) -> set:
        """Record a DataNode that stops (for example the OOM killer ends the JVM) while a fault runs."""
        down = set()
        while time.time() < self.wall(until_s):
            for n in nodes:
                if n not in down and not self.cl.running(n):
                    down.add(n)
                    self.labels.emit("node_down", incident_id=inc["incident_id"], node=n, cause="container_exited",
                                     cls="availability")
            time.sleep(min(5.0, max(0.5, self.wall(until_s) - time.time())))
        return down

    def _resource(self, inc: dict, node: str, intensity: str, until_s: float) -> None:
        r = self.icfg["resource"]
        self._stress_level(inc, node, r["mem_frac"][intensity], until_s, r["disk_fill_mb"][intensity])
        down = self._watch(inc, [node], until_s)
        self.cl.stress_stop(node)
        self.cl.disk_unfill(node)
        self.labels.emit("fault_level", incident_id=inc["incident_id"], node=node, kind="resource", mem_target_frac=0)
        for n in down:
            changed = self.cl.start(n)
            if changed:
                self.actions.emit("ip_changed", incident_id=inc["incident_id"], node=n, new_ip=changed)
            self.labels.emit("node_up", incident_id=inc["incident_id"], node=n, cls="availability")

    def _ramp_node_down(self, inc: dict, node: str, kind: str) -> bool:
        """A precursor ramp step whose node is down (another incident stopped it) is skipped and
        labelled, not failed: a stopped container has no network namespace or cgroup to change, and
        the ramp resumes at its next step once the node is back. The plan generator lets a gradual
        precursor window overlap another incident's node outage on the same node."""
        if self.cl.running(node):
            return False
        self.labels.emit("fault_level_skipped", incident_id=inc["incident_id"], node=node, kind=kind,
                         reason="node_not_running")
        return True

    def _pre_resource_exhaustion(self, inc, rng):
        """Gradual: memory pressure rises in steps over the precursor towards the incident level."""
        r = self.icfg["resource"]
        node, steps = inc["targets"][0], r["ramp_steps"]
        a, b = inc["precursor_start_s"], inc["start_s"]
        target = r["mem_frac"][inc["intensity"]]
        for k in range(steps):
            self.sleep_until(a + (b - a) * k / steps)
            if self._ramp_node_down(inc, node, "resource"):
                continue
            self._stress_level(inc, node, 0.5 * target + 0.5 * target * k / steps, a + (b - a) * (k + 1) / steps)

    def _do_resource_exhaustion(self, inc, rng):
        ts = [threading.Thread(target=self._resource, args=(inc, n, inc["intensity"], inc["end_s"]), daemon=True)
              for n in inc["targets"]]
        for t in ts:
            t.start()
        for t in ts:
            t.join()

    def _net_level(self, inc: dict, node: str, loss: float) -> None:
        method = self.cl.netem(node, loss, self.icfg["network"]["delay_ms"])
        self.labels.emit("fault_level", incident_id=inc["incident_id"], node=node, kind="network", loss_pct=loss,
                         method=method, delay_ms=self.icfg["network"]["delay_ms"] if method == "netem" else 0)

    def _pre_network_fault(self, inc, rng):
        n_cfg = self.icfg["network"]
        a, b, steps = inc["precursor_start_s"], inc["start_s"], n_cfg["ramp_steps"]
        target = min(n_cfg["loss_pct"][inc["intensity"]], 20)   # a partition is preceded by rising loss up to 20%
        for k in range(steps):
            self.sleep_until(a + (b - a) * k / steps)
            if self._ramp_node_down(inc, inc["targets"][0], "network"):
                continue
            self._net_level(inc, inc["targets"][0], round(max(0.5, target * (k + 1) / steps), 2))

    def _do_network_fault(self, inc, rng):
        iid = inc["incident_id"]
        loss = self.icfg["network"]["loss_pct"][inc["intensity"]]
        for n in inc["targets"]:
            self._net_level(inc, n, loss)
            if loss >= 100:
                self.labels.emit("node_down", incident_id=iid, node=n, cause="network_partition", cls="availability")
        self.sleep_until(inc["end_s"])
        for n in inc["targets"]:
            self._net_level(inc, n, 0)
            if loss >= 100:
                self.labels.emit("node_up", incident_id=iid, node=n, cls="availability")

    # --- compound scenarios -----------------------------------------------------------------
    def _inside(self, inc: dict, rng: random.Random) -> float:
        a, b = inc["start_s"], inc["end_s"]
        return a + (b - a) * rng.uniform(0.3, 0.7)

    def _do_compound_attack_on_failing_node(self, inc, rng):
        self._overwrite(inc, rng, inc["targets"][0], inc["intensity"])

    def _do_compound_exhaustion_as_cover(self, inc, rng):
        cover = threading.Thread(target=self._resource, args=(inc, inc["targets"][0], "95pct", inc["end_s"]), daemon=True)
        cover.start()
        self.sleep_until(self._inside(inc, rng))
        self._tamper(inc, rng, inc["secondary_targets"][0], inc["intensity"])
        cover.join()

    def _do_compound_fault_masked_corruption(self, inc, rng):
        bg = threading.Thread(target=self._corrupt, args=(inc, incident_rng(self.plan["seed"], inc["incident_id"], "bg"),
                                                          inc["targets"][0], inc["intensity"]), daemon=True)
        bg.start()
        self.sleep_until(self._inside(inc, rng))
        self._overwrite(inc, rng, inc["secondary_targets"][0], "single_file")
        bg.join()
