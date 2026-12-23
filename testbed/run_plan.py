#!/usr/bin/env python3
"""Execute one IDAF-TB run plan end to end on the Docker HDFS testbed.

  python scripts/prepare_data.py idaf-tb-plans                       # once: the 83 seeded plans
  python testbed/run_plan.py data/idaf_tb/plans/train-dn3-low-01.json

Steps: start a fresh cluster with the plan's DataNode count, seed the users' data, take the block
map, start the workload (client container) at t0, run the injector (host, plus attacker container)
until the plan's end, take the final block map, stop the cluster. Everything lands in
data/idaf_tb/runs/<run_id>/:

  plan.json, run_config.json, run_meta.json   inputs, seed, t0, versions, time scale
  inventory.json                              seeded files per user
  block_map_start.json / block_map_end.json   {block_id: [nodes]} from hdfs fsck
  block_maps/, block_map_union.json           periodic and injector fsck snapshots; union of all
                                              maps (every block that existed during the run, for labels)
  fsck_start.txt / fsck_end.txt               raw fsck output
  workload_oplog.jsonl                        every workload operation (user, op, path, bytes, latency, ok)
  label_log.jsonl                             ground truth (schema in idaf_data/idaf_tb/labels.py)
  injector_actions.jsonl                      what the injector did in detail
  logs/<node>/                                hdfs-audit.log (NameNode) and daemon.log (docker logs) per node
  telemetry/<topic>.jsonl                     audit, dnlog, metrics, replica, smart (also streamed to Kafka idaf.<topic>)

--time-scale compresses every plan time (0.05 turns 2 hours into 6 minutes). It exists only for
setup checks of the tooling; experiment runs use 1.0, and run_meta.json records the value.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import platform
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE / "injector"))
sys.path.insert(0, str(HERE / "collectors"))
sys.path.insert(0, str(HERE / "emulator"))
from bus import Bus  # noqa: E402
from cluster import Cluster, block_map, dexec, sh  # noqa: E402
from collectors import Collectors  # noqa: E402
from emulator import DiskHealthEmulator  # noqa: E402
from injector import Injector  # noqa: E402


def wait_kafka(bootstrap: str, timeout_s: float = 120) -> None:
    from confluent_kafka.admin import AdminClient
    t0 = time.time()
    while True:
        try:
            AdminClient({"bootstrap.servers": bootstrap}).list_topics(timeout=5)
            return
        except Exception:
            if time.time() - t0 > timeout_s:
                raise
            time.sleep(2)


def git_commit() -> str:
    r = subprocess.run(["git", "-C", str(ROOT), "rev-parse", "HEAD"], capture_output=True, text=True)
    dirty = subprocess.run(["git", "-C", str(ROOT), "status", "--porcelain"], capture_output=True, text=True).stdout
    return r.stdout.strip() + ("-dirty" if dirty.strip() else "")


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("plan")
    ap.add_argument("--config", default=str(ROOT / "configs" / "testbed.yaml"))
    ap.add_argument("--out-root", default=str(ROOT / "data" / "idaf_tb" / "runs"))
    ap.add_argument("--time-scale", type=float, default=1.0)
    ap.add_argument("--workload-profile", default=None, help="override the plan's workload (low/high); smoke for checks")
    ap.add_argument("--keep-cluster", action="store_true")
    ap.add_argument("--force", action="store_true", help="overwrite an existing run directory")
    ap.add_argument("--no-kafka", action="store_true", help="telemetry only to JSONL files, no broker")
    ap.add_argument("--no-emulator", action="store_true", help="run without the disk-health emulator (tooling checks only)")
    ap.add_argument("--idaf-models", default=None, help="run the live IDAF service with these fit_all models (needs Kafka)")
    ap.add_argument("--policy", default=None, choices=["reactive", "checksum_only", "idaf"],
                    help="response policy for the live service (default: the plan's policy, else reactive)")
    a = ap.parse_args()

    plan = json.load(open(a.plan))
    cfg = yaml.safe_load(open(a.config))
    run_dir = Path(a.out_root).resolve() / plan["run_id"]
    if run_dir.exists():
        if not a.force:
            sys.exit(f"{run_dir} exists; use --force to replace it")
        shutil.rmtree(run_dir)
    n = plan["n_datanodes"]
    for node in ["namenode"] + [f"dn{i}" for i in range(1, n + 1)]:
        (run_dir / "logs" / node).mkdir(parents=True, exist_ok=True)
    sh(["chmod", "-R", "777", str(run_dir)])
    shutil.copy(a.plan, run_dir / "plan.json")

    compose = run_dir / "docker-compose.yml"
    kafka = None if a.no_kafka else cfg["collectors"]["kafka_bootstrap"]
    compose.write_text(sh([sys.executable, str(HERE / "gen_compose.py"), "--datanodes", str(n), "--run-dir", str(run_dir)]
                          + (["--kafka"] if kafka else [])))
    dc = ["docker", "compose", "-p", "idaf", "-f", str(compose)]
    sh(dc + ["down", "-v", "--remove-orphans"], check=False)
    t_up = time.time()
    sh(dc + ["up", "-d"])
    cl = Cluster(n)
    cl.wait_live(n, cfg["cluster"]["min_live_datanodes_wait_s"])
    cl.ip_map(refresh=True)
    if kafka:
        wait_kafka(kafka)
    pool = None
    if not a.no_emulator:
        pool = Path(cfg["emulator"]["pool"])
        pool = pool if pool.is_absolute() else ROOT / pool
        if not pool.exists():
            sys.exit(f"emulator pool {pool} missing: run scripts/prepare_data.py backblaze, or pass --no-emulator")
    print(f"[run] cluster up with {n} DataNodes in {time.time() - t_up:.0f} s", flush=True)

    profile = a.workload_profile or plan["workload"]
    rc = dict(cfg, seed=plan["seed"], workload_profile=profile, run_id=plan["run_id"])
    (run_dir / "run_config.json").write_text(json.dumps(rc, indent=1))
    t_seed = time.time()
    print("[run] seeding:", dexec("idaf-client", ["python3", "/opt/idaf/workload/generator.py", "seed",
                                                  "--config", "/opt/idaf/run/run_config.json"], timeout=3600).strip(), flush=True)
    seed_s = time.time() - t_seed

    text, files = cl.fsck("/")
    (run_dir / "fsck_start.txt").write_text(text)
    (run_dir / "block_map_start.json").write_text(json.dumps(block_map(files), indent=0))

    t0 = time.time() + 10
    duration = plan["run_length_s"] * a.time_scale
    rc.update(t0_epoch=t0, duration_s=duration)
    (run_dir / "run_config.json").write_text(json.dumps(rc, indent=1))
    image = sh(["docker", "image", "inspect", "-f", "{{.Id}}", "idaf/hadoop-tools:3.4.3"], check=False).strip()
    meta = {"run_id": plan["run_id"], "purpose": plan["purpose"], "policy": plan.get("policy"),
            "seed": plan["seed"], "t0_epoch": t0, "t0_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t0)),
            "time_scale": a.time_scale, "duration_s": duration, "workload_profile": profile,
            "n_datanodes": n, "ip_to_node": cl.ip_map(), "git_commit": git_commit(), "image_id": image,
            "host": {"python": platform.python_version(), "machine": platform.machine()},
            "seed_phase_s": round(seed_s, 1), "seed_files": sum(1 for p in files if p.startswith("/data/")),
            "seed_bytes": sum(f.size for f in files.values())}
    (run_dir / "run_meta.json").write_text(json.dumps(meta, indent=1))

    bus = Bus(run_dir / "telemetry", t0, kafka)
    col = Collectors(cl, bus, run_dir, cfg, t0, a.time_scale)
    col.start()
    emu = None
    if pool is not None:
        emu = DiskHealthEmulator(plan, pool, bus, t0, a.time_scale, is_running=cl.running,
                                 partition_salt=cfg["emulator"]["partition_salt"])
        meta["emulator"] = emu.assignment()
        (run_dir / "run_meta.json").write_text(json.dumps(meta, indent=1, default=str))
        emu.start()

    svc = None
    if a.idaf_models:
        if not kafka:
            sys.exit("--idaf-models needs Kafka")
        policy = a.policy or {"hdfs_reactive": "reactive"}.get(plan.get("policy"), plan.get("policy")) or "reactive"
        meta["idaf_service"] = {"models": str(Path(a.idaf_models).resolve()), "policy": policy}
        (run_dir / "run_meta.json").write_text(json.dumps(meta, indent=1, default=str))
        svc = subprocess.Popen([sys.executable, "-m", "idaf.service.run_live", "--run-dir", str(run_dir),
                                "--models", str(Path(a.idaf_models).resolve()), "--kafka", kafka, "--policy", policy],
                               cwd=str(ROOT), stdout=open(run_dir / "idaf_service.log", "w"), stderr=subprocess.STDOUT)
    dexec("idaf-client", ["python3", "/opt/idaf/workload/generator.py", "run", "--config",
                          "/opt/idaf/run/run_config.json"], detach=True)
    print(f"[run] t0 {meta['t0_utc']}, {duration:.0f} s, {len(plan['incidents'])} incidents", flush=True)
    snap_stop = threading.Event()

    def snapshots():   # periodic block maps, so blocks created during the run can be labelled
        (run_dir / "block_maps").mkdir(exist_ok=True)
        while not snap_stop.wait(cfg["cluster"]["block_map_every_s"] * max(a.time_scale, 0.05)):
            _, fs = cl.fsck("/")
            (run_dir / "block_maps" / f"periodic_{time.time() - t0:09.1f}.json").write_text(json.dumps(block_map(fs)))

    snap = threading.Thread(target=snapshots, daemon=True)
    snap.start()
    inj = Injector(plan, cfg, cl, run_dir, t0, a.time_scale)
    inj.run()
    while time.time() < t0 + duration:
        time.sleep(min(10, t0 + duration - time.time()))
    oplog = run_dir / "workload_oplog.jsonl"
    for _ in range(150):    # wait for the workload to finish its last operations
        if oplog.exists() and '"workload_end"' in oplog.read_text()[-500:]:
            break
        time.sleep(2)

    snap_stop.set()
    if emu is not None:
        emu.stop()
    col.stop()
    meta["telemetry"] = bus.close()
    if svc is not None:              # let the service drain the topics, then stop it
        time.sleep(15)
        svc.terminate()
        try:
            svc.wait(timeout=120)
        except subprocess.TimeoutExpired:
            svc.kill()
        meta["idaf_service"]["returncode"] = svc.returncode

    for node in cl.nodes:   # every node back up before the final block map
        if not cl.running(node):
            cl.start(node)
    text, files = cl.fsck("/")
    (run_dir / "fsck_end.txt").write_text(text)
    (run_dir / "block_map_end.json").write_text(json.dumps(block_map(files), indent=0))
    union: dict[str, list] = {}
    for p in [run_dir / "block_map_start.json", *sorted((run_dir / "block_maps").glob("*.json")),
              run_dir / "block_map_end.json"]:
        for b, nodes in json.load(open(p)).items():
            union.setdefault(b, [])
            union[b] += [n for n in nodes if n not in union[b]]
    (run_dir / "block_map_union.json").write_text(json.dumps(union, indent=0))
    if kafka:
        from confluent_kafka.admin import AdminClient
        topics = AdminClient({"bootstrap.servers": kafka}).list_topics(timeout=10).topics
        meta["kafka_topics"] = sorted(t for t in topics if t.startswith("idaf."))
    for node in ["namenode", *cl.nodes]:   # daemon logs go to stdout in these images; keep them per node
        with open(run_dir / "logs" / node / "daemon.log", "w") as f:
            subprocess.run(["docker", "logs", f"idaf-{node}"], stdout=f, stderr=subprocess.STDOUT)
    meta.update(t_end_epoch=time.time(), injector_errors=inj.errors)
    meta["sha256"] = {str(p.relative_to(run_dir)): sha256(p) for p in sorted([*run_dir.glob("*.json*"), *run_dir.glob("telemetry/*.jsonl")])
                      if p.name != "run_meta.json"}
    (run_dir / "run_meta.json").write_text(json.dumps(meta, indent=1, default=str))
    if not a.keep_cluster:
        sh(dc + ["down", "-v"], check=False)
    print(f"[run] done: {run_dir} ({len(inj.errors)} injector errors)", flush=True)


if __name__ == "__main__":
    main()
