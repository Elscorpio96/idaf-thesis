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
  fsck_start.txt / fsck_end.txt               raw fsck output
  workload_oplog.jsonl                        every workload operation (user, op, path, bytes, latency, ok)
  label_log.jsonl                             ground truth (schema in idaf_data/idaf_tb/labels.py)
  injector_actions.jsonl                      what the injector did in detail
  logs/<node>/                                hdfs-audit.log (NameNode) and daemon.log (docker logs) per node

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
import time
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE / "injector"))
from cluster import Cluster, block_map, dexec, sh  # noqa: E402
from injector import Injector  # noqa: E402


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
    compose.write_text(sh([sys.executable, str(HERE / "gen_compose.py"), "--datanodes", str(n), "--run-dir", str(run_dir)]))
    dc = ["docker", "compose", "-p", "idaf", "-f", str(compose)]
    sh(dc + ["down", "-v", "--remove-orphans"], check=False)
    t_up = time.time()
    sh(dc + ["up", "-d"])
    cl = Cluster(n)
    cl.wait_live(n, cfg["cluster"]["min_live_datanodes_wait_s"])
    cl.ip_map(refresh=True)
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

    dexec("idaf-client", ["python3", "/opt/idaf/workload/generator.py", "run", "--config",
                          "/opt/idaf/run/run_config.json"], detach=True)
    print(f"[run] t0 {meta['t0_utc']}, {duration:.0f} s, {len(plan['incidents'])} incidents", flush=True)
    inj = Injector(plan, cfg, cl, run_dir, t0, a.time_scale)
    inj.run()
    while time.time() < t0 + duration:
        time.sleep(min(10, t0 + duration - time.time()))
    oplog = run_dir / "workload_oplog.jsonl"
    for _ in range(150):    # wait for the workload to finish its last operations
        if oplog.exists() and '"workload_end"' in oplog.read_text()[-500:]:
            break
        time.sleep(2)

    for node in cl.nodes:   # every node back up before the final block map
        if not cl.running(node):
            cl.start(node)
    text, files = cl.fsck("/")
    (run_dir / "fsck_end.txt").write_text(text)
    (run_dir / "block_map_end.json").write_text(json.dumps(block_map(files), indent=0))
    for node in ["namenode", *cl.nodes]:   # daemon logs go to stdout in these images; keep them per node
        with open(run_dir / "logs" / node / "daemon.log", "w") as f:
            subprocess.run(["docker", "logs", f"idaf-{node}"], stdout=f, stderr=subprocess.STDOUT)
    meta.update(t_end_epoch=time.time(), injector_errors=inj.errors)
    meta["sha256"] = {p.name: sha256(p) for p in sorted(run_dir.glob("*.json*")) if p.name != "run_meta.json"}
    (run_dir / "run_meta.json").write_text(json.dumps(meta, indent=1))
    if not a.keep_cluster:
        sh(dc + ["down", "-v"], check=False)
    print(f"[run] done: {run_dir} ({len(inj.errors)} injector errors)", flush=True)


if __name__ == "__main__":
    main()
