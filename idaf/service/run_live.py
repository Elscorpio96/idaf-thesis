"""Run the IDAF service live during a testbed run: consume the Kafka topics, score, alert and
(for H3 replays) act. Started by testbed/run_plan.py with --idaf-models; stops on SIGTERM.

    python -m idaf.service.run_live --run-dir RUN --models MODELS --kafka HOST:PORT [--policy idaf]

Writes RUN/idaf_alerts.jsonl (alerts with end-to-end latency), RUN/idaf_policy.jsonl (policy
decisions) and RUN/idaf_service.json (counts and latency summary) when it stops.
"""
from __future__ import annotations

import argparse
import json
import signal
import subprocess
import time
from pathlib import Path

import numpy as np

from idaf.service.policy import Policy
from idaf.service.scorer import Scorer

TOPICS = ["idaf.metrics", "idaf.smart", "idaf.replica", "idaf.audit", "idaf.dnlog"]


def setrep_in_namenode(path: str, factor: int) -> None:
    subprocess.run(["docker", "exec", "-u", "hadoop", "idaf-namenode", "hdfs", "dfs", "-setrep", str(factor), path],
                   capture_output=True, text=True, timeout=120, check=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-dir", type=Path, required=True)
    ap.add_argument("--models", type=Path, required=True)
    ap.add_argument("--kafka", required=True)
    ap.add_argument("--policy", default="reactive", choices=["reactive", "checksum_only", "idaf"])
    a = ap.parse_args()
    from confluent_kafka import Consumer
    meta = json.load(open(a.run_dir / "run_meta.json"))
    sc = Scorer(a.models, meta)
    boot = a.run_dir / "logs" / "namenode" / "daemon_boot.log"
    with open(boot, "w") as f:                      # NameNode daemon log so far (stdout of the container)
        subprocess.run(["docker", "logs", "idaf-namenode"], stdout=f, stderr=subprocess.STDOUT, timeout=120)
    sc.state.bootstrap(boot, a.run_dir / "logs" / "namenode" / "hdfs-audit.log", time.time() - sc.state.t0)
    alerts = open(a.run_dir / "idaf_alerts.jsonl", "a", buffering=1)
    plog = open(a.run_dir / "idaf_policy.jsonl", "a", buffering=1)
    pol = Policy(a.policy, sc, setrep_in_namenode, lambda d: plog.write(json.dumps(d) + "\n"))
    c = Consumer({"bootstrap.servers": a.kafka, "group.id": f"idaf-{meta['run_id']}-{int(time.time())}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe(TOPICS)
    stop = {"v": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(v=True))
    lat, comp, n = [], [], 0
    while not stop["v"]:
        msg = c.poll(0.2)
        if msg is None or msg.error():
            continue
        rec = json.loads(msg.value())
        topic = msg.topic().split(".", 1)[1]
        for al in sc.handle(topic, rec):
            alerts.write(json.dumps(al) + "\n")
            if al.get("latency_ms") is not None and rec["t_s"] >= 600:   # first 10 min discarded (methodology)
                lat.append(al["latency_ms"])
        comp.append(sc.last_compute_ms)
        pol.step(rec["t_s"])
        n += 1
    c.close()
    pol.close()
    summary = {"records": n, "alerts_with_latency": len(lat), "policy": a.policy,
               "latency_ms_p50": float(np.percentile(lat, 50)) if lat else None,
               "latency_ms_p95": float(np.percentile(lat, 95)) if lat else None,
               "compute_ms_p95": float(np.percentile(comp, 95)) if comp else None}
    (a.run_dir / "idaf_service.json").write_text(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main()
