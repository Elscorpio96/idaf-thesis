"""Replay an archived IDAF-TB run's telemetry through the scoring service, as fast as possible.

    python scripts/live_replay.py RUN_DIR --models MODELS_DIR --out alerts.jsonl

Measures the service's own compute time per record (the end-to-end latency of H4 needs the live
service on Kafka during a run). Writes the alerts and a summary JSON next to them. Development
tool: never point it at a test run before the analysis is frozen.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from idaf.service.live import stream_run  # noqa: E402
from idaf.service.scorer import Scorer  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("run", type=Path)
    ap.add_argument("--models", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    meta = json.load(open(a.run / "run_meta.json"))
    if meta.get("purpose") == "test":
        sys.exit("test runs are opened only after the analysis is frozen")
    sc = Scorer(a.models, meta)
    nn = a.run / "logs" / "namenode"
    sc.state.bootstrap(nn / "daemon.log", nn / "hdfs-audit.log", 0.0)
    recs = stream_run(a.run)
    comp, n_alerts = [], {}
    t0 = time.time()
    with open(a.out, "w") as f:
        for _, topic, r in recs:
            for al in sc.handle(topic, r):
                al["latency_ms"] = None                      # not meaningful in a fast replay
                f.write(json.dumps(al) + "\n")
                n_alerts[al["kind"]] = n_alerts.get(al["kind"], 0) + 1
            comp.append(sc.last_compute_ms)
    c = np.array(comp)
    summary = {"run_id": meta["run_id"], "records": len(c), "wall_s": round(time.time() - t0, 1),
               "compute_ms_p50": float(np.percentile(c, 50)), "compute_ms_p95": float(np.percentile(c, 95)),
               "compute_ms_p99": float(np.percentile(c, 99)), "compute_ms_max": float(c.max()), "alerts": n_alerts}
    a.out.with_suffix(".summary.json").write_text(json.dumps(summary, indent=1))
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
