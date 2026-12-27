"""Summarise E5 compute-cost runs (EXPLORATORY): CPU and memory of the live IDAF service, with its
alert latency, per run. The first 600 s of each run are left out, as for latency (methodology).

  python scripts/summarize_service_cost.py --cost-dir /mnt/project-files/idaf-tb-cost \
      --runs-root data/idaf_tb/cost_runs --out /mnt/project-files/idaf-tb-cost/cost_summary.json
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

SKIP_S = 600


def one(csv: Path, run_dir: Path) -> dict:
    u = pd.read_csv(csv)
    meta = json.loads((run_dir / "run_meta.json").read_text()) if (run_dir / "run_meta.json").exists() else {}
    plan = json.loads((run_dir / "plan.json").read_text()) if (run_dir / "plan.json").exists() else {}
    up = u[u.n_service_procs > 0].copy()
    t0 = up.t_s.min()
    up["rel"] = up.t_s - t0
    w = up[up.rel >= SKIP_S].copy()
    w["min"] = (w.rel // 60).astype(int)
    per_min = w.groupby("min").agg(cpu=("service_cpu_s", lambda s: s.max() - s.min()), n=("t_s", "size"))
    per_min = per_min[per_min.n >= 50]
    core_frac = (per_min.cpu / 60.0).to_numpy()
    lat, comp = [], []
    p = run_dir / "idaf_alerts.jsonl"
    if p.exists():
        for line in p.read_text().splitlines():
            try:
                a = json.loads(line)
            except ValueError:
                continue
            if a.get("t_s", 0) >= SKIP_S:
                if a.get("latency_ms") is not None:
                    lat.append(a["latency_ms"])
                if a.get("compute_ms") is not None:
                    comp.append(a["compute_ms"])
    return {"run_id": plan.get("run_id", csv.stem.replace("_usage", "")), "n_datanodes": plan.get("n_datanodes"),
            "workload": plan.get("workload"), "service_seconds_sampled": float(up.rel.max()),
            "cpu_cores_mean": float(core_frac.mean()) if len(core_frac) else None,
            "cpu_cores_p95_per_minute": float(np.percentile(core_frac, 95)) if len(core_frac) else None,
            "cpu_cores_max_per_minute": float(core_frac.max()) if len(core_frac) else None,
            "rss_mib_mean": float(w.service_rss_bytes.mean() / 2**20), "rss_mib_max": float(up.service_rss_bytes.max() / 2**20),
            "host_cpu_busy_mean": float(w.host_cpu_busy_frac.mean()),
            "alerts_with_latency": len(lat),
            "latency_ms_p50": float(np.percentile(lat, 50)) if lat else None,
            "latency_ms_p95": float(np.percentile(lat, 95)) if lat else None,
            "compute_ms_p95": float(np.percentile(comp, 95)) if comp else None,
            "service_meta": {k: meta.get(k) for k in ("idaf_models", "policy") if k in meta}}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cost-dir", type=Path, required=True)
    ap.add_argument("--runs-root", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    rows = []
    for csv in sorted(a.cost_dir.glob("*_usage.csv")):
        rid = csv.name[:-len("_usage.csv")]
        if (a.runs_root / rid).exists():
            rows.append(one(csv, a.runs_root / rid))
    res = {"exploratory": True, "skip_first_s": SKIP_S, "runs": rows}
    a.out.write_text(json.dumps(res, indent=1, default=float))
    print(json.dumps(rows, indent=1, default=float))


if __name__ == "__main__":
    main()
