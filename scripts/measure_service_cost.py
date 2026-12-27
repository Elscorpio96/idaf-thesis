"""E5 compute cost (exploratory, after the test runs): CPU and memory of the live IDAF service.

Runs one testbed plan with the live service (frozen models) and samples, once per second, the
service process (python -m idaf.service.run_live) from /proc: CPU time used (user + system) and
resident memory. The host's total CPU use is sampled too, for context. The service is not
resource-limited (it ran that way in the test runs), so this measures what it used, not a cap.

  python scripts/measure_service_cost.py data/idaf_tb/plans_pilot/pilot-dn5-high-02.json \
      --idaf-models /mnt/project-files/idaf-tb-models/v2 --policy idaf \
      --out /mnt/project-files/idaf-tb-cost
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TICK = os.sysconf("SC_CLK_TCK")
PAGE = os.sysconf("SC_PAGE_SIZE")


def service_pids() -> list[int]:
    out = []
    for p in Path("/proc").iterdir():
        if p.name.isdigit():
            try:
                if b"idaf.service.run_live" in (p / "cmdline").read_bytes():
                    out.append(int(p.name))
            except OSError:
                pass
    return out


def proc_usage(pid: int) -> tuple[float, int] | None:
    try:
        f = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        rss = int(Path(f"/proc/{pid}/statm").read_text().split()[1]) * PAGE
        return (int(f[11]) + int(f[12])) / TICK, rss                 # utime + stime, resident bytes
    except (OSError, IndexError, ValueError):
        return None


def host_cpu() -> tuple[float, float]:
    v = [int(x) for x in Path("/proc/stat").read_text().split("\n", 1)[0].split()[1:]]
    idle = v[3] + v[4]
    return sum(v) / TICK, idle / TICK


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("plan", type=Path)
    ap.add_argument("--idaf-models", required=True)
    ap.add_argument("--policy", default="idaf")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--out-root", default=str(ROOT / "data" / "idaf_tb" / "cost_runs"))
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    rid = json.loads(a.plan.read_text())["run_id"]
    csv = (a.out / f"{rid}_usage.csv").open("w")
    csv.write("t_s,service_cpu_s,service_rss_bytes,host_cpu_busy_frac,n_service_procs\n")
    cmd = [sys.executable, str(ROOT / "testbed" / "run_plan.py"), str(a.plan), "--out-root", a.out_root, "--force",
           "--idaf-models", a.idaf_models, "--policy", a.policy]
    t0 = time.time()
    proc = subprocess.Popen(cmd, cwd=ROOT, stdout=open(a.out / f"{rid}_run_plan.log", "w"), stderr=subprocess.STDOUT)
    last_host = host_cpu()
    cpu_hist: dict[int, float] = {}
    while proc.poll() is None:
        time.sleep(1.0)
        pids = service_pids()
        cpu, rss = 0.0, 0
        for p in pids:
            u = proc_usage(p)
            if u:
                cpu_hist[p] = u[0]
                rss += u[1]
        cpu = sum(cpu_hist.values())                                   # cumulative over all service processes
        h = host_cpu()
        busy = 1 - (h[1] - last_host[1]) / max(1e-9, h[0] - last_host[0])
        last_host = h
        csv.write(f"{time.time() - t0:.1f},{cpu:.2f},{rss},{busy:.4f},{len(pids)}\n")
        csv.flush()
    csv.close()
    summary = {"run_id": rid, "policy": a.policy, "plan": str(a.plan), "run_plan_returncode": proc.returncode,
               "seconds": round(time.time() - t0, 1), "cores": os.cpu_count()}
    (a.out / f"{rid}_summary.json").write_text(json.dumps(summary, indent=1))
    print(json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
