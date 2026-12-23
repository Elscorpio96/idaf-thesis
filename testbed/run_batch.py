#!/usr/bin/env python3
"""Run IDAF-TB plans one after another (build step 10), validate each run and archive it.

  python testbed/run_batch.py --sets train val --archive /mnt/project-files/idaf-tb-runs
  python testbed/run_batch.py --sets test --archive /mnt/project-files/idaf-tb-test-runs \
      --idaf-models /mnt/project-files/idaf-tb-models/v2

"test" runs each test schedule followed by its three H3 replays (HDFS reactive, checksum-only,
IDAF), with the live IDAF service on the frozen models; the test run itself uses the reactive policy
(observe only). Nothing here reads a test run's data beyond the infrastructure checks of
validate_run.py; analysis opens them later, once its scripts are committed.

Order interleaves the four conditions (3/5 DataNodes x low/high workload), so a partial batch stays
balanced. A run that already has an archive is skipped, so the batch can be restarted. A run that
fails is re-run once with the same plan and seed (analysis plan, section 1); both attempts are
logged in batch_log.jsonl. Real time only: no --time-scale here.
"""
from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import tarfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
PLANS = ROOT / "data" / "idaf_tb" / "plans"
RUNS = ROOT / "data" / "idaf_tb" / "runs"


REPLAYS = ("hdfs_reactive", "checksum_only", "idaf")


def order(sets: list[str]) -> list[Path]:
    out = []
    for s in sets:
        if s == "test":                                 # schedule by schedule: test run, then its replays
            for t in [p for p in order(["test-only"])]:
                out += [t] + [PLANS / f"replay-{pol}-{t.name}" for pol in REPLAYS]
            continue
        if s == "test-only":
            s = "test"
        conds = [f"{s}-dn3-low", f"{s}-dn3-high", f"{s}-dn5-low", f"{s}-dn5-high"]
        by = {c: sorted(PLANS.glob(f"{c}-*.json")) for c in conds}
        for i in range(max(len(v) for v in by.values())):
            out += [by[c][i] for c in conds if i < len(by[c])]
    return out


def log(archive: Path, **rec):
    rec["t_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    with open(archive / "batch_log.jsonl", "a") as f:
        f.write(json.dumps(rec) + "\n")
    print(json.dumps(rec), flush=True)


def keep_failed(d: Path, archive: Path, rid: str, attempt: int, output: str) -> None:
    """Archive a failed attempt (the next attempt's --force would delete it), so its failure can be
    diagnosed. Failed attempts are evidence of what went wrong, never training or test data."""
    if not d.exists():
        return
    out = archive / "failed"
    out.mkdir(exist_ok=True)
    (d / "run_output.txt").write_text(output)
    tmp = out / f"{rid}.attempt{attempt}.tar.gz.part"
    with tarfile.open(tmp, "w:gz") as t:
        t.add(d, arcname=f"{rid}.attempt{attempt}")
    tmp.rename(out / f"{rid}.attempt{attempt}.tar.gz")


def docker_up() -> bool:
    return subprocess.run(["docker", "info"], capture_output=True).returncode == 0


def run_one(plan: Path, archive: Path, idaf_models: str | None = None) -> bool:
    rid = plan.stem
    extra = ["--idaf-models", idaf_models] if idaf_models else []
    for attempt in (1, 2):
        r = subprocess.run([sys.executable, str(HERE / "run_plan.py"), str(plan), "--out-root", str(RUNS), "--force",
                            *extra], capture_output=True, text=True)
        d = RUNS / rid
        tail = (r.stdout + r.stderr)[-2000:]
        ok = r.returncode == 0 and (d / "run_meta.json").exists()
        meta = json.load(open(d / "run_meta.json")) if ok else {}
        if ok and meta.get("injector_errors"):
            ok = False
        v = None
        if ok:
            vr = subprocess.run([sys.executable, str(HERE / "validate_run.py"), str(d)], capture_output=True, text=True)
            if vr.returncode == 0:
                (d / "validation.json").write_text(vr.stdout)
                v = json.loads(vr.stdout).get("scenarios_passed")
        if not meta and (d / "run_meta.json").exists():
            meta = json.load(open(d / "run_meta.json"))
        log(archive, run_id=rid, attempt=attempt, ok=ok, returncode=r.returncode, scenarios_passed=v,
            injector_errors=len(meta.get("injector_errors", [])) if meta else None,
            tail=None if ok else tail)
        if not ok:
            keep_failed(d, archive, rid, attempt, r.stdout + r.stderr)
        if ok:
            tmp = archive / f"{rid}.tar.gz.part"
            with tarfile.open(tmp, "w:gz") as t:
                t.add(d, arcname=rid)
            tmp.rename(archive / f"{rid}.tar.gz")
            shutil.rmtree(d)        # the archive is the copy that outlives this machine
            return True
    return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sets", nargs="+", default=["train", "val"])
    ap.add_argument("--archive", required=True)
    ap.add_argument("--only", nargs="*", help="run ids to run (default: all of the sets)")
    ap.add_argument("--idaf-models", default=None, help="frozen fit_all models: run the live IDAF service in every run")
    a = ap.parse_args()
    if "test" in a.sets and not a.idaf_models:
        sys.exit("test runs and H3 replays need --idaf-models (the frozen models)")
    archive = Path(a.archive)
    archive.mkdir(parents=True, exist_ok=True)
    for plan in order(a.sets):
        if a.only and plan.stem not in a.only:
            continue
        if (archive / f"{plan.stem}.tar.gz").exists():
            continue
        if not docker_up():     # not an attempt: no cluster can start, so stop rather than burn the re-run
            sys.exit("Docker daemon not reachable; start dockerd and restart the batch")
        run_one(plan, archive, a.idaf_models)


if __name__ == "__main__":
    main()
