"""E3 to E5 on IDAF-TB test runs (docs/analysis_plan.md; code in idaf/analysis/experiments.py).

  monitor   fit the threshold-monitoring baseline of H4 on validation node features (once):
            python scripts/analyze_idaf_tb.py monitor --features /mnt/project-files/idaf-tb-features \
                --out /mnt/project-files/idaf-tb-models/v2/baselines/threshold_monitor.json
  run       per-run figures for every archive in --archive, then the registered tests:
            python scripts/analyze_idaf_tb.py run --archive /mnt/project-files/idaf-tb-test-runs \
                --models /mnt/project-files/idaf-tb-models/v2 --out /mnt/project-files/idaf-tb-results --test

Test archives are opened only with --test, and only from a clean, committed working tree (the
analysis plan opens test data once, after the analysis script is committed). Without --test the
script runs on development runs (train, val, pilots) to check the pipeline; such output is never
a result. Per-run figures are cached in <out>/per_run/, so a rerun adds only new runs.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from idaf.analysis import experiments as X  # noqa: E402
from idaf.analysis import h3 as H3  # noqa: E402
from idaf.engines import idaf_tb as E  # noqa: E402
from idaf.features import idaf_tb as F  # noqa: E402

POLICIES = ("hdfs_reactive", "checksum_only", "idaf")


def git_state() -> dict:
    rev = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=ROOT,
                           capture_output=True, text=True).stdout.strip()
    return {"commit": rev, "dirty": bool(dirty)}


def sha(p: Path) -> str:
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def valid_runs(archive: Path) -> dict[str, bool]:
    """Latest batch_log verdict per run id (ok = 9/9 scenarios and no injector error)."""
    out = {}
    log = archive / "batch_log.jsonl"
    if log.exists():
        for line in open(log):
            if line.strip():
                r = json.loads(line)
                if "ok" in r:
                    out[r["run_id"]] = bool(r["ok"])
    return out


def sources(archive: Path) -> list[Path]:
    return sorted(list(archive.glob("*.tar.gz")) + [d for d in archive.iterdir() if (d / "run_meta.json").exists()])


def run_id_of(src: Path) -> str:
    return src.name[:-7] if src.name.endswith(".tar.gz") else src.name


def open_run(src: Path, tmp: Path) -> Path:
    if src.is_dir():
        return src
    with tarfile.open(src) as t:
        t.extractall(tmp, filter="data")
    return tmp / run_id_of(src)


def per_run(d: Path, rid: str, fz: X.Frozen, fz2: X.FrozenH2, mon: dict, out: Path) -> None:
    if rid.startswith("replay-"):
        o = H3.outcomes(d)
        pol = next(p for p in POLICIES if rid.startswith(f"replay-{p}-"))
        o.update(schedule=rid[len(f"replay-{pol}-"):], policy=pol)
        (out / f"{rid}_h3.json").write_text(json.dumps(o, indent=1, default=str))
        return
    nodes, blocks = F.build(d)
    sc = fz.score(blocks)
    sc.to_parquet(out / f"{rid}_scores.parquet", index=False)
    X.h1_per_run(sc).to_json(out / f"{rid}_h1.json", orient="records", indent=1)
    h2r, dec = X.h2_per_run(blocks.assign(run_id=rid), fz2)
    h2r.to_json(out / f"{rid}_h2.json", orient="records", indent=1)
    dec.to_parquet(out / f"{rid}_h2_decisions.parquet", index=False)
    r = F.RunData(d)
    r.windows = np.arange(0, r.run_len, X.MONITOR_STEP_S)
    fine = F.node_features(r)
    alerts = X._jl(d / "idaf_alerts.jsonl")
    dnlog = X._jl(d / "telemetry" / "dnlog.jsonl")
    ttd = X.ttd_rows(d, alerts, dnlog, X.monitor_alerts(fine, mon), float(r.run_len))
    ttd.insert(0, "run_id", rid)
    ttd.to_json(out / f"{rid}_ttd.json", orient="records", indent=1)
    svc = json.loads((d / "idaf_service.json").read_text()) if (d / "idaf_service.json").exists() else {}
    (out / f"{rid}_latency.json").write_text(json.dumps({"run_id": rid, **svc}, indent=1))


def aggregate(pr: Path, runs: list[str]) -> dict:
    sched = [r for r in runs if not r.startswith("replay-")]
    res = {"runs": runs, "n_valid_test_runs": len(sched)}
    if len(sched) < X.MIN_VALID_RUNS:
        res["note"] = f"fewer than {X.MIN_VALID_RUNS} valid runs: H1 to H4 are reported as untested"
    h1 = pd.concat([pd.read_json(pr / f"{r}_h1.json") for r in sched], ignore_index=True)
    res["H1"] = {"per_run": h1.to_dict("records"), "test": X.h1_test(h1),
                 "exploratory_secondary_label": X.h1_test(h1, "_secondary")}
    res["H1"]["supported"] = bool(all(v["supported"] for v in res["H1"]["test"].values()))
    h2 = pd.concat([pd.read_json(pr / f"{r}_h2.json") for r in sched], ignore_index=True)
    dec = pd.concat([pd.read_parquet(pr / f"{r}_h2_decisions.parquet") for r in sched], ignore_index=True)
    res["H2"] = {"per_run": h2.to_dict("records"), "test": X.h2_test(h2, dec)}
    rep = [json.loads((pr / f"{r}_h3.json").read_text()) for r in runs if r.startswith("replay-")]
    if rep:
        o = pd.DataFrame(rep)
        full = o.groupby("schedule").policy.nunique()
        o = o[o.schedule.isin(full[full == len(POLICIES)].index)]
        res["H3"] = {"per_replay": o.to_dict("records"), "test": X.h3_test(o) if len(o) else None}
    ttd = pd.concat([pd.read_json(pr / f"{r}_ttd.json") for r in sched], ignore_index=True)
    lat = [json.loads((pr / f"{r}_latency.json").read_text()) for r in sched]
    p95 = pd.Series([x.get("latency_ms_p95") for x in lat], dtype=float).dropna()
    res["H4"] = {"per_incident": ttd.to_dict("records"), "latency_per_run": lat,
                 "test": X.h4_test(ttd, p95) if len(p95) else None}
    return res


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    m = sub.add_parser("monitor")
    m.add_argument("--features", type=Path, required=True)
    m.add_argument("--out", type=Path, required=True)
    r = sub.add_parser("run")
    r.add_argument("--archive", type=Path, required=True)
    r.add_argument("--models", type=Path, required=True)
    r.add_argument("--out", type=Path, required=True)
    r.add_argument("--test", action="store_true")
    r.add_argument("--only", nargs="*", help="run ids to include (default: all valid)")
    a = ap.parse_args()
    if a.cmd == "monitor":
        if a.out.exists():
            sys.exit(f"{a.out} exists (the monitor is fitted once)")
        mon = X.fit_monitor(E.load_nodes(a.features, ("val",)))
        a.out.parent.mkdir(parents=True, exist_ok=True)
        a.out.write_text(json.dumps(mon, indent=1))
        print(json.dumps(mon, indent=1))
        return
    srcs = sources(a.archive)
    ids = [run_id_of(s) for s in srcs]
    is_test = [i.startswith("test-") or i.startswith("replay-") for i in ids]
    g = git_state()
    if any(is_test):
        if not a.test:
            sys.exit("test runs are opened only with --test")
        if g["dirty"]:
            sys.exit("commit the analysis code first: the working tree has uncommitted changes")
    ok = valid_runs(a.archive)
    keep = [(s, i) for s, i in zip(srcs, ids) if (ok.get(i, not a.test)) and (not a.only or i in a.only)]
    mon_p = a.models / "baselines" / "threshold_monitor.json"
    mon = json.loads(mon_p.read_text())
    fz, fz2 = X.Frozen(a.models), X.FrozenH2(a.models / "h2")
    pr = a.out / "per_run"
    pr.mkdir(parents=True, exist_ok=True)
    for s, i in keep:
        done = pr / (f"{i}_h3.json" if i.startswith("replay-") else f"{i}_latency.json")
        if done.exists():
            continue
        with tempfile.TemporaryDirectory() as t:
            print("run", i, flush=True)
            per_run(open_run(s, Path(t)), i, fz, fz2, mon, pr)
    res = aggregate(pr, [i for _, i in keep])
    res["provenance"] = {"git": g, "test": a.test, "archive": str(a.archive),
                         "models": {p.name: sha(p) for p in sorted(a.models.glob("*")) if p.is_file()},
                         "h2_models": {p.name: sha(p) for p in sorted((a.models / "h2").glob("*")) if p.is_file()},
                         "threshold_monitor": sha(mon_p),
                         "excluded_invalid": sorted(i for i in ids if ok.get(i) is False)}
    (a.out / "results.json").write_text(json.dumps(res, indent=1, default=str))
    print(json.dumps({k: res[k].get("test") if isinstance(res.get(k), dict) else res.get(k)
                      for k in ("n_valid_test_runs", "H1", "H2", "H3", "H4")}, indent=1, default=str)[:4000])


if __name__ == "__main__":
    main()
