"""Seeded incident schedules and the run matrix for the IDAF testbed (IDAF-TB).

The schedule is the plan the injector executes; the injector's label log is the ground truth.
The seed fully determines the schedule, so the H3 paired replays re-run a test schedule unchanged
under three replication policies.

Composition of a 2-hour run (methodology v1.0): every run contains all five malicious scenarios
(at least one at the stealthiest and one at the most intense level), one accidental corruption,
two availability faults (one gradual, one sudden), and one compound scenario. Availability type
and compound type rotate across the runs of a condition so each appears equally often.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from pathlib import Path

import numpy as np

from .scenarios import AVAILABILITY, COMPOUND, MALICIOUS, NEEDS_FAILING_DISK, SCENARIOS

CONDITIONS = [(3, "low"), (3, "high"), (5, "low"), (5, "high")]
PURPOSE_RUNS = {"train": 6, "val": 2, "test": 3}
POLICIES = ["idaf", "checksum_only", "hdfs_reactive"]


@dataclass
class Incident:
    incident_id: str
    scenario: str
    label: str
    family: str
    intensity: str
    start_s: int
    end_s: int
    targets: list
    secondary_targets: list = field(default_factory=list)
    mode: str | None = None              # gradual | sudden for availability faults
    precursor_start_s: int | None = None


@dataclass
class RunPlan:
    run_id: str
    purpose: str
    seed: int
    n_datanodes: int
    workload: str
    run_length_s: int
    warmup_s: int
    policy: str | None
    replay_of: str | None
    incidents: list
    emulator: dict


def _derive_seed(global_seed: int, run_id: str) -> int:
    ss = np.random.SeedSequence([global_seed, *run_id.encode()])
    return int(ss.generate_state(1)[0])


def _composition(rng, slot: int, run_length_min: int) -> list[tuple[str, str | None]]:
    """List of (scenario, mode) for one run. `slot` rotates availability and compound types."""
    if run_length_min < 120:      # short scalability runs: fewer incidents so the gaps still fit
        return [(MALICIOUS[slot % 5], None), (MALICIOUS[(slot + 2) % 5], None),
                ("accidental_corruption", None), (AVAILABILITY[slot % 3], "sudden")]
    comp = [(m, None) for m in MALICIOUS]
    comp.append(("accidental_corruption", None))
    comp.append((AVAILABILITY[slot % 3], "gradual"))
    comp.append((AVAILABILITY[(slot + 1) % 3], "sudden"))
    comp.append((COMPOUND[slot % 3], None))
    return comp


def _intensities(rng, comp) -> list[str]:
    out = [None] * len(comp)
    mal = [i for i, (s, _) in enumerate(comp) if SCENARIOS[s].family == "malicious"]
    if len(mal) >= 2:
        lo, hi = rng.choice(mal, 2, replace=False)
        out[lo] = SCENARIOS[comp[lo][0]].intensities[0]
        out[hi] = SCENARIOS[comp[hi][0]].intensities[-1]
    for i, (s, _) in enumerate(comp):
        if out[i] is None:
            out[i] = str(rng.choice(SCENARIOS[s].intensities))
    return out


def make_schedule(run_id: str, purpose: str, n_datanodes: int, workload: str, slot: int, tb: dict,
                  global_seed: int, run_length_min: int | None = None, policy: str | None = None,
                  replay_of: str | None = None, seed: int | None = None) -> RunPlan:
    L = int(run_length_min or tb["run_length_min"])
    W = int(tb["warmup_min"])
    G = int(tb["min_gap_min"])
    p_lo, p_hi = tb["gradual_precursor_min"]
    seed = seed if seed is not None else _derive_seed(global_seed, run_id)
    rng = np.random.default_rng(seed)
    nodes = [f"dn{i}" for i in range(1, n_datanodes + 1)]

    comp = _composition(rng, slot, L)
    intens = _intensities(rng, comp)
    durs = [int(rng.integers(SCENARIOS[s].duration_min[0], SCENARIOS[s].duration_min[1] + 1)) for s, _ in comp]
    slack = (L - W) - sum(durs) - G * (len(comp) - 1)
    if slack < 0:
        raise ValueError(f"{run_id}: incidents do not fit in the run ({slack} min short)")

    for _attempt in range(10_000):
        order = rng.permutation(len(comp))
        gaps = rng.dirichlet(np.ones(len(comp) + 1)) * slack
        t = W + gaps[0]
        starts = {}
        for k, idx in enumerate(order):
            starts[idx] = int(round(t))
            t += durs[idx] + G + gaps[k + 1]
        grad = [i for i, (_, m) in enumerate(comp) if m == "gradual"]
        if all(starts[i] - W >= p_lo for i in grad):
            break
    else:
        raise RuntimeError(f"{run_id}: could not place the gradual fault after the warm-up")

    # Targets. One "degrading" node per run replays a failing drive and hosts every scenario that
    # needs a failing disk; a gradual node failure gets its own failing node where possible.
    # Malicious actions go to nodes whose disk is healthy at that time, so tampering on a healthy
    # disk and benign corruption on a failing disk stay distinct (needed for H2); the compound
    # scenarios are the only place where both meet.
    degrading = str(rng.choice(nodes))
    others = [n for n in nodes if n != degrading]
    grad_node = {i: (str(rng.choice(others)) if comp[i][0] == "node_failure" else None)
                 for i, (_, m) in enumerate(comp) if m == "gradual"}
    pre_min = {i: int(rng.integers(p_lo, min(p_hi, starts[i] - W) + 1)) for i in grad_node}
    busy = []                                   # (node, from_s, to_s) when a node's disk is failing
    for i, n in grad_node.items():
        if n is not None:
            busy.append((n, (starts[i] - pre_min[i]) * 60, (starts[i] + durs[i]) * 60))

    def healthy_at(a_s: int, b_s: int, exclude=()) -> list[str]:
        ok = [n for n in nodes if n != degrading and n not in exclude
              and not any(m == n and a_s < z and b_s > y for m, y, z in busy)]
        return ok or [n for n in nodes if n != degrading and n not in exclude] or [n for n in nodes if n not in exclude]

    incidents = []
    failing_nodes: dict[str, int] = {degrading: L * 60}
    for k, idx in enumerate(sorted(starts, key=starts.get)):
        s, mode = comp[idx]
        sc = SCENARIOS[s]
        start, end = starts[idx] * 60, (starts[idx] + durs[idx]) * 60
        sec: list[str] = []
        pre = None
        if s in ("accidental_corruption", "compound_attack_on_failing_node"):
            tg = [degrading]
        elif s == "compound_fault_masked_corruption":
            tg = [degrading]
            sec = [str(rng.choice(healthy_at(start, end)))]
        elif s == "compound_exhaustion_as_cover":
            tg = [str(rng.choice(nodes))]
            sec = [str(rng.choice(healthy_at(start, end, exclude=tg)))]
        elif sc.family == "malicious":
            tg = [str(rng.choice(healthy_at(start, end)))]
        else:                                   # availability fault
            n_t = 2 if intens[idx] == "two_nodes" else 1
            first = grad_node.get(idx) or str(rng.choice(nodes))
            rest = [n for n in nodes if n != first]
            tg = [first] + [str(x) for x in rng.choice(rest, n_t - 1, replace=False)]
            if mode == "gradual":
                pre = (starts[idx] - pre_min[idx]) * 60
                if s == "node_failure":
                    # the drive's last day (failure) coincides with the node going down; before the
                    # 2026-12-12 fix this was the incident end, so the final emulated days fell while
                    # the node was already down and were never observed
                    failing_nodes[first] = min(failing_nodes.get(first, start), start)
        incidents.append(Incident(f"{run_id}-i{k + 1:02d}", s, sc.label, sc.family, intens[idx], start, end,
                                  tg, sec, mode, pre))

    emulator = {}
    for n in nodes:
        role = "failing" if n in failing_nodes else "healthy"
        emulator[n] = {"role": role, "degrading_node": n == degrading, "trajectory_rank": int(rng.integers(0, 2**31 - 1)),
                       "replay_end_s": failing_nodes.get(n, L * 60),
                       "minutes_per_day": tb["smart_minutes_per_day"]}
    return RunPlan(run_id, purpose, seed, n_datanodes, workload, L * 60, W * 60, policy, replay_of,
                   [asdict(i) for i in incidents], emulator)


def run_matrix(cfg: dict) -> list[RunPlan]:
    """The 83 runs of the methodology: 24 train, 8 val, 12 test, 36 paired replays, 3 scalability."""
    tb, gs = cfg["idaf_tb"], cfg["seed"]
    plans: list[RunPlan] = []
    for c_i, (dn, wl) in enumerate(CONDITIONS):
        slot = 0
        for purpose, n in PURPOSE_RUNS.items():
            for r in range(n):
                rid = f"{purpose}-dn{dn}-{wl}-{r + 1:02d}"
                plans.append(make_schedule(rid, purpose, dn, wl, slot + c_i, tb, gs))
                slot += 1
    for p in [p for p in plans if p.purpose == "test"]:
        for pol in POLICIES:
            d = asdict(p)
            d.update(run_id=f"replay-{pol}-{p.run_id}", purpose="h3_replay", policy=pol, replay_of=p.run_id)
            plans.append(RunPlan(**d))
    for r in range(3):
        rid = f"scal-dn7-high-{r + 1:02d}"
        plans.append(make_schedule(rid, "scalability", 7, "high", r, tb, gs, run_length_min=60))
    return plans


def write_plans(plans: list[RunPlan], out_dir: Path) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    for p in plans:
        with open(out_dir / f"{p.run_id}.json", "w") as f:
            json.dump(asdict(p), f, indent=2)
    index = out_dir / "run_matrix.csv"
    with open(index, "w") as f:
        f.write("run_id,purpose,n_datanodes,workload,run_length_s,policy,replay_of,seed,n_incidents\n")
        for p in plans:
            f.write(f"{p.run_id},{p.purpose},{p.n_datanodes},{p.workload},{p.run_length_s},"
                    f"{p.policy or ''},{p.replay_of or ''},{p.seed},{len(p.incidents)}\n")
    return index


def check_plan(p: RunPlan, tb: dict) -> list[str]:
    """Return a list of rule violations (empty if the plan follows the methodology)."""
    errs = []
    inc = sorted(p.incidents, key=lambda i: i["start_s"])
    if inc and inc[0]["start_s"] < p.warmup_s:
        errs.append("incident inside warm-up")
    for a, b in zip(inc, inc[1:]):
        if b["start_s"] - a["end_s"] < tb["min_gap_min"] * 60:
            errs.append(f"gap < {tb['min_gap_min']} min between {a['incident_id']} and {b['incident_id']}")
    if inc and inc[-1]["end_s"] > p.run_length_s:
        errs.append("incident past run end")
    for i in inc:
        if i["precursor_start_s"] is not None and i["precursor_start_s"] < p.warmup_s:
            errs.append(f"precursor of {i['incident_id']} starts inside warm-up")
    if p.run_length_s >= 7200:
        fam = [i["scenario"] for i in inc]
        if not set(MALICIOUS) <= set(fam):
            errs.append("not all malicious scenarios present")
        modes = {i["mode"] for i in inc if i["family"] == "availability"}
        if modes != {"gradual", "sudden"}:
            errs.append("needs one gradual and one sudden availability fault")
    return errs
