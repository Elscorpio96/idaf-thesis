"""E3 to E5 on IDAF-TB: the registered tests of H1 to H4 (docs/analysis_plan.md) on per-run figures.

Written and committed on 23 December 2026, before any test run is opened. All tests go through
idaf/analysis/stats.py. Operational details the plan leaves open are fixed here and listed in the
plan's Changes entry of 23 December 2026:

H1  scores are computed offline from the frozen models on the run's block-windows (the same
    features the live service computes; checked to match in PR 11). I and A are the calibrated
    engine scores, R the fused score, R0 the fusion with gamma = 0 from fit_log "fusion_gamma0",
    OR the 0/1 score "I >= t_I or A >= t_A" at the validation thresholds.
H4  incident window: [precursor start if any, else incident start; incident end].
    Integrity incidents are the families malicious, benign_fault and compound (the compound
    scenario's threat is the masked corruption); availability incidents are the family
    availability.
    IDAF's alert for an integrity incident: an I or R alert on a block the incident damaged or on
    a path it changed. For an availability incident: a node alert on one of its target nodes.
    Integrity baseline (HDFS checksum on read plus block scanner, defaults): the first DataNode or
    NameNode log line reporting a checksum error or reportBadBlocks for a block the incident
    damaged on disk. The block scanner's default period (504 h) never comes round in a 2 h run, so
    in practice this is checksum on read. API attacks are never seen by checksums and are censored.
    Availability baseline (threshold monitoring): per node, alert when the container is down,
    when the DataNode logs a heartbeat failure, or when any of MONITOR_METRICS exceeds its
    threshold. The thresholds are one common upper quantile of each metric over healthy
    validation node-windows (node up, not going down within 30 min), the quantile chosen so the
    union fires on at most 1 % of those windows (IDAF's alert budget). The monitor is evaluated
    every 10 s (the metrics sampling period) on the test run.
Latency: per-run p95 from idaf_service.json (first 10 minutes already discarded by run_live);
    the target check uses the percentile bootstrap (stats.bootstrap_ci, 10,000 resamples) of the
    mean per-run p95.
"""
from __future__ import annotations

import json
import pickle
import re
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import f1_score
from xgboost import XGBClassifier

from idaf.analysis import stats as S
from idaf.engines import h2 as H2
from idaf.fusion.fuse import Fusion

MIN_VALID_RUNS = 10
INTEGRITY_FAMILIES = {"malicious", "benign_fault", "compound"}
AVAILABILITY_FAMILIES = {"availability"}
DISK_DAMAGE = {"block_tampered", "block_corrupted"}
CHECKSUM_LINE = re.compile(r"Checksum error|ChecksumException|reportBadBlocks", re.I)
BLK = re.compile(r"blk_\d+")
MONITOR_METRICS = ["cpu_frac", "mem_frac", "jmx_HeartbeatsAvgTime", "jmx_WriteBlockOpAvgTime",
                   "jmx_ReadBlockOpAvgTime", "net_drop_5m", "throttled_s_5m", "jmx_DatanodeNetworkErrors_5m",
                   "jmx_VolumeFailures_5m", "smart_5_raw_d10m", "smart_187_raw_d10m", "smart_197_raw_d10m",
                   "smart_198_raw_d10m"]
MONITOR_STEP_S = 10
ALERT_BUDGET = 0.01


# ------------------------------------------------------------------------------------------ H1
class Frozen:
    def __init__(self, models: Path):
        models = Path(models)
        self.log = json.loads((models / "fit_log.json").read_text())
        self.icols, self.acols = self.log["integrity_features"], self.log["availability_features"]
        self.mi, self.ma = XGBClassifier(), XGBClassifier()
        self.mi.load_model(models / "integrity_xgb.json")
        self.ma.load_model(models / "availability_xgb.json")
        self.cal = pickle.load(open(models / "calibrators.pkl", "rb"))
        self.fusion = Fusion.load(models / "fusion.json")
        g0 = self.log["fusion_gamma0"]
        self.fusion0 = Fusion(g0["alpha"], g0["beta"], 0.0, g0["bias"])
        self.thr = self.log["thresholds"]

    def score(self, blocks: pd.DataFrame) -> pd.DataFrame:
        i = self.cal["integrity"].predict(self.mi.predict_proba(blocks[self.icols].to_numpy(float))[:, 1])
        a = self.cal["availability"].predict(self.ma.predict_proba(blocks[self.acols].to_numpy(float))[:, 1])
        out = blocks[["run_id", "block_id", "window_start_s", "at_risk", "damaged_now"]].copy()
        out["I"], out["A"] = i, a
        out["R"] = self.fusion.prob(i, a)
        out["R_gamma0"] = self.fusion0.prob(i, a)
        out["OR"] = ((np.asarray(i, float) >= self.thr["I"]) | (np.asarray(a, float) >= self.thr["A"])).astype(float)
        return out


H1_BASELINES = ["I", "A", "R_gamma0", "OR"]


def h1_per_run(scored: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for rid, g in scored.sort_values(["run_id", "window_start_s", "block_id"]).groupby("run_id"):
        y, y2 = g.at_risk.to_numpy(), (g.at_risk | g.damaged_now).to_numpy()
        row = {"run_id": rid, "n": len(g), "base_rate": float(y.mean()), "base_rate_secondary": float(y2.mean())}
        for s in ["R"] + H1_BASELINES:
            row[s] = S.pr_auc(y, g[s].to_numpy())
            row[f"{s}_secondary"] = S.pr_auc(y2, g[s].to_numpy())
        row["R_ci"] = list(S.block_bootstrap_ci(y, g.R.to_numpy()))
        rows.append(row)
    return pd.DataFrame(rows)


def h1_test(per_run: pd.DataFrame, suffix: str = "") -> dict:
    return S.compare_paired(per_run[f"R{suffix}"], {b: per_run[f"{b}{suffix}"] for b in H1_BASELINES})


# ------------------------------------------------------------------------------------------ H2
class FrozenH2:
    def __init__(self, h2_dir: Path):
        h2_dir = Path(h2_dir)
        self.log = json.loads((h2_dir / "h2_fit_log.json").read_text())
        self.m = {}
        for k in ("with_availability", "integrity_only"):
            m = XGBClassifier()
            m.load_model(h2_dir / f"h2_{k}.json")
            self.m[k] = m


def h2_per_run(blocks: pd.DataFrame, fz: FrozenH2) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Per-run figures and the pooled item decisions (for McNemar)."""
    it = H2.items(blocks)
    rows, dec = [], []
    for rid, g in it.groupby("run_id"):
        row = {"run_id": rid, "n_items": len(g), "n_malicious": int((g.cls == 2).sum()),
               "n_accidental": int((g.cls == 1).sum())}
        for k, m in fz.m.items():
            cols, thr = fz.log[k]["features"], fz.log[k]["threshold"]
            pr = m.predict_proba(g[cols].to_numpy(float))
            p = pr[:, 2]
            y = (g.cls == 2).to_numpy()
            row[f"fpr90_{k}"] = S.fpr_at_recall(y, p, 0.9) if 0 < y.sum() < len(y) else float("nan")
            acc = (g.cls == 1).to_numpy()
            pred_mal = p >= thr
            row[f"fpr_accidental_{k}"] = float(pred_mal[acc].mean()) if acc.any() else float("nan")
            pred = np.where(pred_mal, 2, np.where(pr[:, 1] > pr[:, 0], 1, 0))
            row[f"macro_f1_{k}"] = float(f1_score(g.cls, pred, average="macro", labels=[0, 1, 2], zero_division=0))
            dec.append(pd.DataFrame({"run_id": rid, "model": k, "correct": pred == g.cls.to_numpy()}))
        rows.append(row)
    return pd.DataFrame(rows), pd.concat(dec, ignore_index=True) if dec else pd.DataFrame()


def h2_test(per_run: pd.DataFrame, dec: pd.DataFrame) -> dict:
    ok = per_run.dropna(subset=["fpr90_with_availability", "fpr90_integrity_only"])
    primary = S.compare_paired(ok.fpr90_with_availability, {"integrity_only": ok.fpr90_integrity_only},
                               higher_is_better=False)["integrity_only"]
    f1 = S.compare_paired(per_run.macro_f1_with_availability, {"integrity_only": per_run.macro_f1_integrity_only})
    w = dec[dec.model == "with_availability"].correct.to_numpy()
    o = dec[dec.model == "integrity_only"].correct.to_numpy()
    mc = S.mcnemar_exact(w, o)
    mc_other = S.mcnemar_exact(w, o, alternative="less")
    # contested: a secondary test goes significantly the other way (one-sided, alpha 0.05)
    f1_other = S.wilcoxon_exact(per_run.macro_f1_integrity_only, per_run.macro_f1_with_availability)
    contested = bool(f1_other["p"] < S.ALPHA or mc_other["p"] < S.ALPHA)
    primary["supported"] = bool(primary["supported"])
    return {"n_runs": len(ok), "supported": primary["supported"], "primary_fpr_at_90_recall": primary, "macro_f1": f1["integrity_only"],
            "mcnemar": mc, "macro_f1_other_way_p": f1_other["p"], "mcnemar_other_way_p": mc_other["p"], "contested": contested,
            "fpr_accidental_median": {k: float(per_run[f"fpr_accidental_{k}"].median()) for k in ("with_availability", "integrity_only")}}


# ------------------------------------------------------------------------------------------ H3
def h3_test(outcomes: pd.DataFrame) -> dict:
    """outcomes: one row per replay with schedule, policy, tampered_replicas_created, unavailability_minutes."""
    w = outcomes.pivot(index="schedule", columns="policy")
    tam, un = w["tampered_replicas_created"], w["unavailability_minutes"]
    sup = S.compare_paired(tam["idaf"], {b: tam[b] for b in ("checksum_only", "hdfs_reactive")}, higher_is_better=False)
    ni = {b: S.noninferiority(un["idaf"], un[b]) for b in ("checksum_only", "hdfs_reactive")}
    return {"n_schedules": len(w), "superiority": sup, "noninferiority": ni,
            "supported": bool(all(v["supported"] for v in sup.values()) and all(v["non_inferior"] for v in ni.values()))}


# ------------------------------------------------------------------------------------------ H4
def _jl(p: Path) -> list[dict]:
    return [json.loads(x) for x in open(p) if x.strip()] if Path(p).exists() else []


def incidents(run_dir: Path) -> list[dict]:
    ev = _jl(Path(run_dir) / "label_log.jsonl")
    pre = {e["incident_id"]: e["t_s"] for e in ev if e["event"] == "precursor_start"}
    end = {e["incident_id"]: e["t_s"] for e in ev if e["event"] == "incident_end"}
    out = []
    for e in ev:
        if e["event"] != "incident_start":
            continue
        iid = e["incident_id"]
        mine = [x for x in ev if x.get("incident_id") == iid]
        out.append({"incident_id": iid, "scenario": e["scenario"], "family": e["family"],
                    "kind": "integrity" if e["family"] in INTEGRITY_FAMILIES else
                            "availability" if e["family"] in AVAILABILITY_FAMILIES else "other",
                    "start_s": e["t_s"], "from_s": min(e["t_s"], pre.get(iid, e["t_s"])), "end_s": end[iid],
                    "nodes": sorted(set(e.get("targets") or []) | set(e.get("secondary_targets") or [])),
                    "blocks": sorted({x["block_id"] for x in mine if x.get("block_id")}),
                    "disk_blocks": sorted({x["block_id"] for x in mine if x["event"] in DISK_DAMAGE}),
                    "paths": sorted({x["path"] for x in mine if x.get("path")})})
    return out


def idaf_alert_times(inc: dict, alerts: list[dict]) -> list[float]:
    if inc["kind"] == "integrity":
        bl, pa = set(inc["blocks"]), set(inc["paths"])
        return [a["t_s"] for a in alerts if a["kind"] in ("I", "R") and (a.get("block_id") in bl or a.get("path") in pa)]
    if inc["kind"] == "availability":
        return [a["t_s"] for a in alerts if a["kind"] == "node" and a.get("node") in inc["nodes"]]
    return []


def checksum_alert_times(inc: dict, dnlog: list[dict]) -> list[float]:
    bl = set(inc["disk_blocks"])
    if inc["kind"] != "integrity" or not bl:
        return []
    return [r["t_s"] for r in dnlog if CHECKSUM_LINE.search(r["line"]) and bl & set(BLK.findall(r["line"]))]


def fit_monitor(val_nodes: pd.DataFrame) -> dict:
    h = val_nodes[(val_nodes.up == 1) & (val_nodes.node_down_within_horizon == 0)]
    fixed = (h.up == 0) | (h.log_hb_fail_5m > 0)
    X = h[MONITOR_METRICS].astype(float)
    lo, hi = 0.9, 1.0
    for _ in range(40):                                 # largest union rate <= budget: bisect the quantile
        q = (lo + hi) / 2
        thr = X.quantile(q)
        rate = float((fixed | (X > thr).any(axis=1)).mean())
        lo, hi = (q, hi) if rate > ALERT_BUDGET else (lo, q)
    thr = X.quantile(hi)
    rate = float((fixed | (X > thr).any(axis=1)).mean())
    return {"quantile": hi, "thresholds": {k: float(v) for k, v in thr.items()}, "healthy_alert_rate": rate,
            "n_healthy_windows": int(len(h)), "metrics": MONITOR_METRICS, "step_s": MONITOR_STEP_S,
            "rules": "up == 0, or log_hb_fail_5m > 0, or any metric > its threshold"}


def monitor_alerts(nodes_fine: pd.DataFrame, mon: dict) -> pd.DataFrame:
    """Rows (node, t_s) where the threshold monitor fires; nodes_fine is node_features on a 10 s grid."""
    thr = pd.Series(mon["thresholds"])
    X = nodes_fine[list(thr.index)].astype(float)
    fire = (nodes_fine.up == 0) | (nodes_fine.log_hb_fail_5m > 0) | (X > thr).any(axis=1)
    return nodes_fine.loc[fire, ["node", "window_start_s"]].rename(columns={"window_start_s": "t_s"})


def ttd_rows(run_dir: Path, alerts: list[dict], dnlog: list[dict], mon_alerts: pd.DataFrame, run_end_s: float) -> pd.DataFrame:
    rows = []
    for inc in incidents(run_dir):
        if inc["kind"] == "other":
            continue
        if inc["kind"] == "integrity":
            base = checksum_alert_times(inc, dnlog)
        else:
            base = mon_alerts[mon_alerts.node.isin(inc["nodes"])].t_s.tolist()
        for who, times in (("idaf", idaf_alert_times(inc, alerts)), ("baseline", base)):
            r = S.time_to_detect(inc["from_s"], times, inc["end_s"], run_end_s)
            # time is counted from the incident start, so an alert during a precursor is a lead time
            r["ttd_s"] -= inc["start_s"] - inc["from_s"]
            rows.append({"incident_id": inc["incident_id"], "scenario": inc["scenario"], "kind": inc["kind"],
                         "who": who, **r})
    return pd.DataFrame(rows)


def h4_test(ttd: pd.DataFrame, p95_ms: pd.Series) -> dict:
    """ttd: rows per run, incident and detector (column run_id); p95_ms: per-run p95 latency."""
    med = ttd.groupby(["run_id", "kind", "who"]).ttd_s.median().unstack("who")
    res, raw = {}, {}
    for kind in ("integrity", "availability"):
        m = med.xs(kind, level="kind").dropna()
        r = S.compare_paired(m["idaf"], {"baseline": m["baseline"]}, higher_is_better=False)["baseline"]
        res[kind], raw[kind] = r, r["p"]
    adj = S.holm(raw)
    for k in res:
        res[k]["p_holm"] = adj[k]
        res[k]["supported"] = bool(adj[k] < S.ALPHA and res[k]["median_diff_ci"][0] > 0)
    p = np.asarray(p95_ms, float)
    ci = S.bootstrap_ci(np.mean, p)
    lat = {"n_runs": len(p), "mean_p95_ms": float(p.mean()), "ci95": list(ci), "target_ms": 1000.0,
           "met": bool(ci[1] <= 1000.0)}
    det = ttd.groupby(["kind", "who"]).detected.mean().unstack("who").to_dict()
    return {"time_to_detect": res, "latency": lat, "detected_share": det,
            "supported": bool(all(v["supported"] for v in res.values()) and lat["met"])}
