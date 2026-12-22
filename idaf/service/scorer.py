"""IDAF scoring service (build step 11): event-driven I(b), A(b), R(b) and node alerts.

Each telemetry record updates LiveState; the blocks it touches (and, for a node record, the blocks
held by that node) are rescored at once with the models written by idaf.engines.idaf_tb.fit_all.
An alert is emitted when a score crosses its validation threshold upwards (edge-triggered; it
re-arms when the score falls back below). Every alert carries:
  t_event_epoch  when the triggering record was published to the bus (collector clock)
  t_alert_epoch  when the alert was emitted (same host clock)
  latency_ms     their difference: the end-to-end latency of H4 when the service runs live on Kafka
  compute_ms     time spent in this service for the record (the only part a fast offline replay
                 can measure)
"""
from __future__ import annotations

import json
import pickle
import time
from pathlib import Path

import numpy as np
import pandas as pd
from xgboost import XGBClassifier

from idaf.engines.idaf_tb import add_relative
from idaf.features import idaf_tb as F
from idaf.fusion.fuse import Fusion
from idaf.service.live import LiveState


class Scorer:
    def __init__(self, models: Path, meta: dict, clock=time.time):
        models = Path(models)
        self.log = json.loads((models / "fit_log.json").read_text())
        self.icols, self.acols = self.log["integrity_features"], self.log["availability_features"]
        self.mi, self.ma = XGBClassifier(), XGBClassifier()
        self.mi.load_model(models / "integrity_xgb.json"); self.ma.load_model(models / "availability_xgb.json")
        self.cal = pickle.load(open(models / "calibrators.pkl", "rb"))
        self.fusion = Fusion.load(models / "fusion.json")
        self.thr = self.log["thresholds"]
        self.node = None
        if (models / "node_xgb.json").exists():
            self.node = XGBClassifier(); self.node.load_model(models / "node_xgb.json")
            self.node_cal = pickle.load(open(models / "node_calibrator.pkl", "rb"))
            self.ncols, self.node_thr = self.log["node"]["features"], self.log["node"]["threshold"]
        self.state = LiveState(meta)
        self.clock = clock
        self.armed: dict[tuple, bool] = {}
        self.scored_now: list[str] = []
        self.latest: dict[str, dict] = {}                   # block -> last scores
        self.node_latest: dict[str, float] = {}
        self.records = 0

    def _held_by(self, nodes: set, t: float) -> set:
        out = set()
        for b, reps in self.state.tl.reps.items():
            info = self.state.tl.blocks.get(b)
            if info is None or (info["end_s"] is not None and info["end_s"] <= t):
                continue
            for n in nodes & reps.keys():
                if any(a <= t < (np.inf if z is None else z) for a, z, _ in reps[n]):
                    out.add(b); break
        return out

    def _edge(self, key, value, thr) -> bool:
        # compare in float64: thresholds sit just above a score (fuse.threshold_at_fpr uses nextafter),
        # and numpy 2 compares a float32 score with a Python float in float32, which rounds the
        # threshold down onto that score and fires alerts the validation threshold excludes
        above = float(value) >= thr
        fire = above and self.armed.get(key, True)
        self.armed[key] = not above
        return fire

    def handle(self, topic: str, rec: dict) -> list[dict]:
        c0 = time.perf_counter()
        self.records += 1
        t = rec["t_s"]
        blocks, nodes = self.state.ingest(topic, rec)
        nodes = {n for n in nodes if n in self.state.nodes}
        if topic == "dnlog" and not (F.HB_FAIL.search(rec.get("line", "")) or F.BAD_WORDS.search(rec.get("line", ""))):
            nodes = set()          # ordinary log lines update the counters; rescoring waits for the next sample
        if nodes:
            blocks |= self._held_by(nodes, t)
        alerts = []
        nv = {n: self.state.node_vector(n, t) for n in self.state.nodes} if (blocks or nodes) else {}
        if nodes and self.node is not None:
            nd = add_relative(pd.DataFrame([{**nv[k], "node": k, "run_id": 0, "window_start_s": 0} for k in nv]))
            nd = nd.set_index("node").loc[sorted(nodes)]
            X = nd[self.ncols].to_numpy(float)
            p = self.node_cal.predict(self.node.predict_proba(X)[:, 1])
            for n, pn in zip(sorted(nodes), p):
                self.node_latest[n] = float(pn)
                if self._edge(("node", n), pn, self.node_thr):
                    alerts.append({"kind": "node", "node": n, "A_node": float(pn)})
        blocks = [b for b in blocks if b in self.state.tl.blocks and self.state.tl.reps.get(b)]
        self.scored_now = blocks
        if blocks:
            V = [self.state.block_vector(b, t, nv) for b in blocks]
            Xi = np.array([[v[c] for c in self.icols] for v in V], float)
            Xa = np.array([[v[c] for c in self.acols] for v in V], float)
            i = self.cal["integrity"].predict(self.mi.predict_proba(Xi)[:, 1])
            a = self.cal["availability"].predict(self.ma.predict_proba(Xa)[:, 1])
            r = self.fusion.prob(i, a)
            for b, ib, ab, rb in zip(blocks, i, a, r):
                self.latest[b] = {"I": float(ib), "A": float(ab), "R": float(rb), "t_s": t}
                for k, v in (("R", rb), ("I", ib)):
                    if self._edge((k, b), v, self.thr[k]):
                        alerts.append({"kind": k, "block_id": b, "path": self.state.tl.blocks[b]["path"],
                                       "I": float(ib), "A": float(ab), "R": float(rb)})
        now = self.clock()
        cm = (time.perf_counter() - c0) * 1000
        for al in alerts:
            al.update(t_s=t, topic=topic, t_event_epoch=rec.get("t_epoch"), t_alert_epoch=now,
                      latency_ms=(now - rec["t_epoch"]) * 1000 if rec.get("t_epoch") else None, compute_ms=cm)
        self.last_compute_ms = cm
        return alerts
