"""Telemetry bus: every record goes to a JSON Lines file per topic (the reproducible copy kept with
the run) and, when a broker is given, to the Kafka topic `idaf.<topic>` (the live stream the IDAF
engines will consume). Each record gets `t_s` (seconds since t0 on the host clock) and `t_epoch`.
"""
from __future__ import annotations

import json
import threading
import time
from pathlib import Path


class Bus:
    def __init__(self, out_dir: Path, t0: float, kafka_bootstrap: str | None = None, prefix: str = "idaf."):
        self.out = Path(out_dir)
        self.out.mkdir(parents=True, exist_ok=True)
        self.t0, self.prefix = t0, prefix
        self.files: dict[str, object] = {}
        self.counts: dict[str, int] = {}
        self.lock = threading.Lock()
        self.producer = None
        self.kafka_errors = 0
        self.closed, self.late_drops = False, 0
        if kafka_bootstrap:
            from confluent_kafka import Producer
            self.producer = Producer({"bootstrap.servers": kafka_bootstrap, "linger.ms": 50,
                                      "queue.buffering.max.messages": 1_000_000})

    def _err(self, err, msg):
        if err is not None:
            self.kafka_errors += 1

    def publish(self, topic: str, rec: dict, t_wall: float | None = None) -> None:
        t = time.time() if t_wall is None else t_wall
        rec = {"t_s": round(t - self.t0, 3), "t_epoch": round(t, 3), **rec}
        line = json.dumps(rec, default=str)
        with self.lock:
            if self.closed:                  # a collector thread that outlives close(): drop, don't crash
                self.late_drops += 1
                return
            f = self.files.get(topic)
            if f is None:
                f = self.files[topic] = open(self.out / f"{topic}.jsonl", "a", buffering=1)
            f.write(line + "\n")
            self.counts[topic] = self.counts.get(topic, 0) + 1
            if self.producer is not None:
                key = str(rec.get("node", "")).encode() or None
                try:
                    self.producer.produce(self.prefix + topic, line.encode(), key=key, on_delivery=self._err)
                    self.producer.poll(0)
                except BufferError:
                    self.kafka_errors += 1

    def close(self) -> dict:
        if self.producer is not None:
            self.producer.flush(30)
            self.producer = None             # release the client before the broker is stopped
        with self.lock:
            self.closed = True
            for f in self.files.values():
                f.close()
        return {"records": dict(self.counts), "kafka_errors": self.kafka_errors, "late_drops": self.late_drops}
