#!/usr/bin/env python3
"""Independent copy of what reached Kafka during a run: consumes every idaf.* topic from the
beginning and writes one line per message (topic, partition, offset, broker timestamp, the
payload's t_epoch, SHA-1 of the payload). Used to check that Kafka holds exactly the records of
the run's JSONL files and that broker timestamps agree with the payload clock.

  python testbed/kafka_dump.py out.jsonl --until-epoch 1797100000
"""
import argparse
import hashlib
import json
import time

from confluent_kafka import Consumer

ap = argparse.ArgumentParser()
ap.add_argument("out")
ap.add_argument("--bootstrap", default="localhost:9092")
ap.add_argument("--until-epoch", type=float, required=True)
a = ap.parse_args()
c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": f"idaf-validate-{int(time.time())}",
              "auto.offset.reset": "earliest", "enable.auto.commit": False})
c.subscribe(["^idaf\\..*"])
with open(a.out, "w", buffering=1) as f:
    while time.time() < a.until_epoch:
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        v = m.value()
        try:
            te = json.loads(v).get("t_epoch")
        except ValueError:
            te = None
        f.write(json.dumps({"topic": m.topic(), "partition": m.partition(), "offset": m.offset(),
                            "kafka_ts_ms": m.timestamp()[1], "t_epoch": te,
                            "sha1": hashlib.sha1(v).hexdigest()}) + "\n")
c.close()
