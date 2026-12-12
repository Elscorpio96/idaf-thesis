#!/usr/bin/env python3
"""Generate docker-compose.yml for the IDAF testbed: 1 NameNode + N DataNodes (HDFS 3.4.3).

  python testbed/gen_compose.py --datanodes 3 > testbed/docker-compose.yml

Defaults follow the methodology: replication factor 3, HDFS defaults otherwise, fixed CPU and
memory limits per container so latency results are comparable, audit log on. One host clock
is shared by every container (Docker uses the host kernel clock).
"""
import argparse
from pathlib import Path

# apache/hadoop:3.4.3 plus iproute2 (tc netem) and stress-ng for the injector; see testbed/Dockerfile.
IMAGE = "idaf/hadoop-tools:3.4.3"

CONFIG = {
    "CORE-SITE.XML_fs.defaultFS": "hdfs://namenode:8020",
    "HDFS-SITE.XML_dfs.replication": "3",
    "HDFS-SITE.XML_dfs.namenode.rpc-address": "namenode:8020",
    "HDFS-SITE.XML_dfs.permissions.enabled": "true",
    "HDFS-SITE.XML_dfs.namenode.datanode.registration.ip-hostname-check": "false",
    "HDFS-SITE.XML_dfs.datanode.use.datanode.hostname": "true",
    "HDFS-SITE.XML_dfs.client.use.datanode.hostname": "true",
    # NameNode audit log (who did what to which path), written to /opt/hadoop/logs/hdfs-audit.log
    "LOG4J.PROPERTIES_log4j.logger.org.apache.hadoop.hdfs.server.namenode.FSNamesystem.audit": "INFO,RFAAUDIT",
    "LOG4J.PROPERTIES_log4j.additivity.org.apache.hadoop.hdfs.server.namenode.FSNamesystem.audit": "false",
    "LOG4J.PROPERTIES_log4j.appender.RFAAUDIT": "org.apache.log4j.RollingFileAppender",
    "LOG4J.PROPERTIES_log4j.appender.RFAAUDIT.File": "/opt/hadoop/logs/hdfs-audit.log",
    "LOG4J.PROPERTIES_log4j.appender.RFAAUDIT.layout": "org.apache.log4j.PatternLayout",
    "LOG4J.PROPERTIES_log4j.appender.RFAAUDIT.layout.ConversionPattern": "%d{ISO8601} %p %c{2}: %m%n",
    "LOG4J.PROPERTIES_log4j.appender.RFAAUDIT.MaxFileSize": "256MB",
    "LOG4J.PROPERTIES_log4j.appender.RFAAUDIT.MaxBackupIndex": "4",
    "LOG4J.PROPERTIES_log4j.rootLogger": "INFO, stdout",
    "LOG4J.PROPERTIES_log4j.appender.stdout": "org.apache.log4j.ConsoleAppender",
    "LOG4J.PROPERTIES_log4j.appender.stdout.layout": "org.apache.log4j.PatternLayout",
    "LOG4J.PROPERTIES_log4j.appender.stdout.layout.ConversionPattern": "%d{ISO8601} %-5p %c{2} (%F:%M(%L)) - %m%n",
}


ENV_FILE = "./hadoop.env"

# Single-node Kafka (KRaft) for the telemetry stream. Containers use kafka:19092, the host localhost:9092.
KAFKA = """  kafka:
    image: apache/kafka:3.9.1
    hostname: kafka
    container_name: idaf-kafka
    mem_limit: {mem}
    cpus: 1.0
    networks: {{idaf: {{ipv4_address: "{ip}"}}}}
    ports: ["9092:9092"]
    environment:
      KAFKA_NODE_ID: "1"
      KAFKA_PROCESS_ROLES: "broker,controller"
      KAFKA_LISTENERS: "PLAINTEXT://:19092,CONTROLLER://:9093,PLAINTEXT_HOST://:9092"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://kafka:19092,PLAINTEXT_HOST://localhost:9092"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka:9093"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: "1"
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: "1"
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: "1"
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: "0"
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
      KAFKA_NUM_PARTITIONS: "1"
      KAFKA_HEAP_OPTS: "-Xmx512m -Xms512m"
"""


# Fixed addresses: Docker may give a restarted container a different IP, and fsck reports replicas
# by IP, so a node failure would otherwise make replicas look as if they were on another node
# (found in pilot 1, 12 December 2026).
SUBNET = "172.30.0.0/24"


def ip_of(name: str) -> str:
    if name == "namenode":
        return "172.30.0.2"
    if name.startswith("dn"):
        return f"172.30.0.{10 + int(name[2:])}"
    return {"client": "172.30.0.50", "attacker": "172.30.0.51", "kafka": "172.30.0.60"}[name]


def service(name, command, mem, cpus, ports=None, volumes=None, extra_env=None, cap_add=None):
    cmd = command if isinstance(command, list) else ["hdfs", command]
    lines = [f"  {name}:", f"    image: {IMAGE}", f"    hostname: {name}", f"    container_name: idaf-{name}",
             "    command: [" + ", ".join(f'"{c}"' for c in cmd) + "]", f"    env_file: [{ENV_FILE}]",
             f"    mem_limit: {mem}", f"    cpus: {cpus}",
             f"    networks: {{idaf: {{ipv4_address: \"{ip_of(name)}\"}}}}"]
    env = dict(extra_env or {})
    if env:
        lines.append("    environment:")
        lines += [f"      {k}: \"{v}\"" for k, v in env.items()]
    if cap_add:
        lines.append("    cap_add: [" + ", ".join(cap_add) + "]")
    if ports:
        lines.append("    ports: [" + ", ".join(f"\"{p}\"" for p in ports) + "]")
    if volumes:
        lines.append("    volumes:")
        lines += [f"      - {v}" for v in volumes]
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--datanodes", type=int, default=3)
    ap.add_argument("--nn-mem", default="1536m")
    ap.add_argument("--dn-mem", default="1024m")
    ap.add_argument("--cpus", default="1.0")
    ap.add_argument("--client-mem", default="1536m")
    ap.add_argument("--kafka", action="store_true", help="add a single-node Kafka broker (KRaft) for telemetry")
    ap.add_argument("--kafka-mem", default="1g")
    ap.add_argument("--run-dir", default=None,
                    help="absolute path; logs go to <run-dir>/logs/<node> and the dir is mounted at /opt/idaf/run")
    a = ap.parse_args()
    out = ["# Generated by testbed/gen_compose.py; do not edit by hand.", "services:"]
    global ENV_FILE
    here = Path(__file__).resolve().parent
    logs = a.run_dir + "/logs" if a.run_dir else "./logs"
    code = str(here) if a.run_dir else "."
    if a.run_dir:
        ENV_FILE = str(here / "hadoop.env")
    out.append(service("namenode", "namenode", a.nn_mem, a.cpus, ports=["9870:9870"],
                       volumes=[f"{logs}/namenode:/opt/hadoop/logs"],
                       extra_env={"ENSURE_NAMENODE_DIR": "/tmp/hadoop-hadoop/dfs/name"}))
    for i in range(1, a.datanodes + 1):
        out.append(service(f"dn{i}", "datanode", a.dn_mem, a.cpus,
                           volumes=[f"{logs}/dn{i}:/opt/hadoop/logs"], cap_add=["NET_ADMIN"]))
    # Workload client (normal users) and attacker host: same image, different containers, so the
    # NameNode audit log records a different client IP for injected API actions ("unusual host").
    for name in ("client", "attacker"):
        out.append(service(name, ["sleep", "infinity"], a.client_mem, a.cpus,
                           volumes=[f"{code}/workload:/opt/idaf/workload:ro", f"{code}/injector:/opt/idaf/injector:ro"]
                           + ([f"{a.run_dir}:/opt/idaf/run"] if a.run_dir else [])))
    if a.kafka:
        out.append(KAFKA.format(mem=a.kafka_mem, ip=ip_of("kafka")))
    out.append(f"networks:\n  idaf:\n    name: idaf\n    internal: false\n    ipam:\n      config:\n        - subnet: {SUBNET}")
    print("\n".join(out))
    with open(__file__.replace("gen_compose.py", "hadoop.env"), "w") as f:
        f.write("# Generated by testbed/gen_compose.py\n")
        for k, v in CONFIG.items():
            f.write(f"{k}={v}\n")


if __name__ == "__main__":
    main()
