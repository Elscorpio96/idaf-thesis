# IDAF testbed (IDAF-TB)

HDFS 3.4.3 (`apache/hadoop:3.4.3`) in Docker Compose: 1 NameNode and 3, 5 or 7 DataNodes,
replication factor 3, NameNode audit log on, fixed memory and CPU limits per container.

```bash
python testbed/gen_compose.py --datanodes 5 > testbed/docker-compose.yml   # also writes testbed/hadoop.env
mkdir -p testbed/logs && chmod 777 testbed/logs
docker compose -f testbed/docker-compose.yml up -d
docker exec idaf-namenode hdfs dfsadmin -report
docker compose -f testbed/docker-compose.yml down -v
```

Logs land in `testbed/logs/<node>/` (audit log: `testbed/logs/namenode/hdfs-audit.log`).

## Smoke checks (10 December 2026, Claude's cloud container: 4 CPUs, 16 GB RAM)

These are setup checks, not experimental results.

- 3 DataNodes: all registered; a 300 MB file was stored as 3 blocks with 3 live replicas each;
  the audit log recorded the client commands.
- Silent tampering control: one byte changed directly in a block file on one DataNode. HDFS did
  not flag it until a client read hit that replica; the NameNode then logged `reportBadBlocks` and
  re-replicated the block. This matches the methodology's assumption that on-disk byte changes are
  caught by checksums on read (the H3 control case), and that detection waits for a read.
- 5 DataNodes, idle after writing 2 GB (6 GB with replicas): containers used about 1.5 GB of RAM
  in total (NameNode 687 MiB, DataNodes 166 to 180 MiB each). The workload, Kafka and IDAF services
  are not running yet, so the methodology's pilot check (5 DataNodes plus IDAF in 16 GB) is still open.

## Still to build

Workload generator, injector (writes the label log), disk-health emulator, telemetry collectors
(Kafka), and the pilot runs. See `docs/implementation_plan.md`.
