# IDAF testbed (IDAF-TB)

HDFS 3.4.3 in Docker Compose: 1 NameNode and 3, 5 or 7 DataNodes, replication factor 3, NameNode
audit log on, fixed memory and CPU limits per container. Two more containers from the same image
run the normal workload (`client`) and the attacker's API actions (`attacker`), so the audit log
sees them as different hosts.

The image is `apache/hadoop:3.4.3` plus `iproute2` (tc netem) and `stress-ng`
(`testbed/Dockerfile`). Built on 11 December 2026 it contained stress-ng 0.13.12, iproute2 5.15.0
and Python 3.10.12 (Ubuntu 22.04 packages); `run_meta.json` records the image id of every run.

```bash
docker build -t idaf/hadoop-tools:3.4.3 testbed/          # once
python scripts/prepare_data.py idaf-tb-plans               # once: the 83 seeded run plans
python scripts/prepare_data.py backblaze                   # once: also builds the emulator pool
python testbed/run_plan.py data/idaf_tb/plans/train-dn3-low-01.json
python testbed/summarize_run.py data/idaf_tb/runs/train-dn3-low-01
```

`python testbed/make_pilot_plans.py` writes the two pilot plans (own run ids, not among the 83).

`run_plan.py` starts a fresh cluster with the plan's DataNode count, seeds the users' data, takes
the block map, starts the workload at t0, runs the injector until the plan ends, takes the final
block map and stops the cluster. Output: `data/idaf_tb/runs/<run_id>/` (list in the script's
docstring): label log, workload op log, injector action log, block maps, fsck output, audit and
daemon logs, and `run_meta.json` (seed, t0, git commit, image id, time scale, SHA-256 of outputs).

Manual cluster only (no workload, no injector):

```bash
python testbed/gen_compose.py --datanodes 5 > testbed/docker-compose.yml   # also writes testbed/hadoop.env
for n in namenode dn1 dn2 dn3 dn4 dn5; do mkdir -p testbed/logs/$n; done; chmod -R 777 testbed/logs
docker compose -f testbed/docker-compose.yml up -d
docker compose -f testbed/docker-compose.yml down -v
```

## Workload generator (`testbed/workload/`)

`generator.py` runs in the `client` container with the Python standard library only and talks to
HDFS through WebHDFS (`webhdfs.py`). Parameters are in `configs/testbed.yaml`.

- Users: 5 (low workload) or 10 (high workload), matching the methodology's 5 to 10 simulated
  users. Each user owns `/data/uNN/` with 3 project directories of CSV datasets (transaction-like
  records) and one large binary file (64 to 320 MB, several HDFS blocks). `/shared/reference` holds
  data every user reads. Seed data is written before t0.
- Each user loops with exponential think time (mean 6 s low, 1.5 s high) over a weighted mix:
  read own file, read shared data, write a new dataset, append records, list, stat, move to
  archive, delete a scratch file, and legitimate overwrite of an own dataset (a benign
  modification, so detectors also see owner-made changes).
- A batch service user runs a TestDFSIO-style job (write then read 4 x 32 MB) and a scan service
  reads a whole project directory, HiBench-style. These copy the benchmarks' I/O pattern; they are
  not the benchmarks themselves, because the testbed has no YARN.
- Every user has a seeded schedule stream (think times and operation types) and a separate
  seeded generator per operation (file, rows, values), so a run and its H3 replays attempt the
  same sequence of operations even when some operations fail. Which file an operation picks can
  still differ if earlier operations or the injector changed the user's file list; timing depends
  on HDFS latency.
- Output: `workload_oplog.jsonl`, one line per operation (time, user, op, path, bytes, latency,
  success, HTTP status on failure).

## Injector (`testbed/injector/`)

`injector.py` (host) executes the plan: the plan fixes scenario, intensity, targets and times;
the injector fixes how, and draws every remaining choice (file, block, byte) from a generator
seeded by the plan seed and incident id. `agent.py` runs the API-level actions inside the
`attacker` container; `cluster.py` wraps `docker` and `hdfs fsck`.

| Scenario | How it is executed |
|---|---|
| Unauthorized overwrite | attacker reads a dataset, changes 5% of rows (amounts inflated, account redirected), rewrites it through the API. single_file, directory (one project), bulk (30 files across users, superuser credential) |
| Silent tampering | bytes changed in the replica file on the target DataNode (size and mtime kept, `.meta` untouched). 1_byte: one byte; 1_block: a 64 KiB region in one replica; many_blocks: a 64 KiB region in 10 replicas |
| Malicious insertion | poisoned rows (duplicate ids with other amounts, fabricated ids, attacker account) appended to up to 3 CSVs of one project; 0.1%, 1% or 10% of each file's rows |
| Ransomware rewrite | files read, XOR-ed with a SHAKE-256 keystream, rewritten in place. slow: one project, files spread over the incident; burst: all the victim's projects in the first 15% of it |
| Mass deletion | slow: 20 of the victim's files spread over the incident; burst: 2 project directories at once |
| Accidental corruption | single bit flips in replicas on the degrading node, spread over the incident. low: 2 replicas x 1 bit; high: 10 replicas x 8 bits |
| Node failure | sudden: `docker kill`; gradual: `docker stop` after the precursor; restarted at the incident end |
| Resource exhaustion | stress-ng inside the DataNode container (CPU workers plus memory up to 80, 95 or 100% of the container limit, page cache not counted) and a fill file in the data directory (512 MB, 1 GB, 2 GB). Gradual: memory pressure rises in 6 steps over the precursor |
| Network fault | tc netem on the DataNode: 5% or 20% loss with 20 ms delay, or 100% loss (partition, labelled node_down). Gradual: loss rises in 6 steps over the precursor |
| Compound scenarios | built from the parts above: overwrite of files with a replica on the degrading node; 95% exhaustion on one node with tampering on another 30 to 70% into the window; bit flips on the degrading node with an overwrite on a healthy node 30 to 70% into the window |

API attacks use the victim's own credential (stolen password) or, with probability 0.3 and always
for bulk overwrites, the superuser's. They target users' datasets with a replica on the plan's
target node.

The label log (`label_log.jsonl`) follows `idaf_data/idaf_tb/labels.py`: incident start and end,
precursor start, one event per damaged replica (`block_tampered`, `block_corrupted`,
`block_overwritten`, `block_deleted`, `block_inserted`, with node, path and class), file-level
events, node down and up, and fault levels. Damage events carry `cls` (malicious, accidental), so
compound incidents keep the class of each part for H2.

`--time-scale` (for example 0.1) compresses every plan time. It exists only to check the tooling
quickly; experiment runs use 1.0.

## Disk-health emulator (`testbed/emulator/`)

Each DataNode replays one Backblaze drive's raw SMART history from the emulator pool
(`data/processed/backblaze/emulator_pool.parquet`: test-group drives only, last 90 days each, built
by `python scripts/prepare_data.py backblaze`). The plan fixes the role of each node (failing:
a drive that failed; healthy: a drive that survived) and its `trajectory_rank`; the drive is that
rank modulo the pool size of its class, sorted by serial number, and no two nodes share a drive.
One Backblaze day lasts one testbed minute, and day 0 (failure day, or last day for a healthy
drive) falls at the node's `replay_end_s`, so a gradual node failure's SMART decline is its
precursor. Earlier times hold the first pool day. Missing days repeat the previous row, marked
`filled`. Nothing is sent for a stopped container. `run_meta.json` records the drive per node.

## Telemetry collectors (`testbed/collectors/`)

Host-side threads publish every record to `telemetry/<topic>.jsonl` in the run directory and to
Kafka (`idaf.<topic>`, single-node KRaft broker `apache/kafka:3.9.1` started by
`gen_compose.py --kafka`; containers use `kafka:19092`, the host `localhost:9092`):

| Topic | Source | Rate |
|---|---|---|
| `audit` | NameNode audit log, parsed into allowed, ugi, ip, cmd, src, dst, perm, proto | every line |
| `dnlog` | NameNode and DataNode daemon logs (`docker logs -f`, followed again after a restart) | every line |
| `metrics` | Docker API per container (CPU, memory, network, block I/O, throttling); NameNode FSNamesystem JMX (capacity, missing, corrupt, under-replicated blocks, live and dead nodes); DataNode JMX activity counters | every 10 s |
| `replica` | replica scanner: SHA-256 of finalized replica files read from each DataNode's disk, up to 256 MB per node per round, rotating through all replicas | every 30 s |
| `smart` | disk-health emulator | one record per node per emulated day |

The data card's "flows" are covered by per-container network counters (bytes and drops); no
per-connection flow records are collected. The replica scanner reads files directly, so it does
not trigger HDFS's own checksum reporting (that stays the `checksum_only` baseline).
`summarize_run.py` adds a label check: for every tampered or corrupted replica in the label log,
whether a later scan saw its hash change and differ from the other replicas; for every deleted or
overwritten replica, whether scans stopped seeing it.

## Known limits and choices (11 December 2026)

- WebHDFS writes are audited with the DataNode's address: the NameNode logs `create` and `append`
  (proto=rpc) from the DataNode that served the redirect, while metadata calls, opens and deletes
  (proto=webhdfs) carry the real client address. This holds for the workload and the attacker
  alike, so the attacker host is visible in reads, listings and deletes but not in the write
  entries themselves. Moving both to the RPC client would change this; not done, because a JVM per
  operation cannot sustain the high-workload rate.
- The gradual node-failure precursor is the failing-drive SMART replay of the disk-health
  emulator (added 12 December 2026); the injector itself only logs `precursor_start`.
- The DataNodes share the host disk, so the 80/95/100% levels of resource exhaustion apply to
  the container memory limit; the disk fill is a fixed size, not a share of a dedicated disk.
- `block_map_start.json` is taken just before t0. Blocks created during the run are absent from
  it; `block_map_end.json` is kept as well. `labels.py` uses the start map (conservative, as
  documented there).
- DataNode and NameNode daemon logs go to stdout in this image; the collectors stream them during
  the run and `run_plan.py` also saves them with `docker logs` at the end (`logs/<node>/daemon.log`).

## Setup checks (not experimental results)

10 December 2026, Claude's cloud container (4 CPUs, 16 GB RAM):

- 3 DataNodes: all registered; a 300 MB file was stored as 3 blocks with 3 live replicas each;
  the audit log recorded the client commands.
- Silent tampering control: one byte changed directly in a block file on one DataNode. HDFS did
  not flag it until a client read hit that replica; the NameNode then logged `reportBadBlocks` and
  re-replicated the block.
- 5 DataNodes, idle after writing 2 GB (6 GB with replicas): containers used about 1.5 GB of RAM
  in total (NameNode 687 MiB, DataNodes 166 to 180 MiB each).

11 December 2026, same container, workload generator and injector. Four training plans were run
at `--time-scale 0.1` (each 2-hour plan in 12 minutes), so incident windows were 12 to 60 seconds
long. These runs only check that the tooling executes every scenario and writes consistent logs;
they are not IDAF-TB data and none of their numbers is a result. Per-run summaries from
`testbed/summarize_run.py` are in `docs/setup_checks/`.

| Plan | Workload | DataNodes | Seed data | Incidents started / ended | Injector errors | Workload ops (failed) |
|---|---|---|---|---|---|---|
| train-dn3-low-01 | smoke | 3 | 42 files, 83 MB | 9 / 9 | 0 | 2,120 (23) |
| train-dn5-high-02 | high | 5 | 150 files, 2,068 MB | 9 / 9 | 1 | 4,998 (153) |
| train-dn3-high-02 | high | 3 | 144 files, 2,369 MB | 9 / 9 | 0 | 4,531 (34) |
| train-dn5-low-06 | low | 5 | 71 files, 1,268 MB | 9 / 9 | 0 | 616 (15) |

Together the four plans covered all 12 scenarios. What the runs showed, and what changed:

- Run 2 found two faults, fixed before runs 3 and 4: this sandbox's kernel has no `sch_netem`
  (`tc` reported "Specified qdisc kind is unknown"), so the network fault failed; the injector now
  falls back to an iptables `statistic` drop rule for loss (no added delay) and always uses
  iptables DROP for a partition, and records the method in each `fault_level` event. Memory
  pressure was also sized from cgroup usage that included page cache and the previous ramp step;
  it now uses anonymous memory after the previous step has exited.
- In run 2, superuser overwrites made the superuser the file owner, so the owners' later appends
  failed with HTTP 403 (102 appends and 16 overwrites of the 153 failed operations; 21 more
  overwrites were cut off with a broken pipe). The attacker now restores owner, group
  and mode after such a rewrite (32 restorations in run 3).
- Other failed workload operations are reads, lists and appends of files the injector had deleted
  (HTTP 404) and connection errors while a DataNode was down or partitioned.
- Bit flips and tampering were reported by HDFS only when a read reached the damaged replica:
  the NameNode daemon log had 7, 26 and 9 `reportBadBlocks` lines in runs 2 to 4 (run 1 predates
  saving daemon logs).


12 December 2026, emulator and collectors (same container; Backblaze pool rebuilt from scratch,
`verify_stats.py` 30 of 30 checks passed). Two training plans at `--time-scale 0.05`, smoke
workload, 3 DataNodes; summaries in `docs/setup_checks/smoke_20261212_*.json`:

- train-dn3-low-02 (collectors, no emulator): 0 injector errors, 0 Kafka errors; topics
  `idaf.audit`, `idaf.dnlog`, `idaf.metrics`, `idaf.replica`. Label check: 4 of 4 tampered or
  corrupted replicas were later seen with a changed hash that differed from the other replicas;
  150 of 150 deleted or overwritten replicas stopped appearing in scans.
- train-dn3-low-01 (with emulator): 0 injector errors; `idaf.smart` added. The degrading node
  replayed a failed HGST drive (SMART 5 rose from 0 to 115, SMART 197 to 48 over the last 40
  emulated days), the gradual node-failure node a failed Toshiba drive, the third node a healthy
  WDC drive. Label check: 11 damaged replicas, 10 seen changed against an earlier scan and 11
  differing from their peers; 90 of 90 removed replicas gone.

12 December 2026, real-time pilots and the supervisor's 10-point validation of PR 1: see
`docs/validation/pr1_validation_report.md` (what works, what was tested, open issues) and
`docs/validation/pilot_report.md`. Pilot runs are tooling checks, not experimental results.
