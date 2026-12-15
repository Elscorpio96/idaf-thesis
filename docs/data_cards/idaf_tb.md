# Data card: IDAF-TB (own testbed dataset, artefact C4)

| Field | Value |
|---|---|
| Role in IDAF | The only dataset joining integrity threats and availability on one cluster; tests H1 to H4 (E3 to E6) |
| Producer | This thesis. Docker Compose HDFS 3.x cluster on one machine: 1 NameNode, 3 or 5 DataNodes (7 for scalability), Kafka, IDAF services, injector, disk-health emulator |
| Licence (planned) | Code and generated data released on Zenodo with a DOI at submission (licence to choose, for example CC BY 4.0 for data) |
| Status | Run plans generated and checked. Testbed, workload generator and injector built (11 December 2026) and checked only in time-compressed smoke runs; the disk-health emulator and collectors are next. No experiment run has been executed, so no data or statistics exist yet. |

## How the data is generated
1. `python scripts/prepare_data.py idaf-tb-plans` writes 83 seeded plans. The seed fully
   determines each plan.
2. A normal workload (5 to 10 simulated users, TestDFSIO and HiBench-style jobs, scripted reads and
   writes) runs for the whole run.
3. The injector executes the plan's incidents and writes the label log (ground truth).
   `python testbed/run_plan.py <plan.json>` does steps 2 and 3 on a fresh cluster; details and the
   exact injection methods are in `testbed/README.md`, parameters in `configs/testbed.yaml`.
4. Collectors record audit log, DataNode logs, node metrics, checksums, flows and emulated SMART,
   all on one host clock.

## Run matrix
| Purpose | Runs | Conditions | Length |
|---|---|---|---|
| Train | 24 | 6 per condition | 2 h |
| Validation | 8 | 2 per condition | 2 h |
| Test (E3, E5) | 12 | 3 per condition | 2 h |
| H3 paired replays | 36 | each test plan under `idaf`, `checksum_only`, `hdfs_reactive` | 2 h |
| Scalability (E5) | 3 | 7 DataNodes, high workload | 1 h |

Conditions: 3 or 5 DataNodes by low or high workload.

## Injected attacks and faults
Each 2-hour run: 20-minute clean warm-up, then 9 incidents at least 5 minutes apart, placed by
the seeded schedule:

| Scenario | Label | Intensity levels | How it is injected |
|---|---|---|---|
| Unauthorized overwrite | malicious:modification | single file, directory, bulk | API overwrite with valid credentials from an unusual host, user or time |
| Silent tampering | malicious:tampering | 1 byte, 1 block, many blocks | bytes changed in DataNode block files, bypassing the API |
| Malicious insertion | malicious:insertion | 0.1%, 1%, 10% of records | fake or poisoned records appended |
| Ransomware-style rewrite | malicious:encryption | slow, burst | directory encrypted and rewritten in place |
| Mass deletion | malicious:deletion | slow, burst | bulk deletes by a compromised account |
| Accidental corruption | benign:corruption | low, high | bit flips on the degrading node (failing-drive replay) |
| Node failure | availability:node | one node, two nodes | DataNode killed, gradual or sudden |
| Resource exhaustion | availability:resource | 80%, 95%, 100% | disk fill, stress-ng |
| Network fault | availability:network | 5% loss, 20% loss, partition | tc netem |
| Attack on a failing node | compound | as overwrite | overwrite of blocks with a replica on the degrading node |
| Exhaustion as cover | compound | 1 block, many blocks | exhaustion on one node, tampering on another inside that window |
| Fault-masked corruption | compound | low, high | bit flips on the degrading node while overwrites run on a healthy node |

Every run has all five malicious scenarios (at least one at the stealthiest and one at the
strongest level), one accidental corruption, one gradual and one sudden availability fault, and
one compound scenario. Gradual faults have a 30 to 120 minute precursor (SMART replay towards
failure, rising memory pressure or growing packet loss).

## Labels
- Label log (injector, JSON Lines): incident start and end, every damaged block with node, node
  down and up events. Schema in `idaf_data/idaf_tb/labels.py`.
- Per 1-minute window: active incident and class (`window_incident_labels`), for event-level scoring.
- Per block and window (H1): at risk if, within the next 30 minutes, the block is tampered with,
  corrupted or deleted, or its live replicas drop below 2 (`block_window_labels`).
- Block lifetimes (from 15 Dec 2026): `idaf_data/idaf_tb/lifecycle.py` rebuilds when each block and
  replica existed from the NameNode daemon and audit logs. Block-window labels then cover only a
  block's lifetime, and a damaged replica stops counting once a user's overwrite or delete removes
  it or HDFS drops it after a read found it bad (a re-replicated copy counts as live). Blocks that
  were allocated but never stored get no windows. Replica counting starts once a block's first
  three replicas are stored, and dips under 1 s are ignored. In pilot 3 this removed 73 % of the
  block-windows (windows of blocks that did not exist yet or any more) and all `low_replicas`
  windows: 67 of the 71 blocks that had them were deleted or overwritten by the injector and were
  counted as damaged for the rest of the run; in the other 4, HDFS dropped the one corrupted
  replica after a read (and re-replicated 3 of them) before the file was overwritten. Runs with a
  two-node failure still produce `low_replicas` windows (pilot 1, compressed train-dn3-low-01).
- Classes for H2: malicious, accidental, benign.

## Splits
By whole run: train, validation and test runs are separate plans; no run contributes to two sets.
Leave-one-scenario-out tests reuse these runs.

## Disk-health emulator
Each DataNode replays a Backblaze trajectory from the test-set emulator pool: the degrading node
(and a gradually failing node) a failed drive, the others a surviving drive; one Backblaze day per
testbed minute. This makes the dataset semi-synthetic, reported as a threat to validity.

## Known limits
Small cluster on one machine; attacks designed by the author (mitigated by frozen plans,
stealthy levels and leave-one-scenario-out); emulated SMART.
