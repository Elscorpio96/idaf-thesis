# PR 1 validation report (IDAF-TB testbed, build steps 3 to 7)

Date: 12 December 2026. Branch `claude/project-thread-ao0jsp`. Requested by the supervisor before
merging PR 1 (10 points). Every number below comes from a script in this repository run on the
logs of a real run; the outputs are in this folder (`validate_*.json`, `compare_runs_*.json`,
`pilot_report.md`).

**This report is about infrastructure. Nothing here is evidence of research performance.** No
detector, predictor or fusion model exists yet; H1 to H4 are untested.

## Verdict (updated 13 December 2026, after the third pilot)

**PR 1 is ready for the supervisor's approval to merge, as testbed infrastructure.** The third
real-time pilot (pilot-dn5-high-02, commit 70f6933) passed 9 of 9 scenario checks with 0 injector
errors, including the masked-corruption compound (never run in real time before), a node restart
(fixed IPs: 0 IP changes) and high corruption (10 of 10 replicas, twice). Kafka matched the JSONL
files exactly (1,385,138 records) and the emulator had 0 mismatches.

One condition: open issue 1 (labels of a damaged replica do not end when the replica stops
existing) must be fixed before step 10 builds the IDAF-TB dataset. Pilot 3 showed it affects 7 of
21 damaged replicas in a 5-DataNode high-workload run: HDFS found 6 on a client read and dropped
them before the scanner came back, and a user overwrote the 7th. It does not affect the testbed's
execution, so it can go in a follow-up PR on a separate branch.

The gradual node-failure drive-timing fix has passed only on compressed runs and a unit test: the
plan generator pairs the masked-corruption compound with a sudden node failure, so one plan cannot
hold both.

### Verdict of 12 December (kept for the record)

**PR 1 is not ready to merge yet.** The tooling works end to end and pilot 2 passed every check,
but four fixes made after pilot 1 have only been verified on compressed (time-scale 0.05) runs, not
on a real-time run, and two issues are still open (labels for damaged blocks a user later replaces;
memory check without IDAF services). Recommended path: one more real-time pilot on the current
commit (5 DataNodes, a plan with a gradual node failure and the masked-corruption compound), then
merge if it passes. Estimated 2.5 hours of machine time.

## Third pilot (13 December 2026)

pilot-dn5-high-02: real time, 5 DataNodes, high workload, commit 70f6933, t0 18:02:51Z.

| Check | Result |
|---|---|
| Scenario checks | 9 of 9 (accidental_corruption high 10/10; silent_tampering; mass_deletion; malicious_insertion; network_fault gradual 20 %; node_failure sudden, 34/34 metric samples down; compound_fault_masked_corruption 10/10 corrupted; unauthorized_overwrite bulk; ransomware_rewrite burst) |
| Injector | 0 errors; 0 IP changes on restart; 3 replicas already removed by the workload were skipped and replaced by others |
| Labels | 231/231 damage events inside their windows; 0 of 90 damaged blocks missing from the block map |
| Emulator | 594 records, 0 value, day, drive or role mismatches |
| Timing | workload op vs audit median -1 ms (14,971 ops); incident starts 0 s late, ends at most 0.23 s |
| Kafka | audit 98,130, dnlog 1,141,050, metrics 10,757, replica 134,607, smart 594: 0 missing, 0 extra |
| Integrity | 14 of 21 damaged replicas seen differing from peers; 7 not seen again (6 reported bad by HDFS on read soon after the damage, 1 overwritten by user u10 67 s later); 201 of 201 removed replicas gone; HDFS reported 19 of 21 on read, 0 false reports |
| Scanner revisit | median 270 s, max 840 s |
| Workload | 47,756 operations, 266 failed (0.6 %) |
| Host memory | peak 3.54 GiB used of 15.7 GiB (no IDAF services); Kafka container peaked at 0.88 of its 1.0 GiB limit (RSS 0.52 GiB) |

## Runs used

| Run | Kind | DataNodes / workload | Code | Result |
|---|---|---|---|---|
| pilot-dn5-high-01 | real time, 2 h | 5 / high (10 users) | 324ea5a | 9 of 9 incidents ran, 0 injector errors; 7 of 9 scenario checks passed |
| pilot-dn3-low-01 | real time, 2 h | 3 / low (5 users) | ce28363 | 9 of 9 incidents, 0 errors; 9 of 9 scenario checks passed |
| train-dn3-low-01 (twice before the generator fix, twice after) | compressed 0.05 | 3 / smoke | ec5e87c + this commit | 0 injector errors; 7 of 9 checks (2 failures are sampling artefacts of compression, see point 1) |
| train-dn3-high-02 | compressed 0.05 | 3 / smoke | ec5e87c | 9 of 9 checks passed, includes the 12th scenario |

Pilot runs and compressed runs are not part of the IDAF-TB dataset and decide no hypothesis.

## Point by point

### 1. All 12 attack scenarios individually

`testbed/validate_run.py` checks each incident against evidence the injector did not write itself:
NameNode audit entries from the attacker container's IP, Docker and JMX metrics, replica hashes,
and the SMART stream.

| Scenario | Real-time result | Compressed result |
|---|---|---|
| unauthorized_overwrite | pass (pilot 1 directory; pilot 2 directory) | pass (single file, bulk 30/30 in audit) |
| silent_tampering | pass (pilot 1 1 byte; pilot 2 10 blocks) | pass |
| malicious_insertion | pass (1 %, 10 %) | pass |
| ransomware_rewrite | pass (burst, slow) | pass |
| mass_deletion | pass (slow, burst) | pass |
| accidental_corruption | **fail in pilot 1** (4 of 10 replicas, IP bug, fixed); pass in pilot 2 (low) | pass (high: 10 of 10, twice) |
| node_failure | **fail in pilot 1** (drive reached day -8, not day 0, plan bug, fixed) | gradual: SMART reaches day 0, pass; sudden: pass |
| resource_exhaustion | pass (sudden 100 %; gradual 100 %) | "no metric samples in window" (10 s sampling vs a 15 s compressed window: artefact) |
| network_fault | pass (pilot 2, 20 % loss, via iptables) | pass (gradual 5 %) |
| compound_attack_on_failing_node | pass (pilot 1) | pass |
| compound_exhaustion_as_cover | pass (pilot 2) | not in these runs |
| compound_fault_masked_corruption | **not run in real time** | pass (10 of 10 corrupted, 1 file overwritten) |

So 11 of 12 scenarios have passed in a real-time run; the 12th has passed only compressed, and
node_failure and accidental_corruption (high) have passed after their fixes only compressed.

### 2. Ground-truth labels for every injected event

- Every damage event lies inside its incident window: 209/209 (pilot 1), 73/73 (pilot 2),
  113/113 and 177/177 (compressed). Block id, node, class and incident id are present on every one.
- Every planned incident produced label events of the expected kind (9/9 in every run).
- Replica hashes from the collectors agree with the labels: in pilot 2, 21 of 22 tampered or
  corrupted replicas were seen changed and different from their peers; 42 of 42 deleted or
  overwritten replicas disappeared from later scans. Compressed runs: 11/11 and 21/21 changed,
  93/93 and 147/147 gone.
- Fixed: blocks created after t0 were missing from the block map used for block-window labels
  (pilot 1: 62 of 73 damaged blocks). The run now snapshots the block map every 10 minutes and
  before each incident, and labels use the union. Pilot 2: 0 of 36 damaged blocks unmapped.
  Pilot 1 (no snapshots) still has 59 of 73 unmapped; its labels should not be used.
- **Open:** a workload user can legitimately overwrite a file whose block was just tampered with.
  In pilot 2 one tampered replica (incident i07, t = 5,648 s) was replaced by user u01's overwrite
  59 s later. The label log does not record that the damaged block stopped existing, so its
  block-window label stays "at risk" for 30 minutes after the block is gone. Fix planned: end a
  block's labels when the NameNode log shows the block deleted (the daemon log has it).

### 3. Disk-health emulator against Backblaze

`validate_run.py` compares every SMART record sent during the run with the Backblaze emulator pool
row for the same drive and day: pilot 1 586 records, pilot 2 363 records, compressed runs 348 and
355. In all runs: 0 value mismatches, 0 day mismatches, 0 drive (serial) mismatches, 0 role
mismatches, 0 records sent while the node was down. Days missing in Backblaze repeat the previous
day and are flagged `filled` (18 records in pilot 1, 0 in pilot 2).

Fixed: in a gradual node failure the drive reached its failure day at the end of the incident,
not when the node stopped (pilot 1 showed day -8). After the fix (compressed run) the last day
observed is 0. Not yet confirmed in a real-time run.

Limit: "faithful" means the emulator replays the recorded values exactly, one Backblaze day per
testbed minute. The SMART values do not affect the simulated disk; the coupling between a failing
drive and the DataNode is the injected fault, as the methodology says.

### 4. Timestamp alignment

All containers share the host clock. Measured in pilot 2 (pilot 1 in brackets):

| Pair | Median | Worst |
|---|---|---|
| Injector file_deleted vs NameNode audit delete | -1 ms (-2 ms) | -2 ms |
| Workload op end vs its audit entry (1,824 ops; pilot 1 15,335) | -1 ms (-1 ms) | -16 ms (-334 ms) |
| Audit line written to collector timestamp | 0.10 s | 0.37 s (0.20 s) |
| DataNode log line to collector timestamp | 1 ms | 79 ms (1.06 s) |
| Incident start vs plan | 0 s | 0 s |
| Incident end vs plan | 0 s | 0.92 s |
| Kafka broker time vs record time | 0 ms | 9 ms |

Kafka holds exactly what the JSONL files hold: every record hashed and matched, 0 missing and 0
extra in all five topics in both pilots (pilot 2: audit 12,955, dnlog 195,738, metrics 7,942,
replica 48,253, smart 363).

### 5. Replica integrity checks detect real corruption and modification

- On-disk bit flips (tampering and accidental corruption) change the replica's SHA-256 and make
  it differ from the other replicas: 21 of 22 in pilot 2, 32 of 32 compressed. The one miss was
  the replica replaced by a user's overwrite (point 2).
- HDFS itself reported 17 of 22 damaged replicas in pilot 2 when they were read (reportBadBlocks;
  0 reports for undamaged replicas). This is the HDFS baseline for H4, measured here only to show
  the damage is real.
- Unauthorized modification through the API (overwrite, insertion, ransomware) does not corrupt
  a replica: HDFS writes new blocks with valid checksums and the old block ids disappear (42 of
  42 in pilot 2). This is by design (H3: checksums cannot see it) and is labelled
  `block_overwritten` / `block_inserted`.
- Scan coverage: the scanner revisits a replica every 120 s at the median in pilot 2 (max 540 s)
  and 240 s in pilot 1 (max 1,530 s, more data). In pilot 1, 4 corrupted replicas were never
  rescanned because they were damaged within one revisit of the run end (and 6 of 10 intended
  flips were skipped by the IP bug), so pilot 1 shows only 1 of 5 detected by the scanner.

### 6. Leakage between training, validation and test

- Runs are split whole: 83 plans with unique run ids; seeds unique except replays; replays are
  only of test plans (train 24, val 8, test 51 including 36 replays and 3 scalability runs).
- **Found and fixed:** without a partition, the emulator assigned the same Backblaze drives to
  runs in different sets (train/val 5, train/test 5, val/test 3). The pool is now split 60/20/20
  by a hash of the drive serial; overlap is 0.
- The emulator pool comes only from Backblaze test-period drives: 0 of 600 serials appear in the
  Backblaze training or validation sets.
- The public datasets' time-based splits are rechecked by `scripts/verify_stats.py`: 47 of 47
  figures match, rebuilt from scratch in this container.
- Not checkable yet: feature scaling and profiles fitted on training runs only (no engines yet).

### 7. Reproducibility with fixed seeds and run ids

- Plans: regenerating all 83 from the seed gives files identical to those on disk (83/83).
- Same plan run twice (train-dn3-low-01, compressed): identical plan, seed, emulator drives,
  seed-data inventory and incident start list (scenario, intensity, targets, planned time).
  Injector targets matched in 8 of 9 incidents (i01 12 of 13; i09 0 of 1 because the file picked
  depends on HDFS replica placement, which HDFS chooses itself).
- **Found and fixed:** a user's operation sequence was identical until one operation failed
  (a read during the node-failure window), after which it diverged (u02 at op 260 of 310), because
  a failed operation consumed fewer random numbers. The schedule now has its own random stream
  and each operation its own generator. Before the fix, once u02 diverged only 6 of its
  remaining 50 operations lined up. After the fix (two more runs of the same plan), 914 of 929
  compared operations line up across the three users (98.4 %); the 15 that differ are file picks
  that depend on which files the injector had already deleted, or a second step skipped after a
  failed read. Injector targets matched in 9 of 9 incidents (one corruption replica of 10 differed).
  Both re-runs: 0 injector errors, emulator 0 mismatches, 0 unmapped damaged blocks, 11 of 11
  damaged replicas seen differing from their peers (8 also seen changed against an earlier scan;
  the other 3 had not been scanned before the damage).
- What cannot be identical: block ids, replica placement and exact latencies (HDFS decides them).

### 8. Automated tests and both pilots

- `pytest tests/`: 15 of 15 pass (after all fixes).
- `scripts/verify_stats.py`: 47 of 47.
- Both pilot plans ran in real time to the end (results above and in `pilot_report.md`).
- Host memory (cluster, Kafka, collectors, no IDAF services): peak 4.42 GiB used of 15.7 GiB with 5
  DataNodes and 10 users; 4.48 GiB with 3 DataNodes (memory-pressure incident included). At least
  11.2 GiB stayed free.

### 9. Limitations, failed tests and open issues

Failed during validation and fixed (verified on compressed runs unless noted):

1. Container IPs changed on restart (pilot 1: dn2, dn5), so the injector skipped 6 of 10
   corruptions and the validator misattributed HDFS reports. Fixed IPs; not yet seen on a real-time run.
2. Gradual node failure: drive ended at day -8 (pilot 1). Fixed in `schedule.py`; plans regenerated.
3. Tampering used a random byte or 64 KiB region, not the bit-flip pattern H2 needs. Fixed:
   bit flips for both tampering and corruption.
4. Emulator drives shared between sets (point 6). Fixed.
5. Blocks created after t0 missing from label block maps (point 2). Fixed; verified in pilot 2.
6. Overwrite of an encrypted file failed to parse (smoke run). Fixed; verified in pilot 2.
7. Pilot 2 start: seed writes failed right after cluster start (broken pipe), then Python 3.10
   could not generate a 320 MB blob in one call. Fixed (retry, 32 MiB pieces); verified in pilot 2.
8. Workload sequence shifted after a failed operation (point 7). Fixed.
9. `compare_runs.py` crashed on batch-job rows; fixed, and it now also reports aligned matches.

Open:

1. Labels of a damaged replica do not end when it stops existing: a user overwrites or deletes the file, or HDFS drops the replica after a read finds it bad (pilot 3: 7 of 21). Fixed after the merge (15 Dec) in a follow-up PR: `idaf_data/idaf_tb/lifecycle.py`; outputs `validate_pilot-*_lifetimes.json`. All 7 unseen replicas in pilot 3 and the 1 in pilot 2 are now explained by the NameNode logs.
2. Memory check incomplete: IDAF services are not built, so "5 DataNodes plus IDAF in 16 GB" is
   not yet shown. About 11 GiB is free for them.
3. Fix 2 (gradual node-failure drive timing) has not run in real time; fixes 1 and 8 and compound_fault_masked_corruption passed in pilot 3.
4. Compute metrics are sampled every 10 s, not 1 s; the methodology's 1 s sampling of IDAF
   services belongs to step 12. Compressed runs cannot check memory or node-down metrics for that reason.
5. Network faults use iptables packet drops: this sandbox kernel has no `sch_netem`, so no delay
   or jitter. The method used is logged per event. Should run on a machine with netem for the final runs.
6. No network flow records; per-container network counters instead.
7. WebHDFS writes are audited with the DataNode's IP, not the client's, for workload and attacker
   alike; the attacker is identified by its read/delete/list calls and by the label log.
8. Pilot 1 workload: 464 of 49,159 operations failed (0.9 %), mostly while nodes were down or
   memory-starved; pilot 2: 68 of 6,142. Expected under faults, but not yet characterised.
9. The scanner revisit time grows with data (pilot 1 p95 330 s, max 1,530 s), which bounds how
   fast the hash check can see damage. Relevant to H4 timing; to be tuned before E5.
10. Pilot 1 labels are unusable for block-level work (no snapshots); pilot 1 stays a tooling check.

### 10. Match with the approved methodology, architecture and hypotheses

| Requirement | Implementation | Status |
|---|---|---|
| HDFS 3.x, replication 3, defaults | HDFS 3.4.3, replication 3 | Matches |
| 1 NameNode, 3/5 DataNodes (7 scalability), Kafka, one machine | 3/5/7 DataNodes, Kafka KRaft, client and attacker containers | Matches |
| IDAF services with fixed limits | Not built (steps 9 to 11) | Open |
| 5 to 10 users, TestDFSIO and HiBench-style load | 5 / 10 users; TestDFSIO-style and HiBench-style emulation (no YARN) | Matches, emulation documented |
| Injector logs start, end, targets, type, intensity | label_log.jsonl | Matches |
| Collectors: audit, DataNode logs, metrics, checksums, flows | audit, dnlog, metrics, replica SHA-256, SMART; counters instead of flows | Partial |
| One clock | Shared host clock; offsets in ms | Matches |
| Emulator replays Backblaze test-period drives | 0 pool serials in Backblaze train/val; pool split by set | Matches |
| Gradual vs sudden faults | All three precursor forms; node-failure timing fixed | Matches after fix |
| 9 scenarios plus 3 compounds | All 12 with the architecture's intensities | Matches |
| H2: same bit-flip pattern for accidental and malicious damage | Bit flips for both | Matches after fix |
| H3: API overwrite keeps checksums valid | Fresh blocks, valid checksums; on-disk edits as control | Matches |
| H4 baselines: HDFS checksum on read, block scanner, dead-node detection | HDFS defaults kept; replica scanner does not trigger HDFS reporting | Matches |
| 2 h runs, 20 min warm-up, ≥ 5 min between incidents, seeded | Incidents start at planned second (0 s) | Matches |
| Block at risk within 30 min if tampered, corrupted or < 2 live replicas | labels.py plus union block map | Matches, with open issue 1 |
| Whole-run splits | Checked (point 6) | Matches |
| Compute at 1 s | 10 s for the cluster | Open (step 12) |
| Network faults with tc netem | iptables fallback here | Deviation on this machine |

Choices made in the implementation that the frozen methodology does not state (recorded in
`docs/data_cards/idaf_tb.md`): 9 incidents per run; one degrading node per run; malicious targets
on healthy-disk nodes; 1 Backblaze day = 1 testbed minute; precursor starts after warm-up; the
60/20/20 emulator pool split.
