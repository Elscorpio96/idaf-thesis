# Response policy and H3 replay design (build step 11)

Date: 16 December 2026. Design note; it makes the methodology's H3 wording operational and is
fixed before any test run or replay is opened. Changes after that get a dated entry below.

## What "tampered replicas created" counts

A replica is *created* when HDFS stores a copy of a block outside the block's write pipeline:
re-replication after a node is declared dead, after a bad replica is dropped, or after a
replication-factor increase (`lifecycle.block_timeline`: replica intervals that start after the
block's first three replicas were stored). The copy is *tampered* if, when it was created, the
block's content was malicious:

- the file was rewritten through the API by an attacker (`file_modified`, `file_encrypted`,
  `records_inserted` with `cls = malicious` in the label log) and not rewritten by a legitimate user
  since; every block of the file then carries attacker content; or
- the copy's source replica was changed on disk (`block_tampered`) and HDFS still held it.

The second kind breaks the HDFS checksum (the injector leaves the `.meta` file untouched), so HDFS
refuses it as a copy source under every policy; it is the control the methodology names. The first
kind keeps valid checksums, which is why checksum-only source choice spreads it (methodology, H3).

## The three policies (same seed, same workload and incidents per replay)

1. **HDFS reactive** (system default): nothing is done; HDFS re-replicates after the NameNode
   declares a node dead (10.5 minutes with the defaults) or drops a bad replica.
2. **Checksum-only proactive** (closest prior art): when the availability engine's alert fires
   for a node (A(node) above its validation threshold), the files with a block on that node get
   replication factor 4 (`hdfs dfs -setrep 4`), so a fourth copy exists before the node fails; HDFS
   picks the source and checks only checksums. Factor 3 is restored 30 minutes after the alert ends.
3. **IDAF** (C3): the same proactive step, but only for files whose blocks all have I(b) below the
   integrity alert threshold. A file with any block at or above it is *held*: no factor increase,
   logged as an alert for an operator. When the at-risk node then goes down (container down, or
   the node's own heartbeat failures), the held file's replication factor is lowered to the number
   of replicas it has outside that node, never below 2, so HDFS makes no new copy of possibly
   tampered content. A boosted file that gets an integrity alert goes back to factor 3 and is held.
   Holds end (factor 3) when I(b) falls below the threshold or the file is rewritten by its owner.

Unavailability minutes per replay: block-minutes with fewer than one live, undamaged replica,
summed over blocks (the label machinery's live-replica count), divided by 60. Holding a file
cannot by itself make a block unavailable (it never removes a live replica), which is what the
non-inferiority test checks.

## Implementation steps

1. Live IDAF service: consumes the Kafka topics the collectors already write, keeps the node-window
   and block-window features of `idaf/features/idaf_tb.py` online, scores I, A and R every window
   with the models from `fit_all`, writes alerts with end-to-end latency (event time to alert
   time) for H4.
2. Policy actuator: applies policy 2 or 3 through `hdfs dfs -setrep` in the client container and
   logs each action with its reason.
3. Replay runner: `run_plan.py` with `policy` set (the schedule already carries it) starts the
   service and actuator for policies 2 and 3.
4. Scorer: tampered replicas created and unavailability minutes per replay from the run logs.

## Changes

- **22 December 2026 (before any test run).** The second live pilot (v2 models) showed two
  problems with the hold as first written, which lowered the factor as soon as the node alert fired.
  (1) Lowering the factor while the at-risk node is still up makes HDFS delete an excess replica at
  once, and it may pick a live, clean one; the design's claim that a hold never removes a live
  replica was therefore false. HDFS deletes replicas on stale nodes first, so the factor is now
  lowered only once the node is down. (2) For newly written files the live-replica count can lag
  (replicas not yet in the NameNode log), and the pilot set factor 1 on 76 files under attack,
  which would leave a single, possibly tampered copy. The factor is now never below 2. Both are
  development fixes; the three policies and the H3 outcomes are unchanged.
