# Data card: Loghub HDFS_v1

| Field | Value |
|---|---|
| Role in IDAF | Integrity engine, log-based anomaly detection (E1) |
| Source | Loghub, Zenodo record 8196385 (v8, 31 July 2023), file `HDFS_v1.zip` |
| URL | https://zenodo.org/records/8196385 |
| Licence | CC BY 4.0 (Zenodo record). Redistribution allowed with attribution. |
| Cite | Xu et al., "Detecting Large-Scale System Problems by Mining Console Logs", SOSP 2009; Zhu et al., "Loghub: A Large Collection of System Log Datasets for AI-driven Log Analytics", ISSRE 2023 |
| Archive size and checksum (source) | 186.6 MB, MD5 `76a24b4d9a6164d543fb275f89773260` (verified by the download script) |
| Origin (source) | HDFS on a private cloud running benchmark workloads; labelled by handcrafted rules per block id (Loghub README) |
| Size (measured) | 11,175,629 log lines, 575,061 block sessions, 2008-11-09 20:35:18 to 2008-11-11 11:16:28 |

## Labels
Provided by Loghub per block id in `anomaly_label.csv`: Normal (0) or Anomaly (1). The labels mark
system anomalies, not attacks; in IDAF they stand for accidental integrity and availability
problems in a storage system, not for tampering.

## Splits
- `split_time`: block sessions ranked by first timestamp, 60% train, 20% validation, 20% test.
  Anomaly models train on normal training sessions only.
- `split_random`: seeded random 60/20/20, only for comparing with published results that used
  random splits; reported as such.

## Preparation
Drain template parsing (depth 4, similarity 0.5); templates differing only in the number of
consecutive wildcards merged; one session per block with event-id sequence and seconds between
events. Full steps: `docs/prep_procedure.md`. Parser check on Loghub's 2,000-line sample: 14
templates, matching Loghub's 14 reference templates line for line (test `test_drain_groups_hdfs_sample`);
full-set check below.

## Measured statistics
From `data/processed/loghub_hdfs_v1/stats.json` (prepared 2026-12-10, commit with this card) and
`parser_check.json`.

| Item | Value |
|---|---|
| Lines parsed / unparseable / without a block id | 11,175,629 / 0 / 0 |
| Block sessions | 575,061 (all have a label; no label without a session) |
| Anomalous sessions | 16,838 (2.93%) |
| Drain templates (ours) | 47 |

| Split (time) | Sessions | Anomalies | Anomaly rate | First timestamps |
|---|---|---|---|---|
| Train | 345,036 | 11,158 | 3.23% | 2008-11-09 20:35:18 to 2008-11-11 04:17:26 |
| Validation | 115,012 | 4,000 | 3.48% | 2008-11-11 04:17:26 to 07:42:33 |
| Test | 115,013 | 1,680 | 1.46% | 2008-11-11 07:42:33 to 11:04:13 |

The random comparison split has 3,345 anomalies in test (2.91%). The time split's test set has
about half the anomaly rate of training; precision-based metrics on it are therefore not directly
comparable with random-split results in the literature.

Parser check against Loghub's own event traces (`Event_traces.csv`, 29 events): every block's
sequence has the same length as Loghub's, and our 47 templates are a refinement of Loghub's 29
events at 99.9996% of the 11,175,629 event positions. Our templates split some of Loghub's
exception events (E7, E10, E14, E18) by exception type; one of our templates (`PacketResponder <*>
for block <*>`) merges 49 lines of Loghub's E8 into E11.

## Known limits
- Anomalies are labelled by rules, so some label noise is possible.
- The logs are from 2008 (Hadoop 0.x); templates differ from Hadoop 3.x logs on the testbed.
- No user or tampering information: this set cannot test H1 to H3.
