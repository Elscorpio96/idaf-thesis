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
| Size (source, to confirm) | about 11.2 million lines over 38.7 hours (as stated in the architecture draft from Loghub) |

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
templates, matching Loghub's 14 reference templates line for line (test `test_drain_groups_hdfs_sample`).

## Measured statistics
Not yet generated: the download host is not reachable from the current environment. After
`python scripts/prepare_data.py loghub`, copy the counts from
`data/processed/loghub_hdfs_v1/stats.json` (sessions, anomalies, anomaly rate, per-split counts,
templates, unparseable lines).

## Known limits
- Anomalies are labelled by rules, so some label noise is possible.
- The logs are from 2008 (Hadoop 0.x); templates differ from Hadoop 3.x logs on the testbed.
- No user or tampering information: this set cannot test H1 to H3.
