# Data preparation procedure (Task 3)

This is the reproducible procedure for every dataset IDAF uses. It implements the preparation
section of the architecture draft and the labels, splits and leakage controls frozen in the
methodology (v1.0, 9 December 2026). Every number in a data card comes from a `stats.json` file
written by these scripts, never typed by hand.

## Setup

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python -m pytest -q                       # 8 tests, about 2 s, no network needed
```

Hardware target: one machine with about 8 cores and 16 GB RAM. Disk: about 40 GB free for
Backblaze (zips are kept; daily CSVs are deleted after conversion, one quarter at a time).

## Commands (one per dataset)

| Dataset | Command | Network hosts needed |
|---|---|---|
| Loghub HDFS_v1 | `python scripts/prepare_data.py loghub` | zenodo.org |
| Backblaze Drive Stats | `python scripts/prepare_data.py backblaze` | f001.backblazeb2.com |
| Alibaba v2018 | `python scripts/prepare_data.py alibaba` | aliopentrace.oss-cn-beijing.aliyuncs.com |
| CERT r4.2 (planned) | place `r4.2.tar.bz2` and `answers.tar.bz2` in `data/raw/cert_r42/`, then `python scripts/prepare_data.py cert` | manual download from KiltHub |
| IDAF-TB run plans | `python scripts/prepare_data.py idaf-tb-plans` | none |

All settings (URLs, checksums, periods, horizons, seeds) are in `configs/datasets.yaml`. The
global seed is `20261210`.

## Steps applied to every dataset

1. **Raw storage.** Downloads go to `data/raw/<dataset>/` unchanged. Each file's SHA-256, size,
   source URL and time are appended to `data/MANIFEST.jsonl`. Where the source publishes a
   checksum (Loghub on Zenodo: MD5) the download is refused on mismatch. Archives are checked for
   unsafe paths before extraction. DVC tracking of `data/` is added when the repository is set up.
2. **Cleaning.** Rows without identifiers are dropped and counted; duplicates are removed; short
   gaps are filled forward with a flag column.
3. **Parsing.** HDFS logs are parsed into templates with Drain (own implementation,
   `idaf_data/drain.py`, depth 4, similarity 0.5, settings in the config).
4. **Labelling.** Dataset-specific, below.
5. **Splitting.** By time and by device, never by random row. The only random split (Loghub) is
   kept as an extra column, only for comparison with published numbers.
6. **Fitting rules.** Nothing in this stage is fitted on data. Scalers, imbalance handling and
   feature selection are fitted later, on the training split only.
7. **Statistics.** Each prepare step writes `data/processed/<dataset>/stats.json`.

## Dataset-specific rules

### Loghub HDFS_v1
- Each log line is parsed; every block id in the line gets the line's template id (a line naming
  several blocks counts for each).
- Templates that differ only in the number of consecutive `<*>` (the variable-length
  `ask ... to delete` lists) are merged.
- A session is all events of one block, in file order, with seconds between events.
- Label: Loghub's `anomaly_label.csv` (Normal = 0, Anomaly = 1).
- Split: sessions ranked by first timestamp, first 60% train, next 20% validation, last 20% test.
- Timestamps are kept as recorded; Loghub does not state the time zone, so no conversion is made.

### Backblaze Drive Stats
- Quarters Q3 2024 to Q2 2026. Periods: train 2024-07-01 to 2025-06-30, validation 2025-07-01 to
  2025-12-31, test 2026-01-01 to 2026-06-30.
- Each daily CSV set is converted to one parquet with the identifier columns and 13 SMART
  attributes (1, 5, 7, 9, 187, 188, 193, 194, 197, 198, 199, 241, 242), raw and normalized.
  Columns missing on a given day become NULL.
- One row per drive-day (a failure row wins over a duplicate). Failure date = first day with
  `failure = 1`. Drive-days after it are removed.
- Each serial number is assigned to one set by a seeded hash (60/20/20), and only its rows inside
  that set's period are kept. No drive appears in two sets.
- Drive models with fewer than 30 failed drives in the train set are dropped (list in
  `models.csv`).
- Labels `label_h7`, `label_h14`, `label_h30`: 1 if the drive fails on day t to t+h-1, else 0.
  The label is NULL when t+h-1 falls after the end of the set's period, because the outcome would
  come from outside the set. This is the gap between sets equal to the horizon.
- Features: each SMART value forward-filled for up to 3 days with a `_missing` flag; for raw
  values, 7- and 30-day rolling mean and least-squares slope per drive; days since the previous
  snapshot.
- Disk-health emulator pool: from the test set only, up to 200 failed drives and 400 drives that
  survive to the end of the test period, each with its last 90 days of raw SMART values.

### Alibaba cluster-trace-v2018 (planned)
- `machine_usage` (no header; column order from the trace's schema) and `machine_meta`.
- 200 machines sampled by seeded hash; samples averaged per machine-minute with a sample count
  and a gap flag.
- Split by day from trace start: days 0 to 4 train, day 5 validation, days 6 to 7 test.
- Negative values are missing-value sentinels and become NULL; `mem_gps` and `mkpi` are dropped
  (empty for the sampled machines).
- `machine_meta.status` holds no failure events (only `USING` and `IMPORT_INSTALLING`), so this
  trace is used for resource forecasting only.

### CERT Insider Threat r4.2 (planned)
- Logon, file and device logs are combined. An event is malicious if its id appears in an r4.2
  answer file; a user-day is malicious if it holds at least one such event. Malicious activity that
  appears only in email or web logs is not covered, because those logs are not loaded.
- Per user-day counts: events, after-hours events (before 07:00 or from 19:00), distinct PCs,
  logons, file copies, USB connects.
- Split by calendar time, 60/20/20. User profiles are built from training months only (model stage).

### IDAF-TB (own testbed, artefact C4)
- `idaf-tb-plans` writes the 83 seeded run plans (`data/idaf_tb/plans/*.json` and
  `run_matrix.csv`): 24 train, 8 validation, 12 test, 36 H3 paired replays (each test plan under
  `idaf`, `checksum_only` and `hdfs_reactive`), 3 scalability runs with 7 DataNodes.
- The injector executes a plan and writes the label log; `idaf_data/idaf_tb/labels.py` turns the
  log and the block map into labels. See `docs/data_cards/idaf_tb.md`.

## Implementation choices made in this stage

These are not in the frozen methodology and should be noted in its status section:

1. Each 2-hour run holds 9 incidents: the five malicious scenarios, one accidental corruption,
   one gradual and one sudden availability fault, one compound scenario. Availability and compound
   types rotate across runs. Scalability runs (1 hour) hold 4 incidents.
2. Incident lengths: 2 to 6 minutes for most attacks, 3 to 8 for ransomware, corruption and
   availability faults, 6 to 10 for compound scenarios.
3. A gradual fault's precursor (30 to 120 minutes) is cut short so it never starts in the
   warm-up. Precursors may overlap other incidents on other nodes; they are recorded in the plan.
4. One DataNode per run is the degrading node: it replays a failing Backblaze drive and hosts
   accidental corruption and the failing-disk compound scenarios. Malicious scenarios target nodes
   whose disk is healthy at the time, so the two only meet in the compound scenarios (needed for H2).
5. The emulator replays one Backblaze day per testbed minute.
6. Block labels use the block map at run start; re-replication during a run is ignored for
   labelling.
