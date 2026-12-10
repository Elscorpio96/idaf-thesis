# Data card: Backblaze Drive Stats

| Field | Value |
|---|---|
| Role in IDAF | Availability engine, disk failure prediction (E2); source of disk-health emulator trajectories for IDAF-TB |
| Source | Backblaze, Hard Drive Data and Stats, quarterly zips `data_Q<q>_<yyyy>.zip` |
| URL | https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data |
| Terms | Backblaze asks users to cite Backblaze as the source, accept sole responsibility for use, and not sell the data itself (derivative works may be sold). |
| Cite | Backblaze, "Hard Drive Data and Stats" (with the quarters used and access date) |
| Version used | Q3 2024 to Q2 2026 (8 quarters) |
| Checksums | Not published by Backblaze; SHA-256 of each zip recorded in `data/MANIFEST.jsonl` at download |
| Schema | One row per drive per day: date, serial number, model, capacity, failure flag, SMART raw and normalized values. Columns change between quarters; the script keeps 13 attributes and fills absent ones with NULL. |

## Labels
`label_h7`, `label_h14`, `label_h30`: 1 if the drive fails within the next h days (day t to t+h-1),
else 0. Drive-days after the first failure are removed. A label is NULL when its horizon runs past
the end of the drive's set period, which creates the gap between sets that the methodology requires.
Drives that leave the fleet without a failure flag count as non-failing.

## Splits
Time and drive together. Train 2024-07-01 to 2025-06-30, validation 2025-07-01 to 2025-12-31,
test 2026-01-01 to 2026-06-30. Each serial number is hashed (seeded) into one set (60/20/20) and
only its rows inside that set's period are kept, so no drive is in two sets. Drive models with
fewer than 30 failed drives in the train set are dropped.

## Preparation
Daily CSVs to parquet per quarter, deduplication, failure date, group and period filter, model
filter, 3-day forward fill with flags, 7- and 30-day rolling mean and slope, labels. Runs in DuckDB
in 16 hash buckets. Full steps: `docs/prep_procedure.md`.

## Disk-health emulator pool
From the test set only: up to 200 failed drives and 400 drives surviving to 2026-06-30, last 90
days of raw SMART values each (`emulator_pool.parquet`). The availability model never sees these
drives in training.

## Measured statistics
From `data/processed/backblaze/stats.json` and `models.csv` (prepared 2026-12-10).

| Item | Value |
|---|---|
| Raw drive-day rows, Q3 2024 to Q2 2026 | 234,127,953 (383,938 serial numbers) |
| Rows without identifiers | 0 |
| Rows after deduplication and post-failure removal | 234,118,878 |
| Rows kept (own set's period, 19 drive models) | 84,440,464 |
| Serial numbers reported under two models | 0 |

| Set | Dates | Drive-days | Drives | Failed drives | Positive rate h7 | h14 | h30 |
|---|---|---|---|---|---|---|---|
| Train | 2024-07-01 to 2025-06-30 | 61,914,720 | 183,045 | 2,629 | 0.028% | 0.057% | 0.124% |
| Validation | 2025-07-01 to 2025-12-31 | 11,241,856 | 62,460 | 402 | 0.022% | 0.045% | 0.104% |
| Test | 2026-01-01 to 2026-06-30 | 11,283,888 | 64,325 | 490 | 0.025% | 0.051% | 0.115% |

Positive rows (labelled rows) for h30: train 70,431 (56,688,085), validation 9,785 (9,447,999),
test 10,883 (9,455,647). The 19 kept models have 31 to 330 failed drives each in the train set
(`models.csv`).

Checks run on the output (2026-12-10): no serial number in two sets, no drive-day after a failure,
no duplicate drive-day, last labelled day for h30 is 29 days before each period end (2025-06-01,
2025-12-02, 2026-06-01), SMART 5 raw missing in 0.012% of rows.

Emulator pool: 200 failed and 400 surviving test-set drives, days -89 to 0 relative to failure or
period end (17,233 and 35,908 rows).

## Known limits
- Positives are rare (about 1 in 800 labelled rows at 30 days, 1 in 3,600 at 7 days); imbalance is handled at model stage on training data only.
- Keeping each drive only in its own set's period discards about 64% of cleaned rows; this is the price of no drive appearing in two sets.
- SMART attribute meaning and availability differ by vendor and model.
- One operator's fleet and workload; results may not transfer to other storage systems.
