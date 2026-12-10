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
Not yet generated: the download host is not reachable from the current environment. After
`python scripts/prepare_data.py backblaze`, copy from `data/processed/backblaze/stats.json`:
drive-days, drives and failed drives per set, positive rate per horizon, models kept, emulator pool size.

## Known limits
- Positives are rare (strong class imbalance); handled at model stage on training data only.
- SMART attribute meaning and availability differ by vendor and model.
- One operator's fleet and workload; results may not transfer to other storage systems.
