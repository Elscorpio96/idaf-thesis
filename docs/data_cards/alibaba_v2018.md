# Data card: Alibaba cluster-trace-v2018

| Field | Value |
|---|---|
| Role in IDAF | Availability engine, resource usage forecasting (E2) |
| Source | Alibaba, github.com/alibaba/clusterdata, `cluster-trace-v2018` (`machine_meta`, `machine_usage`) |
| Download | `http://aliopentrace.oss-cn-beijing.aliyuncs.com/v2018Traces/machine_usage.tar.gz` and `machine_meta.tar.gz` (from the repository's `fetchData.sh`) |
| Licence | Not stated on the pages checked. Must be read before any derived file is released (methodology open item). Until then, only scripts are shared. |
| Cite | The citation requested in the clusterdata repository README (to check) |
| Scope (measured) | 246,934,820 usage rows from 4,023 machines; timestamps 0 to 691,190 s (8 days) |
| Archive size | `machine_usage.tar.gz` 1,774,523,160 bytes; `machine_meta.tar.gz` 92,432 bytes (SHA-256 in `data/MANIFEST.jsonl`) |

## Labels
Forecast targets: future CPU, memory, network and disk I/O use per machine (regression).
`machine_meta` cannot serve as a failure label: its status column holds only `USING` (17,587 rows)
and `IMPORT_INSTALLING` (5 rows), so the trace records no machine failures. This dataset therefore
supports resource-exhaustion forecasting only, not node-failure prediction.

## Splits
By day from trace start: days 0 to 4 train, day 5 validation, days 6 to 7 test; rolling-origin
evaluation at model stage, with no future window in any feature.

## Preparation
200 machines sampled by seeded hash; per machine-minute means with sample counts and a gap flag.
Negative values (missing-value sentinels such as `disk_io_percent = -1`) are set to NULL before
averaging. `mem_gps` and `mkpi` are dropped: they are empty in 195,912,868 of the 246,934,820 rows
(79.3%), including all rows of the sampled machines.

## Measured statistics
From `data/processed/alibaba_v2018/stats.json` (prepared 2026-12-10).

| Split | Days | Machine-minutes | Machines | Gaps (missing minutes before a row) |
|---|---|---|---|---|
| Train | 0 to 4 | 1,205,157 | 199 | 9,003 |
| Validation | 5 | 286,458 | 199 | 102 |
| Test | 6 to 7 | 571,262 | 200 | 2,437 |

One sampled machine has no data in the first six days. 1,926 machine-minutes contained at least
one negative sentinel value; 323 machine-minutes have no valid disk I/O value.

## Known limits
Production co-location cluster, not a storage system; timestamps are relative to trace start.
