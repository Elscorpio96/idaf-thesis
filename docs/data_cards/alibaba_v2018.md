# Data card: Alibaba cluster-trace-v2018 (planned)

| Field | Value |
|---|---|
| Role in IDAF | Availability engine, resource usage forecasting (E2) |
| Source | Alibaba, github.com/alibaba/clusterdata, `cluster-trace-v2018` (`machine_meta`, `machine_usage`) |
| Download | `http://aliopentrace.oss-cn-beijing.aliyuncs.com/v2018Traces/machine_usage.tar.gz` and `machine_meta.tar.gz` (from the repository's `fetchData.sh`) |
| Licence | Not stated on the pages checked. Must be read before any derived file is released (methodology open item). Until then, only scripts are shared. |
| Cite | The citation requested in the clusterdata repository README (to check) |
| Scope (source, to confirm) | About 4,000 machines over 8 days |

## Labels
Forecast targets: future CPU, memory and disk I/O use per machine (regression). `machine_meta`
status events are kept as a possible failure proxy, to be checked before use.

## Splits
By day from trace start: days 0 to 4 train, day 5 validation, days 6 to 7 test; rolling-origin
evaluation at model stage, with no future window in any feature.

## Preparation
200 machines sampled by seeded hash; per machine-minute means with sample counts and a gap flag.

## Measured statistics
Not yet generated (download host not reachable from the current environment). Source:
`data/processed/alibaba_v2018/stats.json`.

## Known limits
Production co-location cluster, not a storage system; timestamps are relative to trace start.
