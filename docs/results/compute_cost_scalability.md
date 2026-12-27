# Compute cost (E5) and 7-DataNode scalability: exploratory

Date: 27 Dec 2026. These runs were made **after the test data were opened**, so everything here is **exploratory**. They were not part of the registered analysis. They are infrastructure measurements, not evidence of detection or prediction performance.

## What was run

| Run | DataNodes | Workload | Length | Service policy | Scenarios passed |
|---|---|---|---|---|---|
| pilot-dn5-high-02 (cost run) | 5 | high | 2 h | idaf (hold) | 9/9 |
| scal-dn7-high-01 | 7 | high | 1 h | reactive (observe only) | 4/4 |
| scal-dn7-high-02 | 7 | high | 1 h | reactive (observe only) | 3/4 (see below) |
| scal-dn7-high-03 | 7 | high | 1 h | reactive (observe only) | 4/4 |

- Every run used the frozen v2 models (`/mnt/project-files/idaf-tb-models/v2`). There were 0 injector errors.
- Each run was started with `scripts/measure_service_cost.py`, which samples the live service's CPU time, RSS and host CPU about once a second.
- The figures were summarised with `scripts/summarize_service_cost.py`, which leaves out the first 600 s of start-up. The output is `docs/results/cost/cost_summary.json`.
- Raw usage CSVs are in `/mnt/project-files/idaf-tb-cost`.
- In scal-dn7-high-02, the resource-exhaustion incident's memory stress reached only 0.78 of its target (check `memory_reached_target`). Its other checks passed. It does not affect the cost measurement, so the run was kept and not re-run.
- Host: the cloud container, 4 cores and 15 GB RAM, shared with the whole Docker cluster.

## Results

Service CPU is measured in cores, per minute.

| Run | CPU mean | CPU p95 | CPU max | Host CPU busy | RSS at 10 / 30 / 60 min (MiB) | Latency p50 / p95 / p99 (ms), 10 to 60 min | Share of alerts under 1 s |
|---|---|---|---|---|---|---|---|
| dn5 cost run | 0.40 | 0.52 | 0.67 | 20% | 244 / 298 / 382 | 43 / 266 / 769 | 99.5% |
| dn7-01 | 0.41 | 0.48 | 0.52 | 21% | 250 / 308 / 397 | 42 / 373 / 865 | 99.6% |
| dn7-02 | 0.41 | 0.56 | 0.63 | 22% | 247 / 304 / 393 | 42 / 388 / 863 | 99.4% |
| dn7-03 | 0.38 | 0.46 | 0.53 | 19% | 243 / 297 / 373 | 42 / 393 / 946 | 99.2% |

- Over the whole 2 h of the 5-DataNode run (after start-up), latency p95 was 547 ms and RSS reached 533 MiB at 120 min (537 MiB at most).
- Alerts per run, 10 to 60 min: 1,400 at 5 DataNodes against 2,263 to 2,691 at 7.

## Reading

1. **Cost is small and flat in cluster size.** The service used about 0.4 of one core at both 5 and 7 DataNodes, with peaks under 0.7 cores. That is about a tenth of the 4-core host.
2. **Latency meets the 1 s p95 target at 7 DataNodes**, at 373 to 393 ms. Over the same 10 to 60 min span, that is higher than the 5-DataNode run's 266 ms, and the 7-DataNode runs raise roughly twice as many alerts. With 3 runs against 1, and different policies, this is a description, not a test.
3. **Memory grows steadily**, by about 2.6 to 2.9 MiB a minute in all four runs, whatever the cluster size. Its shape looks like state that is never trimmed (per-block history), not a cost that scales with load. In a multi-day deployment this would need a bound; the 2 h runs cannot show where it levels off.

## Limits

- The 5-DataNode baseline is a single run, a development pilot schedule, using the `idaf` policy. The 7-DataNode runs use `reactive` (observe only). The policies differ only in what is done after an alert, not in scoring, but this was not measured separately.
- The 7-DataNode runs last 1 h, not 2 h, so only the first hour can be compared directly.
- One host, shared with the cluster. Results do not carry over to a real multi-machine cluster.
- The scalability plans (`data/idaf_tb/plans/scal-dn7-high-0*.json`) are 1 h long, while the methodology's run matrix counted 2 h per run.
