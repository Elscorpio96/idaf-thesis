# Implementation plan (updated 27 December 2026)

This plan puts the frozen methodology (v1.0, 9 December 2026, with the dataset-roles change
of 10 December 2026) into build steps. The three prepared public datasets each have one role.
CERT r4.2 is optional, and no step depends on it.

## Dataset roles

| Dataset | Status | Role | Experiments | Objectives | Hypotheses | Not used for |
|---|---|---|---|---|---|---|
| Loghub HDFS_v1 | Prepared, verified | Log-based integrity threat and anomaly detection | E1 | O1, O3, O4 (detection accuracy, inference latency) | None (engine check) | Tampering or insider attacks |
| Backblaze Drive Stats | Prepared, verified | Disk failure prediction at 7, 14 and 30 days; disk-health emulator trajectories | E2; emulator for E3 to E5 | O1, O3, O4 (prediction effectiveness, lead time) | None directly; feeds the emulator used for H1, H2 | Node, network or resource failures |
| Alibaba v2018 | Prepared, verified | Resource utilisation analysis and forecasting only | E2 (resource) | O1, O3, O4 (forecast error, MASE) | None | Node-failure prediction (no failure records) |
| IDAF-TB | 32 training/validation and 12 test runs plus 36 replays done | Joint integrity and availability incidents on one HDFS cluster | E3 to E6 | O2, O3, O4 | H1 to H4 | Production-scale claims |
| CERT r4.2 | Optional | Insider behaviour, only if downloaded by hand | E1 supplement | O3, O4 | None | Any required result |

O1 identify threats and availability factors; O2 design the integrated framework; O3 implement the
AI models; O4 evaluate detection, prediction and response time against existing approaches.
Node-failure prediction (24-hour node horizon, 30 minutes on the testbed) uses IDAF-TB only.

Figures: `docs/data_cards/*.md`, checked by `python scripts/verify_stats.py`
(47 of 47 checks passed on 10 December 2026, record in `docs/data_cards/verification.json`).

## Build steps

| # | Step | Output | Depends on | Status |
|---|---|---|---|---|
| 1 | Prepare and verify Loghub, Backblaze, Alibaba | `idaf_data/`, data cards, `verify_stats.py` | none | Done |
| 2 | HDFS testbed in Docker (3, 5, 7 DataNodes) | `testbed/gen_compose.py`, smoke checks | none | Started: cluster, replication, audit log and checksum control work |
| 3 | Workload generator (5 to 10 simulated users) | `testbed/workload/` | 2 | Built 11 Dec; checked in compressed smoke runs (`testbed/README.md`) |
| 4 | Injector: executes a run plan, writes the label log | `testbed/injector/`, `testbed/run_plan.py` | 2, run plans | Built 11 Dec; all 12 scenarios exercised in compressed smoke runs. Real-time (2-hour) runs start at step 7 |
| 5 | Disk-health emulator (replays Backblaze test-set drives) | `testbed/emulator/` | 1, 2 | Built 12 Dec; checked in a compressed smoke run |
| 6 | Telemetry: audit log, DataNode logs, node metrics, SMART, checksums into Kafka | `testbed/collectors/` | 2 | Built 12 Dec (replica scanner for checksums; network counters instead of flow records); checked in compressed smoke runs |
| 7 | Pilot runs: label check and memory check (5 DataNodes plus IDAF in 16 GB) | `docs/validation/pilot_report.md`, `docs/validation/pr1_validation_report.md` | 3 to 6 | Three real-time pilots (12 and 13 Dec); the third, on the fixed code, passed 9 of 9. PR 1 merged 15 Dec. Block lifetimes from NameNode logs added after the merge (follow-up PR), so labels end when a replica stops existing. Memory check with IDAF services waits for steps 9 to 11 |
| 8 | Commit the frozen analysis plan (dated) | `docs/analysis_plan.md`, `idaf/analysis/stats.py` | none | Done 15 Dec 2026; tests in `tests/test_analysis_stats.py` |
| 9 | Engines on public data, validation sets only: integrity detectors on Loghub, disk predictor on Backblaze, resource forecaster on Alibaba | `idaf/engines/` | 1 | Started 15 Dec: development models tuned on validation data (`docs/engines/README.md`); ARIMA baseline, calibration check, Random Survival Forest variant and 10-seed repeats added 15 Dec; LSTM models (Keras/JAX on CPU) added 16 Dec; IDAF-TB features from finished runs added 16 Dec (`idaf/features/idaf_tb.py`, `scripts/build_features.py`); node/block models on IDAF-TB still to do |
| 10 | 44 training, validation and test runs; IDAF-TB dataset build | `data/idaf_tb/` | 7, 8 | Started 15 Dec: 32 training and validation runs via `testbed/run_batch.py`, archived to project files; the 12 test runs need IDAF running live (E3 to E5), so they follow step 11. 15 Dec: the partition check also accepts failed heartbeats in the DataNode log, because the NameNode recounts stale nodes only every 5 minutes and partitions last 3; run train-dn5-low-01 (8/9 under the old check) re-validated 9/9, archive left unchanged, new result in `revalidated/`. 22 Dec: all 32 training and validation runs done, every one 9/9 (runs 8 and 21 needed a re-run; fixes in PRs 15 and 16), features built for all 32. The 12 test runs remain |
| 11 | Fusion, policy, alerts; integration | `idaf/fusion/` | 9, 10 | Started 16 Dec: `idaf/fusion/fuse.py` (R(b) fit by logistic regression on I, A, I·A; γ = 0 and OR baselines; thresholds at 1 % validation FPR) and `idaf/engines/idaf_tb.py` (I(b), A(b) XGBoost, Optuna on per-run validation PR-AUC, isotonic calibration, `fit_all` writes models and a fit log). Pipeline smoke-tested on training runs only; the real fit waits for the 8 validation runs. 16 Dec: live feature state (`idaf/service/live.py`, equal to offline features on run 3), scoring service with node model and alert latency fields (`idaf/service/scorer.py`, `scripts/live_replay.py`; replay of run 3: compute p95 about 1 ms, max 69 ms per record, smoke models). Policy actuator (`idaf/service/policy.py`), live Kafka service (`idaf/service/run_live.py`, started by `run_plan.py --idaf-models`) and H3 outcomes (`idaf/analysis/h3.py`) added 16 Dec. 22 Dec: real fit (`scripts/fit_idaf_tb.py`; v1, then v2 with node features relative to the other nodes after v1's node model showed no validation skill; models in project files `idaf-tb-models/`). Three live pilots on `pilot-dn5-high-02` with the idaf policy, all 9/9: they found and fixed a float32 threshold comparison (PR 18), one-setrep-per-file lag (PR 20), a hold that could delete live replicas or set factor 1 (PR 21, dated change in `docs/policy_design.md`) and renamed files acted on under old names (PR 22). Third pilot: alert latency p95 0.53 s, node alert 47 minutes before the partition, setrep waits at most 2.8 s (development checks, not results) |
| 12 | E1 to E6, 36 paired replays, statistics | `scripts/analyze_idaf_tb.py`, `idaf/analysis/experiments.py`, results in project files | 8, 11 | 23 Dec: test batch running (12 test runs with the live service on frozen models v2, each followed by its 3 H3 replays; 48 runs, about 4 days; `run_batch.py --sets test`). Before any test run is opened: H2 models fitted on training and validation runs (`scripts/fit_h2.py`), the threshold-monitoring baseline for H4 fitted on validation runs, and the E3 to E5 analysis committed, with operational details in the analysis plan's Changes entry of 23 Dec. Pipeline checked on pilot 3 only (a development run, not a result). 27 Dec: batch done, 48 of 48 runs 9/9 (three runs interrupted by cloud environment restarts were rerun from the same plan and seed). Registered E3 to E5 analysis run once on the clean commit `8046338`: H1, H2, H3 and H4 not supported; the p95 latency target is met (mean p95 410 ms). Write-up in `docs/results/test_phase_e3_e5.md`, figures in `docs/results/test_phase_results.json`. 27 Dec: E6 run, exploratory (`scripts/e6_ablations.py`, `scripts/e6_rebuild_features.py`; write-up `docs/results/e6_ablation_sensitivity.md`): block-level skill comes mainly from A and the hash/checksum features; audit features add nothing; the fusion weights are unstable across window and horizon. 27 Dec: E1 and E2 run once on the public test splits (protocol committed first; `scripts/e1_loghub_test.py`, `scripts/e2_test.py`) and leave-one-scenario-out (exploratory, `scripts/loso_idaf_tb.py`); write-up `docs/results/e1_e2_loso.md`. 27 Dec: compute cost (E5) and three 1 h 7-DataNode scalability runs, exploratory (`scripts/measure_service_cost.py`, `scripts/summarize_service_cost.py`; write-up `docs/results/compute_cost_scalability.md`): the service uses about 0.4 cores at 5 and 7 DataNodes, latency p95 stays under 1 s (373 to 393 ms at 7 DataNodes), and memory grows by about 2.6 to 2.9 MiB a minute (unbounded state to fix). Planned experiments E1 to E6 are all done |

## PR 1 validation (12 December 2026)

The supervisor asked for a 10-point validation before PR 1 is merged. Report:
`docs/validation/pr1_validation_report.md`, with the script outputs beside it. Re-run with
`testbed/validate_run.py RUN_DIR [--kafka-dump FILE]`, `testbed/validate_plans.py`,
`testbed/compare_runs.py RUN_A RUN_B` and `testbed/pilot_report.py RUN_DIR ...`.
A third real-time pilot (13 Dec) passed 9 of 9, and the supervisor approved the merge of PR 1 on
15 Dec. Later work goes in feature branches and PRs.

## Rules that hold at every step

- No number is reported unless a script in this repository produced it from data or logs; the
  script, configuration and commit are recorded with it.
- Test sets (public and testbed) are opened once per experiment, after the analysis script is
  frozen. Until then, engine work uses training and validation data only.
- Every result keeps its run log (MLflow) and its configuration file.
