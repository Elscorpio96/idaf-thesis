# Engines on public data: development figures (build step 9)

Date: 15 December 2026. **Validation data only.** These figures guide model development; they are
not E1 or E2 results, and the test splits were not read. Each model was tuned with Optuna (50
trials, seed 20261215) on the same validation data it is scored on, so tuned scores are optimistic.
Outputs: `loghub_dev.json`, `backblaze_dev.json`, `alibaba_dev.json`; code in `idaf/engines/`.

## Integrity engine, Loghub HDFS_v1 (time split, 115,012 validation sessions, 3.5 % anomalous)

| Model | PR-AUC | ROC-AUC | Recall at 1 % FPR |
|---|---|---|---|
| Rule: template never seen in normal training sessions | 0.19 | 0.58 | 0.16 |
| Isolation Forest (normal training sessions only) | 0.61 | 0.98 | 0.36 |
| XGBoost (supervised, template counts and timing) | 1.00 | 1.00 | 1.00 |
| DeepLog-style next-template LSTM (normal sessions only) | 0.85 | 0.95 | 0.85 |
| LSTM autoencoder (normal sessions only) | 0.77 | 0.98 | 0.89 |

The two LSTM rows (`loghub_lstm_dev.json`, `idaf/engines/loghub_lstm.py`, added 16 Dec 2026) are
trained on a seeded sample of 60,000 normal training sessions, one seed, fixed hyperparameters
(DeepLog: 2 x 64 units, window 10, from the paper, from memory; autoencoder: 64 units, sessions
cut at 64 templates), not tuned, so they are not inflated by tuning on validation the way the
Isolation Forest and XGBoost rows are. DeepLog's own rule (anomaly if a template falls outside the
top 9 predictions) gives recall 0.39 at 0.12 % false positives. They run on CPU with Keras 3 and
the JAX backend (PyTorch from PyPI needs CUDA libraries the container lacks), so Colab is not
needed. Neither model sees inter-event timing.

Supervised detection on HDFS_v1 is close to perfect because anomalous sessions differ in their
template counts. HDFS_v1 labels system anomalies, not attacks (data card), so this checks the
pipeline, not attack detection.

## Disk failure predictor, Backblaze (validation period; all positives, 10 % seeded sample of negatives)

| Horizon | XGBoost recall at 1 % false alarms | Random Forest | Random Survival Forest | SMART rule (one operating point) |
|---|---|---|---|---|
| 7 days | 0.63 | 0.63 | 0.60 | recall 0.69 at 6.2 % false alarms |
| 14 days | 0.60 | 0.59 | 0.56 | recall 0.67 at 6.2 % |
| 30 days | 0.55 | 0.54 | 0.51 | recall 0.65 at 6.1 % |

The SMART rule alerts when SMART 5, 187, 197 or 198 raw is above 0. It cannot reach 1 % false alarms.

Random Survival Forest (`backblaze_rsf_dev.json`, added 15 Dec 2026): one forest for all horizons
(scikit-survival 0.26, 200 trees, 20,000 rows per tree, leaves of at least 50, not tuned because
RSF is too slow for 50 trials here). Time = days from the drive-day to the drive's last day in the
split, event = the drive fails that day, censored at 60 days. Training keeps every drive-day within
60 days of a failure plus a 0.2 % hashed sample of the rest (unweighted; this shifts the baseline
hazard, not the ranking). Risk for horizon h is 1 - S(h - 1). Scored on the same validation sample
as the other columns. It is below XGBoost at every horizon, partly because XGBoost was tuned on
this data and RSF was not.

## Resource forecaster, Alibaba v2018 (validation day 6, 199 machines; MASE, lower is better)

| Target | Persistence | Seasonal naive (1 day) | ARIMA | XGBoost (change from last value) |
|---|---|---|---|---|
| CPU, 10 min ahead | 1.89 | 2.56 | 1.62 | 1.74 |
| CPU, 30 min ahead | 2.15 | 2.56 | 1.83 | 2.26 |
| Memory, 10 min ahead | 2.86 | 6.81 | 3.02 | 2.92 |
| Memory, 30 min ahead | 3.69 | 6.80 | 3.94 | 4.06 |

ARIMA (`alibaba_arima_dev.json`, added 15 Dec 2026): per machine, orders (1,1,0), (2,1,0), (0,1,1)
and (1,1,1) fitted on the last 2 training days, lowest AIC kept, then the fitted model filters the
whole series and forecasts h steps from each validation origin using only data up to that origin.
Same validation rows as the table's other columns (persistence reproduces exactly). AIC chose
(1,1,1) for 197 of 199 machines on CPU and (2,1,0) for 186 on memory. ARIMA is the best of the four
on CPU at both horizons; on memory persistence stays best. The orders and the 2-day fitting window
are development choices.

XGBoost beats persistence only for CPU at 10 minutes. A first version that predicted the level
instead of the change was worse than persistence everywhere. Minute-level utilisation is close to
a random walk here, so persistence is a strong baseline; the LSTM forecaster (Colab) is still to
be tried. Horizons of 10 and 30 minutes are a development choice (30 minutes = the testbed horizon).

## Calibration (validation only)

Fusion needs I(b) and A(b) as probabilities (`idaf/engines/calibration.py`). The tuned models are
refitted from the `*_dev.json` parameters (the check values reproduce the tables above), then
Platt and isotonic calibrators are cross-fitted inside the validation split: two folds by drive
serial or block id, fitted on one fold and scored on the other. Backblaze negatives are weighted
by 10 to undo the 10 % sampling. ECE uses 10 equal-mass bins. Outputs:
`backblaze_calibration_dev.json`, `loghub_calibration_dev.json`.

| Model | Raw ECE | Platt ECE | Isotonic ECE | Isotonic Brier skill |
|---|---|---|---|---|
| Backblaze XGBoost, 7 d | 0.074 | 0.00002 | 0.00002 | 0.03 |
| Backblaze XGBoost, 14 d | 0.126 | 0.00005 | 0.00003 | 0.04 |
| Backblaze XGBoost, 30 d | 0.134 | 0.00013 | 0.00005 | 0.06 |
| Loghub Isolation Forest | n/a (score) | 0.014 | 0.0013 | 0.61 |
| Loghub XGBoost | 0.00003 | 0.00004 | 0.00002 | 1.00 |

Raw Backblaze probabilities are far too high (mean 0.07 to 0.14 against base rates of 0.0002 to
0.001) because of class weighting and negative subsampling; both calibrators fix the mean. Brier
skill stays small for disk failures because positives are rare and most risk is spread thinly.
Isotonic is at least as good as Platt everywhere, so it is the default calibrator for step 11
[development choice]; the calibrator for IDAF-TB is fitted on IDAF-TB validation runs.

## Seed repeats (validation only)

`idaf/engines/seeds.py` refits each tuned model under seeds 20261215 to 20261224 with its tuned
parameters (`seeds_dev.json`). E1 and E2 reuse these 10 seeds on the test splits.

| Model | Metric | Mean ± SD over 10 seeds (min to max) | Tuned single-seed value |
|---|---|---|---|
| Loghub Isolation Forest | PR-AUC | 0.589 ± 0.020 (0.551 to 0.617) | 0.607 |
| Loghub XGBoost | PR-AUC | 1.000 ± 0.000 (1.000 to 1.000) | 1.000 |
| Backblaze XGBoost, 7 d | recall at 1 % false alarms | 0.629 ± 0.004 (0.623 to 0.637) | 0.631 |
| Backblaze Random Forest, 7 d | recall at 1 % false alarms | 0.629 ± 0.002 (0.624 to 0.631) | 0.627 |
| Backblaze XGBoost, 14 d | recall at 1 % false alarms | 0.592 ± 0.003 (0.588 to 0.598) | 0.597 |
| Backblaze Random Forest, 14 d | recall at 1 % false alarms | 0.585 ± 0.003 (0.580 to 0.590) | 0.588 |
| Backblaze XGBoost, 30 d | recall at 1 % false alarms | 0.543 ± 0.005 (0.532 to 0.552) | 0.552 |
| Backblaze Random Forest, 30 d | recall at 1 % false alarms | 0.543 ± 0.002 (0.540 to 0.546) | 0.542 |
| Alibaba XGBoost, CPU 10 min | MASE (persistence 1.89) | 1.754 ± 0.017 (1.723 to 1.776) | 1.735 |
| Alibaba XGBoost, CPU 30 min | MASE (persistence 2.15) | 2.309 ± 0.030 (2.258 to 2.347) | 2.264 |
| Alibaba XGBoost, Memory 10 min | MASE (persistence 2.86) | 2.977 ± 0.035 (2.916 to 3.029) | 2.916 |
| Alibaba XGBoost, Memory 30 min | MASE (persistence 3.69) | 4.092 ± 0.089 (3.952 to 4.296) | 4.060 |

The tuned single-seed values sit at or near the top of each seed range, as expected when the
same validation data was used to tune: the seed means are the less optimistic development
figures. Seeds alone move Isolation Forest PR-AUC by about 0.07 and Backblaze recall by a few
hundredths, so differences of that size between models are not meaningful without the test-set
statistics.

## Still to do in step 9

The node and resource
models on IDAF-TB training runs (step 10).
