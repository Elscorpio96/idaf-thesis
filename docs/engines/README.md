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

Supervised detection on HDFS_v1 is close to perfect because anomalous sessions differ in their
template counts. HDFS_v1 labels system anomalies, not attacks (data card), so this checks the
pipeline, not attack detection.

## Disk failure predictor, Backblaze (validation period; all positives, 10 % seeded sample of negatives)

| Horizon | XGBoost recall at 1 % false alarms | Random Forest | SMART rule (one operating point) |
|---|---|---|---|
| 7 days | 0.63 | 0.63 | recall 0.69 at 6.2 % false alarms |
| 14 days | 0.60 | 0.59 | recall 0.67 at 6.2 % |
| 30 days | 0.55 | 0.54 | recall 0.65 at 6.1 % |

The SMART rule alerts when SMART 5, 187, 197 or 198 raw is above 0. It cannot reach 1 % false alarms.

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

## Still to do in step 9

LSTM autoencoder and DeepLog-style baseline (Colab), Random Survival Forest variant, 10-seed repeats for E1/E2, and the node and resource
models on IDAF-TB training runs (step 10).
