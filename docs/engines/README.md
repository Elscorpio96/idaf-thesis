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

| Target | Persistence | Seasonal naive (1 day) | XGBoost (change from last value) |
|---|---|---|---|
| CPU, 10 min ahead | 1.89 | 2.56 | 1.74 |
| CPU, 30 min ahead | 2.15 | 2.56 | 2.26 |
| Memory, 10 min ahead | 2.86 | 6.81 | 2.92 |
| Memory, 30 min ahead | 3.69 | 6.80 | 4.06 |

XGBoost beats persistence only for CPU at 10 minutes. A first version that predicted the level
instead of the change was worse than persistence everywhere. Minute-level utilisation is close to
a random walk here, so persistence is a strong baseline; the LSTM forecaster (Colab) is still to
be tried. Horizons of 10 and 30 minutes are a development choice (30 minutes = the testbed horizon).

## Still to do in step 9

LSTM autoencoder and DeepLog-style baseline (Colab), Random Survival Forest variant, ARIMA
baseline, calibration of I(b) and A(b), 10-seed repeats for E1/E2, and the node and resource
models on IDAF-TB training runs (step 10).
