# E1 and E2 engine checks on the public test splits, and leave-one-scenario-out on IDAF-TB (27 December 2026)

E1 and E2 are engine checks and decide no hypothesis. Their protocol and scripts were committed
before any public test split was opened (analysis plan, Changes, 27 December; commits `7a3839c`
and `ae756ff`). Each test split was opened once, by a run on a clean commit. Leave-one-scenario-out
uses the IDAF-TB test runs, which had already been opened, so it is **exploratory**. All figures
are in `docs/results/e1e2/` and `docs/results/loso/`, with copies in the project files.

## E1: integrity engine on Loghub HDFS_v1 (time split)

The test split has 115,013 sessions, of which 1.46 % are anomalous (validation: 3.48 %). Models
were fitted on the training split with the frozen development settings, and each figure is the
mean ± SD over 10 seeds.

| Model | PR-AUC | ROC-AUC | Recall at 1 % FPR | F1 at the validation 1 %-FPR threshold |
|---|---|---|---|---|
| XGBoost (IDAF's integrity model family) | 1.000 ± 0.000 | 1.000 | 1.000 | 0.416 ± 0.004 |
| DeepLog-style LSTM | 0.663 ± 0.013 | 0.879 | 0.709 | 0.565 |
| LSTM autoencoder | 0.622 ± 0.038 | 0.966 | 0.625 | 0.552 |
| Rule: unseen template | 0.440 | 0.716 | 0.432 | 0.603 |
| Isolation Forest | 0.116 ± 0.013 | 0.925 | 0.094 | 0.053 |

- **DeLong ROC-AUC**, comparing XGBoost with each other model (Holm-adjusted): XGBoost is higher
  than all four, with p < 1e-20 for each comparison.
- **Friedman across seeds** (p = 6e-8). Average ranks: XGBoost 1.0, DeepLog 2.1, autoencoder 2.9,
  rule 4.0, Isolation Forest 5.0. The Nemenyi critical difference is 1.93.
- **McNemar on decisions at the validation thresholds.** Against Isolation Forest, XGBoost is
  right more often (Holm p = 5e-29). Against the rule, DeepLog and the autoencoder it is **not**:
  it is wrong on more sessions than they are (for example 4,299 against 1,214 for DeepLog). The
  reason is the operating point. XGBoost separates the two classes perfectly, but the frozen rule
  puts its threshold at 1 % FPR on validation. On test, that threshold flags about 1 % of normal
  sessions, which is roughly as many as there are anomalies, so F1 falls to 0.42.

**Reading.** As in development, supervised detection on HDFS_v1 is close to perfect, because
anomalous sessions differ in their template counts. HDFS_v1 labels system anomalies, not attacks,
so this result checks the pipeline, not attack detection. The unsupervised Isolation Forest is
much weaker on test than on validation (PR-AUC 0.12 against 0.59). The anomaly rate dropped from
3.5 % to 1.5 % between the two periods.

## E2: disk failure prediction on Backblaze (test period)

The test rows are every positive drive-day plus a 10 % seeded sample of negatives, covering
489 failed drives. All models were fitted on the training period. Recall at 1 % false alarms is
the mean ± SD over 10 seeds for XGBoost and Random Forest; Random Survival Forest used one seed.

| Horizon | XGBoost | Random Forest | Random Survival Forest | SMART rule (one operating point) |
|---|---|---|---|---|
| 7 days | 0.707 ± 0.004 | 0.672 ± 0.004 | 0.682 | recall 0.81 at 6.9 % false alarms |
| 14 days | 0.676 ± 0.004 | 0.639 ± 0.003 | 0.654 | recall 0.80 at 6.9 % |
| 30 days | 0.610 ± 0.006 | 0.586 ± 0.005 | 0.614 | recall 0.78 at 6.8 % |

- **XGBoost against Random Forest, over the 10 seeds:** XGBoost has higher recall at every horizon
  (exact Wilcoxon p = 0.002 at each). ROC-AUC differs little. On DeLong, XGBoost is higher at
  14 days, slightly lower at 30 days, and not significantly different at 7 days.
- **Against Random Survival Forest**, XGBoost has a lower ROC-AUC at every horizon (DeLong
  differences −0.005 to −0.018, Holm p < 0.001). Its recall at 1 % false alarms is higher at 7 and
  14 days and level at 30 days.
- **Against the SMART rule**, XGBoost has a higher ROC-AUC (differences +0.04 to +0.05,
  p < 1e-60). The rule cannot operate at 1 % false alarms: it alerts on about 7 % of healthy
  drive-days.
- **At the validation threshold**, XGBoost has test false-alarm rates of 1.3 % and recall of
  0.73, 0.71 and 0.65 at the three horizons.
- **Lead time** (30-day horizon, validation threshold): XGBoost alerted on 82 % of failed drives,
  Random Forest 77 %, Random Survival Forest 78 % and the SMART rule 85 %. The median first alert
  came 29 days before failure for every model, with an interquartile range of 20 to 29 days for
  the learned models. This figure is capped by the 30-day label window, so a drive that was
  already flagged when the window opened counts as 29 days.

## E2: resource forecasting on Alibaba v2018 (test days 7 and 8)

Forecasts were made every minute for 199 machines. MASE is scaled by each machine's naive error
over the training days.

| Target | XGBoost (registered mean) | ARIMA | Persistence | Seasonal naive | Median over machines: XGBoost / ARIMA / persistence |
|---|---|---|---|---|---|
| CPU, 10 min | 50.1 | 54.3 | 57.5 | 210 | 1.85 / 1.84 / 2.15 |
| CPU, 30 min | 58.8 | 65.7 | 71.0 | 212 | 1.99 / 2.10 / 2.46 |
| Memory, 10 min | 46.7 | 49.2 | 49.1 | 1,329 | 2.75 / 3.19 / 3.22 |
| Memory, 30 min | 69.0 | 73.9 | 73.8 | 1,338 | 3.37 / 4.14 / 4.16 |

The registered figure is the mean over machines, and on test it is not meaningful. One machine
was almost idle during the training days (naive scale 0.001 percentage points) and busy on the
test days, so its own MASE is about 10,800. That single machine sets the means above. The ranks
are robust to it: on the Friedman test over machines (p < 1e-100 for every target), XGBoost has
the best average rank on three targets and ARIMA on CPU at 10 minutes. The Nemenyi critical
difference is 0.33.

A post-hoc, **exploratory** check (`scripts/e2_alibaba_posthoc.py`) used the same forecasts. It
gives the medians in the table and the means without machines whose training scale is below 0.1:

| Target | XGBoost | ARIMA | Persistence | Seasonal naive |
|---|---|---|---|---|
| CPU, 10 min | 1.82 | 1.81 | 2.11 | 2.90 |
| CPU, 30 min | 1.98 | 2.06 | 2.42 | 2.90 |
| Memory, 10 min | 2.76 | 3.20 | 3.23 | 6.61 |
| Memory, 30 min | 3.39 | 4.13 | 4.15 | 6.62 |

On the test days, XGBoost beats persistence on every target. That differs from validation, where
persistence was best for memory. XGBoost and ARIMA are level on CPU at 10 minutes. The 10 seeds
move XGBoost's registered mean by less than 0.3.

## Leave-one-scenario-out on IDAF-TB (exploratory)

For each scenario, its block-windows were dropped from the training and validation runs. I and A
were then refitted with the frozen v2 hyperparameters (no retuning), and calibration and fusion
were refitted on the remaining validation windows. Each test run was scored on two groups of
items: windows not at risk, and windows at risk from the left-out scenario. The per-run PR-AUC of
R is compared with frozen v2 on the same items.

Only the 9 integrity scenarios can be left out. Windows at risk only because of low replicas,
which is what node failure, network fault and resource exhaustion produce, carry no incident id.
Those three scenarios therefore cannot be removed one at a time.

| Scenario left out | Test runs | Median base rate | Full v2 | Left out | Runs worse | p (two-sided) |
|---|---|---|---|---|---|---|
| Accidental corruption | 12 | 0.0017 | 0.0028 | 0.0015 | 8 | 0.15 |
| Compound attack on failing node | 4 | 0.0016 | 0.0053 | 0.0018 | 1 | 0.88 |
| Compound exhaustion as cover | 4 | 0.0005 | 0.0005 | 0.0004 | 4 | 0.13 |
| Compound fault-masked corruption | 4 | 0.0012 | 0.0012 | 0.0011 | 2 | 1.0 |
| Malicious insertion | 12 | 0.0006 | 0.0006 | 0.0005 | 7 | 0.68 |
| Mass deletion | 12 | 0.0031 | 0.0056 | 0.0040 | 9 | 0.15 |
| Ransomware rewrite | 12 | 0.0011 | 0.0015 | 0.0017 | 4 | 0.20 |
| Silent tampering | 12 | 0.0005 | 0.0008 | 0.0007 | 9 | 0.027 |
| Unauthorized overwrite | 12 | 0.0008 | 0.0017 | 0.0012 | 7 | 0.27 |

Even the full system ranks each scenario's at-risk windows at only 1 to 3 times its base rate.
Leaving a scenario out usually lowers the figure a little further, but only for silent tampering
does the drop reach p < 0.05, and that p is uncorrected and descriptive. With skill this low to
begin with, the test says little about whether IDAF generalises to unseen attack types.
