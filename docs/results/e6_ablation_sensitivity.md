# E6 ablation and sensitivity, 27 December 2026 (EXPLORATORY)

Everything here is exploratory and decides no hypothesis. E6 began after the registered E3 to E5
analysis had opened the test runs (`docs/results/test_phase_e3_e5.md`). The registered results
for H1 to H4 are unchanged. The only components removed are ones that actually ran in the tested
system (analysis plan, Changes, 27 December).

- Code: `scripts/e6_ablations.py`, `scripts/e6_rebuild_features.py`. Figures in `docs/results/e6/`
  (also in project files under `idaf-tb-e6/`).
- Procedure: each variant is refitted on the training runs, then tuned, calibrated, fused and
  thresholded on the validation runs, the same way as `fit_all` (50 Optuna trials per engine,
  same seed). An engine whose inputs are unchanged is taken from frozen models v2. The test runs
  are only scored.
- Metric: per-run block-window PR-AUC of R against the H1 at-risk label over the 12 test runs.
  Each variant is compared with the full system using a two-sided exact Wilcoxon signed-rank
  test, uncorrected, as a descriptive figure.
- Checks:
  - Scoring the test features with v2 reproduces the registered H1 values (maximum difference
    5e-11).
  - A full refit at the frozen setting (60 s windows, 30 min horizon) reproduces the v2 fusion
    weights and test PR-AUC exactly. The pipeline is deterministic, so any differences below come
    from the variant itself.

The full system's median PR-AUC is 0.0345, against a median base rate of 0.028.

## Ablations

| Variant (refitted) | Median PR-AUC | Median diff vs full | Runs better than full | p (two-sided) |
|---|---|---|---|---|
| No interaction term (γ = 0, v2 fit) | 0.0308 | −0.0016 | 3 of 12 | 0.043 |
| I without hash-scanner and checksum features (replica mismatch, unexplained changes, bad-block log lines) | 0.0316 | −0.0019 | 1 | 0.001 |
| I without audit features | 0.0373 | +0.0006 | 7 | 0.47 |
| A from the block map only (replica count, holders up or down) | 0.0297 | −0.0090 | 2 | 0.016 |
| A without SMART features | 0.0279 | −0.0030 | 1 | 0.021 |
| No calibration before fusion | 0.0511 | +0.0092 | 10 | 0.18 |

Three ablations already ran in the registered analysis and are not repeated:

- **Availability features in the integrity model** is H2 (with vs without availability). No
  difference was found.
- **Integrity-aware policy** is H3 (hold vs checksum-only vs reactive). The hold policy produced
  more tampered replicas, not fewer.
- **Γ = 0** is also an H1 baseline. The table repeats it so all the ablations sit in one place.

These components were never part of the tested system, so they cannot be ablated: the Merkle
ledger, the Isolation Forest and LSTM integrity models, and SHAP explanations. The row "I without
hash-scanner and checksum features" is the closest available stand-in for "no Layer 0 checks".

What the figures show, descriptively:

- The hash and checksum features carry part of I's small skill.
- The holders' node metrics and SMART features carry part of A's skill.
- The interaction term adds a little.
- The audit features add nothing measurable.
- Fusing uncalibrated engine outputs ranked better on 10 of 12 test runs, which questions the
  calibration step. Calibration was chosen on validation data, though, and this pattern was not
  seen there.

## Sensitivity

### Fusion weights ±20 %

Each weight was scaled on its own, with the v2 engines left unchanged:

| Scaled weight | Median PR-AUC | Runs better than full | p |
|---|---|---|---|
| α × 0.8 | 0.0385 | 11 | 0.003 |
| α × 1.2 | 0.0319 | 1 | 0.021 |
| β × 0.8 | 0.0345 | 10 | 0.034 |
| β × 1.2 | 0.0345 | 3 | 0.021 |
| γ × 0.8 | 0.0310 | 1 | 0.021 |
| γ × 1.2 | 0.0385 | 11 | 0.003 |

Pushing R further towards the joint I·A term (a smaller α or a larger γ) ranked better on test.
Changing β barely moves the median. All of these weight changes were chosen after seeing the
test runs, so they say nothing about the expected performance of a tuned system.

### Alert threshold

R alerts were set at several validation false-positive budgets. Figures are medians over the
12 test runs:

| Validation FPR budget | Threshold on R | Recall | Precision | Test FPR |
|---|---|---|---|---|
| 0.5 % | 0.448 | 0.017 | 0.30 | 0.000 |
| 1 % (frozen) | 0.139 | 0.023 | 0.078 | 0.001 |
| 2 % | 0.119 | 0.050 | 0.038 | 0.006 |
| 5 % | 0.117 | 0.110 | 0.034 | 0.028 |

Block-level recall stays low at every budget tried.

### Window and horizon

Features were rebuilt for all 44 runs, and the full pipeline was refitted each time. The base
rate changes with the setting, so the table also gives the median per-run lift (PR-AUC divided by
the base rate):

| Window, horizon | Median PR-AUC | Median base rate | Median lift | Fitted α, β, γ |
|---|---|---|---|---|
| 60 s, 30 min (frozen; refit control) | 0.0345 | 0.028 | 1.35 | −20.84, −2.64, 131.71 |
| 30 s, 30 min | 0.0366 | 0.028 | 1.50 | −6.38, 6.04, 1.48 |
| 5 min, 30 min | 0.0423 | 0.029 | 1.55 | −0.03, 4.17, 0.53 |
| 60 s, 15 min | 0.0261 | 0.020 | 1.33 | −0.27, 7.38, 0.43 |
| 60 s, 60 min | 0.0422 | 0.034 | 1.74 | −14.22, 0.43, 56.74 |

At every setting, the ranking skill stays at 1.3 to 1.7 times the base rate. The fitted fusion
weights are unstable. The large interaction weight of v2 appears again only at the 60-minute
horizon. At the other settings, the fusion is close to a positively weighted A with a small or
negative I. The v2 weights are therefore not a robust property of the design.

## Summary

E6 does not change any registered conclusion. The ablations show that, at the block level, the
small skill IDAF has comes mainly from A (the holders' node state and SMART) and from the hash and
checksum features in I. The audit features add nothing measurable. The fusion's form depends
heavily on the window and horizon, and calibration before fusion did not help on test. All of
this is exploratory and comes from 12 runs on one simulated cluster.
