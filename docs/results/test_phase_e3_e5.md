# Test-phase results: E3 to E5 (H1 to H4), 27 December 2026

These are the registered analyses of `docs/analysis_plan.md` (with the Changes entry of
23 December), run once on the 12 IDAF-TB test runs and their 36 H3 replays. Nothing in the
analysis was changed after the test data were opened.

- Code: main at `8046338` (clean tree), `scripts/analyze_idaf_tb.py run --test`.
- Models: frozen v2 (hashes in `test_phase_results.json` under `provenance`), H2 models and
  the H4 threshold monitor fitted on training and validation runs only.
- Runs: 48 of 48 finished 9/9 with 0 injector errors (batch 23 to 27 December). Three runs were
  interrupted by cloud environment restarts and rerun from the same plan and seed; the partial
  data are kept in `idaf-tb-test-runs/failed/`. No run was excluded (12 valid test runs, the
  registered minimum is 10).
- Full figures: `docs/results/test_phase_results.json` (copy of
  `idaf-tb-results/results.json` in project files; per-run files in `idaf-tb-results/per_run/`).

These figures come from a simulated 3 to 5 node HDFS cluster on one machine. They say nothing
about production scale.

## Summary

| Hypothesis | Registered test | Outcome |
|---|---|---|
| H1 fused risk R beats I, A, γ = 0 fusion and OR | One-sided exact Wilcoxon on per-run PR-AUC, Holm | Not supported |
| H2 availability context lowers false alarms on accidental vs malicious | FPR at 90 % recall, Wilcoxon | Not supported |
| H3 IDAF policy makes fewer tampered replicas, non-inferior unavailability | Wilcoxon (superiority), 5 % non-inferiority | Not supported |
| H4 IDAF detects sooner than the baselines and meets p95 < 1 s | Wilcoxon on time to detect, Holm; bootstrap CI of p95 | Not supported (latency target met) |

## H1: fused block risk (E3)

Median per-run PR-AUC over the 12 test runs: R 0.0345, I 0.0350, A 0.0348, γ = 0 fusion 0.0308,
OR 0.0350; median base rate 0.028.

| R vs | Median difference | Holm p | Rank-biserial |
|---|---|---|---|
| I | −0.0018 | 0.311 | 0.18 |
| A | 0.0009 | 0.204 | 0.44 |
| γ = 0 | 0.0016 | 0.068 | 0.67 |
| OR | 0.0027 | 0.068 | 0.69 |

R scored above OR in 10 of 12 runs, but no comparison reaches α = 0.05 after Holm. In most runs
every score is close to the base rate, so the block models have little skill on unseen runs;
the clear exceptions are runs with large node-failure episodes (for example test-dn3-high-01:
R 0.527, base rate 0.351). The exploratory secondary label ("at risk or damaged now") gives the
same picture (all Holm p ≥ 0.085).

## H2: accidental vs malicious (E3)

Median FPR at 90 % recall: 0.469 with availability features, 0.558 integrity-only
(Holm p 0.346). Macro-F1 0.442 vs 0.422 (p 0.455). McNemar on pooled items: b = 114, c = 119,
p 0.65. Neither direction is significant (not contested). At the frozen thresholds both models
flag the median run's accidental items as malicious 100 % of the time, so neither model
separates accidental from malicious damage.

## H3: policy replays (E4)

Tampered replicas created, summed over the 12 schedules: IDAF hold 9, checksum-only 4,
HDFS reactive 2. IDAF had the most in two schedules (test-dn5-low-02: 3, test-dn5-low-03: 5).
Superiority: Holm p 1.0 against both baselines (only 4 of 12 pairs differ).
Unavailability was 0 minutes in all 36 replays, so the non-inferiority ratio is undefined
and the registered test cannot show non-inferiority (p = 1). This confirms the power concern
noted in December: tampered copies and unavailability are rare under these schedules.

## H4: time to detect and latency (E5)

- Latency: mean per-run alert-latency p95 410 ms, 95 % bootstrap CI 315 to 506 ms; the
  < 1 s target is met.
- Integrity incidents (84, 7 per run): IDAF detected 60 %, the checksum baseline 29 %.
  Per-run median time-to-detect is lower for IDAF (median difference 1,331 s, Holm p 0.032),
  but the CI of the median difference (−210 to 2,493 s) includes 0, so the registered rule
  (p < 0.05 and CI above 0) is not met.
- Availability incidents (24, 2 per run): IDAF detected 25 % (6), the threshold monitor 88 %
  (21). IDAF is slower (median difference −1,804 s, p 0.999). In the 6 incidents IDAF did
  detect, its median alert came 1,713 s before the incident start (descriptive only, n = 6).

Detection share by scenario (IDAF / baseline): unauthorized overwrite 0.75 / 0.00,
compound attack on failing node 0.75 / 0.00, ransomware rewrite 0.67 / 0.00, malicious insertion
0.42 / 0.00, mass deletion 0.33 / 0.00, silent tampering 0.67 / 0.75, accidental corruption
0.75 / 0.75, node failure 0.12 / 1.00, network fault 0.50 / 1.00, resource exhaustion
0.12 / 0.62.

## What was tested (logged 27 December 2026, after the test data were opened)

The tested IDAF is simpler than the frozen design. The full list is in the analysis plan's
Changes entry of 27 December; in short: I(b) is one XGBoost model (no Isolation Forest, LSTM or
Merkle log on the testbed); A(b) is learned from the holders' node state rather than derived from
disk and node failure probabilities; the node model is one fixed XGBoost; the C3 policy is a hold
on high-I files, not a choice of source replica; quarantine, SHAP and retraining were not built;
the audit-rule, Isolation Forest and SMART-threshold baselines were not run. The fitted fusion
weights are α = −20.84, β = −2.64, γ = 131.71: R rises with I only where A > 0.16 and with A only
where I > 0.02, so it acts mainly as a joint I-and-A score. The registered results above stand as
they are, for this system.

## What this means for the thesis

None of H1 to H4 is supported by the registered tests. The parts that held up are the
real-time latency target and the integrity-alert coverage of API-level attacks that the
checksum baseline cannot see; the availability side of IDAF underperforms a simple threshold
monitor, and the IDAF hold policy did not reduce tampered replicas. Any further analysis
(for example per-scenario tests or E6 ablations) is exploratory and must be reported as such.
