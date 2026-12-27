# IDAF frozen analysis plan

**Registered: 15 December 2026, before any test run and before any model is trained.** This file is
committed to the repository with that date. It operationalises the statistical plan of the frozen
methodology (v1.0, confirmed by the supervisor on 9 December 2026, dataset-role change of 10
December). Where the methodology leaves an operational detail open, this plan fixes it; those
points are marked **[fixed here]**. Nothing below may change after a test set is opened. Any later
change gets a dated entry under "Changes" and the analyses it touches are reported as exploratory.

Code: every test and metric below is implemented in `idaf/analysis/stats.py` and checked in
`tests/test_analysis_stats.py`. Test results in the article must come from that module.

## 1. General rules

- Significance level: one-sided α = 0.05 after Holm correction within each hypothesis.
- A hypothesis is **supported** against a baseline only when the Holm-adjusted p-value is below 0.05
  **and** the 95 % bootstrap CI of the effect excludes zero in IDAF's favour (methodology). It is
  supported overall when it is supported against every baseline in its family **[fixed here]**.
- Unit of analysis on the testbed: the test run (H1, H2, H4) or the paired replay schedule (H3),
  never the event, block or window.
- Paired test: exact one-sided Wilcoxon signed-rank by full sign-flip enumeration (zero differences
  dropped, average ranks for ties). Effect size: matched-pairs rank-biserial r and the median paired
  difference with a 10,000-resample percentile bootstrap CI (seed 20261215) **[resamples and seed fixed here]**.
- Test runs: 12 (3 per condition: 3 or 5 DataNodes × low or high workload). A run that fails
  technically (cluster crash, injector error, missing telemetry) is re-run once with the same plan
  and seed; the failure and the re-run are reported. If fewer than 10 valid test runs remain, H1 to
  H4 are reported as untested, not as unsupported **[fixed here; 10 is the methodology's minimum]**.
- Test data are opened once per experiment, after the analysis script for that experiment is
  committed. Thresholds, fusion weights (α, β, γ), calibration and scalers come from training and
  validation runs only.
- Unsupported hypotheses are reported as unsupported. Covariate breakdowns (attack intensity,
  gradual vs sudden fault, cluster size, workload) are descriptive.

## 2. Labels used for scoring

- Block-level label (H1): a block is at risk in a 1-minute window if, within the next 30 minutes,
  it is tampered with, corrupted or deleted, or its live replicas drop below 2
  (`idaf_data/idaf_tb/labels.block_window_labels`). Labels are always built **with block lifetimes**
  from the NameNode logs (`lifecycle.block_timeline`), so windows exist only while a block exists
  **[fixed here; added 15 Dec after the PR 1 validation]**.
- Incident windows (H4, event-level recall): incident start and end from the injector label log;
  an incident is detected if an alert falls inside its window. Point-adjust is not used.
- Classes (H2): malicious, accidental, benign, from the `cls` field of the label log.

## 3. Hypotheses

### H1: the fused score R(b) ranks at-risk blocks better than either score alone (E3)

- Items: all block-windows of a test run. Score: R(b) at the window start.
- Metric per run: PR-AUC (average precision) of the score against the at-risk label.
- Family of 4 baselines (Holm over 4): I(b) alone; A(b) alone; fusion with γ = 0; OR of separate
  alerts. The OR baseline is binary (each engine's validation-fixed alert threshold), so its PR-AUC
  is the average precision of a 0/1 score **[fixed here]**.
- Test: exact one-sided Wilcoxon, higher is better. Within-run CI of PR-AUC: moving-block bootstrap
  over time, 1,000 resamples, block length 30 windows **[block length fixed here]**.

### H2: availability features lower false alarms on accidental corruption (E3)

- Items: block-windows of a test run in which any damage event occurs, labelled with the class of
  that event (malicious or accidental), plus an equal-size seeded sample of benign block-windows
  from the same run **[item set fixed here]**.
- Model: the integrity XGBoost with and without availability features, same tuning budget.
- Primary metric per run: false positive rate at 90 % recall on the malicious class, with the
  score p(malicious) and false positives counted over all non-malicious items. Family of 1.
- Test: exact one-sided Wilcoxon, lower is better. H2 is decided on this test **[fixed here: the
  methodology lists macro-F1 and McNemar too; they are reported as secondary, and H2 is reported
  as contested if either goes significantly the other way]**.
- Secondary: macro-F1 over the three classes (Wilcoxon), exact McNemar on pooled decisions at the
  validation-fixed threshold, FPR over accidental items only.

### H3: integrity-scored source choice spreads fewer tampered copies, with no worse unavailability (E4)

- Unit: the 12 test schedules, each replayed under IDAF, checksum-only source choice and HDFS
  reactive re-replication (36 replays). The same seed gives the same workload and incidents.
- Superiority: tampered replicas created per schedule; exact one-sided Wilcoxon, lower is better,
  Holm over the 2 baselines.
- Non-inferiority (unavailability minutes per schedule): margin δ = 5 % of the baseline's minutes.
  Paired differences d = IDAF − 1.05 × baseline; exact one-sided Wilcoxon of d < 0. Effect: ratio of
  total minutes with bootstrap CI. Run against each baseline; no correction (pre-set single tests).
- H3 is supported when superiority is supported against both baselines and non-inferiority holds
  against both.

### H4: IDAF detects threats sooner than the reactive defaults, within the real-time target (E5)

- Time to detect per incident: seconds from the injector's incident start to the first alert inside
  the incident window. An incident with no alert is censored at run end (time = run end − start)
  and counted as missed **[censoring rule fixed here; it favours the baselines]**.
- Availability faults with a precursor: alerts from the precursor start count, so a warning before
  the failure gives a negative time to detect (a lead time) **[fixed here]**.
- Per run: median time to detect over the run's incidents of each kind.
- Family of 2 (Holm): integrity incidents vs HDFS checksum on read plus block scanner (defaults);
  availability faults vs threshold monitoring. Exact one-sided Wilcoxon, lower is better.
- Real-time target: per-run p95 end-to-end latency (event written to alert emitted); target met if
  the upper bound of the 95 % bootstrap CI of the mean per-run p95 is ≤ 1,000 ms **[fixed here]**.
  The first 10 minutes of each run are discarded (methodology).
- H4 is supported when both comparisons are supported and the target is met.

## 4. Engine checks on public data (E1, E2: no hypothesis)

- Fixed splits from `configs/datasets.yaml`; each model trained with 10 seeds.
- E1 (Loghub HDFS_v1, time split): PR-AUC primary; F1, recall at 1 % FPR, ROC-AUC secondary.
  DeLong for ROC-AUC between IDAF's detector and each baseline (Holm); McNemar on pooled decisions.
- E2 (Backblaze): recall at 1 % false alarm rate at 7, 14 and 30 days; ROC-AUC with DeLong; lead
  time distribution. (Alibaba): MASE of resource forecasts, rolling origin.
- Several models across seeds or datasets: Friedman test, then Nemenyi critical difference.

## 5. Ablation and sensitivity (E6: descriptive)

Each ablation from the methodology is rerun on the same 12 test runs and reported with the same
metrics and paired Wilcoxon p-values, labelled descriptive. Sensitivity: window 30 s, 1 min, 5 min;
horizon; alert threshold; fusion weights ±20 %.

## 6. What is not decided here

Model hyperparameters (Optuna, 50 trials per model on validation data), fusion weights and alert
thresholds are learned on training and validation runs and logged before the test runs are opened.

## Changes

- **16 December 2026 (before any test run; added analysis, H1 unchanged).** Development features
  on four training runs showed that integrity signals (replica hashes that disagree, replica
  changes with no audit write) appear only after a block is damaged, and those windows are mostly
  labelled not at risk under the H1 label, which looks only forward. H1 and its label stay exactly
  as registered. An **exploratory secondary analysis** is added, deciding no hypothesis: the same
  H1 comparison (same items, scores, baselines and test) against the label "at risk, or damaged
  now", where damaged now means a tampered or corrupted replica that HDFS still holds at the window
  start, or a block carrying inserted records (`damaged_now` in `idaf/features/idaf_tb.py`). It is
  reported as exploratory.
- **23 December 2026 (test runs are being generated; none has been opened or read). Operational
  details fixed, no registered test changed.** Code: `idaf/analysis/experiments.py`,
  `idaf/engines/h2.py`, `scripts/analyze_idaf_tb.py`, `scripts/fit_h2.py`.
  - H1: scores are computed offline from the frozen models (v2) on the run's block-windows. The
    γ = 0 baseline is the fusion fitted without interaction on validation runs (`fusion_gamma0`).
  - H2: a window whose damage events have both classes is left out; the benign sample is drawn
    without replacement, seeded by the run's position in sorted run ids. Both models are 3-class
    XGBoost (benign, accidental, malicious) with balanced class weights, 50 Optuna trials each on
    the mean per-run validation FPR at 90 % recall. The McNemar and macro-F1 threshold is the
    largest p(malicious) reaching 90 % recall on pooled validation items. Models in
    `idaf-tb-models/v2/h2/`, fitted on training runs and tuned on validation runs only.
  - H4 incident window starts at the precursor start when there is one. Integrity incidents are
    the families malicious, benign_fault and compound; availability incidents the family
    availability. IDAF's detection of an integrity incident is an I or R alert on a block the
    incident damaged or a path it changed; of an availability incident, a node alert on a target.
  - H4 integrity baseline: the first DataNode or NameNode log line reporting a checksum error or
    reportBadBlocks for a block the incident damaged on disk (the block scanner's 504 h default
    never comes round in a run; API attacks are invisible to checksums and censored).
  - H4 availability baseline ("threshold monitoring"): per node, container down, a DataNode
    heartbeat failure in its log, or any of 13 node metrics (CPU, memory, heartbeat and block-op
    times, network drops and errors, CPU throttling, volume failures, SMART 5/187/197/198
    increases) above a threshold. The thresholds are one common upper quantile of each metric on
    healthy validation node-windows, chosen so the monitor fires on at most 1 % of them (IDAF's
    alert budget); evaluated every 10 s on test runs. Fitted once to
    `idaf-tb-models/v2/baselines/threshold_monitor.json`.
  - Valid runs are those whose latest batch-log entry is ok (9/9 scenarios, no injector error).
- **27 December 2026 (logged AFTER the test runs were opened and analysed; no registered test or
  result changed).** A comparison of the frozen methodology (v1.0, 9 December) with the code that
  was tested found differences that had not been entered as dated changes. They are recorded here
  so that the registered results are read as results for the system actually tested. Checked
  against `idaf/engines/idaf_tb.py`, `idaf/service/`, `idaf/fusion/fuse.py`,
  `idaf/analysis/experiments.py`, `testbed/` and frozen models v2.
  - Integrity engine: the methodology combines an Isolation Forest, an LSTM autoencoder and
    XGBoost with a Merkle hash log. The tested I(b) is one XGBoost model on 10 block features
    (replica hash mismatch from the replica scanner, unexplained changes, audit counts, bad-block
    log lines, block age). Isolation Forest and the LSTM models exist only for the Loghub engine
    check (E1); no unsupervised detector and no Merkle log ran on the testbed.
  - I(b) predicts the H1 at-risk label; it does not name a threat class. The 3-class models are
    used only for H2.
  - Availability engine: the methodology derives A(b) from disk and node failure probabilities
    and the block map. The tested A(b) is an XGBoost model learned from the holder count and the
    holders' node features. The Backblaze disk and Alibaba resource models (E2) are not part of
    the live framework.
  - Node model: one XGBoost with fixed parameters (no LSTM, no tuning).
  - Fusion weights (v2, fitted on validation runs): α = −20.84, β = −2.64, γ = 131.71, bias
    −1.51. Both linear weights are negative, so R rises with I only where A > 20.84 / 131.71 ≈ 0.16,
    and with A only where I > 2.64 / 131.71 ≈ 0.02. R therefore behaves mainly as an interaction
    (joint I and A) score, not a weighted sum of two positive signals. The H1 test is unaffected,
    but H1 results must be read with this in mind.
  - C3 policy: the methodology (and H3's heading above) describes choosing the source replica with
    the lowest integrity score. The tested `idaf` policy holds files with a high I back from extra
    copying (`docs/policy_design.md`, with its own dated changes). H3 therefore tests a hold
    policy, not replica source choice.
  - Not built: quarantine, session suspension, restoration, SHAP explanations, retraining.
  - Baselines from the methodology's baseline table not run on the testbed: audit-rule detection,
    Isolation Forest, SMART thresholds alone. The registered H3/H4 baselines (HDFS defaults,
    checksum-only, threshold monitor) did run.
  - Testbed: packet loss without added delay (iptables, the kernel lacks `sch_netem`); network
    counters instead of flow records; no content features such as entropy; two load levels
    instead of three; the IDAF service ran as a host process with no resource limits and its
    CPU and memory use was not recorded in the test runs, so compute cost (E5) remains open.
  - E6 ablations can remove only components that ran in the tested system (I, A, the interaction
    term, node features, the hold policy). Any further analysis of the test runs is exploratory.
- **27 December 2026 (E6, exploratory, after the test runs were opened).** E6 removes only the
  components that ran in the tested system. The variants are: γ = 0; I without the hash-scanner
  and checksum features (the closest stand-in for "no Layer 0 checks"); I without the audit
  features; A from the block map only; A without SMART; and no calibration before fusion. Each is
  refitted with `fit_all`'s procedure and the same 50-trial budget. The sensitivity checks cover
  fusion weights ±20 % (one weight at a time), validation FPR budgets of 0.5, 1, 2 and 5 %,
  windows of 30 s and 5 min, and horizons of 15 and 60 min (features rebuilt, full refit). The
  metric is the H1 per-run PR-AUC, with a two-sided exact Wilcoxon against the full system,
  uncorrected and descriptive. The earlier entry calls the hold policy and the H2 comparison
  ablations, and they are reported from H3 and H2. Results are in
  `docs/results/e6_ablation_sensitivity.md`.
- **27 December 2026 (E1 and E2 protocol, fixed before the Loghub, Backblaze and Alibaba test splits
  are opened; engine checks, no hypothesis).** Code: `scripts/e1_loghub_test.py` and `scripts/e2_test.py`,
  smoke-tested on validation data only (where they reproduce the development figures). The test
  splits are opened once, by a run on a clean commit.
  - All models are fitted on the training split or period only, with the settings frozen in
    `docs/engines/*_dev.json`. There is no refit or tuning on test, and seeds run from 20261215 to 20261224.
  - E1 (Loghub time split). XGBoost is IDAF's integrity model family. The comparison models are the
    unseen-template rule, Isolation Forest, the DeepLog-style LSTM and the LSTM autoencoder (fixed
    settings, the same seeded sample of 60,000 normal training sessions per seed). Metrics are
    PR-AUC (primary), ROC-AUC, recall at 1 % FPR, and F1 at the threshold giving 1 % FPR on
    validation (the IDAF alert budget). Tests on the seed-0 models: DeLong ROC-AUC and exact
    McNemar on the test decisions, XGBoost against each model, each with Holm over 4. Friedman and
    Nemenyi on PR-AUC across the 10 seeds.
  - E2 Backblaze (7, 14 and 30 days). Test rows are all positives plus a 10 % seeded sample of
    negatives, the same as development. XGBoost (10 seeds) is compared with Random Forest (10
    seeds), Random Survival Forest (fixed settings, 1 seed) and the SMART rule. The primary metric is
    recall at 1 % false-alarm rate; ROC-AUC is secondary, with DeLong tests of XGBoost against each
    model (Holm over 3), and a two-sided exact Wilcoxon over the 10 seeds for XGBoost against
    Random Forest. (The first draft of this entry named a Friedman test here, which needs at least
    3 models; it was corrected the same day, during the validation smoke test, before the test
    period was opened.) Lead time at the 30-day horizon is the number of days before failure of the
    first alert, at the validation threshold of 1 % false alarms.
  - E2 Alibaba (resource forecasting only). The test period is days 7 and 8 (minutes 8640 to 11519),
    with a rolling origin every minute. MASE uses the training days' naive scale. XGBoost (10
    seeds) is compared with ARIMA, persistence and seasonal naive. Friedman and Nemenyi are run
    over machines on per-machine MASE.
  - Results are reported as engine checks. Public datasets decide no hypothesis.

