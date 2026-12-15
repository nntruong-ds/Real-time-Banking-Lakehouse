# Model card — card-fraud EBM (champion) and WoE scorecard (fallback)

Format follows *Model Cards for Model Reporting* (Mitchell et al., 2019). Numbers below come from a
full run on the Sparkov dataset; every run writes the same figures to `gold.model_metrics`,
`gold.challenger_metrics`, `gold.backtest_metrics` and `gold.model_registry`.

**Update (DS-2).** The Explainable Boosting Machine passed the promotion rule fixed before the
comparison and is now the **champion**: the gold job scores every transaction with it inside Spark,
from exported lookup tables, with per-alert reason codes. The WoE scorecard is still trained every
run and stays as the fallback. Sections below first describe the original scorecard evaluation
(gold run `46d1c12a`, challenger run `d0e9f715`), then the promotion and the EBM in production
(challenger run `d80b0a5b`, gold run `25e08f8d`).

## Model details

| | Champion | Challenger |
| --- | --- | --- |
| Type | WoE scorecard; feature weights = L2 logistic regression on the WoE columns (IRLS on Spark aggregates), wrong-sign features dropped | Explainable Boosting Machine (`interpret` 0.7.3), 10 pairwise interactions |
| Code | [`spark_jobs/common/gold.py`](../spark_jobs/common/gold.py), [`spark_jobs/gold_scoring.py`](../spark_jobs/gold_scoring.py) | [`ml/challenger_ebm.py`](../ml/challenger_ebm.py) |
| Output | Score, alert flag, top-3 reason codes per transaction (e.g. `hour=23`, `category_amount=shopping_net\|800-1000`) | Score per transaction; term importances in `gold.challenger_terms` |
| Versioning | Every published run is a Nessie tag `gold-<time>-<run_id>` (whole lakehouse snapshot); `run_id` on every scored row | Run history in `gold.challenger_metrics` |
| Status | Champion until DS-2, now **fallback** (trained every run) | **Champion** since DS-2 (promoted by rule, see below) |

## Intended use

Rank card transactions by fraud risk and put the highest-risk ones in a daily review queue for a
fraud analyst, with reasons the analyst can read. Not intended for automatic declines or for any
decision about a customer beyond "review this transaction".

## Data

- [Sparkov credit-card fraud dataset](https://www.kaggle.com/datasets/kartik2112/fraud-detection):
  **simulated** US card transactions with fraud labels (real bank card data is never published).
- TRAIN: 2019-01 → 2020-06-21, 1,296,675 transactions, 7,506 frauds (0.58%).
- VALIDATION: last two months of TRAIN (2020-04-21 → 2020-06-21), used only to choose the alert rate
  and for the quality gate. TEST: 2020-06-21 → 2020-12-31, 555,719 transactions, 2,145 frauds
  (0.39%) on 218 cards.
- Personal data is pseudonymised before modelling: card number → HMAC token, date of birth → age,
  home coordinates → distance to merchant; names and addresses dropped.

## Features

Point-in-time behavioural features per card, computed only from the card's **earlier**
transactions (unit-tested): transactions in the last 1 h / 24 h, spend in the last 24 h, amount
relative to the card's 30-day average, time since the previous transaction; plus hour of day,
merchant category × amount band and home–merchant distance.

**Removed: age.** Age group was a scorecard feature and could appear as an alert reason. On the
validation window it added only 0.005 AP (0.890 → 0.885 without it), below the 0.01 bar set before
the test, so it was dropped from both models.

## Evaluation protocol

1. Split by time, never at random (random splits leak a card's future into training).
2. Choose the alert rate (threshold) on VALIDATION with a model fitted on the earlier part of TRAIN;
   refit the champion on all of TRAIN; apply the same rate.
3. Report on TEST. The publication quality gate (precision and recall ≥ 0.5) reads VALIDATION,
   not TEST.
4. Report ranking metrics suited to 0.4% prevalence (Average Precision, precision@k with its
   ceiling) and **card-level** metrics: a bank blocks a card after the first confirmed alert, so
   counting every later fraudulent transaction as "caught" overstates recall.

## Results (TEST, out-of-time)

| Metric | Champion |
| --- | --- |
| Alerts | 2,097 (0.38% of transactions, ~11 per day) |
| Precision / recall / F1 | 0.785 / 0.768 / 0.777 |
| Average Precision / ROC-AUC | 0.841 / 0.996 |
| Precision@10 per day | 0.652 — the ceiling is 0.735 (some days have fewer than 10 frauds), so **89% of the attainable maximum** |
| Compromised cards detected | **97.2%** of 218 |
| Fraudulent transactions before the first alert (median, detected cards) | **0** |
| Fraud amount lost before the card is detected | **7.4%** |

## Champion vs challenger (same TEST, protocol fixed in advance)

The challenger is trained on less data than the champion (TRAIN before 2020-04-21 only) and picks
its own threshold on VALIDATION from out-of-sample scores. The champion's figures are its actual
published alerts.

| Comparison | Champion | EBM |
| --- | --- | --- |
| Same number of alerts (2,097): precision / recall | 0.785 / 0.768 | **0.897 / 0.877** |
| Same number of alerts: cards detected / fraud amount lost | 97.2% / 7.4% | **99.1% / 3.8%** |
| Same recall (1,647 frauds caught): false alerts | 450 | **32 (−93%)** |
| Average Precision (threshold-free) | 0.841 | **0.951** |
| Own threshold chosen on validation: alerts / precision / recall | — | 1,619 / 0.986 / 0.744 |

Strongest EBM terms: amount, category, amount × category, 24 h spend, 24 h count, hour of day,
hour × time since previous transaction.

**Ceiling: LightGBM** (black box, same features, same sampling, same protocol): at the same 2,097
alerts precision / recall 0.900 / 0.880, AP 0.950, cards detected 99.1% — the same as the EBM
(0.897 / 0.877, AP 0.951). Keeping the model explainable costs essentially nothing here.

## Slices (champion, TEST)

| Month | Frauds | Precision | Recall |
| --- | --- | --- | --- |
| 2020-06 (from the 21st) | 133 | 0.801 | 0.820 |
| 2020-07 | 321 | 0.771 | 0.754 |
| 2020-08 | 415 | 0.863 | 0.771 |
| 2020-09 | 340 | 0.868 | 0.794 |
| 2020-10 | 384 | 0.866 | 0.740 |
| 2020-11 | 294 | 0.843 | 0.748 |
| **2020-12** | 258 | **0.537** | 0.783 |

December precision collapses: holiday shoppers make many legitimate transactions in a short time,
which look like card-testing bursts. The monthly PSI monitor flags the same month
(`txn_count_24h` PSI 0.615, `spend_24h` 0.363) while the six-month aggregate PSI is only 0.05.

| Age group | Frauds | Recall | False-positive rate |
| --- | --- | --- | --- |
| < 25 | 153 | 0.889 | 0.067% |
| 25–44 | 813 | 0.747 | **0.108%** |
| 45–64 | 764 | 0.762 | 0.076% |
| 65+ | 415 | 0.776 | 0.032% |

Age is not a feature, but legitimate customers aged 25–44 are still flagged about 3× as often as
those 65+, because spending behaviour correlates with age.

Weak categories: `personal_care`, `kids_pets`, `food_dining` and `misc_pos` have recall below 0.41
(small, low-value frauds); `gas_transport` and `shopping_net` are caught best (recall 0.88–0.92).

## Backtest (monthly, 7-day label delay)

For each month July–December 2020 both models are retrained only on data available a week before
the month starts (labels arrive late), the scorecard picks its threshold on the preceding two
months, and AP is reported with a 95% confidence interval from a card-block bootstrap (cards are
resampled with all their transactions, because frauds cluster on a card).

| Month | Scorecard AP [95% CI] | EBM AP [95% CI] | Scorecard precision / recall |
| --- | --- | --- | --- |
| 2020-07 | 0.818 [0.761, 0.858] | 0.941 [0.903, 0.963] | 0.773 / 0.754 |
| 2020-08 | 0.875 [0.837, 0.908] | 0.956 [0.933, 0.972] | 0.856 / 0.786 |
| 2020-09 | 0.893 [0.847, 0.929] | 0.965 [0.941, 0.981] | 0.861 / 0.803 |
| 2020-10 | 0.862 [0.813, 0.906] | 0.959 [0.935, 0.979] | 0.849 / 0.747 |
| 2020-11 | 0.851 [0.803, 0.902] | 0.962 [0.938, 0.982] | 0.833 / 0.765 |
| 2020-12 | 0.778 [0.687, 0.841] | 0.921 [0.878, 0.959] | **0.464** / 0.795 |
| **Mean** | **0.846** | **0.951** | |

Even retrained every month, the scorecard's December precision falls to 0.46: the holiday shift is
a property of the data, not of an old model.

## Promotion rule (fixed before the comparison)

The challenger job promotes the EBM to champion only if all four hold:

1. The exported lookup tables reproduce `interpret`'s scores — max difference **2.1 × 10⁻¹⁴**.
2. At its own validation-chosen threshold it passes the quality gate (precision, recall ≥ 0.5) —
   validation precision 0.987, recall 0.793.
3. Backtest AP above the scorecard in ≥ 5 of 6 months — **6 of 6**.
4. Mean backtest AP gain ≥ 0.02 — **+0.105**.

Once an EBM is champion, a retrained candidate is compared with **that champion** on the same
backtest months and only needs to be non-inferior (wins ≥ 3 of 6 months, mean AP loss ≤ 0.005), so
a model refreshed on newer data can replace an equally good older one; the old champion row is
marked `retired`. The rule lives in [`ml/promotion.py`](../ml/promotion.py) with unit tests for
every branch.

## EBM in production (TEST, out-of-time, gold job scoring in Spark)

The EBM used in production was trained on data before 2020-04-21; its threshold was chosen on the
validation window from out-of-sample scores. The gold job's numbers match the challenger's exactly,
which confirms the Spark lookup-table scoring end to end.

| Metric | EBM (champion) | Scorecard (previous champion) |
| --- | --- | --- |
| Alerts | 1,619 (~8 per day) | 2,097 (~11 per day) |
| Precision / recall / F1 | **0.986** / 0.744 / 0.848 | 0.785 / 0.768 / 0.777 |
| Average Precision / ROC-AUC | **0.951** / 0.999 | 0.841 / 0.996 |
| Precision@10 per day (ceiling 0.735) | 0.702 = **96%** of ceiling | 0.652 = 89% |
| Compromised cards detected | 97.2% | 97.2% |
| Fraud amount lost before detection | 8.2% | 7.4% |

Example reason codes: `amount=923-941`, `amount_sum_24h=4,706-5,197`, `txn_count_1h=>=4.5`.

| Month | EBM precision | EBM recall | | Age group | EBM recall | EBM false-positive rate |
| --- | --- | --- | --- | --- | --- | --- |
| 2020-07 | 0.987 | 0.732 | | < 25 | 0.843 | 0.0087% |
| 2020-08 | 0.989 | 0.677 | | 25–44 | 0.683 | 0.0056% |
| 2020-09 | 0.993 | 0.797 | | 45–64 | 0.759 | 0.0022% |
| 2020-10 | 0.983 | 0.771 | | 65+ | 0.800 | 0.0022% |
| 2020-11 | 0.983 | 0.789 | | | | |
| **2020-12** | **0.978** | 0.698 | | | | |

The EBM keeps its precision through December (the scorecard drops to 0.54) and its false-positive
rates are about 20× lower than the scorecard's in every age group; the gap between groups remains
(25–44 vs 65+ about 2.5×) and recall is lowest for customers aged 25–44.

## Calibration (DS-3)

Scores rank well but are not probabilities by construction, so the challenger fits Platt scaling
(`P = sigmoid(a · score + b)`) on the validation window and stores `a`, `b` in the model registry;
the gold and streaming jobs write a calibrated `fraud_probability` next to every score
(a = 0.944, b = −0.463).

| Predicted probability (TEST) | Transactions | Mean predicted | Observed fraud rate |
| --- | --- | --- | --- |
| 0 – 0.01 | 550,147 | 0.000 | 0.000 |
| 0.01 – 0.05 | 2,310 | 0.022 | 0.019 |
| 0.05 – 0.2 | 890 | 0.099 | 0.090 |
| 0.2 – 0.5 | 359 | 0.325 | 0.348 |
| 0.5 – 0.8 | 261 | 0.654 | 0.559 |
| 0.8 – 1 | 1,752 | 0.978 | 0.973 |

Expected calibration error 0.0003 → 0.0001, Brier score 0.00065 → 0.00062. The EBM was already
close to calibrated because its training sample is re-weighted; the remaining gap is a slight
over-estimate in the 0.5–0.8 band.

## Real-time scoring (DS-3)

When a champion EBM exists, the combined streaming job (`--profile realtime1`) scores every new
transaction in each micro-batch: it recomputes the per-card features with the **same**
`card_features` function as the batch job on the card's last 31 days of Silver history, scores them
with the **same** lookup tables, and writes `gold.realtime_scores` (score, probability, alert flag,
reasons, Kafka timestamp, scoring time).

Parity test on 20,000 real TEST transactions replayed through Kafka: **20,000 / 20,000 identical
scores** (max difference 0), identical alert flags and reason codes as the batch gold job.
Kafka-to-score latency p50 16.8 s, p95 32.6 s, dominated by the 15 s micro-batch trigger.
A second run for DS-4 gave the same 20,000 / 20,000 (p50 14.0 s, p95 31.6 s). On those 8 replayed
days the real-time monitoring mart reports 51 alerts, precision 0.961, recall 0.72, and 73 expected
vs 68 observed frauds.

## Error analysis (DS-4)

Transaction recall (0.744) understates protection: a bank blocks the card at the first confirmed
alert, so fraud after that point costs nothing. Every TEST fraud transaction, by its timing relative
to the card's first alert ([full analysis](../reports/error_analysis.md)):

| Outcome | Fraud transactions | Fraud amount |
| --- | --- | --- |
| Alerted | 1,596 (74.4%) | 80.9% |
| Missed, card already flagged (no loss) | 347 (16.2%) | 10.9% |
| Missed before the card's first alert | 185 (8.6%) | 7.6% |
| Missed, card never flagged | 17 (0.8%) | 0.6% |

Costly misses (the last two rows, 8.2% of fraud dollars) are smaller (median $324 vs $629), earlier
in the day (median 12:00 vs 22:00) and on cards with fewer recent transactions (2 vs 4 in 24 h) than
alerted frauds. Miss rates are highest in `personal_care` (30%), `grocery_net` (24%) and
`food_dining` (20%). Amount was the strongest term on 162 of the 202 but not enough to cross the
threshold; a card-level novelty feature (first purchase in a category or at a merchant) is the
next candidate. Of 1,619 alerts, 23 are false (0.004% of transactions).

Charts for every section of this card: [reports/](../reports/README.md).

## Threshold and cost

Each run also records an expected cost per candidate threshold: missed fraud amount + an assumed
**USD 10 per alert** reviewed (`REVIEW_COST`; an assumption, not a measured figure).

| Operating point (EBM, TEST) | Alerts | Missed fraud | Expected cost |
| --- | --- | --- | --- |
| Current: F1-chosen on validation (0.5% of TRAIN) | 1,619 | USD 216,497 | USD 232,687 |
| Cost-optimal (0.75%) | 3,102 (~16/day) | USD 21,628 | **USD 52,648 (−77%)** |
| Scorecard at its F1 threshold (offline measurement, scorecard fitted before 2020-04-21) | 2,135 | USD 160,294 | USD 181,644 |

The F1 threshold is deliberately conservative (~8 alerts/day). With review capacity for ~16
alerts/day, `THRESHOLD_RULE=cost` would cut expected loss by about three quarters; the choice
depends on analyst capacity, so the default stays F1.

## Monitoring

- PSI per feature and per month (`gold.feature_drift`), dbt warning above 0.25.
- Quality gate on VALIDATION before any publication; blocked runs are kept in `model_metrics`
  with `published = false`, and the dashboard keeps showing the last published run.
- dbt reconciliation tests Bronze = Silver = Gold, freshness checks, contracts on dashboard tables.
- **Real-time performance (DS-4):** `marts.fct_realtime_monitoring` joins every real-time score
  with its Silver label per day: precision, recall, expected vs observed frauds (sum of calibrated
  probabilities, a live calibration check) and latency. Days younger than the 7-day label delay are
  flagged `labels_mature = false` and should not be read as performance.
- **Training–serving skew (DS-4):** dbt test `assert_realtime_batch_parity` fails the build if a
  transaction scored by the same `model_id` gets a different score or alert decision in the stream
  than in the batch job.

## Limitations and caveats

- **Synthetic data.** Patterns are cleaner than real fraud; absolute numbers will not transfer.
- **TEST was looked at repeatedly** while the project evolved (feature and weighting changes were
  decided on VALIDATION first, then confirmed on TEST), so it is not a single-use holdout.
- ~~**No label delay** is simulated: labels arrive with the transaction. Real chargebacks arrive days
  to weeks later.~~ Corrected in DS-4: the backtest trains only on labels at least 7 days old, and
  real-time monitoring trusts precision / recall only for days whose labels have matured
  (`labels_mature`). The single TEST split and the daily gold job still read labels as they arrive.
- ~~**Seasonality**: precision halves in December; a monthly retrain or a seasonal feature is needed.~~
  Corrected in DS-4: this holds for the **scorecard** (December precision 0.46 even when retrained
  monthly). The EBM champion keeps 0.978 in December; its December *recall* (0.698) is the lowest
  month, so seasonality still deserves monitoring.
- **Fairness**: false-positive rate differs about 3× across age groups without age as an input; this
  should be monitored and, for real use, reviewed with compliance.
- ~~The challenger lacks per-alert reason codes until it is exported to lookup tables.~~
  Done in DS-2: the EBM is exported to lookup tables and scored in Spark with reason codes.
- The production EBM was trained on data up to 2020-04-21 (the validation window is held out to
  choose its threshold and fit calibration, so threshold and probabilities belong to exactly the
  model that serves). It therefore ignores the two most recent months of training data — a
  deliberate trade-off. The weekly `lakehouse_model_review` DAG re-runs backtest and challenger, but
  `VALID_START` is fixed and the replayed dataset does not grow, so the re-run reproduces the same
  model; in production `VALID_START` would move with the run date (it is an environment variable).
- ~~Promotion compares the EBM against the scorecard backtest; a future EBM candidate is compared
  against the same baseline, not yet against the current EBM champion.~~ Done in DS-3: once an EBM
  is champion, candidates must be non-inferior to it.
- The challenger can pick the EBM threshold by expected cost (`THRESHOLD_RULE=cost`); the default
  stays F1 for the reasons in *Threshold and cost*.
