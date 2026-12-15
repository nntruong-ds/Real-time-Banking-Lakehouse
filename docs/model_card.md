# Model card — card-fraud scorecard (champion) and EBM (challenger)

Format follows *Model Cards for Model Reporting* (Mitchell et al., 2019). Numbers below come from a
full run on the Sparkov dataset (gold run `46d1c12a`, challenger run `d0e9f715`); every run writes
the same figures to `gold.model_metrics` and `gold.challenger_metrics`.

## Model details

| | Champion | Challenger |
| --- | --- | --- |
| Type | WoE scorecard; feature weights = L2 logistic regression on the WoE columns (IRLS on Spark aggregates), wrong-sign features dropped | Explainable Boosting Machine (`interpret` 0.7.3), 10 pairwise interactions |
| Code | [`spark_jobs/common/gold.py`](../spark_jobs/common/gold.py), [`spark_jobs/gold_scoring.py`](../spark_jobs/gold_scoring.py) | [`ml/challenger_ebm.py`](../ml/challenger_ebm.py) |
| Output | Score, alert flag, top-3 reason codes per transaction (e.g. `hour=23`, `category_amount=shopping_net\|800-1000`) | Score per transaction; term importances in `gold.challenger_terms` |
| Versioning | Every published run is a Nessie tag `gold-<time>-<run_id>` (whole lakehouse snapshot); `run_id` on every scored row | Run history in `gold.challenger_metrics` |
| Status | **In production in the pipeline** | Benchmark only — not yet promoted |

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
hour × time since previous transaction. Promotion of the EBM is planned (export its lookup tables
so it is scored inside Spark with per-alert reason codes); until then the scorecard stays champion.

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

## Monitoring

- PSI per feature and per month (`gold.feature_drift`), dbt warning above 0.25.
- Quality gate on VALIDATION before any publication; blocked runs are kept in `model_metrics`
  with `published = false`, and the dashboard keeps showing the last published run.
- dbt reconciliation tests Bronze = Silver = Gold, freshness checks, contracts on dashboard tables.

## Limitations and caveats

- **Synthetic data.** Patterns are cleaner than real fraud; absolute numbers will not transfer.
- **TEST was looked at repeatedly** while the project evolved (feature and weighting changes were
  decided on VALIDATION first, then confirmed on TEST), so it is not a single-use holdout.
- **No label delay** is simulated: labels arrive with the transaction. Real chargebacks arrive days
  to weeks later.
- **Seasonality**: precision halves in December; a monthly retrain or a seasonal feature is needed.
- **Fairness**: false-positive rate differs about 3× across age groups without age as an input; this
  should be monitored and, for real use, reviewed with compliance.
- The challenger lacks per-alert reason codes until it is exported to lookup tables.
