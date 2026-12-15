# Case study: catching card fraud early, and measuring it honestly

**Question.** Card transactions arrive in real time. About 0.4% are fraud. A fraud analyst can
review a handful of alerts per day. Which transactions should they look at, and why?

**Answer in one line.** An Explainable Boosting Machine (EBM), scored in Spark on both the batch and
the streaming path, flags ~8 transactions per day with **98.6% precision**. It detects **97% of
compromised cards** and limits losses to **8.2% of fraud dollars** on six unseen months. Every alert
carries reason codes an analyst can read.

Data: [Sparkov](https://www.kaggle.com/datasets/kartik2112/fraud-detection), simulated US card
transactions (1.85 M, 2019–2020). TEST = 2020-06-21 → 2020-12-31: 555,719 transactions,
2,145 frauds on 218 cards, never used for any choice. Full protocol in the
[model card](../docs/model_card.md). Every figure here is regenerated from the lakehouse tables by
[`ml/reports.py`](../ml/reports.py) (`make reports`).

## 1. Choosing the model: a monthly backtest, not one test number

![Monthly backtest](figures/backtest_ap.png)

One TEST score hides two things: how stable a model is, and how uncertain the number is. Each
month July–December is therefore re-run as if it were live. The model is retrained on data
available a week earlier (labels arrive late), and AP is reported with a 95% confidence interval
from a bootstrap that resamples whole cards.

The promotion rule was written **before** the comparison. The EBM must beat the WoE scorecard in at
least 5 of 6 months, by at least 0.02 mean AP, and pass the validation quality gate. Its exported
lookup tables must also reproduce the library's scores. The EBM won 6 of 6 months, **0.951 vs 0.846
mean AP**, with scores matching to 2 × 10⁻¹⁴. LightGBM, kept as a black-box ceiling, reached the
same AP (0.950), so choosing the interpretable model cost nothing.

## 2. The operating point

![Precision–recall on TEST](figures/pr_curve.png)

The threshold is chosen on a validation window (2020-04-21 → 06-21), never on TEST. At that point
the EBM raises 1,619 alerts in six months, about 8 per day; 23 of them are false.

## 3. Error analysis: transaction recall understates protection

![Outcome of every fraud transaction](figures/fraud_outcomes.png)

Transaction recall is 74%, which looks weak. A bank, however, blocks a card at the first confirmed
alert, so fraud *after* that alert costs nothing. Splitting every TEST fraud by when it happened
relative to its card's first alert ([details](error_analysis.md)):

- **90.6%** of fraud transactions are either alerted or fall on a card that was already flagged.
- The real losses are **202 transactions (8.2% of fraud dollars)**: 185 happened before the card's
  first alert, and 17 were on cards never flagged.

The costly misses look like ordinary spending. Compared with alerted frauds (medians), they:

| | Alerted fraud | Costly miss |
| --- | --- | --- |
| Amount | $629 | $324 |
| Card transactions in the previous 24 h | 4 | 2 |
| Hour of day | 22:00 | 12:00 |

- They cluster in low-ticket, daytime categories: `personal_care` (30% miss rate), `grocery_net`
  (24%), `food_dining` (20%).
- In 162 of the 202, *amount* was already the strongest signal but not strong enough.
- The next feature to try is novelty for the card (first purchase in a category or at a merchant),
  not more amount features.

## 4. Drift: December is different

![PSI by month](figures/psi_heatmap.png)

Feature distributions are stable until December, when transaction counts and 24-hour spend shift
sharply: PSI 0.61 and 0.36, both above the 0.25 warning level that dbt raises. The scorecard's
precision halves that month even when retrained monthly. The EBM holds precision (0.978), but its
December recall (0.698) is its weakest month, so this is where monitoring matters.

## 5. Probabilities a reviewer can trust

![Calibration](figures/calibration.png)

Scores are log-odds, not probabilities. A Platt correction fitted on the validation window gives
every transaction a `fraud_probability`. On TEST the expected calibration error falls from 0.0003
to 0.0001.

## 6. Same model, same answer, in real time

- The streaming job recomputes the card features with the **same function** and scores them with
  the **same lookup tables** as the batch job. Replaying 20,000 TEST transactions through Kafka gave
  **20,000 / 20,000 identical scores**, alert decisions and reason codes.
- Kafka-to-score latency is p50 14–17 s and p95 32–33 s across runs, mostly the 15-second
  micro-batch trigger.
- A dbt test now fails the build if the stream and the batch ever disagree for the same model.
- The dbt mart `fct_realtime_monitoring` joins live scores back to labels once they mature (7 days).
  On the 8 replayed days: 51 alerts, precision 0.961, recall 0.72. Probabilities predicted 73 frauds
  against 68 observed, a live check that calibration still holds.

## Decisions and trade-offs

- **F1 threshold, not cost-optimal.** At an assumed $10 per review, alerting 0.75% of transactions
  instead of 0.5% would cut expected cost by about three quarters, but it doubles the review queue
  to ~16 per day. Analyst capacity decides this, so the default stays conservative and
  `THRESHOLD_RULE=cost` is one flag away.
- **Interpretable over black box.** The EBM matches LightGBM's AP and gives exact, additive reason
  codes without a separate explainer.
- **Production model trained to 2020-04-21.** The validation window is held out so that the
  threshold and the calibration belong to exactly the model that serves. The cost is two months of
  the newest data.

## Limitations

- **Simulated data.** Fraud patterns are cleaner than in real banking, so absolute numbers will
  not transfer. The evidence that does transfer is the *protocol*: time split, backtest with label
  delay, a pre-registered rule, and a parity test.
- **TEST was viewed several times** while the project evolved. The monthly backtest, with its
  confidence intervals, is the main evidence.
- **Unequal error rates by age.** False-positive rates still differ by age group (about 2.5×)
  without age as an input; see the model card.

## Reproduce

```bash
make backtest        # scorecard, 6 monthly folds (~10 min)
make challenger      # EBM + LightGBM, EBM backtest, promotion rule (~16 min)
make gold            # score with the champion
make reports         # regenerate everything on this page (~1 min)
```
