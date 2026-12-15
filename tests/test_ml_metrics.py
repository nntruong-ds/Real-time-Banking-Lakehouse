"""Thước đo Python thuần của challenger (ml/metrics.py) khớp định nghĩa của job gold (Spark)."""

import pytest

from metrics import average_precision, prf_at, threshold_for_rate


def test_average_precision_matches_gold_definition():
    # cùng ví dụ với test_evaluate_and_auc (tests/test_gold.py) cho bản Spark
    assert average_precision([3.0, 2.0, 1.0, 0.0], [1, 0, 1, 0]) == pytest.approx((1 + 2 / 3) / 2)
    assert average_precision([9.0, 1.0], [1, 0]) == pytest.approx(1.0)
    assert average_precision([5.0, 5.0], [1, 0]) == pytest.approx(0.5)      # cùng điểm = một mức
    assert average_precision([1.0, 2.0], [0, 0]) is None


def test_threshold_for_rate_and_prf():
    train = [float(i) for i in range(100)]             # 0..99
    thr = threshold_for_rate(train, 0.05)
    assert thr == 95.0 and sum(s >= thr for s in train) == 5
    m = prf_at([9.0, 8.0, 1.0, 0.5], [1, 0, 1, 0], threshold=5.0)
    assert (m["alerts"], m["tp"], m["precision"], m["recall"]) == (2, 1, 0.5, 0.5)


def test_same_budget_and_same_recall():
    from metrics import false_alerts_to_reach, prf_top_n
    scores = [9.0, 8.0, 7.0, 6.0, 5.0]
    labels = [1, 0, 1, 0, 1]
    m = prf_top_n(scores, labels, 2)
    assert (m["tp"], m["precision"], m["recall"]) == (1, 0.5, pytest.approx(1 / 3))
    assert false_alerts_to_reach(scores, labels, 2) == 1      # cần đi qua 1 cảnh báo sai
    assert false_alerts_to_reach(scores, labels, 3) == 2
    assert false_alerts_to_reach(scores, labels, 4) is None   # chỉ có 3 vụ


def test_card_metrics_matches_spark_definition():
    # cùng dữ liệu với test_card_level_metrics (tests/test_gold.py)
    from metrics import card_metrics
    rows = [("A", 0, 100.0, 1, False), ("A", 1, 100.0, 1, False), ("A", 2, 100.0, 1, True),
            ("A", 3, 100.0, 1, False), ("B", 0, 50.0, 1, True), ("C", 0, 250.0, 1, False),
            ("D", 0, 999.0, 0, True)]
    m = card_metrics(*zip(*rows))
    assert m["cards"] == 3 and m["card_recall"] == pytest.approx(2 / 3)
    assert m["frauds_before_alert_median"] == 0             # trung vị (cận dưới) của {0, 2}
    assert m["fraud_amount_lost_pct"] == pytest.approx(100 * 450 / 700)


def test_bootstrap_ap_ci_card_blocks():
    from metrics import average_precision, bootstrap_ap_ci
    # 40 thẻ: thẻ chẵn có 1 gian lận điểm cao, thẻ lẻ chỉ có giao dịch thường
    cards, scores, labels = [], [], []
    for c in range(40):
        for j in range(5):
            cards.append(c)
            fraud = c % 2 == 0 and j == 0
            labels.append(1 if fraud else 0)
            scores.append((10.0 if fraud else 1.0) + (j * 0.01 if not fraud else 0) + c * 1e-3)
    lo, hi = bootstrap_ap_ci(cards, scores, labels, n_boot=50)
    point = average_precision(scores, labels)
    assert lo <= point <= hi and 0.0 <= lo <= hi <= 1.0
    # cùng seed -> cùng kết quả (tái lập được)
    assert bootstrap_ap_ci(cards, scores, labels, n_boot=50) == (lo, hi)


def test_platt_brier_ece():
    from metrics import brier, calibration_table, ece, fit_platt, sigmoid
    import random
    rng = random.Random(1)
    # dữ liệu thật sự theo P = sigmoid(2*s - 3): Platt phải tìm lại gần (2, -3)
    scores = [rng.uniform(-2, 4) for _ in range(4000)]
    labels = [1 if rng.random() < sigmoid(2 * s - 3) else 0 for s in scores]
    a, b = fit_platt(scores, labels)
    assert a == pytest.approx(2, abs=0.3) and b == pytest.approx(-3, abs=0.4)
    good = [sigmoid(a * s + b) for s in scores]
    bad = [sigmoid(s) for s in scores]                     # điểm thô coi như xác suất: lệch
    assert brier(good, labels) < brier(bad, labels)
    assert ece(good, labels) < 0.05 < ece(bad, labels)
    assert sum(r[1] for r in calibration_table(good, labels)) == len(labels)
