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
