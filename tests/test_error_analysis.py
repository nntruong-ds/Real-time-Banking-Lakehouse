"""Phân tích gian lận lọt (ml/error_analysis.py): xếp nhóm từng giao dịch gian lận theo thời điểm
cảnh báo đúng đầu tiên của thẻ, khớp định nghĩa tiền mất của card_metrics."""

import pytest

from error_analysis import (amount_band, escape_by, fraud_status, reason_term, summarize)
from metrics import card_metrics


CARDS = ["A", "A", "A", "A", "B", "B", "C"]
TIMES = [1, 2, 3, 4, 1, 2, 5]
LABELS = [1, 1, 0, 1, 1, 0, 0]
ALERTS = [False, True, True, False, False, True, False]
AMOUNTS = [100.0, 50.0, 10.0, 30.0, 70.0, 5.0, 1.0]


def test_fraud_status_groups():
    # A: gian lận lúc 1 bị lọt TRƯỚC cảnh báo đúng (lúc 2), lúc 4 lọt SAU khi thẻ đã bị cảnh báo
    # B: cảnh báo lúc 2 rơi vào giao dịch thường -> thẻ chưa từng bị phát hiện
    assert fraud_status(CARDS, TIMES, LABELS, ALERTS) == [
        "before_card_alert", "caught", None, "after_card_alert", "card_never_alerted", None, None]


def test_summary_lost_amount_matches_card_metrics():
    s = {r[0]: r for r in summarize(fraud_status(CARDS, TIMES, LABELS, ALERTS), AMOUNTS)}
    assert s["caught"][1] == 1 and s["after_card_alert"][3] == 30.0
    lost = s["before_card_alert"][3] + s["card_never_alerted"][3]
    total = sum(r[3] for r in s.values())
    assert lost == 170.0 and total == 250.0
    card = card_metrics(CARDS, TIMES, AMOUNTS, LABELS, ALERTS)
    assert card["fraud_amount_lost_pct"] == pytest.approx(100 * lost / total)   # card_metrics: %


def test_amount_band_edges():
    assert [amount_band(a) for a in (0, 19.99, 20, 299, 300, 999.9, 1000, 5000)] == [
        "<20", "<20", "20-50", "100-300", "300-1000", "300-1000", ">=1000", ">=1000"]


def test_escape_by_counts_only_costly_misses():
    st = fraud_status(CARDS, TIMES, LABELS, ALERTS)
    rows = escape_by(["x", "x", "y", "x", "y", "y", "z"], st)
    # x: 3 gian lận (1 lọt trước cảnh báo, 1 bắt được, 1 lọt sau khi khóa thẻ) -> 1 lọt mất tiền
    assert rows == [("y", 1, 1, 1.0), ("x", 3, 1, pytest.approx(1 / 3))]


def test_reason_term_strips_ranges():
    assert reason_term("amount=923-941") == "amount"
    assert reason_term("amount=>=1000 & category=grocery_pos") == "amount & category"
    assert reason_term("secs_since_prev=missing") == "secs_since_prev"
