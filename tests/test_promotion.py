"""Luật thăng hạng champion / challenger (ml/promotion.py): cả hai nhánh, mọi lý do từ chối."""

from promotion import promotion_decision

MONTHS = ["2020-07", "2020-08", "2020-09", "2020-10", "2020-11", "2020-12"]
SCORECARD = dict(zip(MONTHS, [0.818, 0.875, 0.893, 0.862, 0.851, 0.778]))
EBM = dict(zip(MONTHS, [0.941, 0.956, 0.965, 0.959, 0.962, 0.921]))


def test_ebm_beats_scorecard_promoted():
    ok, why, wins, gain = promotion_decision(SCORECARD, EBM, 2e-14, 0.987, 0.793)
    assert ok and why == [] and wins == 6 and abs(gain - 0.105) < 0.001


def test_each_condition_can_block():
    assert "lech interpret" in promotion_decision(SCORECARD, EBM, 1e-6, 0.9, 0.9)[1][0]
    assert "cong chat luong" in promotion_decision(SCORECARD, EBM, 0.0, 0.4, 0.9)[1][0]
    small = {m: v + 0.01 for m, v in SCORECARD.items()}          # thắng 6/6 nhưng chỉ +0,01
    assert "AP trung binh chi hon" in promotion_decision(SCORECARD, small, 0.0, 0.9, 0.9)[1][0]
    mixed = dict(SCORECARD, **{"2020-07": 0.5, "2020-08": 0.5})  # chỉ thắng 4/6
    mixed = {m: (v + 0.2 if v > 0.6 else v) for m, v in mixed.items()}
    assert any("thang 4/6" in r for r in promotion_decision(SCORECARD, mixed, 0.0, 0.9, 0.9)[1])
    assert not promotion_decision(SCORECARD, {}, 0.0, 0.9, 0.9)[0]  # chưa có backtest


def test_refresh_against_current_champion_is_non_inferiority():
    retrained = {m: v - 0.002 for m, v in EBM.items()}          # kém rất nhẹ ở mọi tháng
    ok, why, wins, _ = promotion_decision(EBM, retrained, 0.0, 0.98, 0.8, refresh=True)
    assert not ok and any("thang 0/6" in r for r in why)          # thua cả 6 tháng: không thay
    half = {m: v + (0.003 if i % 2 else -0.002) for i, (m, v) in enumerate(EBM.items())}
    ok, why, wins, gain = promotion_decision(EBM, half, 0.0, 0.98, 0.8, refresh=True)
    assert ok and wins == 3 and gain > -0.005                     # ngang ngửa: thay được
    worse = {m: v - 0.02 if i % 2 else v + 0.001 for i, (m, v) in enumerate(EBM.items())}
    ok, why, _, _ = promotion_decision(EBM, worse, 0.0, 0.98, 0.8, refresh=True)
    assert not ok and any("kem champion" in r for r in why)
