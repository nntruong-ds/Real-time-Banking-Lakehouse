"""Mốc thời gian của từng tháng backtest: nhãn về trễ 7 ngày, 2 tháng validation ngay trước."""

from datetime import datetime

from backtest_folds import fold_bounds


def test_fold_bounds_label_delay_and_validation():
    start, train_end, valid_start, nxt = fold_bounds("2020-12", delay_days=7, valid_days=61)
    assert start == datetime(2020, 12, 1) and nxt == datetime(2021, 1, 1)
    assert train_end == datetime(2020, 11, 24)            # chỉ học trên nhãn đã về
    assert valid_start == datetime(2020, 9, 24)
    assert fold_bounds("2020-07")[3] == datetime(2020, 8, 1)
