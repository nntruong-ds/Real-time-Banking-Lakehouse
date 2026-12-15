"""Mốc thời gian của backtest theo tháng — dùng chung cho job Spark (spark_jobs/gold_backtest.py)
và challenger (ml/challenger_ebm.py) để hai mô hình được đo trên ĐÚNG cùng các fold."""

from datetime import datetime, timedelta

MONTHS = ["2020-07", "2020-08", "2020-09", "2020-10", "2020-11", "2020-12"]
LABEL_DELAY_DAYS = 7          # nhãn gian lận (chargeback) về trễ: chỉ học trên nhãn đã về
VALID_DAYS = 61               # 2 tháng ngay trước mốc học dùng để chọn ngưỡng


def fold_bounds(month: str, delay_days: int = LABEL_DELAY_DAYS, valid_days: int = VALID_DAYS):
    """(đầu tháng, mốc dữ liệu học, đầu validation, đầu tháng sau) cho tháng 'yyyy-MM'."""
    start = datetime.strptime(month + "-01", "%Y-%m-%d")
    nxt = (start + timedelta(days=32)).replace(day=1)
    train_end = start - timedelta(days=delay_days)
    return start, train_end, train_end - timedelta(days=valid_days), nxt
