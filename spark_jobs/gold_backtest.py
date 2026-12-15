"""
Spark job Backtest — đánh giá scorecard theo TỪNG THÁNG như thể chạy thật mỗi tháng, thay vì một
mốc thời gian duy nhất.

    với mỗi tháng M trong BACKTEST_MONTHS (mặc định 2020-07 .. 2020-12):
        nhãn về trễ LABEL_DELAY_DAYS ngày -> chỉ học trên giao dịch trước (đầu tháng M − 7 ngày)
        │  học scorecard trên phần trước 2 tháng cuối, chọn tỷ lệ cảnh báo (F1) trên 2 tháng cuối
        │  học lại trên toàn bộ dữ liệu đến mốc, ngưỡng = phân vị điểm ở tỷ lệ đã chọn
        ▼
        đo trên tháng M: precision / recall / AP + khoảng tin cậy 95% (bootstrap theo khối thẻ)
        ▼
    lakehouse.gold.backtest_metrics     mỗi lần chạy: một dòng / tháng / mô hình

Vì sao: một con số TEST duy nhất không cho biết mô hình ổn định đến đâu (tháng 12 khác hẳn các
tháng khác), cũng không có sai số. Backtest cho cả hai, và là căn cứ của luật thăng hạng
champion / challenger (ml/challenger_ebm.py ghi dòng model = 'ebm' vào cùng bảng).

Chạy:   docker compose --profile jobs run --rm backtest      (~10 phút)
"""

import os
import sys
import time
import uuid
from datetime import datetime, timezone

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common.gold import (ALERT_RATES, add_bins, apply_scorecard, card_features, card_level_metrics,
                         choose_threshold, evaluate, fit_feature_weights, thresholds_for_rates,
                         train_scorecard, woe_columns)
from common.tables import SILVER_TABLE

sys.path.insert(0, os.getenv("ML_DIR", "/opt/app/ml"))
from backtest_folds import LABEL_DELAY_DAYS, MONTHS, fold_bounds  # noqa: E402
from metrics import average_precision, bootstrap_ap_ci  # noqa: E402

BACKTEST_TABLE = "lakehouse.gold.backtest_metrics"
N_BOOT = int(os.getenv("N_BOOT", "200"))


def log(msg: str) -> None:
    print(f"[backtest] {msg}", flush=True)


def learn(df):
    rows = train_scorecard(df).collect()
    return rows, fit_feature_weights(woe_columns(df, rows))


def main():
    started, run_id = time.time(), str(uuid.uuid4())
    spark = SparkSession.builder.appName("gold_backtest").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    feats = add_bins(card_features(spark.table(SILVER_TABLE))).persist(StorageLevel.DISK_ONLY)
    log(f"{feats.count():,} giao dich; {len(MONTHS)} thang; nhan ve tre {LABEL_DELAY_DAYS} ngay")

    out = []
    for month in MONTHS:
        start, train_end, valid_start, nxt = fold_bounds(month)
        ts = F.col("event_time")
        part = (feats.where(ts < F.lit(nxt))
                .withColumn("split",
                            F.when(ts < F.lit(valid_start), "fit")
                             .when(ts < F.lit(train_end), "valid")
                             .when(ts >= F.lit(start), "month")
                             .otherwise("gap")))     # 7 ngày nhãn chưa về: không học/đo
        # 1. chọn tỷ lệ cảnh báo trên validation (mô hình học trên phần trước đó)
        rows_v, w_v = learn(part.where("split = 'fit'"))
        sv = apply_scorecard(part.where("split IN ('fit', 'valid')"), rows_v, w_v)
        rate = choose_threshold([m for m in evaluate(sv, thresholds_for_rates(
            sv.where("split = 'fit'"), ALERT_RATES)) if m["split"] == "valid"],
            "valid")["target_alert_rate"]
        # 2. học lại trên toàn bộ dữ liệu đến mốc, đo trên tháng M
        hist = part.where("split IN ('fit', 'valid')").withColumn("split", F.lit("train"))
        rows, w = learn(hist)
        scored = apply_scorecard(hist.unionByName(part.where("split = 'month'")), rows, w)
        thr = thresholds_for_rates(scored.where("split = 'train'"), [rate])
        m = next(x for x in evaluate(scored, thr) if x["split"] == "month")
        alerted = scored.where("split = 'month'").withColumn(
            "is_alert", F.col("score") >= F.lit(thr[0][1]))
        card = card_level_metrics(alerted).get("month", {})
        pts = alerted.select("card_token", "score", "is_fraud").collect()
        cards = [r["card_token"] for r in pts]
        scores = [float(r["score"]) for r in pts]
        labels = [int(r["is_fraud"]) for r in pts]
        ap = average_precision(scores, labels)
        lo, hi = bootstrap_ap_ci(cards, scores, labels, N_BOOT)
        log(f"{month}: hoc den {train_end:%Y-%m-%d}, ty le {rate:.2%} | {m['n']:,} gd, "
            f"{m['tp'] + m['fn']:,} gian lan | P {m['precision']:.3f} R {m['recall']:.3f} | "
            f"AP {ap:.3f} [{lo:.3f}, {hi:.3f}] | the bat duoc {card.get('card_recall', 0):.1%}")
        out.append((run_id, month, train_end, rate, m["n"], m["tp"] + m["fn"], m["alerts"],
                    m["precision"], m["recall"], ap, lo, hi, card.get("card_recall")))

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    df = spark.createDataFrame(
        [(r[0], now, "scorecard") + r[1:] for r in out],
        "run_id string, run_time timestamp, model string, month string, train_end timestamp, "
        "alert_rate double, n long, frauds long, alerts long, precision double, recall double, "
        "average_precision double, ap_ci_low double, ap_ci_high double, card_recall double")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {BACKTEST_TABLE.rsplit('.', 1)[0]}")
    if spark.catalog.tableExists(BACKTEST_TABLE):
        df.writeTo(BACKTEST_TABLE).append()
    else:
        df.writeTo(BACKTEST_TABLE).using("iceberg").create()
    aps = [r[9] for r in out]
    log(f"AP theo thang: trung binh {sum(aps) / len(aps):.3f}, thap nhat {min(aps):.3f} "
        f"({out[aps.index(min(aps))][1]}). Da ghi {BACKTEST_TABLE} (run_id {run_id[:8]}). "
        f"Xong sau {time.time() - started:,.0f} giay.")
    feats.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
