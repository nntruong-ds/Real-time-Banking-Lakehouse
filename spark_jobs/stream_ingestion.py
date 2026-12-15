"""
Spark job streaming GỘP — MỘT query đọc Kafka MỘT lần; mỗi mẻ (foreachBatch) ghi cả Bronze,
DLQ (Iceberg + Kafka) và Silver. Thay cho cặp bronze-stream + silver-stream (2 JVM, mỗi tin
Kafka bị đọc và parse 4 lần): tiết kiệm ~2,5 GB RAM.

    Kafka ─► kiểm tra ─► mẻ (persist) ┬─► hợp lệ ─► MERGE Bronze (khóa: partition, offset)
                                      │          └► bỏ trùng, che PII ─► MERGE Silver (khóa: id)
                                      └─► lỗi ───► MERGE DLQ (khóa: partition, offset)
                                                 └► Kafka "dlq_transactions"

Exactly-once KHÔNG dựa vào lịch sử snapshot (thứ mà metadata Nessie không giữ, xem
iceberg_maintenance.py): mọi bảng ghi bằng MERGE ... WHEN NOT MATCHED THEN INSERT theo khóa tự
nhiên. Mẻ nào bị chạy lại — job chết giữa chừng, compaction chen vào, đổi qua lại với chế độ 2 job —
MERGE bỏ qua dòng đã có. Điều kiện MERGE kèm khoảng event_time của mẻ để Iceberg chỉ đọc
partition / file liên quan; MERGE chỉ có nhánh INSERT nên không ghi lại file cũ.

Silver bỏ trùng bằng MERGE thay cho state + watermark: không còn giữ state trong bộ nhớ và không
rơi bản ghi đến trễ hơn watermark. Kafka DLQ vẫn at-least-once như trước.

CHẤM ĐIỂM REALTIME (DS-3): nếu gold.model_registry có champion EBM, mỗi mẻ còn tính đặc trưng
theo thẻ cho các giao dịch mới — bằng ĐÚNG hàm card_features của job batch, trên lịch sử Silver
REALTIME_LOOKBACK_DAYS ngày của các thẻ có trong mẻ — chấm điểm bằng ĐÚNG bảng tra mà job gold
dùng, rồi MERGE vào lakehouse.gold.realtime_scores (điểm, xác suất, cảnh báo, lý do, độ trễ từ
lúc vào Kafka). Cùng hàm, cùng mô hình -> điểm realtime khớp điểm batch (kiểm tra: README).
Không có champion EBM -> bỏ qua bước này.

Chạy: service "stream" (container lakehouse-stream, profile realtime1) — CHỌN MỘT trong hai:
    docker compose --profile realtime up -d     # 2 job: bronze-stream + silver-stream
    docker compose --profile realtime1 up -d    # 1 job gộp (file này)
"""

import os
import time
from datetime import timedelta

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.champion import load_champion, score_with_ebm, with_probability
from common.gold import card_features
from common.pii import load_key
from common.streaming import (DLQ_TOPIC, KAFKA_BOOTSTRAP, SOURCE_TOPIC, TRIGGER, checkpoint,
                              read_validated_kafka, run_until_stopped)
from common.tables import (BRONZE_TABLE, DLQ_TABLE, SILVER_TABLE, create_tables, dedup_batch,
                           invalid_rows, to_silver, valid_rows)

OFFSET_KEY = ["kafka_partition", "kafka_offset"]
REALTIME_TABLE = "lakehouse.gold.realtime_scores"
# Lịch sử cần cho đặc trưng dài nhất (trung bình 30 ngày của thẻ) + 1 ngày dự phòng
LOOKBACK_DAYS = int(os.getenv("REALTIME_LOOKBACK_DAYS", "31"))
CHAMPION_REFRESH_SECS = int(os.getenv("CHAMPION_REFRESH_SECS", "300"))

CREATE_REALTIME = f"""
CREATE TABLE IF NOT EXISTS {REALTIME_TABLE} (
    transaction_id    STRING,
    card_token        STRING,
    event_time        TIMESTAMP,
    category          STRING,
    amount            DOUBLE,
    score             DOUBLE,
    fraud_probability DOUBLE,
    is_alert          BOOLEAN,
    reasons           ARRAY<STRING>,
    model_id          STRING,
    kafka_timestamp   TIMESTAMP  COMMENT 'Lúc producer gửi vào Kafka',
    scored_time       TIMESTAMP  COMMENT 'Lúc mẻ streaming chấm điểm xong (bắt đầu MERGE)'
)
USING iceberg
PARTITIONED BY (months(event_time))
"""
_champion = {"row": None, "loaded": 0.0}


def current_champion(spark):
    """Champion EBM, đọc lại model_registry tối đa mỗi CHAMPION_REFRESH_SECS giây (mô hình mới
    được thăng hạng sẽ được dùng trong vài phút, không cần khởi động lại job)."""
    if time.time() - _champion["loaded"] > CHAMPION_REFRESH_SECS:
        _champion["row"], _champion["loaded"] = load_champion(spark), time.time()
    return _champion["row"]


def score_realtime(spark, bronze, silver, lo, hi, champion) -> int:
    """Chấm điểm các giao dịch của mẻ bằng champion EBM, MERGE vào gold.realtime_scores."""
    ids = silver.select("transaction_id", "card_token")
    cards = ids.select("card_token").distinct()
    history = (spark.table(SILVER_TABLE)
               .where((F.col("event_time") >= F.lit(lo - timedelta(days=LOOKBACK_DAYS)))
                      & (F.col("event_time") <= F.lit(hi)))
               .join(F.broadcast(cards), "card_token"))
    sent = bronze.groupBy("transaction_id").agg(F.min("kafka_timestamp").alias("kafka_timestamp"))
    feats = card_features(history).join(ids.select("transaction_id"), "transaction_id")
    scored = with_probability(score_with_ebm(feats, champion["model_json"]), champion)
    out = (scored.join(sent, "transaction_id", "left")
           .select("transaction_id", "card_token", "event_time", "category", "amount", "score",
                   "fraud_probability",
                   (F.col("score") >= F.lit(champion["threshold"])).alias("is_alert"),
                   "reasons", F.lit(champion["model_id"]).alias("model_id"), "kafka_timestamp",
                   F.current_timestamp().alias("scored_time")))
    out.createOrReplaceTempView("batch_scores")
    spark.sql(merge_sql(REALTIME_TABLE, "batch_scores", ["transaction_id"], "event_time", lo, hi))
    return ids.count()


def prepare_batch(validated: DataFrame, key: bytes) -> tuple:
    """Một mẻ đã kiểm tra -> (bronze, dlq, silver). Cùng hàm với job batch và 2 job cũ."""
    bronze = valid_rows(validated)
    return bronze, invalid_rows(validated), to_silver(dedup_batch(bronze), key)


def merge_sql(target: str, view: str, keys: list, time_col: str = None, lo=None, hi=None) -> str:
    """MERGE chỉ chèn dòng chưa có theo `keys`; giới hạn bảng đích trong [lo, hi] của time_col."""
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    if time_col and lo is not None and hi is not None:
        cond += (f" AND t.{time_col} >= TIMESTAMP '{lo:%Y-%m-%d %H:%M:%S.%f}'"
                 f" AND t.{time_col} <= TIMESTAMP '{hi:%Y-%m-%d %H:%M:%S.%f}'")
    return f"MERGE INTO {target} t USING {view} s ON {cond} WHEN NOT MATCHED THEN INSERT *"


def dlq_messages(dlq: DataFrame) -> DataFrame:
    """Bản ghi lỗi -> tin Kafka (key, value) giống hệt job bronze cũ."""
    return dlq.select(F.col("transaction_id").alias("key"), F.to_json(F.struct(
        "error_reason",
        F.col("raw_value").alias("original_record"),
        "kafka_partition",
        "kafka_offset",
        F.date_format("ingest_time", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias("ingest_time"),
    )).alias("value"))


def make_batch_writer(key: bytes):
    def write_batch(batch: DataFrame, batch_id: int) -> None:
        # Mẻ của foreachBatch thuộc một SparkSession BẢN SAO: temp view và spark.sql phải dùng
        # đúng session đó (session gốc không thấy view "batch_*").
        spark = batch.sparkSession
        batch = batch.persist(StorageLevel.MEMORY_AND_DISK)     # Kafka đọc + parse đúng 1 lần
        try:
            bronze, dlq, silver = prepare_batch(batch, key)
            bounds = bronze.agg(F.min("event_time").alias("lo"),
                                F.max("event_time").alias("hi")).first()
            if bounds["lo"] is not None:
                bronze.createOrReplaceTempView("batch_bronze")
                spark.sql(merge_sql(BRONZE_TABLE, "batch_bronze", OFFSET_KEY,
                                    "event_time", bounds["lo"], bounds["hi"]))
                silver.createOrReplaceTempView("batch_silver")
                spark.sql(merge_sql(SILVER_TABLE, "batch_silver", ["transaction_id"],
                                    "event_time", bounds["lo"], bounds["hi"]))
                champion = current_champion(spark)
                if champion is not None:
                    score_realtime(spark, bronze, silver, bounds["lo"], bounds["hi"], champion)
            if dlq.limit(1).count():
                dlq.createOrReplaceTempView("batch_dlq")
                spark.sql(merge_sql(DLQ_TABLE, "batch_dlq", OFFSET_KEY))
                (dlq_messages(dlq).write.format("kafka")
                 .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                 .option("topic", DLQ_TOPIC).save())
        finally:
            batch.unpersist()
    return write_batch


def main():
    key = load_key()   # dừng ngay với thông báo rõ ràng nếu chưa tạo .env

    spark = SparkSession.builder.appName("stream_ingestion").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    create_tables(spark)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
    spark.sql(CREATE_REALTIME)
    print(f"[stream] Bang {BRONZE_TABLE}, {DLQ_TABLE}, {SILVER_TABLE} da san sang", flush=True)
    champion = current_champion(spark)
    print("[stream] Cham diem realtime: " + (
        f"champion EBM {champion['model_id'][:8]}, nguong {champion['threshold']:.3f}"
        if champion is not None else "chua co champion EBM -> bo qua"), flush=True)

    query = (read_validated_kafka(spark).writeStream
             .foreachBatch(make_batch_writer(key))
             .trigger(processingTime=TRIGGER)
             .option("checkpointLocation", checkpoint("lakehouse_stream"))
             .queryName("lakehouse")
             .start())

    print(f"[stream] Dang doc Kafka '{SOURCE_TOPIC}' -> MERGE {BRONZE_TABLE} | {DLQ_TABLE} | "
          f"{SILVER_TABLE} + Kafka '{DLQ_TOPIC}', moi {TRIGGER}. Bam Ctrl+C de dung.", flush=True)
    run_until_stopped([query], "stream")


if __name__ == "__main__":
    main()
