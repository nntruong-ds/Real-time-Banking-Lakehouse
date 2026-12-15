"""
Mô hình champion (EBM đã qua luật thăng hạng, ml/challenger_ebm.py) dùng chung cho job batch
(gold_scoring.py) và job stream (stream_ingestion.py): CÙNG một bảng tra, CÙNG một hàm chấm
điểm, CÙNG một hàm đặc trưng (common/gold.card_features) -> điểm realtime khớp điểm batch.
"""

from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.ebm_scoring import EbmModel

REGISTRY_TABLE = "lakehouse.gold.model_registry"
# Đặc trưng thô mà EBM dùng (xem ml/challenger_ebm.py FEATURES); đều có sẵn sau card_features()
EBM_INPUTS = ["amount", "category", "hour_of_day", "distance_km", "txn_count_1h", "txn_count_24h",
              "amount_sum_24h", "card_avg_amount_30d", "amount_ratio_30d", "secs_since_prev"]

# Điểm realtime do job stream ghi. Định nghĩa ở đây (DS-4) để job gold cũng tạo bảng rỗng:
# dbt đọc bảng này (fct_realtime_monitoring) kể cả khi chưa bật luồng realtime.
REALTIME_TABLE = "lakehouse.gold.realtime_scores"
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


def load_champion(spark):
    """Dòng mới nhất có status = 'champion' trong gold.model_registry (EBM đã qua luật thăng hạng
    của ml/challenger_ebm.py), hoặc None -> dùng scorecard."""
    if not spark.catalog.tableExists(REGISTRY_TABLE):
        return None
    return (spark.table(REGISTRY_TABLE).where("status = 'champion'")
            .orderBy(F.desc("created_at")).first())


def score_with_ebm(df, model_json: str):
    """Thay cột score / reasons bằng điểm EBM chấm từ bảng tra (Python thuần, không cần numpy).
    Python UDF chậm hơn biểu thức Spark nhưng chỉ một lần quét (~1-2 phút cho 1,85 triệu dòng)."""
    model = EbmModel.from_json(model_json)
    out = T.StructType([T.StructField("score", T.DoubleType()),
                        T.StructField("reasons", T.ArrayType(T.StringType()))])

    @F.udf(out)
    def ebm(row):
        score, reasons = model.score_and_reasons(row.asDict())
        return score, reasons

    return (df.withColumn("_ebm", ebm(F.struct(*EBM_INPUTS)))
            .withColumn("score", F.col("_ebm.score"))
            .withColumn("reasons", F.col("_ebm.reasons"))
            .drop("_ebm"))


def with_probability(df, champion):
    """Thêm cột fraud_probability (Platt, hệ số trong model_registry); NULL nếu chưa có."""
    row = champion.asDict() if champion is not None else {}
    if row.get("calib_a") is None:
        return df.withColumn("fraud_probability", F.lit(None).cast("double"))
    return df.withColumn("fraud_probability", F.lit(1.0) / (F.lit(1.0) + F.exp(
        -(F.lit(row["calib_a"]) * F.col("score") + F.lit(row["calib_b"])))))
