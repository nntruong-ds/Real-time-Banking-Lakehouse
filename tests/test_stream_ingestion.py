"""
Job streaming gộp (stream_ingestion.py): một mẻ cho ra đúng Bronze / DLQ / Silver như job batch
và 2 job cũ, MERGE chỉ chèn dòng chưa có theo khóa tự nhiên, tin Kafka DLQ giữ định dạng cũ.
(Phần MERGE thật vào Iceberg được kiểm tra trên môi trường có Nessie, xem README Nhật ký cải tiến.)
"""

import json
from datetime import datetime

import replay
from common.tables import BRONZE_COLS, DLQ_COLS, dedup_batch, invalid_rows, to_silver, valid_rows
from helpers import validated_from_events
from sample_data import make_rows
from stream_ingestion import dlq_messages, merge_sql, prepare_batch


def _events():
    events = [replay.row_to_event(r) for r in make_rows(120, seed=5)]
    events += events[:10]                                   # gửi trùng 10 bản ghi
    bad = dict(events[0], amount=-5.0, transaction_id="bad-1")
    return events + [bad]


def test_prepare_batch_matches_existing_path(spark, key):
    validated = validated_from_events(spark, _events())
    bronze, dlq, silver = prepare_batch(validated, key)
    assert bronze.columns == BRONZE_COLS and dlq.columns == DLQ_COLS
    assert bronze.count() == valid_rows(validated).count() == 130    # Bronze giữ cả bản trùng
    assert dlq.count() == invalid_rows(validated).count() == 1
    want = to_silver(dedup_batch(valid_rows(validated)), key).drop("silver_time", "ingest_time")
    assert silver.count() == 120                                     # Silver đã bỏ trùng
    assert sorted(silver.drop("silver_time", "ingest_time").collect()) == sorted(want.collect())


def test_merge_sql_insert_only_with_time_bounds():
    lo, hi = datetime(2020, 7, 1, 0, 0, 1), datetime(2020, 7, 1, 23, 59, 59, 500000)
    sql = merge_sql("lakehouse.silver.transactions", "v", ["transaction_id"], "event_time", lo, hi)
    assert sql == ("MERGE INTO lakehouse.silver.transactions t USING v s ON "
                   "t.transaction_id = s.transaction_id"
                   " AND t.event_time >= TIMESTAMP '2020-07-01 00:00:01.000000'"
                   " AND t.event_time <= TIMESTAMP '2020-07-01 23:59:59.500000'"
                   " WHEN NOT MATCHED THEN INSERT *")
    assert "WHEN MATCHED" not in sql                    # không bao giờ sửa / ghi lại dòng cũ
    dlq = merge_sql("lakehouse.bronze.dlq", "d", ["kafka_partition", "kafka_offset"])
    assert "t.kafka_partition = s.kafka_partition AND t.kafka_offset = s.kafka_offset" in dlq
    assert "TIMESTAMP" not in dlq


def test_dlq_message_format(spark, key):
    _, dlq, _ = prepare_batch(validated_from_events(spark, _events()), key)
    msg = dlq_messages(dlq).first()
    assert msg.key == "bad-1"
    body = json.loads(msg.value)
    assert body["error_reason"] == "non_positive_amount"
    assert set(body) == {"error_reason", "original_record", "kafka_partition", "kafka_offset",
                         "ingest_time"}
