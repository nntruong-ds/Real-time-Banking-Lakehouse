"""Dòng log tiến độ của job streaming: in đủ độ trễ mẻ, Kafka còn dồn, bản ghi bị watermark loại."""

from common.streaming import describe_progress


def test_describe_progress_full():
    p = {"batchId": 7, "numInputRows": 3210,
         "durationMs": {"triggerExecution": 4200},
         "sources": [{"metrics": {"maxOffsetsBehindLatest": "1500",
                                  "avgOffsetsBehindLatest": "500.0"}}],
         "stateOperators": [{"numRowsDroppedByWatermark": 3}]}
    assert describe_progress(p) == ("doc 3,210 ban ghi tu Kafka, xu ly 4.2 giay, "
                                    "Kafka con 1,500 tin chua doc, "
                                    "BO 3 ban ghi den tre hon watermark")


def test_describe_progress_minimal():
    # mẻ không có state (job Bronze) và nguồn chưa báo metrics -> chỉ in phần có
    p = {"batchId": 0, "numInputRows": 0, "sources": [{}], "stateOperators": []}
    assert describe_progress(p) == "doc 0 ban ghi tu Kafka"
