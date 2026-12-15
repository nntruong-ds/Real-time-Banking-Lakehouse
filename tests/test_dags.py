"""
Kiểm tra các DAG Airflow nạp được, đúng thứ tự task, đúng 18 tháng backfill.

Chỉ chạy khi máy có cài Airflow (CI cài riêng ở job "airflow"); không có thì tự bỏ qua.
"""

from pathlib import Path

import pytest

# Không dùng "airflow": thư mục airflow/ của dự án trùng tên gói nên import đó luôn "thành công"
pytest.importorskip("airflow.providers.docker")

DAGS = Path(__file__).resolve().parent.parent / "airflow" / "dags"


def _is_v2() -> bool:
    import airflow
    return airflow.__version__.startswith("2.")


def test_dags_import_and_structure(monkeypatch):
    monkeypatch.setenv("HOST_PROJECT_DIR", "/home/user/project")
    try:                                        # Airflow 3
        from airflow.dag_processing.dagbag import DagBag
    except ImportError:                         # Airflow 2
        from airflow.models.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS), include_examples=False) if _is_v2() else \
        DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    assert set(bag.dags) == {"lakehouse_daily", "lakehouse_backfill", "lakehouse_maintenance",
                             "lakehouse_model_review"}
    review = bag.dags["lakehouse_model_review"]
    assert review.get_task("challenger").upstream_task_ids == {"backtest_scorecard"}
    assert {m["Target"] for m in review.get_task("backtest_scorecard").mounts} >= {"/opt/app/ml"}

    daily = bag.dags["lakehouse_daily"]
    assert daily.get_task("dbt_build").upstream_task_ids == {"gold_scoring"}
    assert daily.get_task("dbt_freshness").upstream_task_ids == {"dbt_build"}
    gold = daily.get_task("gold_scoring")
    assert gold.network_mode == "lakehouse" and gold.mount_tmp_dir is False
    assert {m["Source"] for m in gold.mounts} == {
        "/home/user/project/spark_jobs", "/home/user/project/docker/spark/spark-defaults.conf"}

    backfill = bag.dags["lakehouse_backfill"].get_task("backfill_month")
    commands = backfill.expand_input.value["command"]
    assert len(commands) == 18
    assert commands[0].endswith("--month 2019-01") and commands[-1].endswith("--month 2020-06")

    # Bảo trì: dừng stream -> compaction -> bật lại (luôn chạy) -> Nessie GC (chỉ khi compaction ổn)
    maint = bag.dags["lakehouse_maintenance"]
    assert maint.get_task("compact_tables").upstream_task_ids == {"pause_streams"}
    resume = maint.get_task("resume_streams")
    assert resume.upstream_task_ids == {"compact_tables"}
    assert getattr(resume.trigger_rule, "value", resume.trigger_rule) == "all_done"
    assert maint.get_task("nessie_gc").upstream_task_ids == {"resume_streams", "compact_tables"}
    assert "--default-cutoff" in maint.get_task("nessie_gc").command


def test_spark_tasks_share_one_pool(monkeypatch):
    """Mọi task Spark (daily, backfill, bảo trì) xếp hàng qua cùng một pool."""
    monkeypatch.setenv("HOST_PROJECT_DIR", "/home/user/project")
    monkeypatch.setenv("LAKEHOUSE_SPARK_POOL", "lakehouse_spark")
    mod = _load_dag_module()
    assert mod.spark_kwargs()["pool"] == "lakehouse_spark"
    assert mod.spark_job("x", "gold_scoring.py").pool == "lakehouse_spark"


def test_unfinished_batches_parses_checkpoint_report(monkeypatch):
    monkeypatch.setenv("HOST_PROJECT_DIR", "/home/user/project")
    mod = _load_dag_module()
    report = ("bronze_transactions 41 41\n"     # mẻ 41 đã hoàn thành
              "bronze_dlq_iceberg 41 40\n"      # mẻ 41 lên kế hoạch nhưng chưa xong -> dở
              "bronze_dlq_kafka -1 -1\n"        # chưa từng chạy
              "silver_from_kafka 7 6\n")
    assert mod.unfinished_batches(report) == {"bronze_dlq_iceberg": 41, "silver_from_kafka": 7}
    assert mod.unfinished_batches("") == {}
    # mọi checkpoint được kiểm tra đều thuộc một container streaming
    assert {cp for cps in mod.STREAMS.values() for cp in cps} == {
        "bronze_transactions", "bronze_dlq_iceberg", "bronze_dlq_kafka", "silver_from_kafka",
        "lakehouse_stream"}


def _load_dag_module():
    import importlib.util
    spec = importlib.util.spec_from_file_location("lakehouse_dags_under_test",
                                                  DAGS / "lakehouse_dags.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _FakeContainer:
    def __init__(self, name, status, log):
        self.name, self.status, self.log = name, status, log
        self.attrs = {"Mounts": [{"Destination": "/opt/spark/checkpoints", "Name": "cp-vol"}]}

    def stop(self, timeout=None):
        self.log.append(("stop", self.name))
        self.status = "exited"

    def start(self):
        self.log.append(("start", self.name))
        self.status = "running"


class _FakeTI:
    def __init__(self):
        self.xcom = {}

    def xcom_push(self, key, value):
        self.xcom[key] = value

    def xcom_pull(self, task_ids, key):
        return self.xcom.get(key)


def test_pause_finishes_unfinished_batch_then_resume(monkeypatch):
    """Silver bị dừng giữa mẻ 7 -> bật lại cho xong mẻ 7, dừng lại, rồi mới cho bảo trì.
    Bronze đang tắt sẵn từ trước -> không bị bật lên lúc resume."""
    monkeypatch.setenv("HOST_PROJECT_DIR", "/home/user/project")
    mod = _load_dag_module()
    log, ti = [], _FakeTI()
    containers = {"bronze-stream": _FakeContainer("bronze-stream", "exited", log),
                  "silver-stream": _FakeContainer("silver-stream", "running", log)}

    class Client:
        class containers:
            @staticmethod
            def get(name):
                return containers[name]

    checks = iter([{"silver_from_kafka": 7},     # sau khi dừng: mẻ 7 dở
                   {},                           # đã bật lại: mẻ 7 xong
                   {}])                          # kiểm lần cuối: sạch
    monkeypatch.setattr(mod, "_docker", lambda: Client)
    monkeypatch.setattr(mod, "_check_checkpoints", lambda client, volume: next(checks))
    monkeypatch.setattr(mod, "get_current_context", lambda: {"ti": ti})
    monkeypatch.setattr("time.sleep", lambda s: None)

    assert mod.pause_streams.function() == ["silver-stream"]
    assert log == [("stop", "silver-stream"), ("start", "silver-stream"), ("stop", "silver-stream")]
    assert ti.xcom["stopped"] == ["silver-stream"]

    log.clear()
    mod.resume_streams.function()
    assert log == [("start", "silver-stream")]
