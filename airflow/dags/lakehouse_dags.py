"""
4 DAG điều phối lakehouse — MỘT file duy nhất để chép được vào thư mục dags của BẤT KỲ
Airflow nào (Airflow 2.4+ hoặc 3.x, Airflow riêng của dự án hay Airflow có sẵn trên máy).

    lakehouse_daily        hằng ngày 02:00 UTC : gold_scoring -> dbt_build
    lakehouse_backfill     chạy tay            : 18 task, mỗi task nạp một tháng fraudTrain
    lakehouse_maintenance  Chủ nhật 03:00 UTC  : pause_streams -> compact_tables -> resume_streams
                                                -> nessie_gc (dọn file không còn commit nào dùng)
    lakehouse_model_review Thứ 7 04:00 UTC     : backtest_scorecard -> challenger (học EBM +
                                                LightGBM, backtest, luật thăng hạng champion)

Mỗi task chạy trong MỘT CONTAINER RIÊNG (DockerOperator), dùng đúng image mà docker compose
dùng: Airflow chỉ điều phối (khi nào chạy, thứ tự, chạy lại khi lỗi), việc nặng do container
Spark/dbt làm rồi tự xóa khi xong.

Airflow cần 3 thứ (xem README / sổ tay Bước 4.4):
  - quyền dùng Docker trên máy: gắn /var/run/docker.sock + nhóm docker (group_add)
  - biến HOST_PROJECT_DIR = đường dẫn TUYỆT ĐỐI tới thư mục dự án TRÊN MÁY
  - biến PII_HMAC_KEY (job backfill cần để băm số thẻ)

Mọi task Spark dùng chung pool LAKEHOUSE_SPARK_POOL (Airflow riêng của dự án: pool
"lakehouse_spark" 1 slot, tạo lúc khởi động) -> daily, backfill, bảo trì không bao giờ chạy
CÙNG LÚC nhiều container Spark 3 GB trên máy 16 GB. Không đặt biến = "default_pool" như cũ.
"""

import os
from datetime import timedelta

import pendulum
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

try:                                    # Airflow 3
    from airflow.sdk import DAG, get_current_context, task
except ImportError:                     # Airflow 2.4+
    from airflow import DAG
    from airflow.decorators import task
    from airflow.operators.python import get_current_context

PROJECT_DIR = os.environ.get("HOST_PROJECT_DIR", "")
if not os.path.isabs(PROJECT_DIR):
    # Hiện thành lỗi nạp DAG trên giao diện Airflow, thay vì để container Spark lỗi khó hiểu
    raise RuntimeError(
        "HOST_PROJECT_DIR chua dat hoac khong phai duong dan tuyet doi (dang la '%s'). "
        "Dat bien nay cho Airflow = thu muc du an tren may, roi khoi dong lai Airflow."
        % PROJECT_DIR)

SPARK_IMAGE = os.environ.get("SPARK_IMAGE", "lakehouse-spark:3.5.9-iceberg1.10.0")
DBT_IMAGE = os.environ.get("DBT_IMAGE", "lakehouse-dbt:1.11.16")
NESSIE_GC_IMAGE = os.environ.get("NESSIE_GC_IMAGE", "ghcr.io/projectnessie/nessie-gc:0.108.8")
CHALLENGER_IMAGE = os.environ.get("CHALLENGER_IMAGE", "lakehouse-challenger:0.7.3-r2")
# Giữ lại lịch sử (time travel) bao lâu: file chỉ còn được commit CŨ HƠN mốc này dùng thì bị xóa
NESSIE_GC_CUTOFF = os.environ.get("NESSIE_GC_CUTOFF", "P7D")
SPARK_POOL = os.environ.get("LAKEHOUSE_SPARK_POOL", "default_pool")
# Container streaming và checkpoint của từng query (bronze_ingestion.py, silver_transformation.py)
STREAMS = {
    "bronze-stream": ["bronze_transactions", "bronze_dlq_iceberg", "bronze_dlq_kafka"],
    "silver-stream": ["silver_from_kafka"],
    "lakehouse-stream": ["lakehouse_stream"],          # chế độ gộp (profile realtime1)
}
CHECKPOINT_DIR = "/opt/spark/checkpoints"
NETWORK = os.environ.get("LAKEHOUSE_NETWORK", "lakehouse")
DOCKER_URL = "unix://var/run/docker.sock"
MONTHS = [f"2019-{m:02d}" for m in range(1, 13)] + [f"2020-{m:02d}" for m in range(1, 7)]
START = pendulum.datetime(2026, 10, 1, tz="UTC")


# ------------------------------------------------------------------ dựng task -------
def _bind(path_in_project: str, target: str) -> Mount:
    return Mount(target=target, source=os.path.join(PROJECT_DIR, path_in_project),
                 type="bind", read_only=True)


def spark_submit(script: str, *args: str) -> str:
    """Lệnh spark-submit giống hệt service 'gold'/'backfill' trong docker-compose.yml."""
    name = script[:-3] if script.endswith(".py") else script
    return " ".join(["spark-submit", "--master", "local[2]", "--driver-memory", "2g",
                     "--name", name, f"/opt/app/spark_jobs/{script}", *args])


def spark_kwargs(with_datasets: bool = False) -> dict:
    """Tham số chung của một container Spark (dùng được cả cho .partial() khi map task)."""
    mounts = [_bind("spark_jobs", "/opt/app/spark_jobs"),
              _bind("docker/spark/spark-defaults.conf", "/opt/spark/conf/spark-defaults.conf")]
    if with_datasets:
        mounts.append(_bind("datasets", "/data"))
    return dict(
        image=SPARK_IMAGE,
        environment={"AWS_ACCESS_KEY_ID": os.environ.get("S3_ACCESS_KEY", "admin"),
                     "AWS_SECRET_ACCESS_KEY": os.environ.get("S3_SECRET_KEY", "password"),
                     "AWS_REGION": "us-east-1"},
        # không hiện trên giao diện Airflow
        private_environment={"PII_HMAC_KEY": os.environ.get("PII_HMAC_KEY", "")},
        mounts=mounts,
        network_mode=NETWORK,
        docker_url=DOCKER_URL,
        mount_tmp_dir=False,      # Airflow cũng chạy trong container: không gắn thư mục tạm
        auto_remove="force",      # xong (kể cả lỗi) thì xóa container; log đã nằm trong Airflow
        mem_limit="3g",
        pool=SPARK_POOL,
    )


def spark_job(task_id: str, script: str, *args: str) -> DockerOperator:
    return DockerOperator(task_id=task_id, command=spark_submit(script, *args),
                          **spark_kwargs())


def backtest_job(task_id: str = "backtest_scorecard") -> DockerOperator:
    """Backtest scorecard theo tháng (spark_jobs/gold_backtest.py), cần thêm thư mục ml/."""
    kw = spark_kwargs()
    kw["mounts"] = kw["mounts"] + [_bind("ml", "/opt/app/ml")]
    return DockerOperator(task_id=task_id, command=spark_submit("gold_backtest.py"), **kw)


def challenger_job(task_id: str = "challenger") -> DockerOperator:
    """Challenger EBM + LightGBM, backtest EBM, luật thăng hạng (ml/challenger_ebm.py). Dùng 3 GB
    như một job Spark nên xếp hàng chung pool Spark."""
    return DockerOperator(
        task_id=task_id, image=CHALLENGER_IMAGE,
        mounts=[_bind("ml", "/opt/app/ml"), _bind("spark_jobs/common", "/opt/app/common")],
        environment={"AWS_ACCESS_KEY_ID": os.environ.get("S3_ACCESS_KEY", "admin")},
        private_environment={"AWS_SECRET_ACCESS_KEY": os.environ.get("S3_SECRET_KEY",
                                                                     "password")},
        network_mode=NETWORK, docker_url=DOCKER_URL, mount_tmp_dir=False,
        auto_remove="force", mem_limit="3g", pool=SPARK_POOL)


def dbt_job(task_id: str, command: str = "build") -> DockerOperator:
    return DockerOperator(task_id=task_id, image=DBT_IMAGE, command=command,
                          mounts=[_bind("dbt", "/dbt")], network_mode=NETWORK,
                          docker_url=DOCKER_URL, mount_tmp_dir=False, auto_remove="force",
                          mem_limit="1g")


def nessie_gc_job(task_id: str = "nessie_gc") -> DockerOperator:
    """Nessie GC: xóa file Parquet/metadata mà KHÔNG commit nào trong mốc giữ lại còn dùng
    (file cũ sau compaction, bảng gold bị ghi đè...). Giống service 'nessie-gc' trong compose."""
    return DockerOperator(
        task_id=task_id, image=NESSIE_GC_IMAGE,
        command=["gc", "--uri", "http://nessie:19120/api/v2", "--inmemory",
                 "--default-cutoff", NESSIE_GC_CUTOFF,
                 "--iceberg", "s3.endpoint=http://minio:9000,s3.path-style-access=true"],
        environment={"AWS_REGION": "us-east-1", "JAVA_TOOL_OPTIONS": "-Xmx512m"},
        private_environment={"AWS_ACCESS_KEY_ID": os.environ.get("S3_ACCESS_KEY", "admin"),
                             "AWS_SECRET_ACCESS_KEY": os.environ.get("S3_SECRET_KEY", "password")},
        network_mode=NETWORK, docker_url=DOCKER_URL, mount_tmp_dir=False,
        auto_remove="force", mem_limit="1g")


# ------------------------------------------------------------------ dừng / bật stream ---
# Bảo trì Iceberg phải chạy khi KHÔNG có stream nào đang ghi (xem iceberg_maintenance.py), và
# checkpoint phải "sạch": mẻ nào đã lên kế hoạch (offsets/N) thì cũng đã hoàn thành (commits/N).
# Nếu dừng đúng lúc một mẻ đang chạy, mẻ đó có thể đã commit vào Iceberg nhưng chưa kịp ghi
# commits/N. Lần bật sau Spark chạy lại mẻ N và chỉ nhận ra "đã ghi rồi" khi commit gần nhất
# của bảng là của chính mẻ đó — nên phải cho stream làm xong mẻ dở TRƯỚC khi compaction chen
# một commit khác vào. Không thì có thể ghi trùng.
CHECK_SCRIPT = r"""
for d in "$@"; do
  off=$(ls /cp/$d/offsets 2>/dev/null | grep -E '^[0-9]+$' | sort -n | tail -n 1)
  com=$(ls /cp/$d/commits 2>/dev/null | grep -E '^[0-9]+$' | sort -n | tail -n 1)
  echo "$d ${off:--1} ${com:--1}"
done
"""


def unfinished_batches(report: str) -> dict:
    """Dòng "<checkpoint> <mẻ lên kế hoạch cuối> <mẻ hoàn thành cuối>" -> {checkpoint: mẻ dở}."""
    out = {}
    for line in report.strip().splitlines():
        name, planned, done = line.split()
        if int(planned) > int(done):
            out[name] = int(planned)
    return out


def _docker():
    import docker
    return docker.DockerClient(base_url=DOCKER_URL)


def _check_checkpoints(client, volume: str) -> dict:
    names = [cp for cps in STREAMS.values() for cp in cps]
    report = client.containers.run(
        SPARK_IMAGE, ["-c", CHECK_SCRIPT, "check", *names], entrypoint="bash", user="0",
        volumes={volume: {"bind": "/cp", "mode": "ro"}}, remove=True, network_mode="none")
    return unfinished_batches(report.decode())


def _wait_finished(client, volume: str, container: str, pending: dict, timeout_s: int) -> None:
    """Bật lại `container`, đợi tới khi các mẻ dở của nó đã có commits/N, rồi dừng lại."""
    import time
    mine = {cp: n for cp, n in pending.items() if cp in STREAMS[container]}
    c = client.containers.get(container)
    print(f"{container}: con me dang do {mine} -> bat lai cho chay xong", flush=True)
    c.start()
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        time.sleep(10)
        still = _check_checkpoints(client, volume)
        if not any(cp in still and still[cp] <= n for cp, n in mine.items()):
            break
    c.stop(timeout=60)


@task
def pause_streams() -> list:
    """Dừng các container streaming đang chạy và bảo đảm checkpoint không còn mẻ dở."""
    client = _docker()
    containers = {}
    for name in STREAMS:
        try:
            containers[name] = client.containers.get(name)
        except Exception:                       # docker.errors.NotFound: chưa bật realtime
            print(f"{name}: khong co container, bo qua", flush=True)
    stopped = [n for n, c in containers.items() if c.status == "running"]
    # Ghi ngay để resume_streams vẫn bật lại được kể cả khi task này lỗi ở bước sau
    get_current_context()["ti"].xcom_push(key="stopped", value=stopped)
    for name in stopped:
        print(f"{name}: dung (doi toi da 60 giay)", flush=True)
        containers[name].stop(timeout=60)
    if not containers:
        return stopped

    volume = next(m["Name"] for c in containers.values() for m in c.attrs["Mounts"]
                  if m["Destination"] == CHECKPOINT_DIR)
    for _ in range(3):
        pending = _check_checkpoints(client, volume)
        if not pending:
            print("Checkpoint sach: khong con me nao dang do", flush=True)
            return stopped
        for name in containers:
            if any(cp in STREAMS[name] for cp in pending):
                _wait_finished(client, volume, name, pending, timeout_s=600)
    raise RuntimeError(f"Checkpoint van con me dang do sau 3 lan thu: {pending}. "
                       "Khong bao tri de tranh ghi trung; xem log job streaming.")


@task(trigger_rule="all_done")
def resume_streams() -> None:
    """Bật lại đúng các container mà pause_streams đã dừng (kể cả khi bảo trì lỗi)."""
    stopped = get_current_context()["ti"].xcom_pull(task_ids="pause_streams", key="stopped")
    client = _docker()
    for name in stopped or []:
        print(f"{name}: bat lai", flush=True)
        client.containers.get(name).start()


# ------------------------------------------------------------------ 3 DAG -----------
with DAG(
    dag_id="lakehouse_daily",
    description="Gold + diem gian lan, roi dbt build (mart + test doi soat)",
    schedule="0 2 * * *",                  # 09:00 giờ Việt Nam
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["lakehouse", "gold", "dbt"],
):
    # Một test đối soát thất bại -> dbt_build đỏ -> biết dữ liệu có vấn đề trước khi dùng báo cáo.
    # dbt_freshness: Bronze/Silver/Gold lâu không có dữ liệu mới -> cảnh báo trong log (không đỏ).
    (spark_job("gold_scoring", "gold_scoring.py") >> dbt_job("dbt_build", "build")
     >> dbt_job("dbt_freshness", "source freshness"))


with DAG(
    dag_id="lakehouse_backfill",
    description="Nap lich su fraudTrain theo thang (18 task, idempotent)",
    schedule=None,                         # chỉ chạy khi bấm Trigger
    start_date=START,
    catchup=False,
    max_active_tasks=1,                    # lần lượt từng tháng: mỗi lúc một container Spark
    tags=["lakehouse", "backfill"],
):
    # Tháng nào lỗi thì Clear đúng ô tháng đó; job dùng MERGE nên chạy lại ra "+0 dong"
    DockerOperator.partial(
        task_id="backfill_month", **spark_kwargs(with_datasets=True),
    ).expand(command=[spark_submit("batch_backfill.py", "--month", m) for m in MONTHS])


with DAG(
    dag_id="lakehouse_maintenance",
    description="Dung stream an toan, compaction Iceberg + do truoc/sau, bat lai, Nessie GC",
    schedule="0 3 * * 0",                  # Chủ nhật
    start_date=START,
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "iceberg"],
):
    # Stream chỉ ngừng trong lúc compaction. Nessie GC chạy SAU khi bật lại: nó không xóa file nào
    # mới hơn lúc bắt đầu quét (--max-file-modification mặc định), nên chạy song song stream được.
    # GC cũng phụ thuộc compact_tables: compaction lỗi -> GC không chạy -> lần chạy DAG báo ĐỎ
    # (resume_streams luôn chạy nên không thể làm task cuối quyết định màu của lần chạy).
    compact = spark_job("compact_tables", "iceberg_maintenance.py")
    gc = nessie_gc_job()
    pause_streams() >> compact >> resume_streams() >> gc
    compact >> gc


with DAG(
    dag_id="lakehouse_model_review",
    description="Backtest scorecard, hoc challenger EBM + LightGBM, luat thang hang champion",
    schedule="0 4 * * 6",                  # Thứ 7, trước bảo trì Chủ nhật
    start_date=START,
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "model"],
):
    # Luật thăng hạng cần backtest của CẢ HAI mô hình trên cùng các tháng: scorecard trước, EBM
    # trong challenger. EBM đạt luật -> gold.model_registry 'champion' -> lakehouse_daily lần sau
    # chấm điểm bằng EBM.
    backtest_job() >> challenger_job()
