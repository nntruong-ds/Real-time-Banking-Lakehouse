# Real-time Banking Lakehouse & Fraud Scoring

**English summary.** A local, fully containerised lakehouse for card transactions that runs both
**batch** (history backfill) and **streaming** (real-time replay) on one 16 GB machine:
**Kafka → Spark Structured Streaming → Apache Iceberg (Nessie catalog, S3 object store) → Trino**,
with **dbt** marts and cross-layer reconciliation tests, **Airflow 3** orchestration and a
**Superset** dashboard kept as code.

- **Data:** the public Sparkov card-fraud dataset (~1.85M labelled transactions). 2019 → mid-2020 is
  loaded by a batch job; the second half of 2020 is replayed through Kafka like a live payment feed.
- **Batch and stream share the same code path** (one parser, one set of 10 validation rules, a DLQ
  with reasons); a test proves both paths produce identical rows. Backfill is idempotent (`MERGE`).
- **PII protection** between Bronze and Silver: card numbers become HMAC-SHA256 tokens, birth date
  becomes age, home coordinates become a distance.
- **Explainable fraud scoring:** per-card point-in-time features and a WoE scorecard whose feature
  weights come from a logistic regression on the WoE columns (fitted with IRLS on Spark aggregates,
  wrong-sign features dropped). The alert threshold is chosen on a validation window carved from
  the training period; evaluated out-of-time on the last 6 months of 2020
  (precision 0.80 · recall 0.76 · average precision 0.84). Every alert carries human-readable reasons; a quality gate keeps a
  worse model from being published.
- **Ops:** Iceberg compaction with before/after measurements, streaming latency p50/p95 measured
  end-to-end, every image version pinned, every container memory-limited, one-command health check.

Quick start (Ubuntu, Docker, 16 GB RAM — details below in Vietnamese, steps 0–10):

```bash
git clone https://github.com/nntruong-ds/Real-time-Banking-Lakehouse.git && cd Real-time-Banking-Lakehouse
echo "PII_HMAC_KEY=$(openssl rand -hex 32)" > .env
# put fraudTrain.csv and fraudTest.csv from kaggle.com/datasets/kartik2112/fraud-detection in datasets/sparkov/
docker compose --profile realtime --profile jobs build && docker compose up -d
docker compose --profile jobs run --rm spark-tools      # unit tests
```

No Kaggle account? `make demo` generates ~27k synthetic transactions in the Sparkov format (with
realistic fraud patterns) and runs the whole batch pipeline — backfill → gold → Iceberg maintenance
→ dbt build — in about 10 minutes; CI runs the same script on every push.

---

Lakehouse xử lý giao dịch thẻ ngân hàng — vừa **batch** (nạp lịch sử) vừa **streaming** (thời gian thực) — chạy hoàn toàn trên máy local bằng Docker:
**Kafka → Spark Structured Streaming → Apache Iceberg (catalog Nessie, kho S3) → Trino**.

> **Trạng thái: đã xong Giai đoạn 5 — Dashboard Superset dạng code.** Dữ liệu là dataset giao dịch thẻ công khai **Sparkov** (Kaggle, ~1,85 triệu giao dịch, có nhãn gian lận).
> Lịch sử 2019 → 06/2020 nạp bằng job batch; nửa cuối 2020 được phát lại qua Kafka như hệ thống thanh toán đang chạy.
> Tầng Gold tính đặc trưng theo thẻ, chấm điểm bằng **scorecard WoE** học trên lịch sử; trên 6 tháng cuối 2020 mà scorecard chưa từng thấy đạt **precision 0,80 · recall 0,76** (Average Precision 0,84) — tăng dần qua các bản: Giai đoạn 3 đạt precision 0,62 · recall 0,62, Giai đoạn 5.1 đạt 0,71 · 0,71 (xem [Nhật ký cải tiến](#nhật-ký-cải-tiến)).
> **dbt** dựng bảng báo cáo và chạy test đối soát giữa các tầng; **Airflow** lên lịch mọi job; job **bảo trì Iceberg** gộp file nhỏ và đo hiệu quả trước/sau.
> **Superset** hiển thị dashboard (tiền gian lận chặn được, precision/recall/AUC, độ trễ streaming p50/p95, hàng đợi cảnh báo), dashboard lưu dạng YAML trong repo.

Hướng dẫn viết cho **Ubuntu 22.04 / 24.04**, máy **16 GB RAM**. Mọi lệnh gõ trong Terminal, đứng trong thư mục dự án.

---

## Kiến trúc

```mermaid
flowchart LR
    TRAIN[fraudTrain.csv<br/>2019 → 06/2020] -->|backfill<br/>batch, MERGE| BR
    TEST[fraudTest.csv<br/>06 → 12/2020] -->|replay x3600| K[(Kafka)]
    K -->|bronze-stream| BR[bronze.transactions_raw<br/>bản thô, có PII]
    K -->|bản ghi lỗi| DLQ[bronze.dlq<br/>+ topic dlq_transactions]
    K -->|silver-stream<br/>bỏ trùng · che PII| SV[silver.transactions]
    TRAIN -.->|backfill| SV
    SV -->|gold: đặc trưng theo thẻ<br/>scorecard WoE + cổng chất lượng| GD[gold.transaction_features<br/>gold.fraud_alerts<br/>gold.scorecard · model_metrics]
    GD -->|dbt trên Trino<br/>test đối soát| MT[marts.*]
    MT --> SS[Superset<br/>dashboard dạng YAML]
    AF{{Airflow 3}} -.->|lên lịch| GD
    AF -.-> MT
    AF -.->|bảo trì hằng tuần| BR
    subgraph Iceberg["Apache Iceberg · Nessie catalog · kho S3 RustFS"]
        BR
        DLQ
        SV
        GD
        MT
    end
```

<details><summary>Sơ đồ chi tiết (dạng chữ)</summary>

```
 fraudTrain.csv ─► [backfill] (batch, chạy 1 lần) ─────────────┬─► bronze.transactions_raw
 (2019 → 06/2020)          cùng luật kiểm tra, MERGE không trùng │─► bronze.dlq
                                                                └─► silver.transactions
 fraudTest.csv ─► [producer] ─► Kafka ─┬─► [bronze-stream] ─┬─► hợp lệ ─► bronze.transactions_raw  (bản thô, có PII)
 (06 → 12/2020)  phát lại x3600        │                    └─► lỗi ────► bronze.dlq + Kafka topic dlq_transactions
                                       └─► [silver-stream] ──► hợp lệ ─► bỏ trùng · che PII ─► silver.transactions
                                                                                                   │
 silver.transactions ─► [gold] (batch) ─► đặc trưng theo thẻ ─► scorecard WoE ─┬─► gold.transaction_features
                        học trên TRAIN (≤ 21/06/2020), đo trên TEST            ├─► gold.scorecard
                                                                               ├─► gold.fraud_alerts (kèm lý do)
                                                                               └─► gold.model_metrics
                                                                                          │
 [dbt] (SQL trên Trino) ─► marts.fct_daily_fraud · marts.dim_card_risk · marts.agg_category_month
                           + test chất lượng, test ĐỐI SOÁT Bronze↔Silver↔Gold, cổng chất lượng mô hình
 [maintenance] (Spark)  ─► gộp file nhỏ mọi bảng, ghi số file + thời gian truy vấn trước/sau vào ops.maintenance_log
 [Airflow] lên lịch:    lakehouse_daily (gold → dbt build) · lakehouse_backfill (18 tháng) · lakehouse_maintenance (hằng tuần)
 [Superset] ─► dashboard đọc marts.* qua Trino; định nghĩa dashboard = YAML trong superset/, tự nạp khi khởi động

Bảng Iceberg:  metadata trong Nessie (lưu ở Postgres)  ·  file Parquet trên kho S3 (RustFS)
Truy vấn:      Trino  (catalog "iceberg")
```

</details>

| Thành phần | Vai trò | Phiên bản |
| --- | --- | --- |
| Kafka | Hàng đợi giao dịch (KRaft, 1 node) | `apache/kafka:3.9.0` |
| RustFS | Kho lưu file tương thích S3 | `rustfs/rustfs:1.0.0` |
| Nessie + Postgres | Catalog Iceberg có lịch sử phiên bản kiểu git | `nessie:0.108.8`, `postgres:16.4` |
| Spark (image tự build) | Job streaming và batch, có sẵn Iceberg và Kafka connector | Spark 3.5.9, Iceberg 1.10.0 |
| Trino | SQL trên các bảng Iceberg | `trinodb/trino:476` |
| Producer | Phát lại dataset vào Kafka theo nhịp thời gian | Python 3.12 |
| dbt | Bảng báo cáo + test đối soát, chạy SQL trên Trino | `dbt-core 1.11.16`, `dbt-trino 1.10.6` |
| Airflow | Lên lịch, chạy lại khi lỗi, nạp lịch sử theo tháng | `apache/airflow:3.3.2` (LocalExecutor), hoặc Airflow 2.4+ có sẵn |
| Superset | Dashboard, đọc qua Trino | `apache/superset:6.1.0` + driver `trino` |

### Dữ liệu

[Credit Card Transactions Fraud Detection Dataset](https://www.kaggle.com/datasets/kartik2112/fraud-detection) — dữ liệu **mô phỏng** bằng công cụ Sparkov (dữ liệu thẻ thật của ngân hàng không bao giờ được công bố), giao dịch tại Mỹ, đơn vị USD.

| File | Số giao dịch | Thời gian | Dùng cho |
| --- | --- | --- | --- |
| `fraudTrain.csv` | 1.296.675 | 01/2019 → 06/2020 | Job batch `backfill` nạp lịch sử |
| `fraudTest.csv` | 555.719 | 06/2020 → 12/2020 | `producer` phát lại qua Kafka |

Dữ liệu thật không có lỗi hay bản trùng, nên producer **cài thêm** 0,5% bản ghi hỏng và 0,5% bản gửi trùng để kiểm tra DLQ và bỏ trùng. Giao dịch thật luôn được gửi đầy đủ.

### Bảo vệ dữ liệu cá nhân (PII)

| Cột ở Bronze (chỉ người có quyền xem) | Ở Silver trở thành |
| --- | --- |
| `card_number` | `card_token` = HMAC-SHA256(khóa bí mật, số thẻ) + `card_last4` |
| `dob` (ngày sinh) | `age` (tuổi lúc giao dịch) |
| `cust_lat`, `cust_long` (tọa độ nhà) | `distance_km` (khoảng cách nhà khách → cửa hàng) |
| `first_name`, `last_name`, `street`, `zip`, `job` | bỏ hẳn |

### Quyết định thiết kế

- **Ghim phiên bản mọi thứ**: lần chạy nào cũng giống nhau, không hỏng khi image `latest` thay đổi.
- **Job chạy như service** (`restart: unless-stopped`): chết thì Docker tự chạy lại, đọc tiếp đúng chỗ nhờ checkpoint.
- **Batch và stream dùng chung code**: mỗi dòng CSV được đổi thành đúng chuỗi JSON mà producer gửi vào Kafka, rồi đi qua cùng hàm `parse_events()` và cùng luật kiểm tra. `tests/test_backfill.py` chứng minh hai đường cho kết quả giống hệt.
- **Backfill chạy lại không trùng**: ghi bằng `MERGE INTO ... WHEN NOT MATCHED THEN INSERT` theo `transaction_id`.
- **Silver đọc Kafka, không đọc bảng Bronze**: nguồn streaming Iceberg ghi file offset vào checkpoint bằng FileIO của bảng; Nessie luôn gửi `io-impl = S3FileIO` cho mỗi bảng (ghi đè cấu hình Spark), mà S3FileIO không ghi được checkpoint cục bộ → lỗi `Invalid S3 URI`. Hai job cùng đọc Kafka với checkpoint riêng; Bronze vẫn là bản lưu thô để đối chiếu và nạp lại.
- **Watermark bỏ trùng 2 giờ (theo thời gian giao dịch)**: producer tua nhanh 3600 lần, các partition Kafka có thể lệch nhau vài phút thời gian giao dịch; watermark ngắn sẽ làm rơi bản ghi đến trễ.
- **Partition theo tháng, không theo ngày**: dataset chỉ ~3 nghìn giao dịch/ngày; chia theo ngày sinh hàng nghìn file nhỏ và bắt mỗi mẻ stream mở hàng chục file cùng lúc. Bảng cũ được đổi tại chỗ bằng partition evolution của Iceberg.
- **Tắt `spark.sql.constraintPropagation`**: bộ lọc `error_reason IS NULL` (CASE WHEN của 10 luật) trên 29 cột làm bộ tối ưu Spark sinh ràng buộc theo cấp số nhân → tràn heap ngay lúc lập kế hoạch. `tests/test_streaming_plan.py` giữ lỗi này không quay lại.
- **Trọng số scorecard = hồi quy logistic trên các cột WoE**: cộng WoE thô (trọng số 1) đếm đôi các đặc trưng tương quan (`txn_count_1h`, `txn_count_24h`, `gap_since_prev`, `amount_vs_30d` cùng đo "tiêu dồn dập"). Hồi quy chia lại phần đóng góp; đặc trưng ra trọng số âm bị bỏ rồi học lại, để ô rủi ro hơn không bao giờ làm điểm giảm. Viết bằng IRLS (Newton) trên phép tổng hợp của Spark — mỗi vòng một lần quét, giải hệ 10×10 bằng Python thuần — vì image Spark không có numpy (Spark ML Python cần numpy). Trên TEST: precision 0,71 → 0,80, recall 0,71 → 0,76, AP 0,79 → 0,84; lựa chọn này được quyết định trước trên tập validation tách từ TRAIN (AP 0,84 → 0,89).
- **Ngưỡng chọn trên VALIDATION, không trên dữ liệu vừa học**: scorecard học trên TRAIN trước 21/04/2020, chọn tỷ lệ cảnh báo có F1 cao nhất trên 21/04 → 21/06/2020 (`VALID_START`); rồi học lại trên toàn bộ TRAIN và đặt ngưỡng ở đúng tỷ lệ đó. Kết quả validation ghi vào `model_metrics` (dòng `split = 'valid'`).
- **Mỗi lần xuất bản Gold gắn một tag Nessie** (`gold-<thời gian>-<run_id>`): tag giữ nguyên TOÀN BỘ lakehouse lúc đó (scorecard, trọng số, đặc trưng, cảnh báo, Silver đã học), nên biết một cảnh báo do phiên bản scorecard nào sinh ra (cột `run_id` ở các bảng gold, `nessie_tag` ở `model_metrics`) và đọc lại / huấn luyện lại được đúng như cũ. Tag giữ file khỏi Nessie GC, nên chỉ giữ `GOLD_TAG_KEEP` tag gần nhất (mặc định 10). Gọi REST API v2 của Nessie bằng thư viện chuẩn `urllib`.
- **dbt thay bảng bằng `CREATE OR REPLACE`** (`on_table_exists: replace`) thay vì xóa rồi tạo lại: dashboard không còn thấy bảng biến mất trong lúc build. Hai bảng Superset đọc (`kpi_summary`, `fct_daily_fraud`) có **contract** (tên + kiểu cột): sửa SQL làm đổi kiểu là dbt báo lỗi trước khi dashboard vỡ. **Unit test** dbt kiểm logic SQL trên dữ liệu tự đặt (mức rủi ro thẻ; KPI luôn đọc lần chạy đã xuất bản).
- **Chấm điểm bằng scorecard WoE, không dùng mô hình hộp đen**: cách ngân hàng vẫn dùng cho chấm điểm rủi ro — mỗi cảnh báo có lý do đọc được (`hour=23`, `category_amount=shopping_net|800-1000`), bảng điểm nằm ngay trong lakehouse để kiểm toán.
- **Đánh giá trung thực**: học WoE và chọn ngưỡng chỉ trên TRAIN (fraudTrain); precision/recall báo cáo trên TEST (fraudTest). Đặc trưng theo thẻ chỉ dùng giao dịch **trước** giao dịch đang xét (`tests/test_gold.py` kiểm tra).
- **Airflow chỉ điều phối, không chạy việc nặng**: mỗi task là một container Spark/dbt riêng (`DockerOperator`, dùng đúng image của compose), xong thì tự xóa. Airflow 3 chạy dạng `standalone` trong một container để vừa máy 16 GB; môi trường production sẽ tách api-server, scheduler, dag-processor và chạy task trên Kubernetes.
- **Nạp lịch sử theo tháng bằng dynamic task mapping**: 18 task, tháng nào lỗi chạy lại tháng đó; job dùng MERGE nên chạy lại không trùng.
- **Test đối soát trong dbt**: Bronze (đếm theo `transaction_id`) = Silver = Gold, tổng tiền khớp tới từng xu, bảng cảnh báo khớp bảng đặc trưng; thêm **cổng chất lượng mô hình** (precision/recall trên TEST ≥ 0,5) — sửa code làm mô hình tệ đi thì pipeline báo đỏ.
- **Bảo trì Iceberg: mỗi bảng một commit** (tắt `partial-progress`): metadata mà Nessie trả về chỉ chứa snapshot hiện tại, nên commit từng phần làm các commit sau không kiểm được lịch sử (`Cannot determine history`). Cũng vì vậy phải tắt luồng streaming khi bảo trì.
- **Dashboard dạng code**: Superset chỉ đọc `marts.*`; mọi phép tính (p50/p95, tỷ lệ tiền chặn được...) nằm trong dbt, có test. Dashboard được export thành YAML trong `superset/` và nạp lại mỗi lần container khởi động — sửa trên giao diện xong thì `bash scripts/xuat_dashboard.sh` để lưu ngược về git.
- **Độ trễ đầu-cuối đo trên dữ liệu thật**: `kafka_timestamp` (lúc producer gửi, ở Bronze) → `silver_time` (lúc mẻ streaming bắt đầu xử lý; chưa gồm vài giây ghi + commit của mẻ, xem log `xu ly ... giay`), lấy p50/p95 trên mọi giao dịch đi qua stream (`marts.fct_stream_latency`, `marts.kpi_summary`).
- **Bảo trì Iceberg không dùng `expire_snapshots`/`remove_orphan_files`**: với Nessie, dọn snapshot và file thừa là việc của Nessie GC (biết file nào còn được branch/tag khác dùng). Job chỉ gộp file (`rewrite_data_files`) và manifest (`rewrite_manifests`); sau đó DAG bảo trì chạy **Nessie GC** (`nessie-gc gc`) xóa file mà không commit nào trong 7 ngày gần nhất (`NESSIE_GC_CUTOFF`) còn dùng — file cũ sau compaction, dữ liệu gold bị ghi đè. GC không xóa file nào mới hơn lúc bắt đầu quét, nên chạy được khi stream đang ghi.
- **DAG bảo trì tự dừng stream một cách an toàn**: dừng `bronze-stream`/`silver-stream`, rồi kiểm tra checkpoint của cả 4 query. Mẻ nào đã lên kế hoạch (`offsets/N`) mà chưa hoàn thành (`commits/N`) — tức bị dừng giữa chừng, có thể đã commit vào Iceberg — thì bật lại stream cho làm xong mẻ đó trước. Lý do: khi chạy lại mẻ N, sink Iceberg chỉ nhận ra "đã ghi rồi" nếu commit gần nhất của bảng là của chính mẻ đó; để compaction chen vào trước thì có thể ghi trùng. Bảo trì xong (kể cả khi lỗi) thì chỉ bật lại đúng những stream đã dừng.
- **Một pool Spark cho mọi DAG**: mọi task Spark xếp hàng qua pool `lakehouse_spark` (1 slot, tạo khi Airflow khởi động) — daily, backfill và bảo trì không bao giờ chạy cùng lúc nhiều container Spark 3 GB trên máy 16 GB.
- **Cổng chất lượng ngay trong job gold**: precision/recall trên TEST dưới mức tối thiểu (mặc định 0,5, giống cổng của dbt) thì job **không ghi đè** các bảng gold — dashboard giữ kết quả của lần đạt gần nhất — nhưng vẫn ghi lần chạy đó vào `model_metrics` với `published = false` để biết vì sao bị chặn; `marts.kpi_summary` chỉ đọc lần đã xuất bản.
- **Mọi cổng chỉ mở cho `127.0.0.1`**: Airflow giữ `docker.sock` (tương đương quyền root trên máy) và không yêu cầu đăng nhập, nên tuyệt đối không mở ra mạng LAN/wifi. Mật khẩu kho S3 và Postgres của Airflow đọc từ `.env` (để trống thì dùng mặc định cho máy cá nhân).

---

## Cài đặt từ đầu

### Bước 0 — Chuẩn bị máy (làm 1 lần)

```bash
free -h      # dòng Mem, cột total: 16Gi là đủ
df -h ~      # cột Avail: cần trống ít nhất 30G
```

Cài Docker Engine (bỏ qua nếu `docker compose version` đã in ra phiên bản):

```bash
sudo apt remove -y docker.io docker-compose docker-doc podman-docker containerd runc
sudo apt update && sudo apt install -y ca-certificates curl
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo apt update
sudo apt install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
sudo systemctl enable --now docker
sudo usermod -aG docker $USER      # sau đó ĐĂNG XUẤT rồi đăng nhập lại
sudo apt install -y git unzip openssl
```

**Kết quả đúng:** `docker run --rm hello-world` chạy không cần `sudo`.

### Bước 1 — Code, khóa bí mật, dataset

```bash
git clone https://github.com/nntruong-ds/Real-time-Banking-Lakehouse.git
cd Real-time-Banking-Lakehouse

# Khóa bí mật để băm số thẻ — chỉ tạo MỘT lần, đừng xóa (đổi khóa là mọi card_token đổi theo)
[ -f .env ] || echo "PII_HMAC_KEY=$(openssl rand -hex 32)" > .env

# Dataset: tải từ https://www.kaggle.com/datasets/kartik2112/fraud-detection (nút Download)
mkdir -p datasets/sparkov
unzip -o ~/Downloads/archive.zip -d datasets/sparkov
ls -lh datasets/sparkov
```

**Kết quả đúng:** `.env` có dòng `PII_HMAC_KEY=` + 64 ký tự; `datasets/sparkov` có `fraudTrain.csv` (335M) và `fraudTest.csv` (144M). Cả `.env` và `datasets/` đều nằm trong `.gitignore`. Muốn đổi mật khẩu kho S3 / Airflow DB khỏi mặc định: thêm `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `AIRFLOW_DB_PASSWORD` vào `.env` **trước** khi bật lần đầu (xem `.env.example`).

Đã có bản cũ chạy được và muốn lên bản mới: `git pull` trong thư mục dự án (giữ nguyên `.env` và `datasets/`), rồi `docker compose --profile realtime --profile jobs build`.

### Bước 2 — Build image và bật hạ tầng

```bash
docker compose --profile realtime --profile jobs build    # lần đầu 5–15 phút
docker compose up -d
docker compose ps -a
```

**Kết quả đúng:** `object-store`, `nessie-db`, `nessie`, `kafka` **healthy**, `trino` **Up**, `create-bucket` **Exited (0)**.

---

## Bước 3 — Chạy unit test

```bash
docker compose --profile jobs run --rm spark-tools
```

**Kết quả đúng:** dòng cuối `40 passed, 1 skipped` (test DAG Airflow chỉ chạy ở nơi có cài Airflow, như CI).

| File test | Kiểm tra gì |
| --- | --- |
| `test_pii.py` | HMAC của Spark khớp thư viện `hmac` chuẩn; tuổi; khoảng cách haversine khớp công thức Python |
| `test_validation.py` | Từng luật nghiệp vụ bắt đúng loại lỗi; JSON hỏng không làm sập job |
| `test_pipeline.py` | Cả luồng streaming: mọi lỗi cài sẵn vào DLQ, Silver đủ giao dịch thật và hết bản trùng, không còn cột PII |
| `test_backfill.py` | Đọc CSV (batch) cho kết quả **giống hệt** đường Kafka (stream); lọc theo tháng đúng |
| `test_schema.py` | Cột ghi ra khớp đúng thứ tự và kiểu với `CREATE TABLE`, cho cả batch lẫn stream |
| `test_gold.py` | Đặc trưng chỉ nhìn quá khứ, công thức WoE, hồi quy logistic khớp nghiệm chính xác, bỏ đặc trưng sai dấu, precision/recall/AUC/Average Precision/precision@k, cổng chất lượng |
| `test_streaming_progress.py` | Log tiến độ streaming in đủ độ trễ mẻ, Kafka còn dồn, bản ghi bị watermark loại |

Test dùng dữ liệu mẫu tự sinh đúng định dạng Sparkov (`tests/sample_data.py`), không cần tải dataset.

---

## Chạy thử nhanh không cần dataset (`make demo`)

Chưa tải được dataset Kaggle (cần tài khoản) mà muốn thấy cả pipeline chạy:

```bash
make demo
```

Script [`scripts/demo.sh`](scripts/demo.sh) sinh khoảng 27 nghìn giao dịch đúng định dạng Sparkov vào `datasets/demo/` ([`scripts/tao_du_lieu_demo.py`](scripts/tao_du_lieu_demo.py): gian lận có quy luật như thật — thẻ bị lộ có loạt giao dịch dồn dập ban đêm, tiền lớn, mua online; có cả nhiễu như người thật mua dồn dập, gian lận ban ngày tiền nhỏ), rồi chạy: build image → bật kho S3, Nessie, Trino → backfill 2 file → gold → bảo trì Iceberg → `dbt build`, và in bảng KPI. Lần đầu khoảng 10 phút (build image). Kết quả trên dữ liệu demo: precision khoảng 0,71 · recall 0,71. Demo không chạy Kafka/streaming.

Demo ghi vào lakehouse của dự án, nên **tự dừng nếu máy đã có dữ liệu thật** (dọn trước bằng `bash scripts/reset.sh`, hoặc vẫn chạy bằng `DEMO_FORCE=1 make demo`). CI chạy đúng script này ở job `e2e` mỗi lần push.

---

## Bước 4 — Nạp lịch sử (batch backfill)

Thử nhanh 10.000 dòng trước để chắc mọi thứ ổn:

```bash
docker compose --profile jobs run --rm backfill --limit 10000
```

Rồi nạp cả file (khoảng 1,3 triệu dòng, mất 5–15 phút):

```bash
docker compose --profile jobs run --rm backfill
```

**Kết quả đúng** (ví dụ khi nạp cả file sau lần thử 10.000 dòng; dòng "vi pham luat" thường là 0 vì dữ liệu thật sạch):

```
[backfill] 1,296,675 dong, trong do 0 dong vi pham luat
[backfill] lakehouse.bronze.transactions_raw: +1,286,675 dong (tong 1,296,675)
[backfill] lakehouse.bronze.dlq: +0 dong (tong 0)
[backfill] lakehouse.silver.transactions: +1,286,675 dong (tong 1,296,675)
```

(Lần chạy đầy đủ chỉ thêm phần chưa có từ lần thử 10.000 dòng — đó là MERGE đang làm việc.) **Chạy lại lệnh lần nữa:** mọi dòng `+0` — chứng minh backfill không nhân đôi dữ liệu.

Nạp từng tháng (Giai đoạn 4, Airflow sẽ gọi đúng lệnh này): `docker compose --profile jobs run --rm backfill --month 2019-03`.

> Máy chậm hoặc báo thiếu RAM (`Exited (137)`): tạm dừng luồng realtime trước khi chạy backfill — `docker stop producer bronze-stream silver-stream`.

---

## Bước 5 — Bật luồng realtime

```bash
docker compose --profile realtime up -d
```

Thêm 3 container: `producer`, `bronze-stream`, `silver-stream`. Theo dõi log (`Ctrl + C` để thoát xem; dùng `docker logs` vì 3 container này thuộc profile `realtime`):

```bash
docker logs -f producer
docker logs -f bronze-stream
docker logs -f silver-stream
```

**Kết quả đúng** sau 1–2 phút:

```
producer       | [replay] da gui 3,412 dong (3,447 tin phien nay) | loi 0 | thoi gian giao dich: 2020-06-22T09:41:07Z
bronze-stream  | [bronze] bronze_valid me #3: doc 3,524 ban ghi tu Kafka
silver-stream  | [silver] silver       me #3: doc 3,524 ban ghi tu Kafka
```

Với `SPEED=3600`, cả fraudTest (≈ 6 tháng dữ liệu) phát xong trong khoảng 75–90 phút, rồi producer đứng yên (khi đó `kiem_tra.sh` sẽ cảnh báo "dữ liệu không còn chảy" — đúng như vậy). Producer nhớ vị trí đã gửi: tắt/bật lại sẽ gửi tiếp. Muốn phát lại từ đầu: đổi `RESET: "1"` trong `docker-compose.yml`, `docker compose --profile realtime up -d producer`, rồi đổi lại `"0"`.

Spark UI: http://localhost:4040 (Bronze), http://localhost:4041 (Silver), tab **Structured Streaming**.

---

## Bước 6 — Kiểm tra toàn bộ hệ thống bằng một lệnh

```bash
bash scripts/kiem_tra.sh
```

Script kiểm tra 10 nhóm — container, Kafka, log lỗi, dữ liệu có đang chảy không, chất lượng (DLQ, bỏ trùng), bảo mật PII, dữ liệu lịch sử, tầng Gold, dbt/bảo trì/Airflow, dashboard — và in ✅ / ⚠️ / ❌ kèm gợi ý sửa. Dòng cuối `0 lỗi` là hệ thống chạy tốt. ⚠️ trong 3 phút đầu sau khi bật là bình thường.

---

## Bước 7 — Khám phá dữ liệu bằng Trino

```bash
docker exec -it trino trino
```

Chạy các câu trong [`sql/check_bronze.sql`](sql/check_bronze.sql) và [`sql/check_silver.sql`](sql/check_silver.sql). Đáng xem nhất:

| File · câu | Cho thấy |
| --- | --- |
| silver · 3 | Mỗi loại lỗi cài sẵn được đúng một luật bắt |
| silver · 4 | Bronze có bản trùng, Silver = 0 |
| silver · 6 | Silver không còn cột PII nào |
| silver · 8 | Dòng thời gian liền mạch: 2019-01 → 2020-06 từ batch, sau đó từ stream |
| silver · 9 | Danh mục có tỷ lệ gian lận cao nhất |
| silver · 10 | Độ trễ đầu-cuối p50/p95 từ lúc gửi Kafka tới Silver |

Xem file dữ liệu: http://localhost:9001 (admin / password) → bucket `warehouse`. Lịch sử commit của các bảng: http://localhost:19120.

---

## Bước 8 — Tầng Gold và chấm điểm gian lận

Chạy khi Silver đã có cả lịch sử (Bước 4) lẫn dữ liệu stream (Bước 5). Không cần tắt realtime; nếu máy chậm, `docker stop producer` trước.

```bash
docker compose --profile jobs run --rm gold
```

Job chạy vài phút, in ra:

1. Số giao dịch TRAIN / TEST và số vụ gian lận trong mỗi phần.
2. Sức mạnh (IV) của từng đặc trưng — đặc trưng nào thực sự giúp phát hiện gian lận.
3. Trọng số từng đặc trưng (hồi quy logistic trên WoE; 0 = bị bỏ vì trùng thông tin), tỷ lệ cảnh báo chọn trên VALIDATION, và **bảng đánh đổi precision ↔ recall trên TEST**.
4. Kết quả cuối trên TEST: precision, recall, F1, ROC-AUC, **Average Precision** (diện tích dưới đường precision-recall, hợp với dữ liệu gian lận rất lệch) và **precision@20/ngày** (nếu mỗi ngày người duyệt chỉ xem 20 cảnh báo điểm cao nhất, bao nhiêu % là gian lận thật).

Nếu precision hoặc recall trên TEST dưới mức tối thiểu (`MIN_TEST_PRECISION`, `MIN_TEST_RECALL`, mặc định 0,5), job dừng với dòng `CONG CHAT LUONG ...` và **giữ nguyên** các bảng gold cũ.

Rồi xem chi tiết bằng [`sql/check_gold.sql`](sql/check_gold.sql): kết quả lần chạy mới nhất (câu 2), đặc trưng mạnh nhất (câu 4), hàng đợi cảnh báo kèm lý do (câu 6), gian lận bị bỏ sót (câu 7).

| Bảng | Chứa gì |
| --- | --- |
| `gold.transaction_features` | Mọi giao dịch: đặc trưng theo thẻ, điểm, có cảnh báo không, lý do, `run_id` của lần chạy sinh ra điểm |
| `gold.scorecard` | Bảng điểm: (đặc trưng, ô) → số giao dịch, tỷ lệ gian lận, WoE, IV, trọng số, points (= trọng số × WoE, đúng phần cộng vào điểm) |
| `gold.fraud_alerts` | Các giao dịch bị cảnh báo — hàng đợi cho người duyệt (kèm `run_id`) |
| `gold.model_metrics` | Precision/recall/F1/ROC-AUC/Average Precision/precision@k mỗi lần chạy, kể cả lần bị cổng chất lượng chặn (giữ lịch sử để so sánh); `nessie_tag` = tag Nessie của lần xuất bản |

Chạy lại bao nhiêu lần cũng được: 3 bảng đầu được thay nguyên khối trong một commit Iceberg, `model_metrics` thêm dòng mới.

Mỗi lần xuất bản, log in dòng `Tag Nessie gold-... -> commit ...`. Đọc lại lakehouse đúng như lúc đó (ví dụ để huấn luyện lại hoặc kiểm toán một cảnh báo cũ) bằng cách trỏ catalog Spark vào tag thay vì `main`:

```bash
docker compose --profile jobs run --rm spark-tools spark-sql \
  --conf spark.sql.catalog.lakehouse.uri=http://nessie:19120/iceberg/<tên-tag>/
```

Danh sách tag: giao diện Nessie http://localhost:19120.

---

## Bước 9 — dbt, bảo trì Iceberg và Airflow

Nên tắt luồng realtime (producer đã phát hết file) và Airflow của dự án khác để đủ RAM:

```bash
docker compose --profile realtime stop
printf '\nDOCKER_GID=%s\n' "$(getent group docker | cut -d: -f3)" >> .env   # làm 1 lần
docker compose --profile jobs --profile airflow build dbt airflow     # làm 1 lần
```

**Chạy tay từng job:**

```bash
docker compose --profile jobs run --rm maintenance   # gộp file nhỏ, in số file + thời gian truy vấn trước/sau (tắt realtime trước)
docker compose --profile jobs run --rm nessie-gc     # xóa file không còn commit nào trong 7 ngày gần nhất dùng
docker compose --profile jobs run --rm dbt           # dbt build: 3 bảng báo cáo + 18 test (gồm test đối soát)
```

**Hoặc để Airflow điều phối:**

```bash
docker compose --profile airflow up -d               # đợi ~1 phút, mở http://localhost:8089
```

| DAG | Lịch | Làm gì |
| --- | --- | --- |
| `lakehouse_daily` | 02:00 UTC hằng ngày | `gold_scoring` → `dbt_build` → `dbt_freshness` (cảnh báo nếu Bronze/Silver/Gold lâu không có dữ liệu mới) |
| `lakehouse_backfill` | chạy tay | 18 task, mỗi task nạp một tháng của fraudTrain (chạy lại không trùng) |
| `lakehouse_maintenance` | 03:00 UTC Chủ nhật | `pause_streams` (dừng stream, đợi mẻ dở xong) → `compact_tables` (gộp file nhỏ, ghi `ops.maintenance_log`) → `resume_streams` (luôn chạy) → `nessie_gc` (xóa file cũ) |

**Đã có sẵn Airflow trên máy** (2.4+ hoặc 3.x, chạy bằng docker compose)? Không cần bật Airflow riêng, chỉ cần:

```bash
bash scripts/noi_airflow_co_san.sh
```

Script tìm Airflow đang chạy, in ra phiên bản và việc sẽ làm, hỏi xác nhận, rồi thêm `docker-compose.override.yml` vào thư mục dự án Airflow đó (không sửa file nào có sẵn): gắn `airflow/dags` vào `dags/lakehouse`, cho quyền dùng Docker, đặt `HOST_PROJECT_DIR` và đọc `PII_HMAC_KEY` từ `.env` của dự án này. Gỡ: xóa file override rồi `docker compose up -d` trong thư mục Airflow. Toàn bộ DAG nằm trong **một file** `airflow/dags/lakehouse_dags.py` chạy được trên cả Airflow 2 và 3. Muốn các task Spark xếp hàng một-lúc-một như Airflow riêng của dự án: `airflow pools set lakehouse_spark 1 "Spark"` trong Airflow đó và đặt biến `LAKEHOUSE_SPARK_POOL=lakehouse_spark` (không đặt thì dùng `default_pool` như cũ).

DAG mới tạo ở trạng thái tạm dừng: bật công tắc bên trái tên DAG, rồi bấm ▶ (Trigger) để chạy ngay. Xem kết quả bằng [`sql/check_marts.sql`](sql/check_marts.sql): tiền gian lận chặn được (câu 2), số file và thời gian truy vấn trước/sau bảo trì (câu 6).

---

## Bước 10 — Dashboard Superset

```bash
printf '\nSUPERSET_SECRET_KEY=%s\n' "$(openssl rand -hex 32)" >> .env   # làm 1 lần
docker compose --profile jobs run --rm dbt         # dựng các mart mà dashboard đọc
docker compose --profile bi build superset          # lần đầu tải image ~1 GB
docker compose --profile bi up -d
docker logs -f superset                             # đợi dòng "[superset] San sang", Ctrl+C để thoát
```

Mở http://localhost:8088 (admin / admin) → **Dashboards** → *Lakehouse · Gian lận thẻ & vận hành*: 6 ô số (tiền gian lận chặn được, precision, recall, ROC-AUC, độ trễ p50/p95), gian lận theo tuần, thẻ theo mức rủi ro, tỷ lệ gian lận theo danh mục, độ trễ theo giờ, số file trước/sau bảo trì, hàng đợi cảnh báo kèm lý do.

Dashboard nằm trong `superset/` dạng YAML. Sửa trên giao diện xong: `bash scripts/xuat_dashboard.sh` rồi `git diff superset/`.

---

## Vận hành hằng ngày

| Muốn | Lệnh |
| --- | --- |
| Bật toàn bộ từ đầu, tự kiểm tra từng bước | `bash scripts/start.sh` |
| Kiểm tra mọi thứ | `bash scripts/kiem_tra.sh` |
| Xem nhanh số bản ghi | `bash scripts/status.sh` |
| Xóa sạch kể cả đồ của phiên bản cũ (hỏi xác nhận) | `bash scripts/reset.sh` |
| Tạm dừng tất cả (giữ dữ liệu) | `docker compose --profile realtime stop` |
| Chạy lại | `docker compose --profile realtime start` |
| Tắt hẳn, giữ dữ liệu | `docker compose --profile realtime down` |
| Dừng producer cho máy nhẹ | `docker stop producer` |
| Sửa code Spark xong, chạy lại job | `docker restart bronze-stream silver-stream` |
| Sửa `replay.py` hoặc Dockerfile | `docker compose --profile realtime --profile jobs build` rồi `docker compose --profile realtime up -d` |
| Tính lại tầng Gold và điểm gian lận | `docker compose --profile jobs run --rm gold` |
| Dựng lại bảng báo cáo + chạy test đối soát | `docker compose --profile jobs run --rm dbt` |
| Gộp file nhỏ (bảo trì Iceberg) | `docker compose --profile realtime stop` rồi `docker compose --profile jobs run --rm maintenance` |
| Liệt kê lệnh tắt (`make up`, `make test`, `make demo`, `make gold`, `make dbt`...) | `make help` |
| Chạy thử cả pipeline trên dữ liệu tự sinh | `make demo` |
| Chỉ chạy unit test của dbt | `docker compose --profile jobs run --rm dbt test --select "test_type:unit"` |
| Xem dữ liệu Bronze/Silver/Gold có còn mới không | `docker compose --profile jobs run --rm dbt source freshness` |
| Dọn file cũ trên kho S3 (Nessie GC) | `docker compose --profile jobs run --rm nessie-gc` |
| Bật / tắt dashboard | `docker compose --profile bi up -d` / `docker compose --profile bi stop` |
| Lưu dashboard vừa sửa trên giao diện về code | `bash scripts/xuat_dashboard.sh` |
| Bật / tắt Airflow | `docker compose --profile airflow up -d` / `docker compose --profile airflow stop` |
| Xem DAG có lỗi nạp không | `docker exec airflow airflow dags list-import-errors` |
| Gỡ một mẻ streaming bị kẹt (tràn bộ nhớ lặp lại) | `bash scripts/go_me_ket.sh` |
| Mở Spark SQL để thử | `docker compose --profile jobs run --rm spark-tools spark-sql` |
| **Xóa sạch, làm lại từ đầu** | `docker compose --profile realtime --profile jobs down -v` |

Code Spark và `spark-defaults.conf` được gắn thẳng từ máy vào container: sửa xong chỉ cần restart, không cần build lại.

---

## Xử lý lỗi thường gặp

| Hiện tượng | Cách xử lý |
| --- | --- |
| `permission denied ... docker.sock` | `sudo usermod -aG docker $USER` rồi đăng xuất / đăng nhập lại |
| `Cannot connect to the Docker daemon` | `sudo systemctl start docker` |
| `silver-stream` hoặc `backfill` báo `Thieu PII_HMAC_KEY` | Thư mục hiện tại chưa có `.env` (thường do clone ra thư mục mới). Làm lại Bước 1, rồi `docker compose --profile realtime up -d --force-recreate silver-stream` |
| `producer` báo `Khong thay file /data/sparkov/fraudTest.csv` | Chưa giải nén dataset vào `datasets/sparkov/` (Bước 1) |
| `silver-stream` báo `Invalid S3 URI ... file:/opt/spark/checkpoints` | Đang chạy code cũ (Silver đọc bảng Bronze). `git pull` rồi `docker compose --profile realtime up -d --force-recreate silver-stream` |
| `No such service` khi `docker compose logs ...` | Service thuộc profile `realtime`: dùng `docker logs -f <tên>` |
| Build lỗi ở `ADD https://repo1.maven.org/...` | Mạng chập chờn khi tải thư viện Java. Chạy lại lệnh build |
| Container `Exited (137)` | Thiếu RAM: `docker stop producer`, đóng bớt ứng dụng, không chạy backfill cùng lúc với realtime |
| Job streaming tràn heap lặp đi lặp lại, stack trace có `catalyst ... canonicalized` | Thiếu dòng `spark.sql.constraintPropagation.enabled false` trong `docker/spark/spark-defaults.conf`. Thêm vào rồi `docker compose --profile realtime up -d --force-recreate bronze-stream silver-stream` |
| Job streaming tràn heap mãi ở cùng một mẻ quá lớn | `bash scripts/go_me_ket.sh` (xóa kế hoạch của mẻ chưa hoàn thành; không mất, không trùng dữ liệu) |
| Trino báo `server is still initializing` giữa chừng, `kiem_tra.sh` ra dấu `?` | Trino vừa bị tắt vì vượt RAM. Kiểm tra có file `docker/trino/jvm.config` (heap 2 GB) và `mem_limit: 3g`, rồi `docker compose up -d --force-recreate trino` |
| `gold` báo `TRAIN khong co giao dich gian lan nao` | Chưa nạp lịch sử: chạy backfill (Bước 4) trước |
| `gold` báo `CONG CHAT LUONG: precision ... < 0.5` | Thay đổi vừa rồi làm mô hình tệ đi trên TEST; bảng gold cũ được giữ nguyên. Xem `sql/check_gold.sql` câu 2 để so với lần trước |
| Mở `http://<IP máy>:8088` từ máy khác không được | Cố ý: mọi cổng chỉ mở cho `127.0.0.1`. Dùng `ssh -L 8088:localhost:8088 <máy>` nếu thật sự cần |
| `noi_airflow_co_san.sh` báo `docker-compose.override.yml da ton tai` | Dự án Airflow đã có file override của riêng nó: thêm tay các mục trong script (volumes, group_add, environment, env_file) vào file đó |
| Airflow báo lỗi nạp DAG `HOST_PROJECT_DIR chua dat` | Airflow riêng: đã bật từ thư mục khác, `cd` vào thư mục dự án rồi `docker compose --profile airflow up -d --force-recreate airflow`. Airflow có sẵn: chạy lại `bash scripts/noi_airflow_co_san.sh` |
| Task Airflow lỗi `Permission denied ... docker.sock` | Thiếu hoặc sai `DOCKER_GID` trong `.env`: `getent group docker \| cut -d: -f3`, sửa `.env`, rồi `--force-recreate airflow` |
| Task Airflow lỗi `No such image: lakehouse-dbt...` | Chưa build image dbt: `docker compose --profile jobs build dbt` |
| dbt: `assert_bronze_silver_reconcile` hoặc `assert_silver_gold_reconcile` thất bại | Luồng streaming chưa đuổi kịp, hoặc Silver có dữ liệu mới mà job gold chưa chạy lại. Đợi stream xong / chạy `gold`, rồi chạy lại dbt |
| Superset log có `LOI khi nap dashboard` | Trino chưa sẵn sàng hoặc chưa có `iceberg.marts`: chạy `docker compose --profile jobs run --rm dbt`, rồi `docker restart superset` |
| Dashboard hiện "No data" ở ô số | `marts.kpi_summary` trống: chạy job `gold` rồi `dbt` |
| `port is already allocated` | `sudo ss -ltnp \| grep <cổng>`; đổi số **bên trái** trong `ports:` |

Gặp lỗi khác: chạy `bash scripts/kiem_tra.sh` và gửi toàn bộ kết quả.

---

## Cấu trúc thư mục

```
Real-time-Banking-Lakehouse/
├── docker-compose.yml              # Toàn bộ hệ thống; profile: (mặc định) / realtime / jobs / airflow / bi
├── .env.example                    # Mẫu .env (khóa HMAC, mật khẩu) — .env thật không đưa lên GitHub
├── .github/workflows/ci.yml        # CI: lint, unit test, kiểm tra compose
├── datasets/sparkov/               # Dataset tải từ Kaggle (không đưa lên GitHub)
├── docker/
│   ├── spark/                      # Dockerfile Spark 3.5.9 + Iceberg + Kafka; spark-defaults.conf
│   ├── trino/                      # catalog/iceberg.properties, jvm.config (heap 2 GB)
│   ├── dbt/Dockerfile              # Image dbt-core + dbt-trino
│   ├── superset/                   # Dockerfile (Superset 6.1 + driver Trino), superset_config.py, init.sh
│   └── airflow/Dockerfile          # Airflow 3.3.2 + provider Docker
├── dbt/                            # Dự án dbt: models/marts/*.sql, tests/ (đối soát, cổng chất lượng)
├── airflow/dags/lakehouse_dags.py   # 3 DAG trong 1 file (Airflow 2.4+ và 3.x)
├── superset/                       # Dashboard dạng code: database, 7 dataset, 12 chart, 1 dashboard (YAML)
├── data_generator/replay.py        # Producer phát lại CSV vào Kafka theo nhịp thời gian
├── spark_jobs/
│   ├── bronze_ingestion.py         # Stream: Kafka -> Bronze + DLQ
│   ├── silver_transformation.py    # Stream: Kafka -> Silver
│   ├── batch_backfill.py           # Batch: CSV lịch sử -> Bronze + DLQ + Silver (MERGE)
│   ├── gold_scoring.py             # Batch: Silver -> đặc trưng, scorecard, cảnh báo, đánh giá
│   ├── iceberg_maintenance.py      # Batch: gộp file nhỏ, đo trước/sau -> ops.maintenance_log
│   └── common/
│       ├── schema.py               # Sự kiện chuẩn: CSV/Kafka -> JSON -> cột có kiểu
│       ├── validation.py           # 10 luật nghiệp vụ
│       ├── pii.py                  # HMAC, tuổi, khoảng cách
│       ├── tables.py               # DDL các bảng, bỏ trùng, biến đổi sang Silver
│       ├── gold.py                 # Đặc trưng theo thẻ, WoE, chấm điểm, precision/recall/AUC/AP
│       ├── versioning.py           # Tag Nessie cho mỗi lần xuất bản Gold, giữ N tag gần nhất
│       └── streaming.py            # Đọc Kafka, in tiến độ (độ trễ mẻ, Kafka còn dồn, bản ghi trễ bị bỏ)
├── tests/                          # 44 test (4 test DAG chỉ chạy nơi có Airflow, như CI) + 2 unit test dbt + dữ liệu mẫu tự sinh
├── Makefile                        # Lệnh tắt: make help / up / test / demo / gold / dbt / reset
├── sql/                            # check_bronze / check_silver / check_gold / check_marts cho Trino
└── scripts/
    ├── kiem_tra.sh                 # Kiểm tra sức khỏe toàn hệ thống bằng 1 lệnh
    ├── noi_airflow_co_san.sh       # Nối dự án vào Airflow có sẵn trên máy
    ├── go_me_ket.sh                # Gỡ mẻ streaming bị kẹt
    ├── reset.sh                    # Xóa sạch dữ liệu, làm lại từ đầu (hỏi xác nhận)
    ├── xuat_dashboard.sh           # Lưu dashboard Superset ngược về code
    ├── demo.sh                     # make demo: cả pipeline trên dữ liệu tự sinh
    └── tao_du_lieu_demo.py         # Sinh dữ liệu demo đúng định dạng Sparkov
```

## Bản đồ cổng

Mọi cổng chỉ mở cho `127.0.0.1` (chính máy này). Mật khẩu ghi dưới đây là mặc định, đổi được trong `.env`.

| Địa chỉ | Là gì |
| --- | --- |
| http://localhost:19120 | Nessie UI — branch, commit, danh sách bảng |
| http://localhost:9001 | Kho S3 (RustFS) — admin / password |
| http://localhost:8085 | Trino UI |
| http://localhost:8088 | Superset — admin / admin |
| http://localhost:8089 | Airflow riêng của dự án (không cần đăng nhập — chỉ dùng trên máy cá nhân) |
| http://localhost:4040 / 4041 / 4042 / 4043 / 4044 | Spark UI của Bronze / Silver / backfill / gold / maintenance |
| localhost:9092 | Kafka (cho chương trình chạy trên máy bạn) |

## Lộ trình

- [x] **Giai đoạn 1** — Nền móng: Kafka → Bronze + DLQ → Silver, HMAC, ghim phiên bản, Nessie, job như service, CI
- [x] **Giai đoạn 2** — Dữ liệu thật Sparkov: producer phát lại, batch backfill dùng chung code với stream, PII mở rộng
- [x] **Giai đoạn 3** — Gold: đặc trưng theo thẻ, scorecard WoE có lý do; TEST: precision 0,62 · recall 0,62 · F1 0,62
- [x] **Giai đoạn 4** — dbt (mart + test đối soát + cổng chất lượng), Airflow (gold → dbt hằng ngày, backfill theo tháng), bảo trì Iceberg đo trước/sau
- [x] **Giai đoạn 5** — Superset dashboard dạng code; độ trễ streaming p50/p95 đo thật
- [x] **Giai đoạn 5.1** — Sửa sau review: thêm đặc trưng `spend_24h` (tổng tiền thẻ tiêu trong 24 giờ trước) — TEST precision 0,62 → 0,71, recall 0,62 → 0,71, AP 0,66 → 0,79 (lựa chọn kiểm lại trên tập validation tách từ TRAIN); cổng chỉ mở cho 127.0.0.1, mật khẩu vào `.env`, cổng chất lượng ngay trong job gold, Average Precision + precision@k, log streaming (độ trễ mẻ, Kafka còn dồn, bản ghi trễ bị bỏ), README cho người clone từ GitHub
- [x] **Giai đoạn 5.2** — DAG bảo trì tự dừng stream an toàn (đợi mẻ dở xong rồi mới compaction), Nessie GC hằng tuần, một pool Spark cho mọi DAG
- [x] **Giai đoạn 5.3** — Trọng số scorecard bằng hồi quy logistic trên WoE, ngưỡng chọn trên tập validation: TEST precision 0,71 → 0,80, recall 0,71 → 0,76, AP 0,79 → 0,84
- [x] **Giai đoạn 5.4** — Phiên bản hóa scorecard (tag Nessie mỗi lần chạy), dbt `on_table_exists: replace` + freshness + contract + unit test, `make demo` không cần Kaggle (CI chạy ở job `e2e`)
- [ ] **Giai đoạn 6** — CD (đẩy image lên GHCR), benchmark trước/sau bảo trì, hoàn thiện README

## Nhật ký cải tiến

Ghi lại từng đợt cải tiến sau Giai đoạn 5: thay đổi gì, vì sao, và kết quả đo trước/sau. Các con số mô hình đều đo trên **TEST** (6 tháng cuối 2020, 555.719 giao dịch, 2.145 vụ gian lận) mà mô hình chưa từng thấy; mọi lựa chọn được quyết định trước trên tập validation tách từ TRAIN.

### Giai đoạn 5.1 — Bảo mật, cổng chất lượng, đặc trưng `spend_24h`

| Thay đổi | Trước | Sau |
| --- | --- | --- |
| Cổng của các service | Mở trên mọi địa chỉ mạng (`0.0.0.0`): máy khác cùng LAN/wifi vào được Airflow (giữ `docker.sock` = quyền root) | Chỉ mở cho `127.0.0.1` |
| Mật khẩu kho S3, Postgres của Airflow | Viết cứng trong `docker-compose.yml` và `iceberg.properties` | Đọc từ `.env` (`S3_ACCESS_KEY`, `S3_SECRET_KEY`, `AIRFLOW_DB_PASSWORD`); để trống = mặc định cũ |
| Đặc trưng | 8 đặc trưng; `amount_sum_24h` tính nhưng không dùng | Thêm `spend_24h` (tổng tiền thẻ tiêu trong 24 giờ trước) |
| Precision / recall / AP trên TEST | 0,62 / 0,62 / 0,66 | 0,71 / 0,71 / 0,79 |
| Thước đo | Precision, recall, F1, ROC-AUC | Thêm Average Precision và precision@20/ngày |
| Mô hình tệ đi | Vẫn ghi đè bảng gold, dbt báo đỏ sau đó | Job gold dừng **trước** khi ghi đè; lần chạy ghi vào `model_metrics` với `published = false`; dashboard giữ lần đạt gần nhất |
| Log streaming | Chỉ số bản ghi đọc được | Thêm thời gian xử lý mẻ, số tin Kafka còn dồn, số bản ghi bị watermark loại |
| Khác | CI cài pyspark 3.5.6; `producer.py` không dùng; tên file chart mất chữ "Đ" | CI cài 3.5.9 như image; xóa `producer.py`; `xuat_dashboard.sh` giữ chữ "Đ" |

### Giai đoạn 5.2 — Bảo trì an toàn, pool Spark, Nessie GC

| Thay đổi | Trước | Sau |
| --- | --- | --- |
| DAG `lakehouse_maintenance` | Chỉ chạy `compact_tables`, **không dừng stream** dù job bảo trì yêu cầu | `pause_streams` → `compact_tables` → `resume_streams` → `nessie_gc` |
| Mẻ streaming bị dừng giữa chừng | Không kiểm tra: compaction chen vào có thể làm mẻ chạy lại bị ghi trùng | Kiểm tra checkpoint 4 query; mẻ dở thì bật lại stream cho làm xong rồi mới compaction |
| Nhiều job Spark cùng lúc | Daily, backfill, bảo trì có thể chạy trùng giờ → tràn RAM máy 16 GB | Một pool `lakehouse_spark` 1 slot cho mọi task Spark |
| File cũ trên kho S3 | README ghi "Nessie GC lo" nhưng không có GC nào chạy → ổ đĩa đầy dần | Service `nessie-gc` hằng tuần, giữ lịch sử 7 ngày (`NESSIE_GC_CUTOFF`); thử thật: xóa 25 file thừa, bảng vẫn đọc đủ |

### Giai đoạn 5.3 — Trọng số scorecard bằng hồi quy logistic, ngưỡng chọn trên validation

| Thay đổi | Trước | Sau |
| --- | --- | --- |
| Điểm | Tổng WoE, mọi đặc trưng trọng số 1 → đặc trưng tương quan bị đếm đôi | Σ trọng số × WoE, trọng số = hồi quy logistic trên các cột WoE; đặc trưng sai dấu bị bỏ (`txn_count_1h`, `amount_vs_30d`) |
| Chọn ngưỡng | Trên chính TRAIN vừa học (lạc quan) | Trên validation 21/04 → 21/06/2020 với mô hình học trên phần TRAIN trước đó |
| Chọn mô hình trên validation (AP) | 0,835 | 0,890 |
| Precision / recall / AP trên TEST | 0,71 / 0,71 / 0,79 | **0,80 / 0,76 / 0,84** |
| Bảng `gold.scorecard` | WoE, IV | Thêm `weight`, `points`; đổi cột thì job tự thay bảng trong một commit |
| Thời gian job gold | ~1 phút | ~2,7 phút (học 2 lần: cho validation và cho mô hình cuối) |
### Giai đoạn 5.4 — Phiên bản hóa Gold, dbt an toàn hơn, chạy thử không cần Kaggle

| Thay đổi | Trước | Sau |
| --- | --- | --- |
| Phiên bản mô hình | `gold.scorecard` bị ghi đè mỗi lần chạy, không biết cảnh báo do bản scorecard nào sinh ra | Cột `run_id` ở `transaction_features`, `fraud_alerts`, `scorecard`; mỗi lần xuất bản gắn tag Nessie `gold-<thời gian>-<run_id>` (ghi vào `model_metrics.nessie_tag`), giữ 10 tag gần nhất. Thử thật: sửa bảng trên `main` (170 → 146 dòng), đọc qua tag vẫn đủ 170 dòng |
| dbt thay bảng | `on_table_exists: drop` — trong lúc build, dashboard thấy bảng biến mất; build lỗi giữa chừng thì mất mart | `replace` (`CREATE OR REPLACE` của Iceberg, một commit); thử thật 3 lần liên tiếp trên bảng đã có |
| Kiểu cột mart dashboard đọc | Đổi kiểu trong SQL thì dashboard vỡ âm thầm | Contract cho `kpi_summary`, `fct_daily_fraud`; thử cố ý đổi kiểu một cột → dbt chặn build |
| Logic SQL | Chỉ có data test trên dữ liệu thật | 2 unit test dbt (mức rủi ro thẻ; KPI đọc lần đã xuất bản); thử cố ý bỏ điều kiện `published` → unit test báo đỏ |
| Độ tươi dữ liệu | Tính tay trong `kiem_tra.sh` | `dbt source freshness` (cảnh báo sau 6 giờ với Bronze/Silver, 26 giờ với `model_metrics`), task `dbt_freshness` trong DAG daily |
| Chạy thử | Phải có tài khoản Kaggle, tải 480 MB | `make demo`: dữ liệu tự sinh có quy luật gian lận, cả pipeline batch ~10 phút, precision khoảng 0,71 · recall 0,71; CI chạy ở job `e2e`; tự dừng nếu máy đã có dữ liệu thật |
| Lệnh tắt | Gõ `docker compose --profile ... run --rm ...` | `Makefile`: `make help / up / test / demo / gold / dbt / gc / check / reset` |

> Mật khẩu mặc định `admin / password` chỉ dùng cho môi trường học tập trên máy cá nhân, và mọi cổng chỉ mở cho `127.0.0.1`. Đổi trong `.env` (xem `.env.example`).

---

## Phụ lục — Hướng dẫn cũ (giữ lại để tham khảo)

Các mục dưới đây là hướng dẫn của bản phát hành dạng file zip, trước khi dự án lên GitHub. Cách cài hiện tại là `git clone` (Bước 1); bản cũ đang chạy thì `git pull`.

### Nâng cấp từ Giai đoạn 1 (bạn đang có bản cũ chạy được)

Schema bảng đổi hoàn toàn, nên xóa dữ liệu cũ và chạy lại:

```bash
cd ~/realtime-banking-lakehouse4
unzip -o ~/Downloads/realtime-banking-lakehouse.zip -d .        # đè code mới, GIỮ file .env
cd realtime-banking-lakehouse
ls datasets/sparkov                                               # phải thấy fraudTrain.csv, fraudTest.csv
docker compose --profile realtime --profile jobs down -v --remove-orphans
docker compose --profile realtime --profile jobs build producer  # chỉ producer cần build lại
docker compose up -d
```

Sau đó làm tiếp từ **Bước 3**.

### Bước 1 bản cũ — lấy code từ file zip

```bash
mkdir -p ~/realtime-banking-lakehouse4 && cd ~/realtime-banking-lakehouse4
unzip -o ~/Downloads/realtime-banking-lakehouse.zip -d .
cd realtime-banking-lakehouse
```

### Bước 11 — Đẩy lên GitHub

```bash
git add .
git status            # KHÔNG được thấy .env hay datasets/
git commit -m "Giai doan 5: dashboard Superset dang code, do do tre p50/p95"
git push
```

Mỗi lần push, GitHub Actions tự chạy lint, unit test và kiểm tra `docker-compose.yml` (tab **Actions**).
