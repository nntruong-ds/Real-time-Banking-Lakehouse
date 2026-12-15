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
  the training period; evaluated out-of-time on the last 6 months of 2020. Every alert carries
  human-readable reasons; a quality gate on the validation window keeps a worse model from being
  published.
- **Ops:** Iceberg compaction with before/after measurements, streaming latency p50/p95 measured
  end-to-end, every image version pinned, every container memory-limited, one-command health check.
- **Optional single streaming job** (`--profile realtime1`): one Kafka read per micro-batch, writing
  Bronze / DLQ / Silver with insert-only `MERGE` on natural keys — exactly-once that survives a
  SIGKILL mid-batch and a full replay from a fresh checkpoint, with one JVM instead of two.
- **Model monitoring:** PSI drift per feature and per month (catches the December-2020 holiday
  shift hidden in the overall TEST figure) and an EBM challenger under a fair, pre-set protocol.

### Fraud model at a glance

Out-of-time TEST: 6 months, 555,719 transactions, 2,145 frauds on 218 cards. Full details,
slices and limitations: **[model card](docs/model_card.md)**.

**Champion: Explainable Boosting Machine**, promoted over the original WoE scorecard by a rule
fixed before the comparison (monthly backtest with 7-day label delay: EBM wins 6 of 6 months,
mean AP 0.951 vs 0.846), exported to lookup tables and scored inside Spark with per-alert reason
codes (`amount=923-941`, `amount_sum_24h=4,706-5,197`, `txn_count_1h=>=4.5`).

| Head-to-head at the same 2,097 alerts | Scorecard | EBM | LightGBM (black-box ceiling) |
| --- | --- | --- | --- |
| Precision / recall | 0.785 / 0.768 | 0.897 / 0.877 | 0.900 / 0.880 |
| Average Precision | 0.841 | 0.951 | 0.950 |
| Compromised cards detected | 97.2% | 99.1% | 99.1% |
| Fraud amount lost before detection | 7.4% | 3.8% | 3.5% |
| False alerts at the scorecard's recall | 450 | 32 (−93%) | 40 |

EBM in production (its own validation-chosen threshold, ~8 alerts/day): precision 0.986, recall
0.744, December precision 0.978 (scorecard: 0.537).

- **Real-time scoring:** the streaming job scores each new transaction with the champion using the
  same feature function and lookup tables as the batch job — **20,000 / 20,000 identical scores**
  on a replay test, Kafka-to-score latency p50 17 s / p95 33 s.
- **Calibrated probabilities:** Platt scaling on the validation window, ECE 0.0001 on TEST; every
  score comes with a `fraud_probability`.
- **Error analysis:** transaction recall (74%) understates protection — 90.6% of fraud transactions
  are alerted or hit a card already flagged; real losses are 202 transactions, 8.2% of fraud
  dollars, mostly small daytime purchases that look like normal spending.
- **Live monitoring:** a dbt mart joins real-time scores back to matured labels (precision, recall,
  expected vs observed frauds, latency); a dbt test fails the build on any stream/batch score
  mismatch.

**Case study with charts:** [reports/](reports/README.md) — backtest with confidence intervals,
precision–recall, error analysis, drift heatmap, calibration.

- **Honest evaluation:** time-based split, point-in-time features (unit-tested against leakage),
  threshold and quality gate on a validation window, card-level metrics, precision@10/day reported
  against its ceiling (0.652 of a possible 0.735).
- **Measured iterations:** TEST AP 0.66 → 0.79 → 0.84 (24 h-spend feature, logistic weights on
  WoE, validation-chosen threshold); age removed as a feature (costs 0.005 validation AP).
- **Known weakness:** December precision drops to 0.54 (holiday spending looks like fraud bursts),
  matching the drift alarm — see the model card. *(Fixed by the EBM champion: 0.978.)*
- **Cost trade-off:** at an assumed USD 10 per review, a cost-optimal EBM threshold (~16
  alerts/day instead of ~8) cuts expected loss on TEST by 77% (USD 233k → 53k); the default stays
  F1 because it depends on analyst capacity.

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
> Tầng Gold tính đặc trưng theo thẻ, chấm điểm bằng **scorecard WoE** học trên lịch sử; trên 6 tháng cuối 2020 mà scorecard chưa từng thấy đạt **precision 0,79 · recall 0,77** (Average Precision 0,84) và phát hiện **97% số thẻ bị lộ** — tăng dần qua các bản: Giai đoạn 3 đạt precision 0,62 · recall 0,62, Giai đoạn 5.1 đạt 0,71 · 0,71, Giai đoạn 5.3 đạt 0,80 · 0,76 (5.6 bỏ đặc trưng tuổi: 0,785 · 0,768). Chi tiết: [model card](docs/model_card.md).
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
| Challenger (image tự build) | Mô hình EBM so với scorecard, đọc / ghi Iceberg bằng PyIceberg | `interpret-core 0.7.3`, `pyiceberg 0.10.0` |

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

**Kết quả đúng:** dòng cuối `68 passed, 1 skipped` (test DAG Airflow chỉ chạy ở nơi có cài Airflow, như CI).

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

**Chế độ gộp — 1 job thay cho 2, ít RAM hơn** (Đợt 3). Thay cho lệnh trên (chọn MỘT trong hai, không bật cả hai):

```bash
docker compose --profile realtime stop bronze-stream silver-stream    # nếu đang chạy chế độ 2 job
docker compose --profile realtime1 up -d
docker logs -f lakehouse-stream
```

Nếu đã có champion EBM (xem Bước 8, mục Challenger), job này còn **chấm điểm realtime** mỗi giao dịch mới vào `gold.realtime_scores` (điểm, `fraud_probability`, cảnh báo, lý do, `kafka_timestamp`, `scored_time`), bằng đúng hàm đặc trưng và bảng tra của job gold; log in `Cham diem realtime: champion EBM ...` lúc khởi động. Xem nhanh: `SELECT * FROM iceberg.gold.realtime_scores WHERE is_alert ORDER BY scored_time DESC LIMIT 10`.

**Giám sát realtime (DS-4).** Sau `dbt build` (Bước 9), mart `marts.fct_realtime_monitoring` cho mỗi ngày giao dịch: số giao dịch được chấm, cảnh báo, gian lận thật, precision / recall theo nhãn Silver, `expected_frauds` (tổng xác suất đã hiệu chỉnh — gần `frauds` nghĩa là calibration còn đúng), độ trễ p50 / p95. Nhãn gian lận về trễ nên chỉ tin các ngày `labels_mature = true` (cũ hơn 7 ngày so với giao dịch mới nhất, đổi bằng biến dbt `label_delay_days`). Test dbt `assert_realtime_batch_parity` báo lỗi nếu một giao dịch được cùng mô hình chấm khác điểm giữa stream và batch.

Job `lakehouse-stream` ([`spark_jobs/stream_ingestion.py`](spark_jobs/stream_ingestion.py)) đọc Kafka một lần; mỗi mẻ ghi Bronze, DLQ và Silver bằng `MERGE ... WHEN NOT MATCHED INSERT` theo khóa tự nhiên (Bronze/DLQ: partition + offset Kafka; Silver: `transaction_id`). Đổi qua lại hai chế độ không sinh bản trùng: job gộp đọc lại Kafka từ đầu và MERGE bỏ qua dòng đã có. Spark UI: http://localhost:4045.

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
4. Kết quả cuối trên TEST: precision, recall, F1, ROC-AUC, **Average Precision** (diện tích dưới đường precision-recall, hợp với dữ liệu gian lận rất lệch) và **precision@10/ngày** (nếu mỗi ngày người duyệt chỉ xem 10 cảnh báo điểm cao nhất, bao nhiêu % là gian lận thật) kèm **mức trần** của nó (ngày có ít hơn 10 vụ gian lận thì không thể đạt 1,0). Thêm một dòng **THEO THE**: tỷ lệ thẻ bị lộ được phát hiện, số giao dịch gian lận lọt qua trước cảnh báo đầu tiên, % tiền gian lận mất trước khi phát hiện.

Nếu precision hoặc recall trên **VALIDATION** (2 tháng cuối TRAIN) dưới mức tối thiểu (`MIN_VALID_PRECISION`, `MIN_VALID_RECALL`, mặc định 0,5; tên cũ `MIN_TEST_*` vẫn nhận), job dừng với dòng `CONG CHAT LUONG ...` và **giữ nguyên** các bảng gold cũ. TEST chỉ để báo cáo.

Job in thêm dòng `Chi phi tren VALIDATION ...`: chi phí kỳ vọng (tiền gian lận bỏ sót + `REVIEW_COST` USD mỗi cảnh báo, mặc định 10 — là giả định) ở ngưỡng đang chọn và ở ngưỡng rẻ nhất. Muốn chọn ngưỡng theo chi phí thay vì F1: `docker compose --profile jobs run --rm -e THRESHOLD_RULE=cost -e REVIEW_COST=10 gold` (sẽ có nhiều cảnh báo hơn; precision có thể dưới cổng 0,5 — hạ `MIN_VALID_PRECISION` nếu chấp nhận).

Khi champion là EBM, bảng `transaction_features` / `fraud_alerts` có thêm `fraud_probability` (xác suất gian lận đã hiệu chỉnh), mart `fct_alert_queue` cũng vậy.

Khi trong `gold.model_registry` có mô hình EBM `status = 'champion'` (xem mục Challenger bên dưới), job in `CHAMPION = EBM ...` và chấm điểm mọi giao dịch bằng EBM; scorecard vẫn được học và lưu làm dự phòng. Cột `model_type` (`ebm` / `scorecard`) ở `transaction_features`, `fraud_alerts`, `model_metrics` cho biết điểm do mô hình nào sinh ra.

Rồi xem chi tiết bằng [`sql/check_gold.sql`](sql/check_gold.sql): kết quả lần chạy mới nhất (câu 2), đặc trưng mạnh nhất (câu 4), hàng đợi cảnh báo kèm lý do (câu 6), gian lận bị bỏ sót (câu 7).

| Bảng | Chứa gì |
| --- | --- |
| `gold.transaction_features` | Mọi giao dịch: đặc trưng theo thẻ, điểm, có cảnh báo không, lý do, `run_id` của lần chạy sinh ra điểm |
| `gold.scorecard` | Bảng điểm: (đặc trưng, ô) → số giao dịch, tỷ lệ gian lận, WoE, IV, trọng số, points (= trọng số × WoE, đúng phần cộng vào điểm) |
| `gold.fraud_alerts` | Các giao dịch bị cảnh báo — hàng đợi cho người duyệt (kèm `run_id`) |
| `gold.model_metrics` | Precision/recall/F1/ROC-AUC/Average Precision/precision@k mỗi lần chạy, kể cả lần bị cổng chất lượng chặn (giữ lịch sử để so sánh); `nessie_tag` = tag Nessie của lần xuất bản |
| `gold.feature_drift` | PSI từng đặc trưng và điểm gian lận: TRAIN so với cả TEST và với từng tháng của TEST (log in `CANH BAO DRIFT` khi PSI > 0,25) |
| `gold.backtest_metrics` | Backtest theo tháng (scorecard và EBM): AP + khoảng tin cậy 95%, precision/recall, tỷ lệ thẻ phát hiện |
| `gold.model_registry` | Mô hình EBM đã xuất (bảng tra JSON), ngưỡng, kết quả validation/backtest, `status` = `champion` / `candidate` và lý do |

Chạy lại bao nhiêu lần cũng được: 3 bảng đầu được thay nguyên khối trong một commit Iceberg, `model_metrics` thêm dòng mới.

Mỗi lần xuất bản, log in dòng `Tag Nessie gold-... -> commit ...`. Đọc lại lakehouse đúng như lúc đó (ví dụ để huấn luyện lại hoặc kiểm toán một cảnh báo cũ) bằng cách trỏ catalog Spark vào tag thay vì `main`:

```bash
docker compose --profile jobs run --rm spark-tools spark-sql \
  --conf spark.sql.catalog.lakehouse.uri=http://nessie:19120/iceberg/<tên-tag>/
```

Danh sách tag: giao diện Nessie http://localhost:19120.

---

### Challenger EBM (tùy chọn)

So scorecard (champion) với một mô hình "glassbox" mạnh hơn — EBM, Explainable Boosting Machine — trên cùng đặc trưng và cùng TEST. EBM học trên TRAIN trước 21/04/2020 và chọn ngưỡng trên validation; champion dùng đúng các cảnh báo đã xuất bản. Job so ở 3 điểm: cùng **số cảnh báo**, cùng **recall** (cần bao nhiêu cảnh báo sai), và ngưỡng riêng của EBM:

```bash
docker compose --profile jobs build challenger      # lần đầu, image riêng có numpy / pandas / interpret
docker compose --profile jobs run --rm challenger   # ~2 phút
```

Kết quả ghi vào `gold.challenger_metrics` (champion và challenger mỗi lần chạy, cột `protocol` cho biết kiểu so; kèm metric theo thẻ) và `gold.challenger_terms` (mức quan trọng từng thành phần, kể cả tương tác cặp như `hour_of_day & secs_since_prev`). Champion vẫn là scorecard; challenger cho biết còn bỏ ngỏ bao nhiêu.

**Backtest và thăng hạng (DS-2).** Thứ tự đầy đủ:

```bash
docker compose --profile jobs run --rm backtest      # backtest scorecard 6 tháng (~12 phút)
docker compose --profile jobs build challenger       # lần đầu / khi Dockerfile đổi (có LightGBM)
docker compose --profile jobs run --rm challenger    # EBM + LightGBM, backtest EBM, xuất bảng tra, luật thăng hạng (~16 phút)
docker compose --profile jobs run --rm gold          # nếu EBM vừa thành champion: chấm điểm bằng EBM
```

Challenger so thêm **LightGBM** (mốc trần hộp đen) cùng giao thức, backtest EBM trên đúng 6 tháng của scorecard, xuất EBM thành bảng tra JSON và kiểm tra khớp điểm với `interpret`, rồi áp luật đặt trước: (1) bảng tra lệch < 1e-9, (2) validation qua cổng chất lượng, (3) backtest thắng ≥ 5/6 tháng, (4) AP trung bình hơn ≥ 0,02. Đạt cả 4 → `gold.model_registry` ghi `status = 'champion'` và log in `LUAT THANG HANG -> CHAMPION`; không đạt → `candidate` kèm lý do. Khi **đã có** champion EBM, ứng viên mới chỉ cần không tệ hơn champion đó (thắng ≥ 3/6 tháng, AP trung bình kém ≤ 0,005); champion cũ chuyển `retired`. Challenger cũng học **calibration** (Platt) và in bảng "khoảng xác suất / dự đoán / thực tế"; ngưỡng EBM theo chi phí: `-e THRESHOLD_RULE=cost`. Muốn quay về scorecard: đổi `status` của dòng champion sang `retired` (vd qua Trino: `UPDATE iceberg.gold.model_registry SET status = 'retired' WHERE status = 'champion'`) rồi chạy lại `gold`. Bỏ backtest để chạy nhanh: `-e CHALLENGER_BACKTEST=0`.

**Báo cáo và phân tích lỗi (DS-4).** Sau `gold` / `backtest` / `challenger`:

```bash
docker compose --profile jobs build challenger      # image có thêm matplotlib (tag 0.7.3-r2)
make reports                                         # = docker compose --profile jobs run --rm reports (~1 phút)
```

Script [`ml/reports.py`](ml/reports.py) đọc lại các bảng Gold và ghi vào [`reports/`](reports/): đường precision–recall trên TEST, AP backtest theo tháng kèm khoảng tin cậy (scorecard vs EBM), heatmap PSI, biểu đồ calibration, và [`reports/error_analysis.md`](reports/error_analysis.md) — gian lận bị lọt thuộc nhóm nào (lọt sau khi thẻ đã bị cảnh báo thì không mất tiền), lọt nhiều ở danh mục / khoảng tiền nào, cảnh báo sai rơi vào đâu. Mọi con số được tính lại từ bảng, không chép tay; câu chuyện tổng hợp: [`reports/README.md`](reports/README.md).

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
docker compose --profile jobs run --rm dbt           # dbt build: 8 bảng báo cáo + 29 test dữ liệu (đối soát, khớp điểm realtime) + 3 unit test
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
| `lakehouse_model_review` | 04:00 UTC thứ 7 | `backtest_scorecard` → `challenger` (học lại EBM + LightGBM, backtest, luật thăng hạng; lần chạy `lakehouse_daily` sau dùng champion mới). Cần build image challenger trước |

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
| Chạy luồng realtime bằng 1 job gộp (ít RAM hơn) | `docker compose --profile realtime1 up -d` (thay cho `--profile realtime`) |
| So scorecard với challenger EBM | `make challenger` |
| Backtest scorecard theo tháng | `make backtest` |
| Vẽ lại biểu đồ + phân tích gian lận lọt vào `reports/` | `make reports` |
| Hiệu năng mô hình trên luồng realtime theo ngày | `SELECT * FROM iceberg.marts.fct_realtime_monitoring ORDER BY event_date` |
| Chọn ngưỡng theo chi phí thay vì F1 | `docker compose --profile jobs run --rm -e THRESHOLD_RULE=cost gold` |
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
│   ├── airflow/Dockerfile          # Airflow 3.3.2 + provider Docker
│   └── challenger/Dockerfile       # Python + interpret (EBM) + PyIceberg cho challenger
├── dbt/                            # Dự án dbt: models/marts/*.sql, tests/ (đối soát, cổng chất lượng)
├── airflow/dags/lakehouse_dags.py   # 3 DAG trong 1 file (Airflow 2.4+ và 3.x)
├── superset/                       # Dashboard dạng code: database, 7 dataset, 12 chart, 1 dashboard (YAML)
├── data_generator/replay.py        # Producer phát lại CSV vào Kafka theo nhịp thời gian
├── spark_jobs/
│   ├── bronze_ingestion.py         # Stream: Kafka -> Bronze + DLQ
│   ├── silver_transformation.py    # Stream: Kafka -> Silver
│   ├── stream_ingestion.py         # Stream GỘP (profile realtime1): Kafka -> MERGE Bronze + DLQ + Silver
│   ├── batch_backfill.py           # Batch: CSV lịch sử -> Bronze + DLQ + Silver (MERGE)
│   ├── gold_scoring.py             # Batch: Silver -> đặc trưng, scorecard / EBM champion, cảnh báo, đánh giá
│   ├── gold_backtest.py            # Batch: backtest scorecard theo tháng, nhãn trễ 7 ngày, CI bootstrap
│   ├── iceberg_maintenance.py      # Batch: gộp file nhỏ, đo trước/sau -> ops.maintenance_log
│   └── common/
│       ├── schema.py               # Sự kiện chuẩn: CSV/Kafka -> JSON -> cột có kiểu
│       ├── validation.py           # 10 luật nghiệp vụ
│       ├── pii.py                  # HMAC, tuổi, khoảng cách
│       ├── tables.py               # DDL các bảng, bỏ trùng, biến đổi sang Silver
│       ├── gold.py                 # Đặc trưng theo thẻ, WoE, chấm điểm, precision/recall/AUC/AP
│       ├── versioning.py           # Tag Nessie cho mỗi lần xuất bản Gold, giữ N tag gần nhất
│       ├── ebm_scoring.py          # Chấm điểm EBM bằng bảng tra (Python thuần) + lý do cảnh báo
│       ├── champion.py             # Nạp champion từ registry, chấm điểm EBM trong Spark, xác suất (batch + stream dùng chung)
│       └── streaming.py            # Đọc Kafka, in tiến độ (độ trễ mẻ, Kafka còn dồn, bản ghi trễ bị bỏ)
├── tests/                          # 72 test (4 test DAG chỉ chạy nơi có Airflow, như CI) + 3 unit test dbt + dữ liệu mẫu tự sinh
├── docs/model_card.md              # Model card: dữ liệu, cách đánh giá, kết quả, theo tháng / nhóm tuổi / danh mục, giới hạn
├── ml/                             # Challenger EBM + LightGBM, xuất mô hình (challenger_ebm.py), luật thăng hạng (promotion.py), thước đo + bootstrap + calibration (metrics.py), fold backtest (backtest_folds.py), phân tích gian lận lọt (error_analysis.py), biểu đồ (reports.py)
├── reports/                        # Case study, phân tích lỗi và biểu đồ do ml/reports.py sinh từ bảng Gold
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
| http://localhost:4045 | Spark UI của job stream gộp (profile `realtime1`) |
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
- [x] **Giai đoạn 5.5 (Đợt 3)** — Job stream gộp exactly-once bằng MERGE (profile `realtime1`), drift PSI theo tháng, challenger EBM
- [x] **Giai đoạn 5.6 (DS-1)** — So challenger công bằng (cùng số cảnh báo / cùng recall), cổng chất lượng đọc VALIDATION, metric theo thẻ, precision@10 kèm mức trần, bỏ đặc trưng tuổi, [model card](docs/model_card.md)
- [x] **DS-2** — Backtest theo tháng có độ trễ nhãn + khoảng tin cậy, ngưỡng theo chi phí, đưa EBM lên champion (chấm điểm trong Spark bằng bảng tra, giữ lý do cảnh báo), LightGBM làm mốc trần
- [x] **DS-3** — Calibration (Platt, `fraud_probability`), chọn ngưỡng EBM theo chi phí trong challenger, so ứng viên mới với champion EBM hiện tại (luật "không tệ hơn"), chấm điểm realtime trong job stream gộp (khớp batch 20.000/20.000)
- [x] **DS-4** — Giám sát realtime theo nhãn đã về (`fct_realtime_monitoring`) + test dbt khớp điểm stream/batch, phân tích gian lận lọt (90,6% gian lận bị cảnh báo hoặc rơi vào thẻ đã bị cảnh báo; mất 8,2% tiền), thư mục [`reports/`](reports/README.md) với biểu đồ và case study, sửa các dòng cũ trong model card
- [ ] Để sau, chỉ khi cần: đổi catalog Nessie sang Iceberg JDBC
- [ ] **Giai đoạn 6** — CD (đẩy image lên GHCR), benchmark trước/sau bảo trì, hoàn thiện README

> Mật khẩu mặc định `admin / password` chỉ dùng cho môi trường học tập trên máy cá nhân, và mọi cổng chỉ mở cho `127.0.0.1`. Đổi trong `.env` (xem `.env.example`).
