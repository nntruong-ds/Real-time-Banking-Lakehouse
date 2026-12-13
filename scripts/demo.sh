#!/usr/bin/env bash
# =============================================================================
# DEMO: chạy cả pipeline batch trên DỮ LIỆU TỰ SINH, không cần tải dataset Kaggle.
#
#     make demo            (hoặc: bash scripts/demo.sh)
#
# Các bước: sinh ~27 nghìn giao dịch đúng định dạng Sparkov (scripts/tao_du_lieu_demo.py) ->
# build image -> bật kho S3, Nessie, Trino -> backfill fraudTrain + fraudTest -> gold (đặc trưng,
# scorecard, cổng chất lượng, tag Nessie) -> bảo trì Iceberg -> dbt build (mart, test đối soát,
# unit test, contract) -> in bảng KPI. Khoảng 10 phút lần đầu (build image), ~3 phút các lần sau.
# Không chạy Kafka / streaming (cần dataset thật để có ý nghĩa; xem README Bước 5).
#
# Demo GHI vào lakehouse của dự án. Nếu máy đã có dữ liệu thật thì dừng lại, trừ khi DEMO_FORCE=1
# (dọn sạch trước bằng: bash scripts/reset.sh). CI chạy đúng script này ở job "e2e".
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")/.." || exit 1

step() { printf '\n\033[1;34m== %s\033[0m\n' "$*"; }

if docker volume inspect realtime-banking-lakehouse_object-data >/dev/null 2>&1 \
   && [ "${DEMO_FORCE:-0}" != "1" ]; then
  echo "May nay da co du lieu lakehouse (volume realtime-banking-lakehouse_object-data)."
  echo "Demo se ghi CHUNG vao do. Don sach truoc: bash scripts/reset.sh"
  echo "hoac van chay: DEMO_FORCE=1 make demo"
  exit 1
fi

step "1/8 Khoa bi mat PII_HMAC_KEY trong .env"
if ! grep -qs '^PII_HMAC_KEY=.\{32,\}' .env; then
  echo "PII_HMAC_KEY=$(python3 -c 'import secrets; print(secrets.token_hex(32))')" >> .env
  echo "Da tao khoa moi trong .env"
else
  echo "Da co khoa, giu nguyen"
fi

step "2/8 Sinh du lieu demo vao datasets/demo/"
python3 -I scripts/tao_du_lieu_demo.py datasets/demo

step "3/8 Build image Spark + dbt (lan dau 5-15 phut)"
docker compose --profile jobs build backfill dbt

step "4/8 Bat kho S3, Nessie, Trino"
docker compose up -d nessie trino
for i in $(seq 1 60); do
  [ "$(docker inspect -f '{{.State.Health.Status}}' trino 2>/dev/null)" = "healthy" ] && break
  sleep 5
done
[ "$(docker inspect -f '{{.State.Health.Status}}' trino)" = "healthy" ] \
  || { echo "Trino chua san sang sau 5 phut"; docker compose logs --tail 50 trino nessie; exit 1; }

step "5/8 Backfill: fraudTrain (2019 -> 06/2020) va fraudTest (06 -> 12/2020) bang job batch"
docker compose --profile jobs run --rm backfill --file /data/demo/fraudTrain.csv
docker compose --profile jobs run --rm backfill --file /data/demo/fraudTest.csv

step "6/8 Gold: dac trung, scorecard, cong chat luong, tag Nessie"
docker compose --profile jobs run --rm gold

step "7/8 Bao tri Iceberg (gop file nho, do truoc/sau)"
docker compose --profile jobs run --rm maintenance

step "8/8 dbt build: mart + test doi soat + unit test + contract"
docker compose --profile jobs run --rm dbt build

printf '\n\033[1;32m== DEMO XONG ==\033[0m  Ket qua (marts.kpi_summary):\n'
docker exec trino trino --output-format ALIGNED --execute "
  SELECT precision, recall, average_precision, frauds, frauds_caught, pct_fraud_amount_caught
  FROM iceberg.marts.kpi_summary"
echo "Tiep theo: docker exec -it trino trino   (xem sql/check_gold.sql, sql/check_marts.sql)"
