# Lệnh tắt cho các việc hay làm. Mỗi lệnh chỉ gọi docker compose / script có sẵn (xem README).
#   make help
.PHONY: help up down test demo backfill gold dbt maintenance backtest challenger reports gc check lint reset

help:           ## Liệt kê các lệnh
	@grep -E '^[a-z]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-12s %s\n", $$1, $$2}'

up:             ## Bật hạ tầng (kho S3, Nessie, Kafka, Trino)
	docker compose up -d

down:           ## Tắt mọi thứ, GIỮ dữ liệu
	docker compose --profile realtime --profile jobs --profile airflow --profile bi down

test:           ## Unit test trong container Spark
	docker compose --profile jobs run --rm spark-tools

demo:           ## Chạy cả pipeline trên dữ liệu tự sinh, không cần Kaggle
	bash scripts/demo.sh

backfill:       ## Nạp lịch sử fraudTrain.csv (dataset thật)
	docker compose --profile jobs run --rm backfill

gold:           ## Tính lại tầng Gold + điểm gian lận
	docker compose --profile jobs run --rm gold

dbt:            ## dbt build: mart + test đối soát + unit test + contract
	docker compose --profile jobs run --rm dbt build

maintenance:    ## Gộp file nhỏ Iceberg (tắt realtime trước)
	docker compose --profile jobs run --rm maintenance

backtest:       ## Backtest scorecard theo tháng (nhãn trễ 7 ngày, CI bootstrap)
	docker compose --profile jobs run --rm backtest

challenger:     ## Challenger EBM so với scorecard trên TEST
	docker compose --profile jobs run --rm challenger

reports:        ## Biểu đồ + phân tích gian lận lọt -> reports/ (sau gold/challenger)
	docker compose --profile jobs run --rm reports

gc:             ## Nessie GC: xóa file không còn commit nào dùng
	docker compose --profile jobs run --rm nessie-gc

check:          ## Kiểm tra sức khỏe toàn hệ thống
	bash scripts/kiem_tra.sh

lint:           ## flake8 giống CI (cần: pip install flake8==7.1.1)
	python3 -m flake8 --max-line-length 100 spark_jobs data_generator tests airflow/dags scripts ml

reset:          ## XÓA SẠCH dữ liệu (hỏi xác nhận)
	bash scripts/reset.sh
