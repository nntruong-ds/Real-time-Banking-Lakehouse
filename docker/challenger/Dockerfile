# Image chạy challenger EBM (Explainable Boosting Machine, thư viện interpret của Microsoft).
# Tách khỏi image Spark: EBM cần numpy / pandas / scikit-learn, image Spark không có và không cần.
# Đọc / ghi bảng Iceberg qua PyIceberg (REST catalog của Nessie) — không cần Spark hay Trino.
FROM python:3.12.7-slim

# LightGBM cần thư viện OpenMP (libgomp), image slim không có sẵn
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
      numpy==2.1.3 pandas==2.2.3 scipy==1.14.1 scikit-learn==1.5.2 joblib==1.4.2 \
      pyarrow==18.1.0 "pyiceberg[pyarrow]==0.10.0" interpret-core==0.7.3 \
      fsspec==2024.10.0 s3fs==2024.10.0 lightgbm==4.5.0 matplotlib==3.9.2
# s3fs: Nessie trả về cho mỗi bảng py-io-impl = FsspecFileIO và bật ký request S3 qua Nessie
# (s3.remote-signing-enabled), ghi đè cấu hình phía client -> PyIceberg đọc S3 bằng fsspec/s3fs.
# matplotlib (DS-4): ml/reports.py vẽ biểu đồ vào reports/ bằng chính image này.

ENV PYTHONUNBUFFERED=1
WORKDIR /opt/app
ENTRYPOINT ["python3", "/opt/app/ml/challenger_ebm.py"]
