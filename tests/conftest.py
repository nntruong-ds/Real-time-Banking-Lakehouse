import os
import sys

import pytest

HERE = os.path.dirname(__file__)
PATHS = [os.path.abspath(os.path.join(HERE, sub))
         for sub in ("../spark_jobs", "../data_generator", "../ml", ".")]
for p in PATHS:
    sys.path.insert(0, p)
# Python worker của Spark (chạy UDF, vd. chấm điểm EBM) là tiến trình riêng, không thấy sys.path ở
# trên: phải có trong PYTHONPATH trước khi tạo SparkSession. Image Spark đã đặt sẵn, CI thì không.
os.environ["PYTHONPATH"] = os.pathsep.join(
    PATHS + [p for p in os.environ.get("PYTHONPATH", "").split(os.pathsep) if p])


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    s = (SparkSession.builder
         .master("local[1]")
         .appName("unit-tests")
         .config("spark.sql.shuffle.partitions", "1")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC")
         # giống docker/spark/spark-defaults.conf (xem test_streaming_plan.py)
         .config("spark.sql.constraintPropagation.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def key():
    return b"0123456789abcdef0123456789abcdef0123456789abcdef"
