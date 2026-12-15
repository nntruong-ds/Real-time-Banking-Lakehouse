"""
Spark job Gold — đặc trưng theo thẻ + chấm điểm gian lận (scorecard WoE) + đo kết quả.

    lakehouse.silver.transactions
        │  card_features(): đếm/tổng/trung bình theo thẻ, chỉ nhìn về quá khứ
        ▼
    chia TRAIN (trước SPLIT_TIME) / TEST (từ SPLIT_TIME)
        │  chọn tỷ lệ cảnh báo trên VALIDATION (2 tháng cuối TRAIN, mô hình học trên phần trước)
        │  train_scorecard() + fit_feature_weights(): học WoE + trọng số trên TOÀN BỘ TRAIN
        │  apply_scorecard(): điểm = Σ trọng số × WoE, lý do cho MỌI giao dịch
        │  đo precision/recall/AUC/AP trên TEST ở đúng tỷ lệ cảnh báo đã chọn
        │  CỔNG CHẤT LƯỢNG: VALIDATION dưới mức tối thiểu -> KHÔNG ghi đè 3 bảng dưới, job báo lỗi
        ▼
    lakehouse.gold.transaction_features   mọi giao dịch: đặc trưng, điểm, lý do, có cảnh báo không
    lakehouse.gold.scorecard              bảng điểm: (đặc trưng, ô) -> WoE, IV, trọng số, points
    lakehouse.gold.fraud_alerts           giao dịch bị cảnh báo (hàng đợi cho người duyệt)
    lakehouse.gold.model_metrics          kết quả đánh giá, MỖI lần chạy thêm dòng mới
    lakehouse.gold.feature_drift          PSI từng đặc trưng + điểm: TRAIN so với TEST / từng tháng
    tag Nessie gold-<thời gian>-<run_id>  ảnh chụp lakehouse lúc xuất bản (common/versioning.py)

Chạy lại bao nhiêu lần cũng được: dữ liệu 3 bảng đầu được thay nguyên khối trong một commit
(atomic), bảng model_metrics giữ lịch sử để so sánh các lần chạy — kể cả lần bị cổng chất lượng
chặn (published = false, để biết vì sao); dashboard (marts.kpi_summary) đọc lần published gần nhất,
khớp với dữ liệu đang nằm trong 3 bảng gold.

Chạy:   docker compose --profile jobs run --rm gold
"""

import os
import time
import uuid
from datetime import datetime, timezone

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.gold import (ALERT_RATES, FEATURE_COLS, FEATURE_NAMES, FEATURES, PSI_WARN,
                         add_bins, add_score_decile, apply_scorecard,
                         average_precision, card_features, choose_threshold, evaluate,
                         expected_cost,
                         feature_drift, fit_feature_weights, information_values,
                         card_level_metrics, precision_at_k_ceiling, precision_at_k_daily,
                         roc_auc, scorecard_with_weights, thresholds_for_rates,
                         train_scorecard, with_split, woe_columns)
from common.ebm_scoring import EbmModel
from common.tables import SILVER_TABLE
from common.versioning import create_tag, prune_tags, tag_name

GOLD_NS = "lakehouse.gold"
FEATURES_TABLE = f"{GOLD_NS}.transaction_features"
SCORECARD_TABLE = f"{GOLD_NS}.scorecard"
ALERTS_TABLE = f"{GOLD_NS}.fraud_alerts"
METRICS_TABLE = f"{GOLD_NS}.model_metrics"
DRIFT_TABLE = f"{GOLD_NS}.feature_drift"
REGISTRY_TABLE = f"{GOLD_NS}.model_registry"
# Đặc trưng thô mà EBM dùng (xem ml/challenger_ebm.py FEATURES); đều có sẵn sau card_features()
EBM_INPUTS = ["amount", "category", "hour_of_day", "distance_km", "txn_count_1h", "txn_count_24h",
              "amount_sum_24h", "card_avg_amount_30d", "amount_ratio_30d", "secs_since_prev"]
CARD_COLS = ["card_recall", "frauds_before_alert_median", "fraud_amount_lost_pct"]
SCORECARD_COLS = ["feature", "bin", "n_total", "n_fraud", "fraud_rate", "woe", "iv",
                  "weight", "points", "run_id"]

# Ranh giới giữa fraudTrain.csv (kết thúc 21/06/2020 12:13) và fraudTest.csv (bắt đầu 12:14)
SPLIT_TIME = os.getenv("SPLIT_TIME", "2020-06-21 12:14:00")
# 2 tháng cuối TRAIN làm VALIDATION để chọn tỷ lệ cảnh báo (ngưỡng)
VALID_START = os.getenv("VALID_START", "2020-04-21 00:00:00")
# Cổng chất lượng đọc VALIDATION (không đọc TEST: lúc xuất bản thật chưa có nhãn của tương lai;
# TEST chỉ để báo cáo). Cùng mức với dbt_project.yml -> vars (min_precision, min_recall).
# MIN_TEST_* là tên cũ, vẫn nhận để không hỏng cấu hình có sẵn.
MIN_VALID_PRECISION = float(os.getenv("MIN_VALID_PRECISION",
                                      os.getenv("MIN_TEST_PRECISION", "0.5")))
MIN_VALID_RECALL = float(os.getenv("MIN_VALID_RECALL", os.getenv("MIN_TEST_RECALL", "0.5")))
# Số cảnh báo người duyệt xem được mỗi ngày (cho precision@k). Scorecard phát ~10 cảnh báo/ngày
# trên TEST, nên k = 10 mới là ràng buộc thật (k = 20 thì gần như mọi cảnh báo đều nằm trong top-k).
REVIEW_PER_DAY = int(os.getenv("REVIEW_PER_DAY", "10"))
# Cách chọn ngưỡng trên VALIDATION: "f1" (mặc định) hoặc "cost" (chi phí kỳ vọng thấp nhất =
# tiền gian lận bỏ sót + REVIEW_COST USD mỗi cảnh báo). Đo trên dữ liệu thật: với 10 USD/lần
# duyệt, "cost" giảm chi phí ~45% nhưng cần gấp ~4 lần số cảnh báo (precision ~0,25, trượt cổng
# precision 0,5) -> mặc định giữ "f1" cho vừa năng lực duyệt ~11 cảnh báo/ngày; job luôn in và
# lưu đường chi phí để thấy đánh đổi. REVIEW_COST là GIẢ ĐỊNH, đổi theo thực tế.
THRESHOLD_RULE = os.getenv("THRESHOLD_RULE", "f1")
REVIEW_COST = float(os.getenv("REVIEW_COST", "10"))
# Tag Nessie cho mỗi lần xuất bản; giữ GOLD_TAG_KEEP tag gần nhất (0 = không gắn tag)
NESSIE_API = os.getenv("NESSIE_API", "http://nessie:19120/api/v2")
GOLD_TAG_KEEP = int(os.getenv("GOLD_TAG_KEEP", "10"))

METRICS_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("run_time", T.TimestampType()),
    T.StructField("split", T.StringType()),
    T.StructField("target_alert_rate", T.DoubleType()),
    T.StructField("threshold", T.DoubleType()),
    T.StructField("n", T.LongType()),
    T.StructField("alerts", T.LongType()),
    T.StructField("alert_rate", T.DoubleType()),
    T.StructField("tp", T.LongType()),
    T.StructField("fp", T.LongType()),
    T.StructField("fn", T.LongType()),
    T.StructField("precision", T.DoubleType()),
    T.StructField("recall", T.DoubleType()),
    T.StructField("f1", T.DoubleType()),
    T.StructField("roc_auc", T.DoubleType()),
    T.StructField("is_chosen", T.BooleanType()),
    T.StructField("average_precision", T.DoubleType()),
    T.StructField("precision_at_k", T.DoubleType()),
    T.StructField("k_per_day", T.IntegerType()),
    T.StructField("published", T.BooleanType()),
    T.StructField("nessie_tag", T.StringType()),
    T.StructField("precision_at_k_max", T.DoubleType()),
    T.StructField("card_recall", T.DoubleType()),
    T.StructField("frauds_before_alert_median", T.DoubleType()),
    T.StructField("fraud_amount_lost_pct", T.DoubleType()),
    T.StructField("caught_amount", T.DoubleType()),
    T.StructField("missed_amount", T.DoubleType()),
    T.StructField("expected_cost", T.DoubleType()),
    T.StructField("review_cost", T.DoubleType()),
    T.StructField("model_type", T.StringType()),
])

CREATE_METRICS = f"""
CREATE TABLE IF NOT EXISTS {METRICS_TABLE} (
    run_id STRING, run_time TIMESTAMP, split STRING, target_alert_rate DOUBLE,
    threshold DOUBLE, n BIGINT, alerts BIGINT, alert_rate DOUBLE,
    tp BIGINT, fp BIGINT, fn BIGINT, precision DOUBLE, recall DOUBLE, f1 DOUBLE,
    roc_auc DOUBLE, is_chosen BOOLEAN,
    average_precision DOUBLE, precision_at_k DOUBLE, k_per_day INT, published BOOLEAN,
    nessie_tag STRING, precision_at_k_max DOUBLE, card_recall DOUBLE,
    frauds_before_alert_median DOUBLE, fraud_amount_lost_pct DOUBLE,
    caught_amount DOUBLE, missed_amount DOUBLE, expected_cost DOUBLE, review_cost DOUBLE,
    model_type STRING
) USING iceberg
"""
# Cột thêm sau khi bảng đã có (bảng tạo từ phiên bản trước): tự ALTER TABLE, không mất lịch sử
METRICS_ADDED_COLS = [("average_precision", "DOUBLE"), ("precision_at_k", "DOUBLE"),
                      ("k_per_day", "INT"), ("published", "BOOLEAN"),
                      ("nessie_tag", "STRING"), ("precision_at_k_max", "DOUBLE"),
                      ("card_recall", "DOUBLE"), ("frauds_before_alert_median", "DOUBLE"),
                      ("fraud_amount_lost_pct", "DOUBLE"), ("caught_amount", "DOUBLE"),
                      ("missed_amount", "DOUBLE"), ("expected_cost", "DOUBLE"),
                      ("review_cost", "DOUBLE"), ("model_type", "STRING")]


def log(msg: str) -> None:
    print(f"[gold] {msg}", flush=True)


def replace_table(spark, df, table: str, partition_by_month: bool = True) -> None:
    """Thay toàn bộ dữ liệu bảng trong MỘT commit Iceberg (không ai thấy bảng dở dang).

    Lần đầu: tạo bảng. Các lần sau: ghi đè mọi dòng (overwrite với điều kiện TRUE) —
    một commit bình thường, không phải tạo lại bảng, nên lịch sử snapshot vẫn còn.
    Cột đổi so với bảng đang có (phiên bản code mới): thay cả định nghĩa bảng lẫn dữ liệu
    trong một commit (CREATE OR REPLACE), vẫn giữ lịch sử.
    """
    if spark.catalog.tableExists(table):
        if spark.table(table).columns == df.columns:
            df.writeTo(table).overwrite(F.lit(True))
            return
        log(f"{table}: cot thay doi -> CREATE OR REPLACE")
        w = (df.writeTo(table).using("iceberg")
             .tableProperty("write.parquet.compression-codec", "zstd"))
        if partition_by_month:
            w = w.partitionedBy(F.months("event_time"))
        w.createOrReplace()
        return
    w = (df.writeTo(table).using("iceberg")
         .tableProperty("write.parquet.compression-codec", "zstd"))
    if partition_by_month:
        w = w.partitionedBy(F.months("event_time"))
    w.create()


def ensure_metrics_table(spark) -> None:
    spark.sql(CREATE_METRICS)
    have = set(spark.table(METRICS_TABLE).columns)
    missing = [f"{c} {t}" for c, t in METRICS_ADDED_COLS if c not in have]
    if missing:
        spark.sql(f"ALTER TABLE {METRICS_TABLE} ADD COLUMNS ({', '.join(missing)})")


def quality_gate(chosen) -> list:
    """Các lý do KHÔNG được xuất bản kết quả (rỗng = đạt), xét trên dòng VALIDATION ở tỷ lệ cảnh
    báo đã chọn. Không có dòng nào để xét thì không chặn."""
    if not chosen:
        return []
    fails = []
    if chosen["precision"] < MIN_VALID_PRECISION:
        fails.append(f"precision {chosen['precision']:.3f} < {MIN_VALID_PRECISION}")
    if chosen["recall"] < MIN_VALID_RECALL:
        fails.append(f"recall {chosen['recall']:.3f} < {MIN_VALID_RECALL}")
    return fails


def publish_tag(run_time: datetime, run_id: str):
    """Gắn tag Nessie cho lần xuất bản này, xóa tag cũ. Lỗi (Nessie không trả lời...) chỉ
    cảnh báo: dữ liệu gold đã ghi xong, thiếu tag không phải lý do để job báo lỗi."""
    if GOLD_TAG_KEEP <= 0:
        return None
    name = tag_name(run_time, run_id)
    try:
        ref_hash = create_tag(NESSIE_API, name)
        deleted = prune_tags(NESSIE_API, GOLD_TAG_KEEP)
    except Exception as e:                              # noqa: BLE001 — chỉ cảnh báo
        log(f"CANH BAO: khong gan duoc tag Nessie {name}: {e}")
        return None
    log(f"Tag Nessie {name} -> commit {ref_hash[:12]}"
        + (f" (xoa {len(deleted)} tag cu, giu {GOLD_TAG_KEEP})" if deleted else ""))
    return name


def load_champion(spark):
    """Dòng mới nhất có status = 'champion' trong gold.model_registry (EBM đã qua luật thăng hạng
    của ml/challenger_ebm.py), hoặc None -> dùng scorecard."""
    if not spark.catalog.tableExists(REGISTRY_TABLE):
        return None
    return (spark.table(REGISTRY_TABLE).where("status = 'champion'")
            .orderBy(F.desc("created_at")).first())


def score_with_ebm(df, model_json: str):
    """Thay cột score / reasons bằng điểm EBM chấm từ bảng tra (Python thuần, không cần numpy).
    Python UDF chậm hơn biểu thức Spark nhưng chỉ một lần quét (~1-2 phút cho 1,85 triệu dòng)."""
    model = EbmModel.from_json(model_json)
    out = T.StructType([T.StructField("score", T.DoubleType()),
                        T.StructField("reasons", T.ArrayType(T.StringType()))])

    @F.udf(out)
    def ebm(row):
        score, reasons = model.score_and_reasons(row.asDict())
        return score, reasons

    return (df.withColumn("_ebm", ebm(F.struct(*EBM_INPUTS)))
            .withColumn("score", F.col("_ebm.score"))
            .withColumn("reasons", F.col("_ebm.reasons"))
            .drop("_ebm"))


def learn(df) -> tuple:
    """WoE + trọng số đặc trưng học trên df. Trả về (dòng scorecard, {đặc trưng: trọng số})."""
    rows = train_scorecard(df).collect()
    return rows, fit_feature_weights(woe_columns(df, rows))


def main():
    started = time.time()
    run_id = str(uuid.uuid4())
    spark = SparkSession.builder.appName("gold_scoring").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {GOLD_NS}")

    # 1. Đặc trưng ---------------------------------------------------------------
    log(f"Doc {SILVER_TABLE}, tinh dac trung theo the...")
    binned = (add_bins(with_split(card_features(spark.table(SILVER_TABLE)), SPLIT_TIME))
              .persist(StorageLevel.DISK_ONLY))
    counts = {r["split"]: (r["n"], r["frauds"]) for r in
              binned.groupBy("split").agg(F.count(F.lit(1)).alias("n"),
                                          F.sum("is_fraud").alias("frauds")).collect()}
    n_train, f_train = counts.get("train", (0, 0))
    n_test, f_test = counts.get("test", (0, 0))
    log(f"{n_train + n_test:,} giao dich | TRAIN (truoc {SPLIT_TIME}): {n_train:,} "
        f"({f_train or 0:,} gian lan) | TEST: {n_test:,} ({f_test or 0:,} gian lan)")
    if not n_train or not f_train:
        raise SystemExit("[gold] TRAIN khong co giao dich gian lan nao -> chua hoc duoc. "
                         "Da chay backfill (Buoc 2.7) chua?")

    train = binned.where("split = 'train'")

    # 2. Chọn tỷ lệ cảnh báo trên VALIDATION --------------------------------------
    #    Học trên TRAIN trước VALID_START, chọn tỷ lệ có F1 cao nhất trên phần TRAIN từ
    #    VALID_START: không chọn ngưỡng trên chính dữ liệu vừa học (lạc quan quá).
    in_valid = F.col("event_time") >= F.to_timestamp(F.lit(VALID_START))
    tv = train.withColumn("split", F.when(in_valid, "valid").otherwise("fit"))
    n_valid_fraud = tv.where("split = 'valid'").agg(F.sum("is_fraud")).first()[0] or 0
    metrics_v, aucs_v, aps_v, p_at_k_v, p_max_v = [], {}, {}, {}, {}
    if n_valid_fraud:
        rows_v, weights_v = learn(tv.where("split = 'fit'"))
        scored_v = apply_scorecard(tv, rows_v, weights_v).persist(StorageLevel.DISK_ONLY)
        metrics_v = [m for m in evaluate(scored_v, thresholds_for_rates(
            scored_v.where("split = 'fit'"), ALERT_RATES)) if m["split"] == "valid"]
        aucs_v, aps_v = roc_auc(scored_v), average_precision(scored_v)
        p_at_k_v = precision_at_k_daily(scored_v, REVIEW_PER_DAY)
        p_max_v = precision_at_k_ceiling(scored_v, REVIEW_PER_DAY)
        scored_v.unpersist()
        chosen_rate = choose_threshold(metrics_v, "valid", THRESHOLD_RULE,
                                       REVIEW_COST)["target_alert_rate"]
        log(f"Ty le canh bao chon tren VALIDATION (tu {VALID_START}, luat {THRESHOLD_RULE}): "
            f"{chosen_rate:.2%}")
        # Đánh đổi chi phí (luôn in, kể cả khi luật là f1): REVIEW_COST USD mỗi cảnh báo
        best_cost = choose_threshold(metrics_v, "valid", "cost", REVIEW_COST)
        cur = next(m for m in metrics_v if m["target_alert_rate"] == chosen_rate)
        log(f"Chi phi tren VALIDATION ({REVIEW_COST:g} USD/canh bao + tien gian lan bo sot): "
            f"nguong dang chon {expected_cost(cur, REVIEW_COST):,.0f} USD "
            f"({cur['alerts']:,} canh bao) | toi uu chi phi o ty le "
            f"{best_cost['target_alert_rate']:.2%}: "
            f"{expected_cost(best_cost, REVIEW_COST):,.0f} USD ({best_cost['alerts']:,} canh bao)")
    else:
        chosen_rate = None
        log(f"VALIDATION (tu {VALID_START}) khong co gian lan -> chon nguong tren TRAIN")

    # 3. Scorecard + trọng số học trên TOÀN BỘ TRAIN ------------------------------
    scorecard_rows, weights = learn(train)
    log(f"Scorecard: {len(FEATURES)} dac trung, {len(scorecard_rows)} o. "
        "Suc manh (IV) va trong so (hoi quy logistic tren WoE) tung dac trung:")
    for name, iv in information_values(scorecard_rows):
        level = ("manh" if iv > 0.3 else "trung binh" if iv >= 0.1
                 else "yeu" if iv >= 0.02 else "vo dung")
        note = "  (bo: trung thong tin voi dac trung khac)" if not weights[name] else ""
        log(f"   {name:<16} IV = {iv:7.3f}  ({level:<10}) trong so {weights[name]:6.3f}{note}")

    scored = apply_scorecard(binned, scorecard_rows, weights).persist(StorageLevel.DISK_ONLY)

    # 4. Ngưỡng = phân vị điểm TRAIN ở tỷ lệ đã chọn; đo trên TEST ------------------
    thresholds = thresholds_for_rates(scored.where("split = 'train'"), ALERT_RATES)
    metrics = evaluate(scored, thresholds)
    aucs = roc_auc(scored)
    aps = average_precision(scored)
    p_at_k = precision_at_k_daily(scored, REVIEW_PER_DAY)
    p_max = precision_at_k_ceiling(scored, REVIEW_PER_DAY)
    if chosen_rate is None:
        chosen_rate = choose_threshold(metrics, "train", THRESHOLD_RULE,
                                       REVIEW_COST)["target_alert_rate"]
    chosen = next(m for m in metrics
                  if m["split"] == "train" and m["target_alert_rate"] == chosen_rate)
    threshold = chosen["threshold"]
    log(f"Nguong: score >= {threshold:.3f} (canh bao ~{chosen['alert_rate']:.2%} giao dich train)")

    # 4b. EBM đã được thăng hạng -> chấm điểm bằng EBM (scorecard vẫn học và lưu làm dự phòng)
    champ_model, model_type = load_champion(spark), "scorecard"
    if champ_model is not None:
        model_type = "ebm"
        log(f"CHAMPION = EBM (model_id {champ_model['model_id'][:8]}, hoc den "
            f"{champ_model['trained_until']:%Y-%m-%d}, nguong chon tren validation "
            f"{champ_model['threshold']:.3f} ~ ty le {champ_model['alert_rate']:.2%})")
        scored.unpersist()
        in_valid = (F.col("split") == "train") & (F.col("event_time") >= F.to_timestamp(
            F.lit(VALID_START)))
        scored = (score_with_ebm(scored, champ_model["model_json"])
                  .withColumn("split", F.when(in_valid, "valid").otherwise(F.col("split")))
                  .persist(StorageLevel.DISK_ONLY))
        chosen_rate, threshold = champ_model["alert_rate"], champ_model["threshold"]
        grid = thresholds_for_rates(scored.where("split = 'train'"), ALERT_RATES)
        all_m = evaluate(scored, [(r, t) for r, t in grid if r != chosen_rate]
                         + [(chosen_rate, threshold)])
        metrics = [m for m in all_m if m["split"] != "valid"]
        metrics_v = [m for m in all_m if m["split"] == "valid"]
        aucs, aps = roc_auc(scored), average_precision(scored)
        p_at_k = precision_at_k_daily(scored, REVIEW_PER_DAY)
        p_max = precision_at_k_ceiling(scored, REVIEW_PER_DAY)
        aucs_v, aps_v, p_at_k_v, p_max_v = aucs, aps, p_at_k, p_max
        chosen = next(m for m in metrics
                      if m["split"] == "train" and m["target_alert_rate"] == chosen_rate)
        # ghi lại về 'train' cho bảng gold (giữ nguyên giá trị split train / test của bảng)
        scored = scored.withColumn("split", F.when(F.col("split") == "valid", "train")
                                   .otherwise(F.col("split")))

    log("Bang danh doi tren TEST (du lieu scorecard CHUA TUNG thay):")
    log(f"   {'canh bao':>9} {'precision':>10} {'recall':>8} {'F1':>6}  nguong")
    for m in metrics:
        if m["split"] == "test":
            mark = "  <- nguong chon" if m["target_alert_rate"] == chosen_rate else ""
            log(f"   {m['alert_rate']:>9.2%} {m['precision']:>10.3f} {m['recall']:>8.3f} "
                f"{m['f1']:>6.3f}  {m['threshold']:.3f}{mark}")
    test_chosen = next((m for m in metrics
                        if m["split"] == "test" and m["target_alert_rate"] == chosen_rate), None)
    gate_row = next((m for m in metrics_v if m["target_alert_rate"] == chosen_rate), chosen)

    # Đo theo THẺ ở ngưỡng đã chọn (train / test của mô hình cuối)
    final = (scored.withColumn("is_alert", F.col("score") >= F.lit(threshold))
             .withColumn("run_id", F.lit(run_id))       # điểm này do lần chạy / mô hình nào
             .withColumn("model_type", F.lit(model_type)))
    cards = card_level_metrics(final)

    # 5. Cổng chất lượng: không đạt thì chỉ ghi lịch sử, giữ nguyên bảng gold cũ ------
    #    model_metrics: dòng train / test của mô hình cuối + dòng valid (mô hình dùng chọn ngưỡng)
    aucs.update({k: v for k, v in aucs_v.items() if k == "valid"})
    aps.update({k: v for k, v in aps_v.items() if k == "valid"})
    p_at_k.update({k: v for k, v in p_at_k_v.items() if k == "valid"})
    p_max.update({k: v for k, v in p_max_v.items() if k == "valid"})

    def record_metrics(published: bool, nessie_tag: str = None) -> None:
        ensure_metrics_table(spark)
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        rows = [(run_id, now, m["split"], m["target_alert_rate"], m["threshold"], m["n"],
                 m["alerts"], m["alert_rate"], m["tp"], m["fp"], m["fn"], m["precision"],
                 m["recall"], m["f1"], aucs.get(m["split"]),
                 m["target_alert_rate"] == chosen_rate,
                 aps.get(m["split"]), p_at_k.get(m["split"]), REVIEW_PER_DAY, published,
                 nessie_tag, p_max.get(m["split"]))
                + (tuple(cards.get(m["split"], {}).get(c) for c in CARD_COLS)
                   if m["target_alert_rate"] == chosen_rate else (None,) * len(CARD_COLS))
                + (m["caught_amount"], m["missed_amount"], expected_cost(m, REVIEW_COST),
                   REVIEW_COST, model_type)
                for m in metrics + metrics_v]
        spark.createDataFrame(rows, METRICS_SCHEMA).writeTo(METRICS_TABLE).append()

    fails = quality_gate(gate_row)
    if fails:
        record_metrics(published=False)
        scored.unpersist()
        binned.unpersist()
        spark.stop()
        raise SystemExit(f"[gold] CONG CHAT LUONG: {'; '.join(fails)} tren "
                         f"{gate_row['split'].upper()} -> GIU NGUYEN "
                         f"cac bang gold cu, khong ghi de (run_id {run_id[:8]} van ghi vao "
                         f"{METRICS_TABLE}).")

    # 6. Ghi bảng Gold -----------------------------------------------------------
    keep = (["transaction_id", "card_token", "card_last4", "merchant", "category", "amount",
             "age", "distance_km", "event_time", "is_fraud", "ingest_source", "split"]
            + FEATURE_COLS + ["score", "is_alert", "reasons", "run_id", "model_type"])
    replace_table(spark, final.select(*keep), FEATURES_TABLE)
    replace_table(spark, final.where("is_alert").select(
        "transaction_id", "card_token", "card_last4", "event_time", "merchant", "category",
        "amount", "score", "reasons", "is_fraud", "split", "run_id", "model_type"), ALERTS_TABLE)
    # Drift: phân phối dữ liệu mới (TEST, từng tháng) còn giống dữ liệu đã học (TRAIN) không?
    deciles = scored.where("split = 'train'").approxQuantile(
        "score", [i / 10 for i in range(1, 10)], 1e-3)
    drift = (feature_drift(add_score_decile(scored, sorted(set(deciles))),
                           FEATURE_NAMES + ["score_decile"])
             .withColumn("run_id", F.lit(run_id)).persist(StorageLevel.DISK_ONLY))
    replace_table(spark, drift, DRIFT_TABLE, partition_by_month=False)
    # Xét cả TỪNG THÁNG: drift theo mùa (vd 12/2020 mua sắm cuối năm) bị che khi gộp cả TEST
    for r in drift.where(f"psi > {PSI_WARN}").orderBy(F.desc("psi")).collect():
        log(f"CANH BAO DRIFT: {r['feature']} PSI = {r['psi']:.3f} (> {PSI_WARN}) "
            f"giai doan {r['period']} ({r['n']:,} giao dich)")
    worst = drift.where("period = 'test'").orderBy(F.desc("psi")).first()
    if worst:
        log(f"Drift TRAIN -> TEST: lon nhat {worst['feature']} PSI = {worst['psi']:.3f} "
            f"(< 0.1 on dinh, 0.1-{PSI_WARN} doi vua, > {PSI_WARN} can hoc lai)")
    drift.unpersist()

    scorecard_df = (spark.createDataFrame(scorecard_with_weights(scorecard_rows, weights))
                    .withColumn("run_id", F.lit(run_id))
                    .select(*SCORECARD_COLS))          # dict -> cột bị xếp theo ABC; giữ thứ tự
    replace_table(spark, scorecard_df, SCORECARD_TABLE, partition_by_month=False)
    tag = publish_tag(datetime.now(timezone.utc).replace(tzinfo=None), run_id)
    record_metrics(published=True, nessie_tag=tag)

    # 7. Tóm tắt -----------------------------------------------------------------
    log("=" * 64)
    if test_chosen:
        auc = aucs.get("test")
        log(f"KET QUA TREN TEST ({n_test:,} giao dich, {test_chosen['tp'] + test_chosen['fn']:,} "
            "gian lan that):")
        log(f"   canh bao {test_chosen['alerts']:,} giao dich ({test_chosen['alert_rate']:.2%})")
        log(f"   precision {test_chosen['precision']:.3f}  = {test_chosen['tp']:,} canh bao dung"
            f" / {test_chosen['alerts']:,} canh bao")
        log(f"   recall    {test_chosen['recall']:.3f}  = bat duoc {test_chosen['tp']:,}"
            f" / {test_chosen['tp'] + test_chosen['fn']:,} vu gian lan")
        log(f"   F1 {test_chosen['f1']:.3f} | ROC-AUC {auc:.3f}" if auc is not None
            else f"   F1 {test_chosen['f1']:.3f}")
        if aps.get("test") is not None:
            pk, pk_max = p_at_k.get("test", 0.0), p_max.get("test")
            log(f"   Average Precision {aps['test']:.3f} | precision@{REVIEW_PER_DAY}/ngay "
                f"{pk:.3f} / tran {pk_max:.3f} = {pk / pk_max:.0%} muc tran "
                f"(duyet {REVIEW_PER_DAY} canh bao diem cao nhat moi ngay)")
        c = cards.get("test")
        if c and c["frauds_before_alert_median"] is not None:
            log(f"   THEO THE: phat hien {c['card_recall']:.1%} trong {c['cards']:,} the bi lo | "
                f"trung vi {c['frauds_before_alert_median']:.0f} giao dich gian lan lot qua "
                f"truoc canh bao dau | mat {c['fraud_amount_lost_pct']:.1f}% tien gian lan "
                "truoc khi the bi phat hien")
    else:
        log("Chua co du lieu TEST (producer chua phat fraudTest?) -> chi co ket qua TRAIN.")
    log(f"Da ghi {FEATURES_TABLE}, {ALERTS_TABLE}, {SCORECARD_TABLE}, {METRICS_TABLE} "
        f"(run_id {run_id[:8]}). Xong sau {time.time() - started:,.0f} giay.")

    scored.unpersist()
    binned.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
