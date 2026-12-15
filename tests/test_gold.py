"""
Kiểm tra tầng Gold: đặc trưng không "nhìn trộm tương lai", công thức WoE, cách chấm điểm,
và các thước đo precision / recall / ROC-AUC.
"""

import math
from datetime import datetime, timedelta

import pytest
from pyspark.sql import functions as F

import common.gold as gold
from common.gold import (FEATURE_NAMES, _solve, add_bins, add_score_decile, apply_scorecard,
                         average_precision, card_level_metrics, precision_at_k_ceiling,
                         bin_by_edges, bin_counts, card_features, choose_threshold, evaluate,
                         feature_drift, fit_feature_weights, fit_logistic, information_values,
                         precision_at_k_daily, prf, roc_auc, thresholds_for_rates,
                         train_scorecard, with_split, woe_columns)
from common.tables import dedup_batch, to_silver, valid_rows
from helpers import validated_from_events
from replay import row_to_event
from sample_data import make_rows

T0 = datetime(2020, 1, 1, 8, 0, 0)
COLS = ["transaction_id", "card_token", "card_last4", "merchant", "category", "amount",
        "age", "distance_km", "event_time", "is_fraud", "ingest_source"]


def silver(spark, rows):
    """rows: (id, card, phút tính từ T0, số tiền, danh mục, is_fraud)."""
    data = [(tid, card, card[-4:], "m", cat, float(amt), 40, 10.0,
             T0 + timedelta(minutes=mins), fraud, "batch")
            for tid, card, mins, amt, cat, fraud in rows]
    return spark.createDataFrame(data, COLS)


# ------------------------------------------------------------------ đặc trưng -----
def test_card_features_only_look_back(spark):
    rows = [("a1", "card_A", 0, 10, "home", 0),
            ("a2", "card_A", 30, 20, "home", 0),
            ("a3", "card_A", 50, 30, "home", 0),
            ("a4", "card_A", 120, 40, "home", 0),
            ("a5", "card_A", 26 * 60, 50, "home", 0),
            ("b1", "card_B", 10, 999, "home", 1)]
    got = {r.transaction_id: r for r in card_features(silver(spark, rows)).collect()}

    first = got["a1"]
    assert (first.txn_count_1h, first.txn_count_24h, first.amount_sum_24h) == (0, 0, 0.0)
    assert first.secs_since_prev is None and first.amount_ratio_30d is None

    assert (got["a2"].txn_count_1h, got["a2"].secs_since_prev, got["a2"].amount_ratio_30d) \
        == (1, 1800, 2.0)
    assert (got["a3"].txn_count_1h, got["a3"].txn_count_24h, got["a3"].amount_sum_24h) \
        == (2, 2, 30.0)
    # a4: giao dịch gần nhất cách 70 phút -> 0 lần trong 1 giờ, 3 lần trong 24 giờ
    assert (got["a4"].txn_count_1h, got["a4"].txn_count_24h, got["a4"].card_avg_amount_30d) \
        == (0, 3, 20.0)
    # a5: đúng 24 giờ sau a4 -> chỉ a4 nằm trong cửa sổ 24 giờ
    assert (got["a5"].txn_count_24h, got["a5"].amount_sum_24h, got["a5"].amount_ratio_30d) \
        == (1, 40.0, 2.0)
    # thẻ khác không ảnh hưởng nhau
    assert (got["b1"].txn_count_24h, got["b1"].secs_since_prev) == (0, None)
    assert got["a1"].hour_of_day == 8


def test_bins(spark):
    df = spark.createDataFrame([(5.0, 0, None), (20.0, 3, 0.4), (999.99, 12, 12.0),
                                (1000.0, 1, None)], "amount double, n int, ratio double")
    got = df.select(
        bin_by_edges(F.col("amount"), [20, 50, 100, 200, 300, 500, 800, 1000]).alias("a"),
        bin_counts(F.col("n"), [0, 1, 2, 3, 5, 8, 12]).alias("c"),
        bin_by_edges(F.col("ratio"), [0.5, 1, 2, 5, 10], null_label="no_history").alias("r"),
    ).collect()
    assert [tuple(r) for r in got] == [("<20", "0", "no_history"),
                                       ("20-50", "3-4", "<0.5"),
                                       ("800-1000", "12+", ">=10"),
                                       (">=1000", "1", "no_history")]


# ------------------------------------------------------------------ scorecard -----
def _toy_binned(spark):
    rows = ([(f"f{i}", f"card_{i % 7}", i * 600, 900, "shopping_net", 1) for i in range(40)]
            + [(f"l{i}", f"card_{i % 7}", i * 600 + 7, 30, "grocery_pos", 0)
               for i in range(160)])
    return add_bins(card_features(silver(spark, rows)))


def test_scorecard_woe_formula(spark):
    sc = {(r.feature, r.bin): r for r in train_scorecard(_toy_binned(spark)).collect()}
    risky = sc[("category_amount", "shopping_net|800-1000")]
    safe = sc[("category_amount", "grocery_pos|20-50")]
    # 40/40 gian lận, 0/160 giao dịch thường: WoE = ln((40.5/40.5) / (0.5/160.5))
    assert risky.woe == pytest.approx(round(math.log(160.5 / 0.5), 4))
    assert safe.woe == pytest.approx(round(math.log((0.5 / 40.5) / (160.5 / 160.5)), 4))
    assert risky.fraud_rate == 1.0 and safe.fraud_rate == 0.0
    ivs = dict(information_values(list(sc.values())))
    assert set(ivs) == set(FEATURE_NAMES)
    assert ivs["category_amount"] > 0.3          # đặc trưng tách gian lận hoàn hảo -> IV mạnh


def test_apply_scorecard_sums_woe_and_explains(spark):
    binned = add_bins(card_features(silver(spark, [
        ("x", "card_X", 15 * 60, 900, "shopping_net", 1),     # 23:00, 900 USD
        ("y", "card_Y", 0, 15, "kids_pets", 0)])))            # 08:00, 15 USD
    scorecard = [
        {"feature": "hour", "bin": "23", "woe": 2.0},
        {"feature": "category_amount", "bin": "shopping_net|800-1000", "woe": 1.5},
        {"feature": "category_amount", "bin": "kids_pets|<20", "woe": -0.8},
        {"feature": "distance_band", "bin": "<25", "woe": 0.1},
        {"feature": "gap_since_prev", "bin": "first_txn", "woe": -0.2},
    ]
    got = {r.transaction_id: r for r in apply_scorecard(binned, scorecard).collect()}
    # ô không có trong scorecard (vd giờ 08) -> WoE 0
    assert got["x"].score == pytest.approx(2.0 + 1.5 + 0.1 - 0.2)
    assert got["y"].score == pytest.approx(-0.8 + 0.1 - 0.2)
    assert got["x"].reasons == ["hour=23", "category_amount=shopping_net|800-1000",
                                "distance_band=<25"]
    assert got["y"].reasons == ["distance_band=<25"]    # chỉ giữ lý do có WoE dương


def test_apply_scorecard_with_weights(spark):
    one = [("x", "card_X", 15 * 60, 900, "shopping_net", 1)]                  # 23:00, 900 USD
    binned = add_bins(card_features(silver(spark, one)))
    scorecard = [{"feature": "hour", "bin": "23", "woe": 2.0},
                 {"feature": "category_amount", "bin": "shopping_net|800-1000", "woe": 1.5}]
    got = apply_scorecard(binned, scorecard, {"hour": 0.5, "category_amount": 2.0}).first()
    assert got.score == pytest.approx(0.5 * 2.0 + 2.0 * 1.5)
    # lý do xếp theo ĐÓNG GÓP (trọng số × WoE): category_amount 3.0 trước hour 1.0
    assert got.reasons == ["category_amount=shopping_net|800-1000", "hour=23"]
    # đặc trưng vắng trong weights -> trọng số 0, không góp điểm, không thành lý do
    only_hour = apply_scorecard(binned, scorecard, {"hour": 1.0}).first()
    assert only_hour.score == pytest.approx(2.0) and only_hour.reasons == ["hour=23"]


def test_woe_columns_match_scorecard(spark):
    one = [("x", "card_X", 15 * 60, 900, "shopping_net", 1)]                  # 23:00, 900 USD
    binned = add_bins(card_features(silver(spark, one)))
    row = woe_columns(binned, [{"feature": "hour", "bin": "23", "woe": 2.0}]).first()
    assert row.woe_hour == 2.0 and row.woe_category_amount == 0.0      # ô chưa học -> 0


# ------------------------------------------------------------------ hồi quy logistic -
def test_solve_small_system():
    assert _solve([[2.0, 1.0], [1.0, 3.0]], [3.0, 5.0]) == pytest.approx([0.8, 1.4])
    # phần tử trục bằng 0 -> phải đổi hàng
    assert _solve([[0.0, 1.0], [1.0, 0.0]], [2.0, 3.0]) == pytest.approx([3.0, 2.0])


def test_fit_logistic_matches_closed_form(spark):
    # Một đặc trưng nhị phân: nghiệm chính xác là log-odds từng nhóm
    rows = ([(0.0, 0)] * 80 + [(0.0, 1)] * 20 + [(1.0, 0)] * 30 + [(1.0, 1)] * 70)
    df = spark.createDataFrame(rows, "x double, is_fraud int")
    b0, coef = fit_logistic(df, ["x"], l2=0.0)
    assert b0 == pytest.approx(math.log(20 / 80), abs=1e-6)
    assert coef["x"] == pytest.approx(math.log(70 / 30) - math.log(20 / 80), abs=1e-6)
    # phạt ridge kéo hệ số về 0
    _, shrunk = fit_logistic(df, ["x"], l2=50.0)
    assert 0 < shrunk["x"] < coef["x"]


def test_fit_feature_weights_drops_wrong_sign(spark, monkeypatch):
    # Lần học đầu: txn_count_1h ra hệ số âm (bị đặc trưng khác "giải thích hộ") -> bỏ, học lại
    calls = []

    def fake_fit(df, cols, label="is_fraud"):
        calls.append(list(cols))
        coef = {c: 1.0 for c in cols}
        if "woe_txn_count_1h" in cols:
            coef["woe_txn_count_1h"] = -0.3
        return 0.0, coef

    monkeypatch.setattr(gold, "fit_logistic", fake_fit)
    w = fit_feature_weights(None)
    assert len(calls) == 2 and "woe_txn_count_1h" not in calls[1]
    assert w["txn_count_1h"] == 0.0 and set(w) == set(FEATURE_NAMES)
    assert all(v == 1.0 for n, v in w.items() if n != "txn_count_1h")


# ------------------------------------------------------------------ đánh giá ------
def test_prf_and_choose_threshold():
    assert prf(8, 2, 8) == pytest.approx((0.8, 0.5, 2 * 0.8 * 0.5 / 1.3))
    assert prf(0, 0, 5) == (0.0, 0.0, 0.0)
    metrics = [{"split": "train", "target_alert_rate": 0.01, "threshold": 3.0, "f1": 0.4},
               {"split": "train", "target_alert_rate": 0.02, "threshold": 2.0, "f1": 0.6},
               {"split": "test", "target_alert_rate": 0.05, "threshold": 1.0, "f1": 0.9}]
    assert choose_threshold(metrics)["threshold"] == 2.0     # không bao giờ chọn bằng TEST


def test_choose_threshold_by_cost():
    from common.gold import expected_cost
    m = [{"split": "valid", "target_alert_rate": 0.005, "f1": 0.8, "alerts": 100,
          "missed_amount": 5000.0},
         {"split": "valid", "target_alert_rate": 0.02, "f1": 0.3, "alerts": 400,
          "missed_amount": 500.0}]
    assert expected_cost(m[0], 10) == 6000.0 and expected_cost(m[1], 10) == 4500.0
    assert choose_threshold(m, "valid")["target_alert_rate"] == 0.005                 # F1
    assert choose_threshold(m, "valid", "cost", 10)["target_alert_rate"] == 0.02      # rẻ hơn
    # duyệt đắt (50 USD/cảnh báo) -> ít cảnh báo lại rẻ hơn
    assert choose_threshold(m, "valid", "cost", 50)["target_alert_rate"] == 0.005


def test_evaluate_and_auc(spark):
    df = spark.createDataFrame(
        [("test", 3.0, 1), ("test", 2.0, 0), ("test", 1.0, 1), ("test", 0.0, 0),
         ("perfect", 9.0, 1), ("perfect", 1.0, 0), ("ties", 5.0, 1), ("ties", 5.0, 0)],
        "split string, score double, is_fraud int")
    # số tiền: vụ gian lận điểm 3.0 = 10 USD (bị cảnh báo), vụ điểm 1.0 = 30 USD (bỏ sót)
    amount = (F.when(F.col("score") == 3.0, 10.0).when(F.col("score") == 1.0, 30.0)
              .otherwise(1.0))
    m = {(x["split"], x["threshold"]): x
         for x in evaluate(df.withColumn("amount", amount), [(0.5, 1.5)])}
    t = m[("test", 1.5)]
    assert (t["tp"], t["fp"], t["fn"], t["alerts"], t["n"]) == (1, 1, 1, 2, 4)
    assert (t["caught_amount"], t["missed_amount"]) == (10.0, 30.0)
    assert (t["precision"], t["recall"]) == (0.5, 0.5)

    auc = roc_auc(df)
    assert auc["test"] == pytest.approx(0.75)    # 3 trong 4 cặp (gian lận, thường) xếp đúng
    assert auc["perfect"] == pytest.approx(1.0)
    assert auc["ties"] == pytest.approx(0.5)     # điểm bằng nhau = đoán mò

    ap = average_precision(df)
    # xếp hạng 3.0(gian lận) 2.0 1.0(gian lận) 0.0: precision lúc bắt được từng vụ = 1/1 và 2/3
    assert ap["test"] == pytest.approx((1.0 + 2 / 3) / 2)
    assert ap["perfect"] == pytest.approx(1.0)
    assert ap["ties"] == pytest.approx(0.5)      # cùng điểm = một mức: precision 1/2


def test_precision_at_k_daily(spark):
    d1, d2 = datetime(2020, 7, 1, 10), datetime(2020, 7, 2, 10)
    df = spark.createDataFrame(
        [("t1", "test", d1, 9.0, 1), ("t2", "test", d1, 8.0, 0), ("t3", "test", d1, 1.0, 1),
         ("t4", "test", d2, 5.0, 1), ("t5", "test", d2, 4.0, 1)],
        "transaction_id string, split string, event_time timestamp, score double, is_fraud int")
    # ngày 1: top-2 = t1 (gian lận), t2 -> 0.5; ngày 2: top-2 đều gian lận -> 1.0
    assert precision_at_k_daily(df, 2)["test"] == pytest.approx(0.75)
    assert precision_at_k_daily(df, 1)["test"] == pytest.approx(1.0)


def test_quality_gate():
    from gold_scoring import MIN_VALID_PRECISION, quality_gate
    ok = {"precision": MIN_VALID_PRECISION + 0.1, "recall": 0.9}
    assert quality_gate(ok) == []
    assert quality_gate(None) == []              # không có dòng để xét -> không chặn
    bad = quality_gate({"precision": 0.1, "recall": 0.2})
    assert len(bad) == 2 and "precision" in bad[0] and "recall" in bad[1]


# ------------------------------------------------------------------ đầu-cuối ------
def test_end_to_end_on_sample_data(spark, key):
    events = [row_to_event(r) for r in make_rows(600, seed=11)]
    silver_df = to_silver(dedup_batch(valid_rows(validated_from_events(spark, events))), key)
    times = sorted(r.event_time for r in silver_df.select("event_time").collect())
    split_time = times[len(times) * 2 // 3].strftime("%Y-%m-%d %H:%M:%S")

    binned = add_bins(with_split(card_features(silver_df), split_time)).cache()
    scorecard = train_scorecard(binned.where("split = 'train'")).collect()
    weights = fit_feature_weights(woe_columns(binned.where("split = 'train'"), scorecard))
    assert set(weights) == set(FEATURE_NAMES) and all(w >= 0 for w in weights.values())
    scored = apply_scorecard(binned, scorecard, weights).cache()
    thresholds = thresholds_for_rates(scored.where("split = 'train'"), [0.05, 0.1])
    metrics = evaluate(scored, thresholds)

    assert scored.count() == silver_df.count()
    assert {m["split"] for m in metrics} == {"train", "test"}
    assert choose_threshold(metrics)["split"] == "train"
    assert set(roc_auc(scored)) == {"train", "test"}
    assert all(0.0 <= v <= 1.0 for v in average_precision(scored).values() if v is not None)
    assert scored.where("score IS NULL").count() == 0


# ------------------------------------------------------------------ drift (PSI) ---
def test_feature_drift_psi(spark):
    def rows(split, month, bins):
        return [(split, datetime(2020, month, 5), b) for b in bins]
    data = (rows("train", 1, ["a"] * 50 + ["b"] * 50)
            + rows("test", 7, ["a"] * 50 + ["b"] * 50)       # tháng 7: giống hệt TRAIN
            + rows("test", 8, ["a"] * 90 + ["b"] * 10))      # tháng 8: lệch hẳn về ô "a"
    df = spark.createDataFrame(data, "split string, event_time timestamp, bin_f string")
    got = {r.period: r for r in feature_drift(df, ["f"]).collect()}
    assert got["2020-07"].psi == pytest.approx(0.0, abs=1e-4)
    assert got["2020-07"].n == 100 and got["test"].n == 200
    # công thức, có làm trơn +0.5 mỗi ô: p = (n + 0.5) / (100 + 0.5 * 2 ô)
    act, exp = [90.5 / 101, 10.5 / 101], [50.5 / 101, 50.5 / 101]
    want = sum((a - e) * math.log(a / e) for a, e in zip(act, exp))
    assert got["2020-08"].psi == pytest.approx(want, abs=1e-4)
    assert 0 < got["test"].psi < got["2020-08"].psi


def test_feature_drift_handles_bin_missing_on_one_side(spark):
    data = ([("train", datetime(2020, 1, 1), "a")] * 10
            + [("test", datetime(2020, 7, 1), "new_bin")] * 10)
    df = spark.createDataFrame(data, "split string, event_time timestamp, bin_f string")
    psi = {r.period: r.psi for r in feature_drift(df, ["f"]).collect()}
    assert psi["test"] > 1.0                      # hoàn toàn khác -> PSI rất lớn, vẫn hữu hạn


def test_add_score_decile(spark):
    df = spark.createDataFrame([(0.5,), (3.0,), (99.0,)], "score double")
    got = [r.bin_score_decile for r in add_score_decile(df, [1.0, 2.0]).collect()]
    assert got == ["d01", "d03", "d03"]


def test_precision_at_k_ceiling(spark):
    d1, d2 = datetime(2020, 7, 1, 10), datetime(2020, 7, 2, 10)
    rows = ([("test", d1, 0.0, 1)] * 1 + [("test", d1, 0.0, 0)] * 9      # ngày 1: 1 vụ / 10 gd
            + [("test", d2, 0.0, 1)] * 3 + [("test", d2, 0.0, 0)] * 1)   # ngày 2: 3 vụ / 4 gd
    df = spark.createDataFrame(rows,
                               "split string, event_time timestamp, score double, is_fraud int")
    # k = 2: ngày 1 tối đa 1/2, ngày 2 tối đa 2/2 -> trần trung bình 0.75
    assert precision_at_k_ceiling(df, 2)["test"] == pytest.approx(0.75)
    # k = 5: ngày 1 tối đa 1/5, ngày 2 chỉ có 4 gd -> 3/4
    assert precision_at_k_ceiling(df, 5)["test"] == pytest.approx((0.2 + 0.75) / 2)


def test_card_level_metrics(spark):
    t = [datetime(2020, 7, 1, h) for h in range(6)]
    rows = [  # (split, card, time, amount, is_fraud, is_alert)
        ("test", "A", t[0], 100.0, 1, False),     # thẻ A: lọt 2 vụ rồi mới bị cảnh báo
        ("test", "A", t[1], 100.0, 1, False),
        ("test", "A", t[2], 100.0, 1, True),
        ("test", "A", t[3], 100.0, 1, False),     # sau cảnh báo: không tính là mất
        ("test", "B", t[0], 50.0, 1, True),       # thẻ B: bắt ngay vụ đầu
        ("test", "C", t[0], 250.0, 1, False),     # thẻ C: không bị phát hiện -> mất trọn
        ("test", "D", t[0], 999.0, 0, True),      # thẻ D: không gian lận -> không tính
    ]
    df = spark.createDataFrame(rows, "split string, card_token string, event_time timestamp, "
                                     "amount double, is_fraud int, is_alert boolean")
    m = card_level_metrics(df)["test"]
    assert m["cards"] == 3
    assert m["card_recall"] == pytest.approx(2 / 3)
    assert m["frauds_before_alert_median"] in (0.0, 2.0)     # trung vị của {2, 0}
    # mất: A 200 + C 250 = 450 trên tổng 700
    assert m["fraud_amount_lost_pct"] == pytest.approx(100 * 450 / 700)
