"""
Chấm điểm EBM bằng Python thuần (common/ebm_scoring.py) trên một mô hình nhỏ tự dựng: quy ước ô
giống interpret (thiếu = 0, bisect_right + 1, giá trị lạ = ô cuối), thành phần cặp, lý do.
Khớp với interpret thật được kiểm lúc xuất mô hình (ml/challenger_ebm.py, sai lệch < 1e-9).
"""

import json

import pytest

from common.ebm_scoring import EbmModel

SPEC = {
    "intercept": -5.0,
    "features": ["amount", "category", "hour_of_day"],
    "terms": [
        {"name": "amount", "features": ["amount"],
         "bins": [{"kind": "continuous", "cuts": [100.0, 500.0]}],
         # ô: thiếu, <100, 100-500, >=500, lạ
         "shape": [5], "scores": [0.3, -1.0, 0.5, 2.0, 0.0]},
        {"name": "category", "features": ["category"],
         "bins": [{"kind": "nominal", "map": {"grocery_pos": 1, "shopping_net": 2}}],
         # ô: thiếu, grocery_pos, shopping_net, lạ
         "shape": [4], "scores": [0.0, -0.5, 1.5, 0.25]},
        {"name": "amount & hour_of_day", "features": ["amount", "hour_of_day"],
         "bins": [{"kind": "continuous", "cuts": [500.0]},
                  {"kind": "continuous", "cuts": [22.0]}],
         "shape": [4, 4],
         "scores": [0, 0, 0, 0,
                    0, 0.0, 0.1, 0,
                    0, -0.2, 1.0, 0,       # amount >= 500: giờ < 22 -> -0.2, giờ >= 22 -> 1.0
                    0, 0, 0, 0]},
    ],
}


def model():
    return EbmModel.from_json(json.dumps(SPEC))


def test_score_sums_intercept_and_terms():
    m = model()
    row = {"amount": 800.0, "category": "shopping_net", "hour_of_day": 23}
    # -5 + amount>=500 (2.0) + shopping_net (1.5) + cặp (>=500, >=22) (1.0)
    assert m.score(row) == pytest.approx(-5 + 2.0 + 1.5 + 1.0)
    score, reasons = m.score_and_reasons(row)
    assert score == pytest.approx(-0.5)
    assert reasons == ["amount=>=500", "category=shopping_net",
                       "amount=>=500 & hour_of_day=>=22"]


def test_bin_conventions():
    m = model()
    # giá trị đúng bằng điểm cắt rơi vào ô BÊN PHẢI (bisect_right), như interpret
    assert m.score({"amount": 100.0, "category": "grocery_pos", "hour_of_day": 10}) \
        == pytest.approx(-5 + 0.5 - 0.5 + 0.0)
    # thiếu giá trị -> ô 0; danh mục chưa từng gặp -> ô cuối
    assert m.score({"amount": None, "category": "travel", "hour_of_day": None}) \
        == pytest.approx(-5 + 0.3 + 0.25 + 0.0)
    assert m.score({"amount": float("nan"), "category": None, "hour_of_day": 1}) \
        == pytest.approx(-5 + 0.3 + 0.0 + 0.0)


def test_reasons_only_positive_and_labelled():
    m = model()
    _, reasons = m.score_and_reasons({"amount": 50.0, "category": "grocery_pos", "hour_of_day": 3})
    assert reasons == []                                 # mọi đóng góp đều <= 0
    _, reasons = m.score_and_reasons({"amount": 250.0, "category": "x", "hour_of_day": 3})
    assert reasons == ["amount=100-500", "category=x"]


def test_gold_job_scores_with_ebm_udf(spark):
    """Đường job gold dùng khi EBM là champion: UDF Spark cho đúng điểm + lý do như EbmModel."""
    from common.champion import EBM_INPUTS, score_with_ebm
    base = {c: None for c in EBM_INPUTS}
    rows = [dict(base, amount=800.0, category="shopping_net", hour_of_day=23),
            dict(base, amount=50.0, category="grocery_pos", hour_of_day=3)]
    schema = ("amount double, category string, hour_of_day int, distance_km double, "
              "txn_count_1h long, txn_count_24h long, amount_sum_24h double, "
              "card_avg_amount_30d double, amount_ratio_30d double, secs_since_prev long")
    df = spark.createDataFrame([tuple(r[c] for c in EBM_INPUTS) for r in rows], schema)
    got = score_with_ebm(df.withColumn("score", df.amount).withColumn("reasons", df.category),
                         json.dumps(SPEC)).collect()
    m = model()
    for g, r in zip(got, rows):
        want_score, want_reasons = m.score_and_reasons(r)
        assert g.score == pytest.approx(want_score) and g.reasons == want_reasons
