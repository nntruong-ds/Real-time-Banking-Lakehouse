"""
Tầng Gold — đặc trưng theo thẻ và chấm điểm gian lận bằng scorecard WoE.

    Silver ─► card_features() ─► add_bins() ─► train_scorecard()  (chỉ học trên phần TRAIN)
                                            └► apply_scorecard() ─► điểm + lý do cho MỌI giao dịch
                                                                 └► đo precision/recall trên TEST

1) ĐẶC TRƯNG THEO THẺ — chỉ nhìn về QUÁ KHỨ của từng giao dịch (không "nhìn trộm tương lai"):
   txn_count_1h / 24h    số lần thẻ đó đã quẹt trong 1 giờ / 24 giờ TRƯỚC giao dịch này
   amount_sum_24h        tổng tiền thẻ đã tiêu trong 24 giờ trước
   amount_ratio_30d      số tiền lần này gấp mấy lần mức trung bình của thẻ trong 30 ngày trước
   secs_since_prev       cách lần quẹt trước bao nhiêu giây
   hour_of_day, age, distance_km, category, amount   (có sẵn ở Silver)

2) SCORECARD WoE (Weight of Evidence) — cách chấm điểm rủi ro kinh điển của ngân hàng:
   - Chia mỗi đặc trưng thành các "ô" (bin), ví dụ số tiền 800-1000 USD, giờ 23...
   - Với mỗi ô, trên dữ liệu TRAIN:  WoE = ln( % giao dịch gian lận rơi vào ô
                                              / % giao dịch bình thường rơi vào ô )
     WoE > 0: ô này hay gặp ở gian lận hơn ở giao dịch thường (càng lớn càng đáng ngờ).
     WoE < 0: ô này "an toàn".
   - Trọng số mỗi đặc trưng = hệ số hồi quy logistic trên các cột WoE (học trên TRAIN). Cộng WoE
     thô (trọng số 1) đếm ĐÔI các đặc trưng tương quan (txn_count_1h / 24h / gap_since_prev...);
     hồi quy chia lại phần đóng góp. Đặc trưng ra trọng số âm bị bỏ và học lại
     (fit_feature_weights).
   - Điểm = Σ trọng số × WoE của các ô giao dịch rơi vào ("points" trong gold.scorecard).
     Điểm >= ngưỡng -> cảnh báo.
   - Lý do cảnh báo = 3 ô có points dương lớn nhất (giải thích được cho người duyệt).
   - IV (Information Value) của mỗi đặc trưng cho biết đặc trưng đó mạnh tới đâu:
     < 0.02 vô dụng, 0.1-0.3 trung bình, > 0.3 mạnh.

3) ĐÁNH GIÁ — học trên TRAIN (fraudTrain, tới 21/06/2020), đo trên TEST (fraudTest, 6 tháng
   cuối 2020) mà scorecard chưa từng thấy. Tỷ lệ cảnh báo (ngưỡng) chọn trên VALIDATION = 2 tháng
   cuối TRAIN, với một scorecard học trên phần TRAIN trước đó (không chọn trên chính dữ liệu vừa
   học); giữ nguyên khi đo TEST. Cổng chất lượng cũng đọc VALIDATION; TEST chỉ để báo cáo.
   Lưu ý trung thực: TEST đã được xem lại qua nhiều phiên bản (theo dõi tiến độ 0,62 -> 0,80), nên
   nó không còn là holdout "mở một lần" — mọi lựa chọn (đặc trưng, trọng số, ngưỡng) đều được
   quyết định trên VALIDATION trước, TEST chỉ xác nhận lại.
4) ĐO THEO THẺ — card_level_metrics(): tỷ lệ thẻ bị lộ được phát hiện, số giao dịch gian lận
   lọt qua trước cảnh báo đầu tiên. precision@k luôn báo kèm mức trần (precision_at_k_ceiling).

Mọi hàm ở đây là phép biến đổi DataFrame thuần (không đọc/ghi bảng) để test được
không cần Iceberg: tests/test_gold.py.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

# Tỷ lệ cảnh báo (trên tổng số giao dịch) dùng để dò ngưỡng: 0.25% ... 5%
ALERT_RATES = [0.001, 0.0025, 0.005, 0.0075, 0.01, 0.015, 0.02, 0.03, 0.05, 0.075, 0.1]

SILVER_INPUT_COLS = ["transaction_id", "card_token", "card_last4", "merchant", "category",
                     "amount", "age", "distance_km", "event_time", "is_fraud", "ingest_source"]

FEATURE_COLS = ["txn_count_1h", "txn_count_24h", "amount_sum_24h", "card_avg_amount_30d",
                "amount_ratio_30d", "secs_since_prev", "hour_of_day"]

DAY = 86400


# ----------------------------------------------------------------- 1. đặc trưng -----
def card_features(silver: DataFrame) -> DataFrame:
    """Thêm đặc trưng theo thẻ. Mỗi cửa sổ chỉ gồm các giao dịch TRƯỚC giao dịch hiện tại."""
    by_card = Window.partitionBy("card_token").orderBy("ts")
    last_1h = by_card.rangeBetween(-3600, -1)
    last_24h = by_card.rangeBetween(-DAY, -1)
    last_30d = by_card.rangeBetween(-30 * DAY, -1)
    in_order = Window.partitionBy("card_token").orderBy("ts", "transaction_id")

    return (silver.select(*SILVER_INPUT_COLS)
            .withColumn("ts", F.col("event_time").cast("long"))
            .withColumn("txn_count_1h", F.count(F.lit(1)).over(last_1h))
            .withColumn("txn_count_24h", F.count(F.lit(1)).over(last_24h))
            .withColumn("amount_sum_24h",
                        F.round(F.coalesce(F.sum("amount").over(last_24h), F.lit(0.0)), 2))
            .withColumn("card_avg_amount_30d", F.round(F.avg("amount").over(last_30d), 2))
            .withColumn("amount_ratio_30d",
                        F.round(F.col("amount") / F.avg("amount").over(last_30d), 3))
            .withColumn("secs_since_prev", F.col("ts") - F.lag("ts").over(in_order))
            .withColumn("hour_of_day", F.hour("event_time"))
            .drop("ts"))


def with_split(df: DataFrame, split_time: str) -> DataFrame:
    """train = trước split_time (dữ liệu lịch sử để học), test = từ split_time trở đi."""
    return df.withColumn(
        "split", F.when(F.col("event_time") < F.to_timestamp(F.lit(split_time)), "train")
                  .otherwise("test"))


# ----------------------------------------------------------------- 2. chia ô --------
def _num(x) -> str:
    return f"{x:g}"


def bin_by_edges(col: Column, edges: list, labels: list = None,
                 null_label: str = "missing") -> Column:
    """Chia số thành các khoảng [.., e1), [e1, e2), .., [e_n, ..).

    Nhãn mặc định: '<20', '20-50', ..., '>=1000'. Giá trị NULL -> null_label.
    """
    if labels is None:
        labels = ([f"<{_num(edges[0])}"]
                  + [f"{_num(a)}-{_num(b)}" for a, b in zip(edges, edges[1:])]
                  + [f">={_num(edges[-1])}"])
    assert len(labels) == len(edges) + 1
    expr = F.when(col.isNull(), F.lit(null_label))
    for edge, label in zip(edges, labels):
        expr = expr.when(col < edge, F.lit(label))
    return expr.otherwise(F.lit(labels[-1]))


def bin_counts(col: Column, starts: list) -> Column:
    """Đếm nguyên: starts=[0,1,2,3,5] -> '0', '1', '2', '3-4', '5+'."""
    labels = []
    for a, b in zip(starts, starts[1:]):
        labels.append(str(a) if b == a + 1 else f"{a}-{b - 1}")
    labels.append(f"{starts[-1]}+")
    return bin_by_edges(col, starts[1:], labels)


AMOUNT_EDGES = [20, 50, 100, 200, 300, 500, 800, 1000]

# (tên đặc trưng, ý nghĩa, cách chia ô). Tên đặc trưng xuất hiện trong lý do cảnh báo.
FEATURES = [
    ("category_amount", "danh muc ket hop khoang so tien (USD)",
     lambda: F.concat_ws("|", F.coalesce(F.col("category"), F.lit("missing")),
                         bin_by_edges(F.col("amount"), AMOUNT_EDGES))),
    ("hour", "gio trong ngay (UTC)",
     lambda: F.coalesce(F.lpad(F.col("hour_of_day").cast("string"), 2, "0"), F.lit("missing"))),
    # age_band (nhóm tuổi) đã BỎ: đặc trưng nhạy cảm (ngân hàng không được dùng tuổi làm lý do
    # từ chối / cảnh báo), mà chỉ đóng góp AP 0,890 -> 0,885 trên validation (< 0,01 đặt trước).
    ("txn_count_1h", "so lan quet the trong 1 gio truoc",
     lambda: bin_counts(F.col("txn_count_1h"), [0, 1, 2, 3])),
    ("txn_count_24h", "so lan quet the trong 24 gio truoc",
     lambda: bin_counts(F.col("txn_count_24h"), [0, 1, 2, 3, 5, 8, 12])),
    # Thêm ở Giai đoạn 5.1: trên TEST precision 0,62 -> 0,71, recall 0,62 -> 0,71, AP 0,66 -> 0,79.
    # Lựa chọn được kiểm lại trên tập validation tách từ TRAIN (04 -> 06/2020): AP 0,71 -> 0,84.
    ("spend_24h", "tong tien the da tieu trong 24 gio truoc (USD)",
     lambda: bin_by_edges(F.col("amount_sum_24h"), [100, 300, 500, 1000, 2000])),
    ("gap_since_prev", "khoang cach toi lan quet truoc",
     lambda: bin_by_edges(F.col("secs_since_prev"),
                          [60, 600, 3600, 6 * 3600, DAY, 7 * DAY],
                          ["<1m", "1-10m", "10-60m", "1-6h", "6-24h", "1-7d", ">=7d"],
                          null_label="first_txn")),
    ("amount_vs_30d", "so tien gap may lan muc trung binh 30 ngay cua the",
     lambda: bin_by_edges(F.col("amount_ratio_30d"), [0.5, 1, 2, 5, 10],
                          null_label="no_history")),
    ("distance_band", "khoang cach nha khach - cua hang (km)",
     lambda: bin_by_edges(F.col("distance_km"), [25, 50, 75, 100])),
]
FEATURE_NAMES = [name for name, _, _ in FEATURES]


def add_bins(df: DataFrame) -> DataFrame:
    for name, _, build in FEATURES:
        df = df.withColumn(f"bin_{name}", build())
    return df


# ----------------------------------------------------------------- 3. scorecard -----
def train_scorecard(binned_train: DataFrame) -> DataFrame:
    """Học WoE cho từng (đặc trưng, ô) trên dữ liệu TRAIN. Trả về bảng scorecard."""
    pairs = F.array(*[F.struct(F.lit(n).alias("feature"), F.col(f"bin_{n}").alias("bin"))
                      for n in FEATURE_NAMES])
    counts = (binned_train
              .select(F.col("is_fraud").cast("long").alias("is_fraud"),
                      F.explode(pairs).alias("p"))
              .groupBy(F.col("p.feature").alias("feature"), F.col("p.bin").alias("bin"))
              .agg(F.count(F.lit(1)).alias("n_total"), F.sum("is_fraud").alias("n_fraud")))

    per_feature = Window.partitionBy("feature")
    frauds = F.sum("n_fraud").over(per_feature)            # tổng số gian lận (train)
    legits = F.sum("n_total").over(per_feature) - frauds   # tổng số giao dịch thường
    n_legit = F.col("n_total") - F.col("n_fraud")
    # +0.5 để ô không có gian lận nào vẫn có WoE hữu hạn (làm trơn Laplace)
    woe = F.log(((F.col("n_fraud") + 0.5) / (frauds + 0.5)) / ((n_legit + 0.5) / (legits + 0.5)))
    iv_part = (F.col("n_fraud") / frauds - n_legit / legits) * woe

    return (counts
            .withColumn("woe", woe)
            .withColumn("iv", F.sum(iv_part).over(per_feature))
            .select("feature", "bin", "n_total", "n_fraud",
                    F.round(F.col("n_fraud") / F.col("n_total"), 5).alias("fraud_rate"),
                    F.round("woe", 4).alias("woe"),
                    F.round("iv", 4).alias("iv"))
            .orderBy("feature", F.desc("woe")))


def apply_scorecard(binned: DataFrame, scorecard_rows: list, weights: dict = None) -> DataFrame:
    """Gắn score và reasons (tối đa 3 ô đáng ngờ nhất) cho mọi giao dịch.

    score = Σ trọng_số(đặc trưng) × WoE(ô). weights=None -> mọi trọng số = 1 (tổng WoE).
    Scorecard nhỏ (vài trăm dòng) -> đưa vào biểu thức map, không cần join hay shuffle.
    Ô chưa từng gặp khi học -> WoE = 0 (không cộng, không trừ).
    """
    by_feature = {}
    for r in scorecard_rows:
        by_feature.setdefault(r["feature"], {})[r["bin"]] = float(r["woe"])

    parts = []
    for name in FEATURE_NAMES:
        bin_col = F.col(f"bin_{name}")
        table = by_feature.get(name, {})
        if table:
            lookup = F.create_map(*[x for b in sorted(table)
                                    for x in (F.lit(b), F.lit(table[b]))])
            woe = F.coalesce(F.try_element_at(lookup, bin_col), F.lit(0.0))
        else:
            woe = F.lit(0.0)
        weight = 1.0 if weights is None else float(weights.get(name, 0.0))
        parts.append(F.struct((woe * F.lit(weight)).alias("woe"),
                              F.concat(F.lit(name + "="), bin_col).alias("reason")))
    contrib = F.array(*parts)
    top3 = F.slice(F.sort_array(contrib, asc=False), 1, 3)
    return (binned
            .withColumn("score", F.round(F.aggregate(contrib, F.lit(0.0),
                                                     lambda acc, x: acc + x["woe"]), 4))
            .withColumn("reasons", F.transform(F.filter(top3, lambda x: x["woe"] > 0),
                                               lambda x: x["reason"])))


def woe_columns(binned: DataFrame, scorecard_rows: list) -> DataFrame:
    """Thêm cột woe_<đặc trưng> = WoE của ô mà giao dịch rơi vào (ô chưa gặp khi học -> 0)."""
    by_feature = {}
    for r in scorecard_rows:
        by_feature.setdefault(r["feature"], {})[r["bin"]] = float(r["woe"])
    for name in FEATURE_NAMES:
        table = by_feature.get(name, {})
        if table:
            lookup = F.create_map(*[x for b in sorted(table) for x in (F.lit(b), F.lit(table[b]))])
            woe = F.coalesce(F.try_element_at(lookup, F.col(f"bin_{name}")), F.lit(0.0))
        else:
            woe = F.lit(0.0)
        binned = binned.withColumn(f"woe_{name}", woe)
    return binned


def _solve(a: list, b: list) -> list:
    """Giải a·x = b (Gauss, chọn phần tử trục). a: ma trận vuông nhỏ dạng list."""
    n = len(b)
    m = [row[:] + [b[i]] for i, row in enumerate(a)]
    for c in range(n):
        p = max(range(c, n), key=lambda r: abs(m[r][c]))
        m[c], m[p] = m[p], m[c]
        for r in range(n):
            if r != c and m[c][c]:
                f = m[r][c] / m[c][c]
                m[r] = [x - f * y for x, y in zip(m[r], m[c])]
    return [m[i][n] / m[i][i] for i in range(n)]


def fit_logistic(df: DataFrame, cols: list, label: str = "is_fraud", l2: float = 1.0,
                 max_iter: int = 30, tol: float = 1e-6) -> tuple:
    """Hồi quy logistic bằng Newton (IRLS); mỗi vòng = MỘT lần quét Spark để lấy gradient và
    Hessian (đủ nhỏ để giải bằng Python thuần, không cần numpy / Spark ML).

    l2: phạt ridge trên hệ số (không phạt hệ số chặn) để ổn định khi đặc trưng tương quan.
    Trả về (hệ số chặn, {cột: hệ số}).
    """
    xs = [F.lit(1.0)] + [F.col(c) for c in cols]
    w = [0.0] * len(xs)
    y = F.col(label).cast("double")
    for _ in range(max_iter):
        eta = sum((x * F.lit(wi) for x, wi in zip(xs, w)), F.lit(0.0))
        p = F.lit(1.0) / (F.lit(1.0) + F.exp(-eta))
        aggs = [F.sum(x * (y - p)) for x in xs]
        aggs += [F.sum(xs[i] * xs[j] * p * (F.lit(1.0) - p))
                 for i in range(len(xs)) for j in range(i, len(xs))]
        row = df.agg(*aggs).first()
        k = len(xs)
        grad = [float(row[i]) - (l2 * w[i] if i else 0.0) for i in range(k)]
        hess = [[0.0] * k for _ in range(k)]
        it = iter(row[k:])
        for i in range(k):
            for j in range(i, k):
                hess[i][j] = hess[j][i] = float(next(it))
        for i in range(1, k):
            hess[i][i] += l2
        step = _solve(hess, grad)
        w = [wi + s for wi, s in zip(w, step)]
        if max(abs(s) for s in step) < tol:
            break
    return w[0], dict(zip(cols, w[1:]))


def fit_feature_weights(binned_woe: DataFrame, label: str = "is_fraud") -> dict:
    """Trọng số mỗi đặc trưng cho scorecard: hồi quy logistic trên các cột woe_*.

    WoE đã mang chiều "càng lớn càng gian lận", nên trọng số âm nghĩa là đặc trưng đó đang
    bị đặc trưng khác "giải thích hộ" (tương quan) — scorecard ngân hàng bỏ đặc trưng sai dấu
    như vậy rồi học lại, để điểm luôn đọc được: ô rủi ro hơn không bao giờ làm điểm giảm.
    Trả về {đặc trưng: trọng số >= 0}.
    """
    active = list(FEATURE_NAMES)
    while True:
        _, coef = fit_logistic(binned_woe, [f"woe_{n}" for n in active], label)
        weights = {n: coef[f"woe_{n}"] for n in active}
        negative = [n for n in active if weights[n] < 0]
        if not negative:
            return {n: round(weights.get(n, 0.0), 4) for n in FEATURE_NAMES}
        active.remove(min(negative, key=lambda n: weights[n]))


def scorecard_with_weights(scorecard_rows: list, weights: dict) -> list:
    """Dòng scorecard + trọng số đặc trưng + points = trọng số × WoE (đúng phần cộng vào điểm)."""
    out = []
    for r in scorecard_rows:
        d = r.asDict() if hasattr(r, "asDict") else dict(r)
        d["weight"] = float(weights.get(d["feature"], 0.0))
        d["points"] = round(d["weight"] * float(d["woe"]), 4)
        out.append(d)
    return out


PSI_WARN = 0.25          # PSI > 0.25: phân phối đã đổi đáng kể (0.1-0.25: đổi vừa, < 0.1: ổn)


def add_score_decile(scored: DataFrame, train_edges: list) -> DataFrame:
    """Cột bin_score_decile: điểm rơi vào thập phân vị nào của điểm TRAIN (để đo drift của điểm)."""
    return scored.withColumn("bin_score_decile", bin_by_edges(
        F.col("score"), train_edges, [f"d{i:02d}" for i in range(1, len(train_edges) + 2)]))


def feature_drift(scored: DataFrame, features: list) -> DataFrame:
    """PSI (Population Stability Index) của từng đặc trưng: so phân phối các ô trên TRAIN với
    toàn bộ TEST và với TỪNG THÁNG của TEST.

        PSI = Σ_ô (p_thực − p_kỳ_vọng) × ln(p_thực / p_kỳ_vọng)

    p_kỳ_vọng = tỷ lệ giao dịch TRAIN rơi vào ô, p_thực = tỷ lệ của giai đoạn đang xét. Ô vắng
    ở một bên được làm trơn (+0.5) để PSI hữu hạn. Scorecard học trên TRAIN mà dữ liệu mới
    trôi xa (PSI lớn) thì điểm không còn đáng tin -> cần học lại.
    Trả về DataFrame (feature, period, n, psi) với period = 'test' hoặc 'yyyy-MM'.
    """
    pairs = F.array(*[F.struct(F.lit(n).alias("feature"), F.col(f"bin_{n}").alias("bin"))
                      for n in features])
    test_rows = scored.where("split = 'test'")
    periods = (test_rows.withColumn("period", F.lit("test"))
               .unionByName(test_rows.withColumn("period", F.date_format("event_time", "yyyy-MM"))))
    actual = (periods.select("period", F.explode(pairs).alias("p"))
              .groupBy("period", F.col("p.feature").alias("feature"), F.col("p.bin").alias("bin"))
              .agg(F.count(F.lit(1)).alias("n_act")))
    expected = (scored.where("split = 'train'").select(F.explode(pairs).alias("p"))
                .groupBy(F.col("p.feature").alias("feature"), F.col("p.bin").alias("bin"))
                .agg(F.count(F.lit(1)).alias("n_exp")))
    per_period = Window.partitionBy("period", "feature")
    grid = (actual.select("period", "feature").distinct()
            .join(expected, "feature")
            .join(actual, ["period", "feature", "bin"], "full_outer")
            .fillna(0, ["n_act", "n_exp"]))
    k = F.count(F.lit(1)).over(per_period)
    p_act = (F.col("n_act") + 0.5) / (F.sum("n_act").over(per_period) + 0.5 * k)
    p_exp = (F.col("n_exp") + 0.5) / (F.sum("n_exp").over(per_period) + 0.5 * k)
    return (grid.withColumn("part", (p_act - p_exp) * F.log(p_act / p_exp))
            .groupBy("period", "feature")
            .agg(F.sum("n_act").alias("n"), F.round(F.sum("part"), 4).alias("psi"))
            .select("feature", "period", "n", "psi"))


def information_values(scorecard_rows: list) -> list:
    """[(feature, iv)] xếp từ mạnh tới yếu."""
    iv = {r["feature"]: float(r["iv"]) for r in scorecard_rows}
    return sorted(iv.items(), key=lambda kv: -kv[1])


# ----------------------------------------------------------------- 4. đánh giá ------
def prf(tp: int, fp: int, fn: int) -> tuple:
    """precision, recall, F1 (0 khi mẫu số = 0)."""
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return precision, recall, f1


def thresholds_for_rates(scored_train: DataFrame, rates: list = None) -> list:
    """Ngưỡng điểm sao cho khoảng `rate` giao dịch TRAIN bị cảnh báo. [(rate, threshold)]."""
    rates = rates or ALERT_RATES
    qs = scored_train.approxQuantile("score", [1 - r for r in rates], 1e-4)
    return list(zip(rates, qs))


def evaluate(scored: DataFrame, thresholds: list) -> list:
    """Ma trận nhầm lẫn + precision/recall/F1 + số TIỀN gian lận bắt được / bỏ sót cho mỗi
    (split, ngưỡng) trong MỘT lần quét."""
    fraud = F.col("is_fraud") == 1
    aggs = []
    for i, (_, thr) in enumerate(thresholds):
        alert = F.col("score") >= F.lit(thr)
        aggs += [F.sum(F.when(alert & fraud, 1).otherwise(0)).alias(f"tp{i}"),
                 F.sum(F.when(alert & ~fraud, 1).otherwise(0)).alias(f"fp{i}"),
                 F.sum(F.when(~alert & fraud, 1).otherwise(0)).alias(f"fn{i}"),
                 F.sum(F.when(alert & fraud, F.col("amount")).otherwise(0.0)).alias(f"tpa{i}"),
                 F.sum(F.when(~alert & fraud, F.col("amount")).otherwise(0.0)).alias(f"fna{i}")]
    rows = scored.groupBy("split").agg(F.count(F.lit(1)).alias("n"), *aggs).collect()

    out = []
    for row in rows:
        for i, (rate, thr) in enumerate(thresholds):
            tp, fp, fn = int(row[f"tp{i}"]), int(row[f"fp{i}"]), int(row[f"fn{i}"])
            precision, recall, f1 = prf(tp, fp, fn)
            out.append({"split": row["split"], "target_alert_rate": float(rate),
                        "threshold": float(thr), "n": int(row["n"]), "alerts": tp + fp,
                        "alert_rate": (tp + fp) / row["n"] if row["n"] else 0.0,
                        "tp": tp, "fp": fp, "fn": fn,
                        "precision": precision, "recall": recall, "f1": f1,
                        "caught_amount": float(row[f"tpa{i}"] or 0.0),
                        "missed_amount": float(row[f"fna{i}"] or 0.0)})
    return sorted(out, key=lambda m: (m["split"], m["target_alert_rate"]))


def expected_cost(m: dict, review_cost: float) -> float:
    """Chi phí kỳ vọng ở một ngưỡng: tiền gian lận BỎ SÓT (ngân hàng chịu) + mỗi cảnh báo tốn
    review_cost (thời gian người duyệt, làm phiền khách). Cảnh báo đúng cũng phải duyệt."""
    return m["missed_amount"] + review_cost * m["alerts"]


def choose_threshold(metrics: list, split: str = "train", rule: str = "f1",
                     review_cost: float = None) -> dict:
    """Chọn ngưỡng trên `split` (train hoặc valid; không bao giờ chọn bằng TEST).

    rule = "f1"  : F1 cao nhất (cân bằng precision / recall, không quan tâm số tiền)
    rule = "cost": chi phí kỳ vọng thấp nhất (expected_cost) — cách ngân hàng thật chọn: một vụ
                   gian lận 1.000 USD bị bỏ sót đắt hơn nhiều so với một vụ 5 USD.
    Hòa nhau thì chọn tỷ lệ cảnh báo thấp hơn (ít việc cho người duyệt hơn)."""
    if split == "test":
        raise ValueError("Khong duoc chon nguong bang TEST")
    rows = [m for m in metrics if m["split"] == split]
    if not rows:
        raise ValueError(f"Khong co du lieu {split} de chon nguong")
    if rule == "cost":
        return min(rows, key=lambda m: (expected_cost(m, review_cost), m["target_alert_rate"]))
    return max(rows, key=lambda m: (m["f1"], -m["target_alert_rate"]))


def roc_auc(scored: DataFrame) -> dict:
    """ROC-AUC theo từng split, tính chính xác bằng thứ hạng (Mann-Whitney), xử lý điểm bằng nhau.

    AUC = xác suất một giao dịch gian lận ngẫu nhiên có điểm CAO HƠN một giao dịch thường
    ngẫu nhiên. 0.5 = đoán mò, 1.0 = tách hoàn hảo.
    """
    g = (scored.groupBy("split", "score")
         .agg(F.count(F.lit(1)).alias("n"), F.sum(F.col("is_fraud").cast("long")).alias("pos")))
    upto = (Window.partitionBy("split").orderBy("score")
            .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    g = g.withColumn("avg_rank", F.sum("n").over(upto) - (F.col("n") - 1) / 2.0)
    rows = (g.groupBy("split")
            .agg(F.sum("pos").alias("P"), (F.sum("n") - F.sum("pos")).alias("N"),
                 F.sum(F.col("pos") * F.col("avg_rank")).alias("S"))
            .collect())
    out = {}
    for r in rows:
        p, n, s = int(r["P"] or 0), int(r["N"] or 0), float(r["S"] or 0.0)
        out[r["split"]] = (s - p * (p + 1) / 2) / (p * n) if p and n else None
    return out


def average_precision(scored: DataFrame) -> dict:
    """Average Precision (diện tích dưới đường precision-recall) theo từng split.

    Với gian lận (~0,5% giao dịch), ROC-AUC dễ đạt 0.9+ dù cảnh báo toàn sai; AP thì phản ánh
    đúng chất lượng các cảnh báo xếp đầu. AP = Σ (recall tăng thêm) × precision tại mỗi mức điểm,
    đi từ điểm cao xuống thấp; các giao dịch cùng điểm tính là một mức (giống sklearn).
    0 = vô dụng, tỷ lệ gian lận = đoán mò, 1.0 = hoàn hảo.
    """
    g = (scored.groupBy("split", "score")
         .agg(F.count(F.lit(1)).alias("n"), F.sum(F.col("is_fraud").cast("long")).alias("pos")))
    down_to = (Window.partitionBy("split").orderBy(F.desc("score"))
               .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    g = (g.withColumn("cum_pos", F.sum("pos").over(down_to))
          .withColumn("cum_n", F.sum("n").over(down_to)))
    rows = (g.groupBy("split")
            .agg(F.sum("pos").alias("P"),
                 F.sum(F.col("pos") * F.col("cum_pos") / F.col("cum_n")).alias("S"))
            .collect())
    return {r["split"]: float(r["S"]) / int(r["P"]) if r["P"] else None for r in rows}


def precision_at_k_daily(scored: DataFrame, k: int) -> dict:
    """Mỗi ngày người duyệt chỉ xem được k cảnh báo điểm cao nhất: trung bình bao nhiêu % là
    gian lận thật? (Card/Transaction Precision@k, Fraud Detection Handbook ch.4.) Theo split."""
    by_day = (Window.partitionBy("split", F.to_date("event_time"))
              .orderBy(F.desc("score"), "transaction_id"))
    rows = (scored.withColumn("rank", F.row_number().over(by_day))
            .where(F.col("rank") <= k)
            .groupBy("split", F.to_date("event_time").alias("day"))
            .agg(F.avg(F.col("is_fraud").cast("double")).alias("p"))
            .groupBy("split").agg(F.avg("p").alias("p"))
            .collect())
    return {r["split"]: float(r["p"]) for r in rows}


def precision_at_k_ceiling(scored: DataFrame, k: int) -> dict:
    """Mức TRẦN của precision_at_k_daily: ngày chỉ có f vụ gian lận thì dù xếp hạng hoàn hảo,
    top-k cũng chỉ đúng được min(f, k). Không có mức trần thì con số precision@k không đọc được
    (TEST ~11 vụ/ngày -> precision@20 tối đa ~0,55). Theo split."""
    rows = (scored.groupBy("split", F.to_date("event_time").alias("day"))
            .agg(F.sum(F.col("is_fraud").cast("long")).alias("f"), F.count(F.lit(1)).alias("n"))
            .select("split", (F.least("f", F.lit(k)) / F.least("n", F.lit(k))).alias("c"))
            .groupBy("split").agg(F.avg("c").alias("c"))
            .collect())
    return {r["split"]: float(r["c"]) for r in rows}


def card_level_metrics(alerted: DataFrame) -> dict:
    """Đo theo THẺ, không theo giao dịch (Fraud Detection Handbook ch.4): ngân hàng khóa thẻ ngay
    sau cảnh báo đúng đầu tiên, nên giao dịch gian lận thứ 5 của một thẻ đã bị khóa không còn là
    "bắt thêm được". Đo theo giao dịch vì vậy thổi phồng recall khi gian lận dồn trên một thẻ.

    Cần cột is_alert. Thẻ bị lộ = có >= 1 giao dịch gian lận trong split; phát hiện = có >= 1
    giao dịch gian lận bị cảnh báo. Trả về theo split:
      cards                     số thẻ bị lộ
      card_recall               tỷ lệ thẻ bị lộ được phát hiện
      frauds_before_alert_median  trung vị số giao dịch gian lận lọt qua TRƯỚC cảnh báo đầu tiên
                                (chỉ tính thẻ được phát hiện; 0 = bắt ngay vụ đầu)
      fraud_amount_lost_pct     % tiền gian lận mất trước khi thẻ bị phát hiện (thẻ không bị
                                phát hiện: mất toàn bộ)
    """
    frauds = alerted.where(F.col("is_fraud") == 1).select(
        "split", "card_token", "event_time", "amount", "is_alert")
    first = (frauds.where("is_alert").groupBy("split", "card_token")
             .agg(F.min("event_time").alias("first_alert")))
    lost = F.col("first_alert").isNull() | (F.col("event_time") < F.col("first_alert"))
    per_card = (frauds.join(first, ["split", "card_token"], "left")
                .groupBy("split", "card_token")
                .agg(F.max(F.col("first_alert").isNotNull().cast("int")).alias("detected"),
                     F.sum(F.when(lost, 1).otherwise(0)).alias("before"),
                     F.sum("amount").alias("amount"),
                     F.sum(F.when(lost, F.col("amount")).otherwise(0.0)).alias("amount_lost")))
    rows = (per_card.groupBy("split")
            .agg(F.count(F.lit(1)).alias("cards"), F.sum("detected").alias("detected"),
                 F.percentile_approx(F.when(F.col("detected") == 1, F.col("before")), 0.5)
                 .alias("median_before"),
                 F.sum("amount").alias("amount"), F.sum("amount_lost").alias("amount_lost"))
            .collect())
    return {r["split"]: {
        "cards": int(r["cards"]),
        "card_recall": r["detected"] / r["cards"] if r["cards"] else None,
        "frauds_before_alert_median": (float(r["median_before"])
                                       if r["median_before"] is not None else None),
        "fraud_amount_lost_pct": (100.0 * r["amount_lost"] / r["amount"]
                                  if r["amount"] else None),
    } for r in rows}
