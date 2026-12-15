"""
Challenger EBM — so mô hình "glassbox" khác với scorecard đang dùng (champion), cùng dữ liệu,
cùng TEST, theo một quy trình CÔNG BẰNG đặt trước:

    lakehouse.gold.transaction_features (đặc trưng theo thẻ do job gold tính, chỉ nhìn quá khứ)
        │  học EBM trên TRAIN trước VALID_START (giữ mọi gian lận + lấy mẫu giao dịch thường)
        │  ngưỡng riêng của EBM chọn trên VALIDATION (điểm ngoài mẫu), như champion
        ▼
    so trên TEST — champion lấy đúng cảnh báo đã xuất bản (cột is_alert):
        1. cùng SỐ CẢNH BÁO với champion          -> precision / recall / thẻ bắt được
        2. cùng RECALL với champion               -> cần bao nhiêu cảnh báo SAI
        3. EBM ở ngưỡng riêng                     -> điểm vận hành của chính nó
        Average Precision (không phụ thuộc ngưỡng) cho cả hai.
        ▼
    lakehouse.gold.challenger_metrics   mỗi lần chạy thêm các dòng trên (cột protocol)
    + LightGBM cùng giao thức: "mốc trần" — mô hình hộp đen mạnh, để đo cái giá của việc giải
      thích được (EBM / scorecard kém LightGBM bao nhiêu)
    + backtest EBM trên đúng các tháng của job gold_backtest -> lakehouse.gold.backtest_metrics
    + xuất EBM thành bảng tra JSON (chấm điểm được trong Spark, spark_jobs/common/ebm_scoring.py),
      kiểm tra khớp điểm với interpret, rồi áp LUẬT THĂNG HẠNG đặt trước:
          1. điểm bảng tra khớp interpret (sai lệch < 1e-9)
          2. VALIDATION ở ngưỡng riêng qua cổng chất lượng (precision, recall >= 0,5)
          3. backtest: AP của EBM > scorecard ở >= 5/6 tháng
          4. backtest: AP trung bình hơn scorecard >= 0,02
      Nếu ĐÃ có champion EBM: ứng viên mới (học lại) chỉ cần KHÔNG TỆ HƠN champion đó trên cùng
      các tháng backtest (AP trung bình >= champion − 0,005, thắng >= 3/6 tháng); champion cũ
      chuyển sang 'retired'.
    + calibration (Platt trên VALIDATION): điểm -> xác suất gian lận đáng tin; Brier / ECE trên
      TEST trước và sau hiệu chỉnh; hệ số lưu trong model_registry để job gold ghi xác suất.
      đạt cả 4 -> lakehouse.gold.model_registry status = 'champion' (job gold dùng EBM từ lần
      chạy sau); không -> 'candidate' kèm lý do.
    lakehouse.gold.challenger_terms     mức quan trọng từng thành phần của EBM (kể cả tương tác)

EBM (Explainable Boosting Machine) = mô hình cộng: điểm = Σ f_i(đặc trưng i) + Σ f_ij(cặp i,j).
Mỗi f vẽ được thành đồ thị, mỗi cảnh báo tách được thành đóng góp từng thành phần — vẫn giải
thích được như scorecard, nhưng tự học đường cong (không phải chia ô tay) và tương tác cặp.
Champion vẫn là scorecard; challenger chỉ để biết còn bỏ ngỏ bao nhiêu.

Chạy:   docker compose --profile jobs run --rm challenger
"""

import os
import sys
import time
import uuid
from datetime import datetime, timezone

import json

import lightgbm as lgb
import numpy as np
import pandas as pd
import pyarrow as pa
from interpret.glassbox import ExplainableBoostingClassifier
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.getenv("COMMON_PARENT", "/opt/app"))   # spark_jobs/common gắn vào /opt/app
from backtest_folds import MONTHS, fold_bounds  # noqa: E402
from common.ebm_scoring import EbmModel  # noqa: E402
from promotion import promotion_decision  # noqa: E402
from metrics import (average_precision, bootstrap_ap_ci, brier,  # noqa: E402
                     calibration_table, card_metrics, ece, false_alerts_to_reach, fit_platt,
                     prf_at, prf_top_n, sigmoid, threshold_for_rate)

# Không dùng age: cùng lý do bỏ age_band ở champion (spark_jobs/common/gold.py)
FEATURES = ["amount", "category", "hour_of_day", "distance_km", "txn_count_1h",
            "txn_count_24h", "amount_sum_24h", "card_avg_amount_30d", "amount_ratio_30d",
            "secs_since_prev"]
LEGIT_SAMPLE = float(os.getenv("LEGIT_SAMPLE", "0.15"))   # lấy 15% giao dịch thường khi học
SEED = int(os.getenv("SEED", "42"))
# Cùng ranh giới và lưới tỷ lệ cảnh báo với job gold (spark_jobs/gold_scoring.py, common/gold.py)
VALID_START = os.getenv("VALID_START", "2020-04-21 00:00:00")
ALERT_RATES = [0.001, 0.0025, 0.005, 0.0075, 0.01, 0.015, 0.02, 0.03, 0.05, 0.075, 0.1]
REGISTRY_TABLE, BACKTEST_TABLE = "gold.model_registry", "gold.backtest_metrics"
BACKTEST = os.getenv("CHALLENGER_BACKTEST", "1") == "1"     # 0 = bỏ qua backtest (nhanh, ~2 phút)
N_BOOT = int(os.getenv("N_BOOT", "200"))
MIN_VALID_PRECISION = float(os.getenv("MIN_VALID_PRECISION", "0.5"))
MIN_VALID_RECALL = float(os.getenv("MIN_VALID_RECALL", "0.5"))
# Ngưỡng của EBM: "f1" (mặc định, như job gold) hoặc "cost" (tiền bỏ sót + REVIEW_COST/cảnh báo)
THRESHOLD_RULE = os.getenv("THRESHOLD_RULE", "f1")
REVIEW_COST = float(os.getenv("REVIEW_COST", "10"))
METRICS_TABLE, TERMS_TABLE = "gold.challenger_metrics", "gold.challenger_terms"


def log(msg: str) -> None:
    print(f"[challenger] {msg}", flush=True)


def catalog():
    return load_catalog("lakehouse", **{
        "type": "rest",
        "uri": os.getenv("NESSIE_ICEBERG_URI", "http://nessie:19120/iceberg"),
        "s3.endpoint": os.getenv("S3_ENDPOINT", "http://minio:9000"),
        "s3.path-style-access": "true",
        "s3.region": "us-east-1",
        "s3.access-key-id": os.getenv("AWS_ACCESS_KEY_ID", "admin"),
        "s3.secret-access-key": os.getenv("AWS_SECRET_ACCESS_KEY", "password"),
    })


def champion_rate(cat) -> tuple:
    """(run_id, tỷ lệ cảnh báo) của lần champion xuất bản gần nhất."""
    m = cat.load_table("gold.model_metrics").scan(
        row_filter="split == 'test' and is_chosen == true").to_pandas()
    if "published" in m:
        m = m[m["published"].fillna(True)]
    last = m.sort_values("run_time").iloc[-1]
    return last["run_id"], float(last["target_alert_rate"])


def append(cat, name: str, df: pd.DataFrame) -> None:
    for col in df.select_dtypes("datetime64[ns]"):        # Iceberg lưu thời gian tới micro giây
        df[col] = df[col].astype("datetime64[us]")
    data = pa.Table.from_pandas(df, preserve_index=False)
    try:
        table = cat.load_table(name)
    except NoSuchTableError:
        table = cat.create_table(name, schema=data.schema)
    if set(data.schema.names) - set(table.schema().column_names):
        with table.update_schema() as update:              # cột mới (phiên bản code mới)
            update.union_by_name(data.schema)
        table = cat.load_table(name)
    # Bảng có thể do Spark tạo (vd backtest_metrics): khớp đúng cấu trúc bảng — cột thiếu để rỗng,
    # ép kiểu theo bảng (Spark lưu thời gian kiểu timestamptz, pandas ra kiểu không múi giờ)
    target = table.schema().as_arrow()
    cols = [data.column(f.name).cast(f.type) if f.name in data.schema.names
            else pa.nulls(len(data), f.type) for f in target]
    table.append(pa.Table.from_arrays(cols, schema=target))


def train_ebm(part: pd.DataFrame, seed: int = SEED):
    """EBM trên mọi gian lận + LEGIT_SAMPLE giao dịch thường (trọng số 1/tỷ lệ mẫu)."""
    rng = np.random.default_rng(seed)
    keep = (part["is_fraud"] == 1) | (rng.random(len(part)) < LEGIT_SAMPLE)
    fit = part[keep]
    weight = np.where(fit["is_fraud"] == 1, 1.0, 1.0 / LEGIT_SAMPLE)
    ebm = ExplainableBoostingClassifier(interactions=10, outer_bags=4, random_state=seed,
                                        n_jobs=-2)
    return ebm.fit(fit[FEATURES], fit["is_fraud"], sample_weight=weight)


def train_lgbm(part: pd.DataFrame, seed: int = SEED):
    """LightGBM cùng dữ liệu, cùng cách lấy mẫu: mốc trần "hộp đen"."""
    rng = np.random.default_rng(seed)
    keep = (part["is_fraud"] == 1) | (rng.random(len(part)) < LEGIT_SAMPLE)
    fit = part[keep]
    weight = np.where(fit["is_fraud"] == 1, 1.0, 1.0 / LEGIT_SAMPLE)
    model = lgb.LGBMClassifier(n_estimators=400, learning_rate=0.05, num_leaves=63,
                               min_child_samples=50, subsample=0.8, subsample_freq=1,
                               colsample_bytree=0.8, random_state=seed, verbose=-1)
    return model.fit(fit[FEATURES], fit["is_fraud"], sample_weight=weight)


def export_ebm(ebm) -> dict:
    """EBM -> bảng tra JSON cho common/ebm_scoring.EbmModel (thành phần đơn dùng bộ điểm cắt mức 0,
    thành phần cặp dùng mức 1 nếu có)."""
    terms = []
    for name, feats, scores in zip(ebm.term_names_, ebm.term_features_, ebm.term_scores_):
        level = 0 if len(feats) == 1 else 1
        bins = []
        for f in feats:
            b = ebm.bins_[f][min(level, len(ebm.bins_[f]) - 1)]
            bins.append({"kind": "nominal", "map": {str(k): int(v) for k, v in b.items()}}
                        if isinstance(b, dict) else
                        {"kind": "continuous", "cuts": [float(c) for c in b]})
        terms.append({"name": name, "features": [ebm.feature_names_in_[f] for f in feats],
                      "bins": bins, "shape": list(scores.shape),
                      "scores": [float(x) for x in scores.ravel()]})
    return {"intercept": float(ebm.intercept_[0]), "features": list(ebm.feature_names_in_),
            "terms": terms}


def parity(ebm, spec: dict, part: pd.DataFrame, n: int = 20000) -> float:
    """Sai lệch lớn nhất giữa bảng tra (Python thuần) và interpret trên n giao dịch."""
    sample = part.sample(min(n, len(part)), random_state=SEED)
    ref = ebm.decision_function(sample[FEATURES])
    model = EbmModel(spec)
    rows = sample[FEATURES].astype(object).where(sample[FEATURES].notna(), None)
    got = [model.score(r) for r in rows.to_dict("records")]
    return float(max(abs(a - b) for a, b in zip(got, ref)))


def validation_cost(scores: list, labels: list, amounts: list, thr: float) -> float:
    """Tiền gian lận bỏ sót + REVIEW_COST mỗi cảnh báo (như expected_cost của job gold)."""
    missed = sum(a for s, y, a in zip(scores, labels, amounts) if y and s < thr)
    return missed + REVIEW_COST * sum(s >= thr for s in scores)


def choose_on_validation(scores: list, labels: list, amounts: list = None,
                         rule: str = "f1") -> tuple:
    """(tỷ lệ, ngưỡng, precision, recall) chọn trên VALIDATION (điểm ngoài mẫu): F1 cao nhất,
    hoặc chi phí kỳ vọng thấp nhất (rule = "cost"). Hòa thì chọn tỷ lệ thấp hơn."""
    grid = [(r, threshold_for_rate(scores, r)) for r in ALERT_RATES]
    if rule == "cost":
        best = min(grid, key=lambda rt: (validation_cost(scores, labels, amounts, rt[1]), rt[0]))
    else:
        best = max(grid, key=lambda rt: (prf_at(scores, labels, rt[1])["f1"], -rt[0]))
    m = prf_at(scores, labels, best[1])
    return best[0], best[1], m["precision"], m["recall"]


def backtest_ebm(df: pd.DataFrame, run_id: str, now) -> pd.DataFrame:
    """EBM trên đúng các tháng của gold_backtest: học trên dữ liệu trước (đầu tháng − 7 ngày)."""
    rows = []
    for month in MONTHS:
        start, train_end, _, nxt = fold_bounds(month)
        hist = df[df["event_time"] < pd.Timestamp(train_end, tz="UTC")]
        cur = df[(df["event_time"] >= pd.Timestamp(start, tz="UTC"))
                 & (df["event_time"] < pd.Timestamp(nxt, tz="UTC"))]
        ebm = train_ebm(hist)
        s = ebm.decision_function(cur[FEATURES]).tolist()
        y = cur["is_fraud"].astype(int).tolist()
        ap = average_precision(s, y)
        lo, hi = bootstrap_ap_ci(cur["card_token"].tolist(), s, y, N_BOOT)
        log(f"   backtest {month}: hoc den {train_end:%Y-%m-%d} | AP {ap:.3f} [{lo:.3f}, {hi:.3f}]")
        rows.append({"run_id": run_id, "run_time": now, "model": "ebm", "month": month,
                     "train_end": pd.Timestamp(train_end), "n": len(cur), "frauds": sum(y),
                     "average_precision": ap, "ap_ci_low": lo, "ap_ci_high": hi})
    return pd.DataFrame(rows)


def current_champion(cat):
    """Dòng champion mới nhất trong model_registry (dict) hoặc None."""
    try:
        reg = cat.load_table(REGISTRY_TABLE).scan(row_filter="status == 'champion'").to_pandas()
    except NoSuchTableError:
        return None
    return None if reg.empty else reg.sort_values("created_at").iloc[-1].to_dict()


def retire_champions(cat) -> int:
    """Chuyển mọi dòng 'champion' cũ sang 'retired' (giữ lịch sử, chỉ một champion tại một thời
    điểm). Trả về số dòng đã đổi."""
    table = cat.load_table(REGISTRY_TABLE)
    old = table.scan(row_filter="status == 'champion'").to_arrow()
    if not old.num_rows:
        return 0
    table.delete(delete_filter="status == 'champion'")
    old = old.set_column(old.schema.get_field_index("status"), "status",
                         pa.array(["retired"] * old.num_rows))
    cat.load_table(REGISTRY_TABLE).append(old)
    return old.num_rows


def latest_rows(cat, name: str, model: str) -> pd.DataFrame:
    try:
        t = cat.load_table(name).scan(row_filter=f"model == '{model}'").to_pandas()
    except NoSuchTableError:
        return pd.DataFrame()
    if t.empty:
        return t
    return t[t["run_id"] == t.sort_values("run_time").iloc[-1]["run_id"]]


def main():
    started, run_id = time.time(), str(uuid.uuid4())
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    cat = catalog()
    champ_run, rate = champion_rate(cat)
    log(f"Champion hien tai: run {champ_run[:8]}, ty le canh bao chon {rate:.2%}")

    cols = FEATURES + ["split", "is_fraud", "score", "is_alert", "event_time", "card_token"]
    df = cat.load_table("gold.transaction_features").scan(
        selected_fields=tuple(dict.fromkeys(cols))).to_pandas()
    df["category"] = df["category"].astype("category")
    train, test = df[df["split"] == "train"], df[df["split"] == "test"]
    in_valid = train["event_time"] >= pd.Timestamp(VALID_START, tz="UTC")   # cột là timestamptz
    fit_part, valid = train[~in_valid], train[in_valid]
    log(f"{len(df):,} giao dich | hoc tren TRAIN truoc {VALID_START} ({len(fit_part):,}) | "
        f"VALIDATION {len(valid):,} | TEST {len(test):,} ({int(test.is_fraud.sum()):,} gian lan)")
    if test.empty or not valid.is_fraud.any():
        raise SystemExit("[challenger] Can co VALIDATION (co gian lan) va TEST de so sanh")

    # 1. Học EBM + LightGBM trên phần TRAIN trước VALID_START; ngưỡng chọn trên VALIDATION
    log(f"Hoc EBM va LightGBM (moi gian lan + {LEGIT_SAMPLE:.0%} giao dich thuong), "
        f"dac trung: {', '.join(FEATURES)}")
    ebm, lgbm = train_ebm(fit_part), train_lgbm(fit_part)
    log(f"Xong sau {time.time() - started:,.0f} giay")
    y_valid = valid["is_fraud"].astype(int).tolist()
    s_valid_ebm = ebm.decision_function(valid[FEATURES]).tolist()
    v_rate, v_thr, v_p, v_r = choose_on_validation(s_valid_ebm, y_valid,
                                                   valid["amount"].tolist(), THRESHOLD_RULE)
    v_ap = average_precision(s_valid_ebm, y_valid)
    log(f"EBM tren VALIDATION (luat {THRESHOLD_RULE}): ty le {v_rate:.2%}, P {v_p:.3f} "
        f"R {v_r:.3f} AP {v_ap:.3f}")
    # Calibration: Platt trên VALIDATION -> xác suất gian lận
    calib_a, calib_b = fit_platt(s_valid_ebm, y_valid)
    log(f"Calibration (Platt, hoc tren VALIDATION): P = sigmoid({calib_a:.3f} * diem "
        f"{calib_b:+.3f})")

    # 2. So trên TEST: champion = đúng cảnh báo đã xuất bản
    y = test["is_fraud"].astype(int).tolist()
    s_ebm = ebm.decision_function(test[FEATURES]).tolist()
    s_lgb = lgbm.predict_proba(test[FEATURES])[:, 1].tolist()
    s_champ = test["score"].tolist()
    champ_alerts = test["is_alert"].astype(bool).tolist()
    tp_c, n_c = sum(a and t for a, t in zip(champ_alerts, y)), sum(champ_alerts)
    champ = {"alerts": n_c, "tp": tp_c, "precision": tp_c / n_c if n_c else 0.0,
             "recall": tp_c / sum(y)}
    champ["f1"] = (2 * champ["precision"] * champ["recall"] / (champ["precision"] + champ["recall"])
                   if tp_c else 0.0)

    def cards_of(alerts):
        return card_metrics(test["card_token"].tolist(), test["event_time"].tolist(),
                            test["amount"].tolist(), y, alerts)

    def top_n_alerts(scores):
        thr = sorted(scores, reverse=True)[n_c - 1] if n_c else float("inf")
        return [s >= thr for s in scores]

    results = [("champion", "da xuat ban (is_alert)", champ, average_precision(s_champ, y),
                cards_of(champ_alerts), n_c - tp_c)]
    for model, s in (("challenger", s_ebm), ("lightgbm", s_lgb)):
        m = prf_top_n(s, y, n_c)
        results.append((model, "cung so canh bao", m, average_precision(s, y),
                        cards_of(top_n_alerts(s)), m["alerts"] - m["tp"]))
    own = prf_at(s_ebm, y, v_thr)
    results.append(("challenger", "nguong rieng (validation)", own, average_precision(s_ebm, y),
                    cards_of([s >= v_thr for s in s_ebm]), own["alerts"] - own["tp"]))

    log(f"TEST ({len(test):,} giao dich, {sum(y):,} gian lan):")
    log(f"   {'mo hinh':<12} {'so sanh':<26} {'canh bao':>8} {'precision':>9} {'recall':>7} "
        f"{'AP':>6} {'the bat duoc':>12} {'tien mat':>8}")
    rows = []
    for model, protocol, m, ap, c, fa in results:
        log(f"   {model:<12} {protocol:<26} {m['alerts']:>8,} {m['precision']:>9.3f} "
            f"{m['recall']:>7.3f} {ap:>6.3f} {c['card_recall']:>12.1%} "
            f"{c['fraud_amount_lost_pct']:>7.1f}%")
        rows.append({"run_id": run_id, "run_time": now, "champion_run_id": champ_run,
                     "model": model, "protocol": protocol, "target_alert_rate": rate,
                     "precision": m["precision"], "recall": m["recall"], "f1": m["f1"],
                     "average_precision": ap, "alerts": m["alerts"], "false_alerts": fa,
                     "card_recall": c["card_recall"],
                     "fraud_amount_lost_pct": c["fraud_amount_lost_pct"]})
    for model, s in (("challenger", s_ebm), ("lightgbm", s_lgb)):
        fa = false_alerts_to_reach(s, y, tp_c)
        if fa is not None and n_c - tp_c:
            log(f"Cung recall voi champion ({tp_c:,} vu): {model} {fa:,} canh bao sai "
                f"(champion {n_c - tp_c:,}) -> it hon {1 - fa / (n_c - tp_c):.0%}")
            rows.append({"run_id": run_id, "run_time": now, "champion_run_id": champ_run,
                         "model": model, "protocol": "cung recall", "target_alert_rate": rate,
                         "precision": tp_c / (tp_c + fa), "recall": champ["recall"], "f1": None,
                         "average_precision": average_precision(s, y), "alerts": tp_c + fa,
                         "false_alerts": fa, "card_recall": None, "fraud_amount_lost_pct": None})
    append(cat, METRICS_TABLE, pd.DataFrame(rows))

    terms = pd.DataFrame({"term": [" x ".join(t) if isinstance(t, (list, tuple)) else str(t)
                                   for t in ebm.term_names_],
                          "importance": [float(v) for v in ebm.term_importances()]})
    terms = terms.sort_values("importance", ascending=False)
    log("Thanh phan quan trong nhat cua EBM (gom ca tuong tac cap):")
    for t in terms.head(8).itertuples():
        log(f"   {t.term:<40} {t.importance:.3f}")
    terms.insert(0, "run_id", run_id)
    append(cat, TERMS_TABLE, terms)

    # 3. Backtest EBM trên cùng các tháng với scorecard (job gold_backtest)
    if BACKTEST:
        log(f"Backtest EBM {MONTHS[0]} .. {MONTHS[-1]} (moi thang hoc lai, "
            f"~{len(MONTHS) * 2} phut)")
        append(cat, BACKTEST_TABLE, backtest_ebm(df, run_id, now))

    # 3b. Calibration trên TEST: điểm thô coi như xác suất vs sau Platt
    p_raw = [sigmoid(x) for x in s_ebm]
    p_cal = [sigmoid(calib_a * x + calib_b) for x in s_ebm]
    ece_raw, ece_cal = ece(p_raw, y), ece(p_cal, y)
    brier_raw, brier_cal = brier(p_raw, y), brier(p_cal, y)
    log(f"Calibration tren TEST: ECE {ece_raw:.4f} -> {ece_cal:.4f} | "
        f"Brier {brier_raw:.5f} -> {brier_cal:.5f}")
    log(f"   {'khoang xac suat':<16} {'giao dich':>10} {'du doan':>8} {'thuc te':>8}")
    for band, cnt, pred, real in calibration_table(p_cal, y):
        log(f"   {band:<16} {cnt:>10,} {pred:>8.3f} {real:>8.3f}")

    # 4. Xuất bảng tra, kiểm tra khớp điểm, áp luật thăng hạng
    spec = export_ebm(ebm)
    max_diff = parity(ebm, spec, df)
    champion = current_champion(cat)
    cand_bt = latest_rows(cat, BACKTEST_TABLE, "ebm")
    cand_bt = cand_bt[cand_bt["run_id"] == run_id] if len(cand_bt) else cand_bt
    if champion is not None:
        refresh, baseline = True, f"champion EBM {champion['model_id'][:8]}"
        try:
            bt_all = cat.load_table(BACKTEST_TABLE).scan(row_filter="model == 'ebm'").to_pandas()
        except NoSuchTableError:
            bt_all = pd.DataFrame()
        base_bt = bt_all[bt_all["run_id"] == champion["model_id"]] if len(bt_all) else bt_all
    else:
        refresh, baseline = False, "scorecard"
        base_bt = latest_rows(cat, BACKTEST_TABLE, "scorecard")

    def by_month(rows):
        return dict(zip(rows["month"], rows["average_precision"])) if len(rows) else {}

    promote, why, wins, gain = promotion_decision(
        by_month(base_bt), by_month(cand_bt), max_diff, v_p, v_r, refresh,
        MIN_VALID_PRECISION, MIN_VALID_RECALL)
    status = "champion" if promote else "candidate"
    log(f"Bang tra EBM: {len(spec['terms'])} thanh phan, lech interpret toi da {max_diff:.1e}")
    log(f"Backtest so voi {baseline}: ung vien thang {wins} thang, AP trung binh {gain:+.3f}")
    log(f"LUAT THANG HANG -> {status.upper()}" + ("" if promote else ": " + "; ".join(why)))
    if promote and champion is not None:
        log(f"Champion cu -> retired ({retire_champions(cat)} dong)")
    append(cat, REGISTRY_TABLE, pd.DataFrame([{
        "model_id": run_id, "created_at": now, "model_type": "ebm", "status": status,
        "reason": "; ".join(why) or "dat ca 4 dieu kien", "trained_until": pd.Timestamp(
            VALID_START), "alert_rate": v_rate, "threshold": v_thr,
        "valid_precision": v_p, "valid_recall": v_r, "valid_ap": v_ap,
        "backtest_wins": wins, "backtest_ap_gain": gain, "parity_max_diff": max_diff,
        "baseline": baseline, "threshold_rule": THRESHOLD_RULE,
        "calib_a": calib_a, "calib_b": calib_b, "test_ece_raw": ece_raw,
        "test_ece_calibrated": ece_cal, "test_brier_calibrated": brier_cal,
        "features": ",".join(FEATURES), "model_json": json.dumps(spec)}]))
    log(f"Da ghi lakehouse.{METRICS_TABLE}, {TERMS_TABLE}, {BACKTEST_TABLE}, {REGISTRY_TABLE} "
        f"(run_id {run_id[:8]}). Xong sau {time.time() - started:,.0f} giay.")


if __name__ == "__main__":
    main()
