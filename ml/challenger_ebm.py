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

import numpy as np
import pandas as pd
import pyarrow as pa
from interpret.glassbox import ExplainableBoostingClassifier
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError

sys.path.insert(0, os.path.dirname(__file__))
from metrics import (average_precision, card_metrics, false_alerts_to_reach,  # noqa: E402
                     prf_at, prf_top_n, threshold_for_rate)

# Không dùng age: cùng lý do bỏ age_band ở champion (spark_jobs/common/gold.py)
FEATURES = ["amount", "category", "hour_of_day", "distance_km", "txn_count_1h",
            "txn_count_24h", "amount_sum_24h", "card_avg_amount_30d", "amount_ratio_30d",
            "secs_since_prev"]
LEGIT_SAMPLE = float(os.getenv("LEGIT_SAMPLE", "0.15"))   # lấy 15% giao dịch thường khi học
SEED = int(os.getenv("SEED", "42"))
# Cùng ranh giới và lưới tỷ lệ cảnh báo với job gold (spark_jobs/gold_scoring.py, common/gold.py)
VALID_START = os.getenv("VALID_START", "2020-04-21 00:00:00")
ALERT_RATES = [0.0025, 0.005, 0.0075, 0.01, 0.015, 0.02, 0.03, 0.05]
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
    table.append(data)


def main():
    started, run_id = time.time(), str(uuid.uuid4())
    cat = catalog()
    champ_run, rate = champion_rate(cat)
    log(f"Champion (scorecard) run {champ_run[:8]}: ty le canh bao chon {rate:.2%}")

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

    # Học trên phần TRAIN trước VALID_START (như mô hình champion dùng để chọn ngưỡng). Giữ mọi
    # gian lận, lấy mẫu giao dịch thường; trọng số 1/tỷ lệ mẫu để xác suất không lệch.
    rng = np.random.default_rng(SEED)
    keep = (fit_part["is_fraud"] == 1) | (rng.random(len(fit_part)) < LEGIT_SAMPLE)
    fit = fit_part[keep]
    weight = np.where(fit["is_fraud"] == 1, 1.0, 1.0 / LEGIT_SAMPLE)
    log(f"Hoc EBM tren {len(fit):,} dong (moi gian lan + {LEGIT_SAMPLE:.0%} giao dich thuong), "
        f"dac trung: {', '.join(FEATURES)}")
    ebm = ExplainableBoostingClassifier(interactions=10, outer_bags=4, random_state=SEED,
                                        n_jobs=-2)
    ebm.fit(fit[FEATURES], fit["is_fraud"], sample_weight=weight)
    log(f"Xong sau {time.time() - started:,.0f} giay")

    def ebm_score(part):
        return ebm.decision_function(part[FEATURES]).tolist()     # log-odds

    # Ngưỡng riêng của EBM: chọn trên VALIDATION (điểm NGOÀI mẫu học), F1 cao nhất trên cùng lưới
    # tỷ lệ cảnh báo với champion. Không lấy phân vị điểm của chính dữ liệu đã học (lạc quan).
    s_valid, y_valid = ebm_score(valid), valid["is_fraud"].astype(int).tolist()
    best = max(((r, threshold_for_rate(s_valid, r)) for r in ALERT_RATES),
               key=lambda rt: (prf_at(s_valid, y_valid, rt[1])["f1"], -rt[0]))
    log(f"Nguong rieng cua EBM chon tren VALIDATION: ty le {best[0]:.2%}")

    y = test["is_fraud"].astype(int).tolist()
    s_ebm, s_champ = ebm_score(test), test["score"].tolist()
    champ_alerts = test["is_alert"].astype(bool).tolist()      # đúng quyết định đã xuất bản
    tp_c = sum(a and t for a, t in zip(champ_alerts, y))
    n_c = sum(champ_alerts)
    champ = {"alerts": n_c, "tp": tp_c, "precision": tp_c / n_c if n_c else 0.0,
             "recall": tp_c / sum(y)}
    champ["f1"] = (2 * champ["precision"] * champ["recall"] / (champ["precision"] + champ["recall"])
                   if tp_c else 0.0)
    same_budget = prf_top_n(s_ebm, y, n_c)
    own = prf_at(s_ebm, y, best[1])
    fa_champ = n_c - tp_c
    fa_ebm = false_alerts_to_reach(s_ebm, y, tp_c)

    def cards_of(alerts):
        return card_metrics(test["card_token"].tolist(), test["event_time"].tolist(),
                            test["amount"].tolist(), y, alerts)

    thr_same = sorted(s_ebm, reverse=True)[n_c - 1] if n_c else float("inf")
    results = [
        ("champion", "da xuat ban (is_alert)", champ, average_precision(s_champ, y),
         cards_of(champ_alerts), fa_champ),
        ("challenger", "cung so canh bao", same_budget, average_precision(s_ebm, y),
         cards_of([s >= thr_same for s in s_ebm]), same_budget["alerts"] - same_budget["tp"]),
        ("challenger", "nguong rieng (validation)", own, average_precision(s_ebm, y),
         cards_of([s >= best[1] for s in s_ebm]), own["alerts"] - own["tp"]),
    ]

    log(f"TEST ({len(test):,} giao dich, {sum(y):,} gian lan):")
    log(f"   {'mo hinh':<12} {'so sanh':<26} {'canh bao':>8} {'precision':>9} {'recall':>7} "
        f"{'AP':>6} {'the bat duoc':>12} {'tien mat':>8}")
    now = datetime.now(timezone.utc).replace(tzinfo=None)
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
    if fa_ebm is not None and fa_champ:
        log(f"Cung recall voi champion ({tp_c:,} vu): champion {fa_champ:,} canh bao sai, "
            f"EBM {fa_ebm:,} -> it hon {1 - fa_ebm / fa_champ:.0%}")
        rows.append({"run_id": run_id, "run_time": now, "champion_run_id": champ_run,
                     "model": "challenger", "protocol": "cung recall", "target_alert_rate": rate,
                     "precision": tp_c / (tp_c + fa_ebm), "recall": champ["recall"],
                     "f1": None, "average_precision": average_precision(s_ebm, y),
                     "alerts": tp_c + fa_ebm, "false_alerts": fa_ebm,
                     "card_recall": None, "fraud_amount_lost_pct": None})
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
    log(f"Da ghi lakehouse.{METRICS_TABLE}, lakehouse.{TERMS_TABLE} (run_id {run_id[:8]}). "
        f"Xong sau {time.time() - started:,.0f} giay.")


if __name__ == "__main__":
    main()
