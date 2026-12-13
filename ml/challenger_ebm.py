"""
Challenger EBM — so mô hình "glassbox" khác với scorecard đang dùng (champion), cùng dữ liệu,
cùng ngân sách cảnh báo, trên cùng TEST.

    lakehouse.gold.transaction_features (đặc trưng theo thẻ do job gold tính, chỉ nhìn quá khứ)
        │  học EBM trên TRAIN (giữ mọi gian lận + lấy mẫu giao dịch thường, có trọng số)
        │  ngưỡng = phân vị điểm TRAIN ở ĐÚNG tỷ lệ cảnh báo champion đang dùng
        ▼
    so precision / recall / F1 / Average Precision trên TEST: champion vs challenger
        ▼
    lakehouse.gold.challenger_metrics   mỗi lần chạy thêm 2 dòng (champion, challenger)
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
from metrics import average_precision, prf_at, threshold_for_rate  # noqa: E402

FEATURES = ["amount", "category", "hour_of_day", "age", "distance_km", "txn_count_1h",
            "txn_count_24h", "amount_sum_24h", "card_avg_amount_30d", "amount_ratio_30d",
            "secs_since_prev"]
LEGIT_SAMPLE = float(os.getenv("LEGIT_SAMPLE", "0.15"))   # lấy 15% giao dịch thường khi học
SEED = int(os.getenv("SEED", "42"))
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
    table.append(data)


def main():
    started, run_id = time.time(), str(uuid.uuid4())
    cat = catalog()
    champ_run, rate = champion_rate(cat)
    log(f"Champion (scorecard) run {champ_run[:8]}: ty le canh bao {rate:.2%}")

    cols = FEATURES + ["split", "is_fraud", "score"]
    df = cat.load_table("gold.transaction_features").scan(selected_fields=tuple(cols)).to_pandas()
    df["category"] = df["category"].astype("category")
    train, test = df[df["split"] == "train"], df[df["split"] == "test"]
    log(f"{len(df):,} giao dich | TRAIN {len(train):,} ({int(train.is_fraud.sum()):,} gian lan) "
        f"| TEST {len(test):,} ({int(test.is_fraud.sum()):,} gian lan)")
    if test.empty:
        raise SystemExit("[challenger] Chua co TEST de so sanh")

    # Giữ mọi gian lận, lấy mẫu giao dịch thường; trọng số 1/tỷ lệ mẫu để xác suất không lệch
    rng = np.random.default_rng(SEED)
    keep = (train["is_fraud"] == 1) | (rng.random(len(train)) < LEGIT_SAMPLE)
    fit = train[keep]
    weight = np.where(fit["is_fraud"] == 1, 1.0, 1.0 / LEGIT_SAMPLE)
    log(f"Hoc EBM tren {len(fit):,} dong (moi gian lan + {LEGIT_SAMPLE:.0%} giao dich thuong)...")
    ebm = ExplainableBoostingClassifier(interactions=10, outer_bags=4, random_state=SEED,
                                        n_jobs=-2)
    ebm.fit(fit[FEATURES], fit["is_fraud"], sample_weight=weight)
    log(f"Xong sau {time.time() - started:,.0f} giay")

    def ebm_score(part):
        return ebm.decision_function(part[FEATURES]).tolist()     # log-odds

    thr = threshold_for_rate(ebm_score(train), rate)
    thr_champ = threshold_for_rate(train["score"].tolist(), rate)
    y = test["is_fraud"].astype(int).tolist()
    s_ebm, s_champ = ebm_score(test), test["score"].tolist()
    results = {
        "champion (scorecard)": (prf_at(s_champ, y, thr_champ), average_precision(s_champ, y)),
        "challenger (EBM)": (prf_at(s_ebm, y, thr), average_precision(s_ebm, y)),
    }

    log(f"TEST, cung ty le canh bao {rate:.2%}:")
    log(f"   {'mo hinh':<22} {'precision':>9} {'recall':>7} {'F1':>6} {'AP':>6}")
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = []
    for name, (m, ap) in results.items():
        log(f"   {name:<22} {m['precision']:>9.3f} {m['recall']:>7.3f} {m['f1']:>6.3f} {ap:>6.3f}")
        rows.append({"run_id": run_id, "run_time": now, "champion_run_id": champ_run,
                     "model": name.split()[0], "target_alert_rate": rate,
                     "precision": m["precision"], "recall": m["recall"], "f1": m["f1"],
                     "average_precision": ap, "alerts": m["alerts"]})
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
