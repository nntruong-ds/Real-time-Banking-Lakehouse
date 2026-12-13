"""Thước đo xếp hạng viết bằng Python thuần (không cần numpy) để test được ở mọi môi trường.

Cùng định nghĩa với spark_jobs/common/gold.py: Average Precision coi các điểm bằng nhau là
một mức (giống sklearn), ngưỡng = phân vị điểm TRAIN ở một tỷ lệ cảnh báo cho trước.
"""


def average_precision(scores: list, labels: list) -> float:
    pairs = sorted(zip(scores, labels), key=lambda x: -x[0])
    total_pos = sum(labels)
    if not total_pos:
        return None
    ap, tp, n, i = 0.0, 0, 0, 0
    while i < len(pairs):
        j, pos = i, 0
        while j < len(pairs) and pairs[j][0] == pairs[i][0]:   # cùng điểm = cùng một mức
            pos += pairs[j][1]
            j += 1
        tp, n = tp + pos, n + (j - i)
        ap += pos * tp / n
        i = j
    return ap / total_pos


def threshold_for_rate(train_scores: list, rate: float) -> float:
    """Ngưỡng để khoảng `rate` giao dịch TRAIN bị cảnh báo (phân vị 1 - rate)."""
    s = sorted(train_scores)
    k = min(len(s) - 1, max(0, int(round((1 - rate) * len(s)))))
    return s[k]


def prf_at(scores: list, labels: list, threshold: float) -> dict:
    tp = sum(1 for s, y in zip(scores, labels) if s >= threshold and y)
    fp = sum(1 for s, y in zip(scores, labels) if s >= threshold and not y)
    fn = sum(1 for s, y in zip(scores, labels) if s < threshold and y)
    p = tp / (tp + fp) if tp + fp else 0.0
    r = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * p * r / (p + r) if p + r else 0.0
    return {"alerts": tp + fp, "tp": tp, "precision": p, "recall": r, "f1": f1}
