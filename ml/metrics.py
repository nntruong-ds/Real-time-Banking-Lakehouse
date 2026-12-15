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


def prf_top_n(scores: list, labels: list, n: int) -> dict:
    """Cảnh báo đúng n giao dịch điểm cao nhất (so hai mô hình ở CÙNG số cảnh báo)."""
    order = sorted(range(len(scores)), key=lambda i: -scores[i])[:n]
    tp = sum(labels[i] for i in order)
    total = sum(labels)
    p = tp / n if n else 0.0
    r = tp / total if total else 0.0
    f1 = 2 * p * r / (p + r) if p + r else 0.0
    return {"alerts": n, "tp": tp, "precision": p, "recall": r, "f1": f1}


def false_alerts_to_reach(scores: list, labels: list, tp_target: int) -> int:
    """Đi từ điểm cao xuống, cần bao nhiêu cảnh báo SAI để bắt đủ tp_target vụ gian lận?
    (So hai mô hình ở CÙNG recall.) None nếu không bao giờ đạt."""
    tp = fp = 0
    for i in sorted(range(len(scores)), key=lambda i: -scores[i]):
        if tp >= tp_target:
            return fp
        if labels[i]:
            tp += 1
        else:
            fp += 1
    return fp if tp >= tp_target else None


def card_metrics(cards: list, times: list, amounts: list, labels: list, alerts: list) -> dict:
    """Đo theo THẺ, cùng định nghĩa với card_level_metrics trong spark_jobs/common/gold.py:
    thẻ bị lộ = có >= 1 giao dịch gian lận; phát hiện = có giao dịch gian lận bị cảnh báo;
    tiền mất = gian lận trước cảnh báo đầu (thẻ không bị phát hiện: mất toàn bộ)."""
    first_alert, frauds = {}, []
    for c, t, a, y, al in zip(cards, times, amounts, labels, alerts):
        if y:
            frauds.append((c, t, a))
            if al and (c not in first_alert or t < first_alert[c]):
                first_alert[c] = t
    per_card = {}
    for c, t, a in frauds:
        before = c not in first_alert or t < first_alert[c]
        n, lost, total = per_card.get(c, (0, 0.0, 0.0))
        per_card[c] = (n + before, lost + (a if before else 0.0), total + a)
    detected = [per_card[c][0] for c in per_card if c in first_alert]
    total = sum(v[2] for v in per_card.values())
    befores = sorted(detected)
    return {"cards": len(per_card),
            "card_recall": len(detected) / len(per_card) if per_card else None,
            "frauds_before_alert_median": (befores[(len(befores) - 1) // 2] if befores else None),
            "fraud_amount_lost_pct": (100.0 * sum(v[1] for v in per_card.values()) / total
                                      if total else None)}


def bootstrap_ap_ci(cards: list, scores: list, labels: list, n_boot: int = 200,
                    seed: int = 7, level: float = 0.95) -> tuple:
    """Khoảng tin cậy của Average Precision bằng bootstrap THEO KHỐI THẺ: rút ngẫu nhiên có hoàn
    lại các THẺ (kèm mọi giao dịch của thẻ), vì gian lận dồn trên cùng một thẻ — coi từng giao
    dịch là độc lập sẽ cho khoảng tin cậy hẹp giả. Trả về (thấp, cao)."""
    import random
    by_card = {}
    for c, s, y in zip(cards, scores, labels):
        by_card.setdefault(c, []).append((s, y))
    groups = list(by_card.values())
    rng = random.Random(seed)
    aps = []
    for _ in range(n_boot):
        sample = [g for _ in range(len(groups)) for g in [groups[rng.randrange(len(groups))]]]
        s = [x for g in sample for x, _ in g]
        y = [v for g in sample for _, v in g]
        ap = average_precision(s, y)
        if ap is not None:
            aps.append(ap)
    aps.sort()
    lo = aps[int((1 - level) / 2 * len(aps))]
    hi = aps[min(len(aps) - 1, int((1 + level) / 2 * len(aps)))]
    return lo, hi
