"""
Phân tích lỗi (DS-4): giao dịch gian lận nào bị lọt, và lọt có thật sự mất tiền không.

Recall theo giao dịch (~74%) và recall theo thẻ (~97%) chênh nhau nhiều. Lý do: ngân hàng khóa
thẻ ngay sau cảnh báo đúng đầu tiên, nên giao dịch gian lận lọt SAU thời điểm đó không gây mất
tiền thật. Mỗi giao dịch gian lận được xếp vào đúng một nhóm:

    caught                bị cảnh báo
    after_card_alert      lọt, nhưng thẻ đã bị cảnh báo đúng trước đó (thẻ đã khóa -> không mất)
    before_card_alert     lọt, thẻ bị phát hiện SAU đó (phát hiện chậm -> mất tiền)
    card_never_alerted    lọt, thẻ không bao giờ bị phát hiện (mất toàn bộ)

Cùng định nghĩa "tiền mất" với card_metrics (ml/metrics.py) và card_level_metrics (Spark):
before_card_alert + card_never_alerted = phần tiền gian lận mất.

Python thuần (không numpy / pandas) để test trong container Spark như ml/metrics.py.
"""

STATUSES = ("caught", "after_card_alert", "before_card_alert", "card_never_alerted")
ESCAPED = ("before_card_alert", "card_never_alerted")      # lọt VÀ mất tiền
AMOUNT_BANDS = (20, 50, 100, 300, 1000)


def fraud_status(cards: list, times: list, labels: list, alerts: list) -> list:
    """Nhóm của từng giao dịch (None cho giao dịch thường), xem docstring module."""
    first = {}
    for c, t, y, a in zip(cards, times, labels, alerts):
        if y and a and (c not in first or t < first[c]):
            first[c] = t
    out = []
    for c, t, y, a in zip(cards, times, labels, alerts):
        if not y:
            out.append(None)
        elif a:
            out.append("caught")
        elif c in first:
            out.append("after_card_alert" if t >= first[c] else "before_card_alert")
        else:
            out.append("card_never_alerted")
    return out


def summarize(statuses: list, amounts: list) -> list:
    """[(nhóm, số giao dịch, tỷ lệ giao dịch, số tiền, tỷ lệ tiền)] trên các giao dịch gian lận."""
    n = {s: 0 for s in STATUSES}
    amt = {s: 0.0 for s in STATUSES}
    for s, a in zip(statuses, amounts):
        if s is not None:
            n[s] += 1
            amt[s] += a
    tot_n, tot_a = sum(n.values()) or 1, sum(amt.values()) or 1.0
    return [(s, n[s], n[s] / tot_n, amt[s], amt[s] / tot_a) for s in STATUSES]


def amount_band(amount: float) -> str:
    """Khoảng số tiền: '<20', '20-50', ..., '>=1000'."""
    lo = 0
    for hi in AMOUNT_BANDS:
        if amount < hi:
            return f"<{hi}" if lo == 0 else f"{lo}-{hi}"
        lo = hi
    return f">={AMOUNT_BANDS[-1]}"


def escape_by(keys: list, statuses: list) -> list:
    """[(khóa, số gian lận, số lọt-mất-tiền, tỷ lệ lọt)] theo từng giá trị khóa (vd. danh mục),
    xếp theo số lọt giảm dần. Chỉ tính giao dịch gian lận."""
    agg = {}
    for k, s in zip(keys, statuses):
        if s is None:
            continue
        tot, esc = agg.get(k, (0, 0))
        agg[k] = (tot + 1, esc + (s in ESCAPED))
    rows = [(k, tot, esc, esc / tot) for k, (tot, esc) in agg.items()]
    return sorted(rows, key=lambda r: (-r[2], -r[3], str(r[0])))


def reason_term(label: str) -> str:
    """Tên thành phần của một lý do EBM: 'amount=923-941 & category=grocery_pos' -> 'amount &
    category' (bỏ khoảng giá trị để đếm theo thành phần)."""
    return " & ".join(part.split("=", 1)[0] for part in label.split(" & "))
