"""
Luật thăng hạng champion / challenger — Python thuần, đặt TRƯỚC khi so (ml/challenger_ebm.py gọi).

Vì sao phải đặt trước: xem kết quả rồi mới chọn luật thì luôn "chọn được" luật cho vừa mô hình
mình thích. Hằng số dưới đây là cam kết, đổi chúng phải ghi lý do vào nhật ký.
"""

PROMOTE_MIN_WINS, PROMOTE_MIN_AP_GAIN = 5, 0.02     # vượt mô hình khác loại (scorecard)
REFRESH_MIN_WINS, REFRESH_MAX_AP_LOSS = 3, 0.005    # thay champion EBM bằng bản học lại
PARITY_MAX_DIFF = 1e-9                              # bảng tra phải khớp thư viện gốc


def promotion_decision(base: dict, cand: dict, max_diff: float, valid_p: float, valid_r: float,
                       refresh: bool = False, min_precision: float = 0.5,
                       min_recall: float = 0.5) -> tuple:
    """Luật thăng hạng (đặt trước). base / cand: {tháng: AP backtest} của mô hình đang so
    (scorecard, hoặc champion EBM hiện tại nếu refresh) và của ứng viên.

    refresh = False (so với scorecard): thắng >= 5/6 tháng VÀ AP trung bình hơn >= 0,02.
    refresh = True  (so với champion EBM): KHÔNG TỆ HƠN — thắng >= 3/6 tháng VÀ AP trung bình kém
    không quá 0,005 — để bản học lại trên dữ liệu mới thay được bản cũ cùng chất lượng."""
    reasons = []
    if max_diff >= PARITY_MAX_DIFF:
        reasons.append(f"bang tra lech interpret {max_diff:.1e}")
    if valid_p < min_precision or valid_r < min_recall:
        reasons.append(f"validation P {valid_p:.3f} / R {valid_r:.3f} duoi cong chat luong")
    b, c = base, cand
    months = sorted(set(b) & set(c))
    if not months:
        reasons.append("chua co backtest cua ca hai mo hinh tren cung cac thang (make backtest)")
        return False, reasons, 0, 0.0
    wins = int(sum(c[m] > b[m] for m in months))
    gain = float(sum(c[m] - b[m] for m in months) / len(months))
    min_wins = REFRESH_MIN_WINS if refresh else PROMOTE_MIN_WINS
    need = max(1, round(min_wins / 6 * len(months)))
    if wins < need:
        reasons.append(f"chi thang {wins}/{len(months)} thang backtest (can >= {need})")
    if refresh and gain < -REFRESH_MAX_AP_LOSS:
        reasons.append(f"AP trung binh kem champion {gain:+.3f} (cho phep >= "
                       f"{-REFRESH_MAX_AP_LOSS})")
    if not refresh and gain < PROMOTE_MIN_AP_GAIN:
        reasons.append(f"AP trung binh chi hon {gain:+.3f} (can >= {PROMOTE_MIN_AP_GAIN})")
    return not reasons, reasons, wins, gain
