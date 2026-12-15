-- Training–serving skew: cùng giao dịch, cùng mô hình (model_id) thì điểm job stream chấm
-- (gold.realtime_scores) phải bằng điểm job batch chấm (gold.transaction_features) và cùng quyết
-- định cảnh báo. Hai job dùng chung card_features và chung bảng tra EBM; lệch nghĩa là đặc trưng
-- realtime tính khác (thiếu lịch sử, sai cửa sổ) hoặc bảng tra khác -> lỗi.
select
    r.transaction_id,
    r.model_id,
    r.score     as realtime_score,
    f.score     as batch_score,
    r.is_alert  as realtime_alert,
    f.is_alert  as batch_alert
from {{ source('gold', 'realtime_scores') }} r
join {{ source('gold', 'transaction_features') }} f
  on r.transaction_id = f.transaction_id and r.model_id = f.model_id
where abs(r.score - f.score) > 1e-6 or r.is_alert <> f.is_alert
