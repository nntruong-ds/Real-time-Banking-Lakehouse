-- CỔNG CHẤT LƯỢNG: lần chạy job gold mới nhất phải đạt tối thiểu precision/recall trên
-- VALIDATION (2 tháng cuối TRAIN, nơi chọn ngưỡng) — đặt trong dbt_project.yml -> vars.
-- Không đọc TEST: lúc xuất bản thật chưa có nhãn của tương lai; TEST chỉ để báo cáo.
-- Ai sửa code làm mô hình tệ đi -> pipeline báo đỏ.
select run_time, precision, recall
from {{ source('gold', 'model_metrics') }}
where split = 'valid'
  and is_chosen
  and run_time = (select max(run_time) from {{ source('gold', 'model_metrics') }})
  and (precision < {{ var('min_precision') }} or recall < {{ var('min_recall') }})
