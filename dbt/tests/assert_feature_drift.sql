-- DRIFT: phân phối dữ liệu mới (TEST, và TỪNG THÁNG của TEST) đã trôi xa dữ liệu scorecard học
-- (TRAIN)? PSI > 0.25 trên một đặc trưng hay trên điểm -> CẢNH BÁO (không chặn pipeline): nên
-- xem lại / học lại scorecard. Mức 0.25 = PSI_WARN trong spark_jobs/common/gold.py.
-- Xét từng tháng vì drift theo mùa bị che khi gộp cả TEST: dataset Sparkov có tháng 12/2020
-- (mua sắm cuối năm) với txn_count_24h PSI ~0.6 trong khi cả TEST chỉ ~0.05.
{{ config(severity='warn') }}
select feature, period, n, psi
from {{ source('gold', 'feature_drift') }}
where psi > 0.25
