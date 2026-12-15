-- Giám sát mô hình trên LUỒNG REALTIME (DS-4): điểm do job stream chấm (gold.realtime_scores)
-- đối chiếu với nhãn thật trong Silver. Một dòng = một ngày giao dịch x mô hình (model_id).
--
-- Nhãn gian lận thật về trễ (khách khiếu nại, chargeback): chỉ ngày cũ hơn label_delay_days so
-- với giao dịch mới nhất của Silver mới có labels_mature = true -> chỉ tin precision / recall của
-- các ngày đó (cùng độ trễ 7 ngày với backtest).
-- expected_frauds = tổng xác suất đã hiệu chỉnh (Platt). Calibration còn đúng trên dữ liệu mới thì
-- expected_frauds ~ frauds; lệch xa nhiều ngày liền = cần hiệu chỉnh / học lại.
with scored as (
    select
        cast(r.event_time as date)                                    as event_date,
        r.model_id,
        r.is_alert,
        r.fraud_probability,
        s.is_fraud = 1                                                as is_fraud,
        to_unixtime(r.scored_time) - to_unixtime(r.kafka_timestamp)  as latency_sec
    from {{ source('gold', 'realtime_scores') }} r
    join {{ source('silver', 'transactions') }} s on r.transaction_id = s.transaction_id
)
select
    event_date,
    model_id,
    count(*)                                                          as scored,
    count_if(is_alert)                                                as alerts,
    count_if(is_fraud)                                                as frauds,
    count_if(is_alert and is_fraud)                                   as frauds_caught,
    round(cast(count_if(is_alert and is_fraud) as double)
          / nullif(count_if(is_alert), 0), 4)                         as precision,
    round(cast(count_if(is_alert and is_fraud) as double)
          / nullif(count_if(is_fraud), 0), 4)                         as recall,
    round(sum(fraud_probability), 2)                                  as expected_frauds,
    round(approx_percentile(latency_sec, 0.5), 1)                     as latency_p50_sec,
    round(approx_percentile(latency_sec, 0.95), 1)                    as latency_p95_sec,
    event_date <= (select cast(max(event_time) as date) from {{ source('silver', 'transactions') }})
                  - interval '{{ var("label_delay_days") }}' day     as labels_mature
from scored
group by event_date, model_id
