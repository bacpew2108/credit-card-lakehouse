-- Fact của một tháng bằng Trino: cùng phép biến đổi với gold_transforms.fact của Spark (spark/bench/
-- fact_month.py). Tra khóa 7 dimension trên khóa tự nhiên, bỏ qua dòng −1, −2 của dimension; không khớp
-- thì −1; giao dịch của khách hàng đã xóa (customer_id, card_id = −2) nhận khóa −2. Vị trí và hồ sơ giao
-- dịch so khớp null-safe (vị trí online có state, zip NULL): viết bằng coalesce về một giá trị không có trong
-- dữ liệu, vì Trino không dùng hash join cho IS NOT DISTINCT FROM mà so từng cặp dòng (nested loop: 118 nghìn
-- giao dịch × 25 nghìn vị trí, hơn 90 giây cho một tháng).
-- Tham số: {table} bảng đích trong ops.bench, {start} {end} khoảng [đầu tháng, đầu tháng sau).
INSERT INTO {table}
SELECT
    t.transaction_id,
    coalesce(d.date_key, -1) AS date_key,
    coalesce(cu.customer_key, if(t.customer_id = -2, -2), -1) AS customer_key,
    coalesce(ca.card_key, if(t.card_id = -2, -2), -1) AS card_key,
    coalesce(me.merchant_key, -1) AS merchant_key,
    coalesce(lo.location_key, -1) AS location_key,
    coalesce(mc.mcc_key, -1) AS mcc_key,
    coalesce(p.txn_profile_key, -1) AS txn_profile_key,
    t.transaction_ts,
    CAST(hour(t.transaction_ts) AS integer) AS txn_hour,
    CAST(year(t.transaction_ts) - cu.birth_year AS integer) AS customer_age_at_txn,
    t.amount,
    t._batch_id AS batch_id
FROM (
    SELECT
        *,
        CAST(format_datetime(transaction_ts, 'yyyyMMdd') AS integer) AS date_nk,
        if(cardinality(error_list) > 0, array_join(array_sort(error_list), ', '), 'None') AS error_combo
    FROM silver.card.transactions
    WHERE transaction_ts >= TIMESTAMP '{start} 00:00:00' AND transaction_ts < TIMESTAMP '{end} 00:00:00'
) AS t
LEFT JOIN (SELECT date_key FROM gold.card.dim_date WHERE date_key > 0) AS d
    ON d.date_key = t.date_nk
LEFT JOIN (SELECT customer_key, customer_id, birth_year FROM gold.card.dim_customer WHERE customer_key > 0) AS cu
    ON cu.customer_id = t.customer_id
LEFT JOIN (SELECT card_key, card_id FROM gold.card.dim_card WHERE card_key > 0) AS ca
    ON ca.card_id = t.card_id
LEFT JOIN (SELECT merchant_key, merchant_id FROM gold.card.dim_merchant WHERE merchant_key > 0) AS me
    ON me.merchant_id = t.merchant_id
LEFT JOIN (SELECT location_key, merchant_city, merchant_state, zip FROM gold.card.dim_location
           WHERE location_key > 0) AS lo
    ON coalesce(lo.merchant_city, '<NULL>') = coalesce(t.merchant_city, '<NULL>')
   AND coalesce(lo.merchant_state, '<NULL>') = coalesce(t.merchant_state, '<NULL>')
   AND coalesce(lo.zip, '<NULL>') = coalesce(t.zip, '<NULL>')
LEFT JOIN (SELECT mcc_key, mcc_code FROM gold.card.dim_mcc WHERE mcc_key > 0) AS mc
    ON mc.mcc_code = t.mcc_code
LEFT JOIN (SELECT txn_profile_key, channel, error_combo, is_refund FROM gold.card.dim_txn_profile
           WHERE txn_profile_key > 0) AS p
    ON coalesce(p.channel, '<NULL>') = coalesce(t.channel, '<NULL>')
   AND p.error_combo = t.error_combo
   AND coalesce(CAST(p.is_refund AS varchar), '<NULL>') = coalesce(CAST(t.is_refund AS varchar), '<NULL>')
