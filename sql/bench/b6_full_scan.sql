-- B6. Quét toàn bảng (Q3): số giao dịch và tổng giá trị theo thứ trong tuần × giờ, cả 13,3 triệu giao
-- dịch. Q3 không có mart (mục 5.4 Design Doc).
-- @fact
SELECT
    d.day_of_week,
    f.txn_hour,
    count(*) AS txn_count,
    sum(f.amount) AS total_amount
FROM {fact} AS f
JOIN gold.card.dim_date AS d ON f.date_key = d.date_key
GROUP BY 1, 2
ORDER BY 1, 2
-- @bronze
SELECT
    day_of_week(CAST(date AS timestamp)) AS day_of_week,
    hour(CAST(date AS timestamp)) AS txn_hour,
    count(*) AS txn_count,
    sum(CAST(replace(amount, '$', '') AS decimal(12, 2))) AS total_amount
FROM bronze.card.transactions_raw
GROUP BY 1, 2
ORDER BY 1, 2
