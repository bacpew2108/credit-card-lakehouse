-- B2. Tổng hợp 1 năm (Q1, Q2): mỗi tháng của năm 2018 có bao nhiêu giao dịch, tổng giá trị, số giao dịch
-- theo từng kênh.
-- @fact
SELECT
    CAST(date_trunc('month', f.transaction_ts) AS date) AS month,
    count(*) AS txn_count,
    sum(f.amount) AS total_amount,
    count_if(p.channel = 'Swipe') AS swipe_count,
    count_if(p.channel = 'Chip') AS chip_count,
    count_if(p.channel = 'Online') AS online_count
FROM {fact} AS f
JOIN gold.card.dim_txn_profile AS p ON f.txn_profile_key = p.txn_profile_key
WHERE f.transaction_ts >= TIMESTAMP '2018-01-01 00:00:00' AND f.transaction_ts < TIMESTAMP '2019-01-01 00:00:00'
GROUP BY 1
ORDER BY 1
-- @bronze
SELECT
    CAST(substr(date, 1, 7) || '-01' AS date) AS month,
    count(*) AS txn_count,
    sum(CAST(replace(amount, '$', '') AS decimal(12, 2))) AS total_amount,
    count_if(use_chip = 'Swipe Transaction') AS swipe_count,
    count_if(use_chip = 'Chip Transaction') AS chip_count,
    count_if(use_chip = 'Online Transaction') AS online_count
FROM bronze.card.transactions_raw
WHERE date >= '2018-01-01' AND date < '2019-01-01'
GROUP BY 1
ORDER BY 1
-- @mart
SELECT month, txn_count, total_amount, swipe_count, chip_count, online_count
FROM gold.card.mart_monthly_kpi
WHERE month >= DATE '2018-01-01' AND month < DATE '2019-01-01'
ORDER BY month
