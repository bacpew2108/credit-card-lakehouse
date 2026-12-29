-- B5. Phân khúc khách hàng (Q7): chi tiêu trung bình mỗi khách mỗi tháng theo nhóm tuổi tại thời điểm
-- giao dịch, cả 01/2010 – 10/2019. Một khách-tháng là một cặp (khách, tháng) có giao dịch; bỏ giao dịch
-- của khách hàng đã xóa (khóa −2).
-- @fact
WITH cm AS (
    SELECT customer_key, date_trunc('month', transaction_ts) AS m, customer_age_at_txn AS age,
           count(*) AS n, sum(amount) AS amount
    FROM {fact}
    WHERE customer_key > 0
    GROUP BY 1, 2, 3
)
SELECT
    CASE WHEN age IS NULL THEN 'Unknown' WHEN age < 18 THEN '< 18' WHEN age < 25 THEN '18–24'
         WHEN age < 35 THEN '25–34' WHEN age < 45 THEN '35–44' WHEN age < 55 THEN '45–54'
         WHEN age < 65 THEN '55–64' ELSE '65+' END AS age_band,
    count(*) AS customer_months,
    sum(n) AS txn_count,
    sum(amount) AS total_amount,
    round(CAST(sum(amount) AS double) / count(*), 2) AS avg_spend
FROM cm
GROUP BY 1
ORDER BY 1
-- @bronze
WITH cm AS (
    SELECT t.client_id, substr(t.date, 1, 7) AS m,
           CAST(substr(t.date, 1, 4) AS integer) - CAST(cu.birth_year AS integer) AS age,
           count(*) AS n, sum(CAST(replace(t.amount, '$', '') AS decimal(12, 2))) AS amount
    FROM bronze.card.transactions_raw AS t
    JOIN bronze.card.customers_raw AS cu ON t.client_id = cu.id
    GROUP BY 1, 2, 3
)
SELECT
    CASE WHEN age IS NULL THEN 'Unknown' WHEN age < 18 THEN '< 18' WHEN age < 25 THEN '18–24'
         WHEN age < 35 THEN '25–34' WHEN age < 45 THEN '35–44' WHEN age < 55 THEN '45–54'
         WHEN age < 65 THEN '55–64' ELSE '65+' END AS age_band,
    count(*) AS customer_months,
    sum(n) AS txn_count,
    sum(amount) AS total_amount,
    round(CAST(sum(amount) AS double) / count(*), 2) AS avg_spend
FROM cm
GROUP BY 1
ORDER BY 1
-- @mart
SELECT
    age_band,
    sum(customer_count) AS customer_months,
    sum(txn_count) AS txn_count,
    sum(total_amount) AS total_amount,
    round(CAST(sum(total_amount) AS double) / sum(customer_count), 2) AS avg_spend
FROM gold.card.mart_customer_segment_monthly
WHERE customer_count > 0
GROUP BY 1
ORDER BY 1
