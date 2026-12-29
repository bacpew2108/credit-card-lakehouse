-- B4. Top-N theo MCC (Q4): 10 ngành hàng có tổng giá trị lớn nhất trong cả 01/2010 – 10/2019.
-- @fact
SELECT
    m.mcc_code,
    m.description,
    count(*) AS txn_count,
    sum(f.amount) AS total_amount
FROM {fact} AS f
JOIN gold.card.dim_mcc AS m ON f.mcc_key = m.mcc_key
GROUP BY 1, 2
ORDER BY total_amount DESC, mcc_code
LIMIT 10
-- @bronze
SELECT
    CAST(t.mcc AS integer) AS mcc_code,
    m.description,
    count(*) AS txn_count,
    sum(CAST(replace(t.amount, '$', '') AS decimal(12, 2))) AS total_amount
FROM bronze.card.transactions_raw AS t
JOIN bronze.card.mcc_codes_raw AS m ON t.mcc = m.mcc
GROUP BY 1, 2
ORDER BY total_amount DESC, mcc_code
LIMIT 10
-- @mart
SELECT
    mcc_code,
    description,
    sum(txn_count) AS txn_count,
    sum(total_amount) AS total_amount
FROM gold.card.mart_mcc_monthly
GROUP BY 1, 2
ORDER BY total_amount DESC, mcc_code
LIMIT 10
