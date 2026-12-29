-- B3. Star join 4 dimension (Q4, Q7, Q8): năm 2019, số giao dịch và tổng giá trị theo quý × loại thẻ ×
-- giới tính khách hàng × ngành hàng (MCC). Điều kiện năm đặt trên dim_date, không trên fact. Không mart
-- nào có đủ 4 chiều này.
-- @fact
SELECT
    d.quarter,
    c.card_type,
    cu.gender,
    m.description AS mcc_description,
    count(*) AS txn_count,
    sum(f.amount) AS total_amount
FROM {fact} AS f
JOIN gold.card.dim_date AS d ON f.date_key = d.date_key
JOIN gold.card.dim_card AS c ON f.card_key = c.card_key
JOIN gold.card.dim_customer AS cu ON f.customer_key = cu.customer_key
JOIN gold.card.dim_mcc AS m ON f.mcc_key = m.mcc_key
WHERE d.year = 2019
GROUP BY 1, 2, 3, 4
ORDER BY 1, 2, 3, 4
-- @bronze
SELECT
    quarter(CAST(substr(t.date, 1, 10) AS date)) AS quarter,
    if(c.card_type = 'Debit (Prepaid)', 'Prepaid', c.card_type) AS card_type,
    cu.gender,
    m.description AS mcc_description,
    count(*) AS txn_count,
    sum(CAST(replace(t.amount, '$', '') AS decimal(12, 2))) AS total_amount
FROM bronze.card.transactions_raw AS t
JOIN bronze.card.cards_raw AS c ON t.card_id = c.id
JOIN bronze.card.customers_raw AS cu ON t.client_id = cu.id
JOIN bronze.card.mcc_codes_raw AS m ON t.mcc = m.mcc
WHERE t.date >= '2019-01-01' AND t.date < '2020-01-01'
GROUP BY 1, 2, 3, 4
ORDER BY 1, 2, 3, 4
