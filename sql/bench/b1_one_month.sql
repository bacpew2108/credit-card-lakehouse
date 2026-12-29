-- B1. Lọc 1 tháng (Q1): số giao dịch, tổng giá trị, số thẻ có giao dịch của tháng 2019-03.
-- @fact
SELECT
    count(*) AS txn_count,
    sum(amount) AS total_amount,
    count(DISTINCT if(card_key > 0, card_key)) AS active_cards
FROM {fact}
WHERE transaction_ts >= TIMESTAMP '2019-03-01 00:00:00' AND transaction_ts < TIMESTAMP '2019-04-01 00:00:00'
-- @bronze
SELECT
    count(*) AS txn_count,
    sum(CAST(replace(amount, '$', '') AS decimal(12, 2))) AS total_amount,
    count(DISTINCT if(card_id <> '-2', card_id)) AS active_cards
FROM bronze.card.transactions_raw
WHERE date >= '2019-03-01' AND date < '2019-04-01'
-- @mart
SELECT txn_count, total_amount, active_cards
FROM gold.card.mart_monthly_kpi
WHERE month = DATE '2019-03-01'
