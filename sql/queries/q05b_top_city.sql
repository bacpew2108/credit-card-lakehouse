-- Q5. 20 thành phố trong nước có nhiều giao dịch nhất. Mart theo bang không có thành phố, nên
-- truy vấn này đi từ fact join dim_location. Gộp fact theo location_key trước rồi mới join (25 nghìn
-- dòng thay vì 13,3 triệu dòng đi qua phép join): cùng kết quả, nhanh hơn khoảng 40% (docs/week11.md).
-- Nguồn: gold.card.fact_transaction, gold.card.dim_location. Dashboard D2.
-- khóa: merchant_city, merchant_state
WITH f AS (
    SELECT location_key, count(*) AS txn_count, sum(amount) AS total_amount
    FROM gold.card.fact_transaction
    WHERE true /*[year] date_key / 10000*/
    GROUP BY location_key
)
SELECT
    l.merchant_city,
    l.merchant_state,
    sum(f.txn_count) AS txn_count,
    sum(f.total_amount) AS total_amount
FROM f
JOIN gold.card.dim_location AS l ON f.location_key = l.location_key
WHERE NOT l.is_online AND NOT l.is_foreign /*[merchant_state] l.merchant_state*/
GROUP BY l.merchant_city, l.merchant_state
ORDER BY txn_count DESC, l.merchant_city, l.merchant_state
LIMIT 20
