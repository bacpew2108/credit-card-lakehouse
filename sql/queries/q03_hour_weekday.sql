-- Q3. Giao dịch theo giờ trong ngày × ngày trong tuần (giờ địa phương của giao dịch).
-- Truy vấn trực tiếp trên fact (star join với dim_date), không có mart. Gộp fact theo (date_key,
-- txn_hour) trước rồi mới join dim_date: cùng kết quả, nhanh hơn khoảng 35% (docs/week11.md).
-- Nguồn: gold.card.fact_transaction, gold.card.dim_date. Dashboard D1.
-- khóa: day_of_week, txn_hour
WITH f AS (
    SELECT date_key, txn_hour, count(*) AS txn_count, sum(amount) AS total_amount
    FROM gold.card.fact_transaction
    WHERE true /*[year] date_key / 10000*/ /*[quarter] 'Quý ' || CAST((date_key / 100 % 100 + 2) / 3 AS varchar)*/
    GROUP BY date_key, txn_hour
)
SELECT
    d.day_of_week,
    d.day_name,
    f.txn_hour,
    sum(f.txn_count) AS txn_count,
    sum(f.total_amount) AS total_amount
FROM f
JOIN gold.card.dim_date AS d ON f.date_key = d.date_key
GROUP BY d.day_of_week, d.day_name, f.txn_hour
ORDER BY d.day_of_week, f.txn_hour
