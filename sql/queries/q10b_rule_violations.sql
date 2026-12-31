-- Q10. Rule nào vi phạm nhiều nhất, theo kết quả mới nhất của từng (batch, rule), gộp theo tháng: tháng nạp
-- theo ngày (dag_daily) cộng các batch ngày.
-- violations là tổng failed_count (R12: số tháng bất thường; R10, R11: số cặp đối soát lệch).
-- Nguồn: ops.pipeline.dq_results, ingestion_log. Dashboard D4.
-- khóa: rule_id
WITH active AS (
    SELECT batch_id
    FROM ops.pipeline.ingestion_log
    WHERE source = 'core_card.transactions'
    GROUP BY batch_id
    HAVING max_by(status, finished_at) <> 'REMOVED'
),
latest AS (
    SELECT
        batch_id,
        rule_id,
        max_by(severity, created_at) AS severity,
        max_by(status, created_at) AS status,
        max_by(failed_count, created_at) AS failed_count
    FROM ops.pipeline.dq_results
    WHERE regexp_like(batch_id, '^\d{4}-\d{2}(-\d{2})?$')
    GROUP BY batch_id, rule_id
),
-- Với tháng nạp theo ngày, R11 và R12 lấy ở mức tháng (như q10a). Tháng đã gỡ hết batch thì không tính
by_month AS (
    SELECT substr(l.batch_id, 1, 7) AS month, l.rule_id, l.severity,
        sum(l.failed_count) AS failed_count, bool_or(l.status = 'BLOCK') AS block
    FROM latest AS l
    LEFT JOIN active AS a ON l.batch_id = a.batch_id
    WHERE l.severity <> 'INFO'
        AND ((a.batch_id IS NOT NULL AND NOT (length(l.batch_id) = 10 AND l.rule_id = 'R12'))
             OR (length(l.batch_id) = 7 AND l.rule_id IN ('R10.1', 'R11', 'R12')
                 AND l.batch_id IN (SELECT substr(batch_id, 1, 7) FROM active)))
    GROUP BY substr(l.batch_id, 1, 7), l.rule_id, l.severity
)
SELECT
    rule_id,
    severity,
    count(*) AS months,
    count_if(failed_count > 0) AS months_violated,
    sum(failed_count) AS violations,
    count_if(block) AS months_block
FROM by_month
WHERE true /*[year] CAST(substr(month, 1, 4) AS integer)*/
GROUP BY rule_id, severity
ORDER BY violations DESC, rule_id
