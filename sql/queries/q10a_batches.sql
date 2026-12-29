-- Q10. Mỗi tháng: số dòng nạp vào Bronze (lần nạp gần nhất), số bản ghi bị cách ly, số dòng fact, số rule
-- WARN/BLOCK theo kết quả mới nhất của từng rule (không tính rule INFO). Tháng nạp theo ngày (dag_daily) gộp
-- các batch ngày: rule tính là WARN, BLOCK khi có ngày WARN, BLOCK. batch_id là tháng.
-- Nguồn: ops.pipeline.ingestion_log, quarantine_transactions, dq_results; gold.card.mart_monthly_kpi. Dashboard D4.
-- khóa: batch_id
WITH active AS (
    SELECT batch_id, max_by(row_count, finished_at) AS ingested_rows
    FROM ops.pipeline.ingestion_log
    WHERE source = 'core_card.transactions'
    GROUP BY batch_id
    HAVING max_by(status, finished_at) = 'SUCCESS'
),
ingested AS (
    SELECT substr(batch_id, 1, 7) AS month, sum(ingested_rows) AS ingested_rows
    FROM active
    GROUP BY substr(batch_id, 1, 7)
),
quarantined AS (
    SELECT substr(_batch_id, 1, 7) AS month, count(*) AS quarantine_rows
    FROM ops.pipeline.quarantine_transactions
    GROUP BY substr(_batch_id, 1, 7)
),
latest AS (
    SELECT batch_id, rule_id, max_by(severity, created_at) AS severity, max_by(status, created_at) AS status
    FROM ops.pipeline.dq_results
    WHERE regexp_like(batch_id, '^\d{4}-\d{2}(-\d{2})?$')
    GROUP BY batch_id, rule_id
),
-- Với tháng nạp theo ngày, R11 và R12 lấy ở mức tháng (R12 của từng ngày là cảnh báo riêng của ngày đó)
rules AS (
    SELECT substr(l.batch_id, 1, 7) AS month, l.rule_id,
        bool_or(l.status = 'WARN') AS warn, bool_or(l.status = 'BLOCK') AS block
    FROM latest AS l
    LEFT JOIN active AS a ON l.batch_id = a.batch_id
    WHERE l.severity <> 'INFO'
        AND ((a.batch_id IS NOT NULL AND NOT (length(l.batch_id) = 10 AND l.rule_id = 'R12'))
             OR (length(l.batch_id) = 7 AND l.rule_id IN ('R10.1', 'R11', 'R12')))
    GROUP BY substr(l.batch_id, 1, 7), l.rule_id
),
dq AS (
    SELECT month, count_if(warn AND NOT block) AS dq_warn, count_if(block) AS dq_block
    FROM rules
    GROUP BY month
)
SELECT
    i.month AS batch_id,
    i.ingested_rows,
    coalesce(q.quarantine_rows, 0) AS quarantine_rows,
    k.txn_count AS fact_rows,
    d.dq_warn,
    d.dq_block
FROM ingested AS i
LEFT JOIN quarantined AS q ON i.month = q.month
LEFT JOIN gold.card.mart_monthly_kpi AS k ON i.month = format_datetime(k.month, 'yyyy-MM')
LEFT JOIN dq AS d ON i.month = d.month
ORDER BY i.month
