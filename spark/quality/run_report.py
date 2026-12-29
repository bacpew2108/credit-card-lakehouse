"""Báo cáo lần chạy: ops.pipeline.pipeline_runs, một dòng cho mỗi lần chạy DAG (Hình 5 Design Doc).

    python run_report.py --month 2019-03 [--started-at 2026-11-12T08:00:00+00:00]
    python run_report.py --from 2010-01 --to 2018-12
    python run_report.py --day 2019-10-15

Task publish_run_report (task cuối của dag_daily, dag_monthly, dag_rebuild) gọi job này khi mọi bước trước đã
thành công: ghi một dòng SUCCESS gồm số dòng của các tháng ở từng tầng, số bản ghi bị cách ly, số
rule PASS/WARN/BLOCK theo kết quả mới nhất và thời gian chạy. Đây là nguồn cho Q10 và dashboard D4. Job cũng ghi
nhận các ngày đã đi hết pipeline (lakehouse.mark_published), và gộp file của các bảng vận hành khi chúng có quá
nhiều file nhỏ: mỗi lần ghi dq_results là một file, vài trăm file làm D4 mất gần 10 giây.

Khi một task thất bại, on_failure_callback (airflow/dags/alerts.py) gọi record_failure(): ghi một
dòng BLOCKED nếu chính lần chạy này ghi rule BLOCK vào dq_results, còn lại là FAILED, kèm tên task
và lý do. Chạy lại thành công thì có thêm dòng SUCCESS; dòng mới nhất của một run_id có hiệu lực.
"""

import argparse
import os
import sys
from datetime import datetime, timezone
from functools import reduce

from pyspark.sql import functions as F

from common import helpers as h
from common import lakehouse as lh
from maintenance import iceberg_maintenance as im

MESSAGE_MAX = 1000
# Bảng vận hành nhiều file hơn số này thì gộp ngay cuối lần chạy, không chờ dag_maintenance. Hai bảng trạng thái được
# mọi job đọc (lakehouse._states) nên phải luôn nhỏ; dq_results thêm khoảng 13 file mỗi lần chạy
OPS_MAX_FILES = {lh.LOG_TABLE: 10, lh.PUBLISH_TABLE: 10, lh.RUNS_TABLE: 100, lh.DQ_TABLE: 200}


def dq_summary(rows):
    """rows: (rule_id, status, failed_count) là kết quả mới nhất của từng (batch, rule).
    → (số PASS, số WARN, số BLOCK, tóm tắt các rule không PASS như 'R07 WARN 5788; R12 WARN 1')."""
    counts, failed = {"PASS": 0, "WARN": 0, "BLOCK": 0}, {}
    for rule_id, status, n in rows:
        if status not in counts:            # INFO chỉ ghi nhận
            continue
        counts[status] += 1
        if status != "PASS":
            failed[rule_id, status] = failed.get((rule_id, status), 0) + (n or 0)
    issues = "; ".join(f"{rule} {status} {n}" for (rule, status), n in sorted(failed.items()))
    return counts["PASS"], counts["WARN"], counts["BLOCK"], issues or None


def _latest_dq(spark, batches):
    return (spark.table(lh.DQ_TABLE).where(F.col("batch_id").isin(batches))
                 .groupBy("batch_id", "rule_id")
                 .agg(F.max_by("status", "created_at").alias("status"),
                      F.max_by("failed_count", "created_at").alias("failed_count")))


def _counts(spark, conds):
    """{tên: (bảng, điều kiện)} → {tên: số dòng} trong một truy vấn; None với bảng chưa có."""
    parts = [spark.table(t).where(cond).agg(F.lit(name).alias("name"), F.count("*").alias("n"))
             for name, (t, cond) in conds.items() if spark.catalog.tableExists(t)]
    found = {r["name"]: r["n"] for r in reduce(lambda a, b: a.unionByName(b), parts).collect()} if parts else {}
    return {name: found.get(name) for name in conds}


def collect(spark, scope):
    """Số dòng từng tầng và tổng hợp DQ của scope (các tháng, hoặc [ngày] của dag_daily: chỉ ngày đó, không
    gồm các ngày nạp lại) → dict theo tên cột của pipeline_runs."""
    start, end = h.batch_bounds(scope[0])[0], h.batch_bounds(scope[-1])[1]
    batches = scope if h.is_day(scope[0]) else h.expand_months(scope, lh.latest_status(spark, h.SRC_TXN))
    ts = F.col("transaction_ts")
    in_range = (ts >= F.lit(start).cast("timestamp_ntz")) & (ts < F.lit(end).cast("timestamp_ntz"))
    in_batches = F.col("_batch_id").isin(batches)
    loads, latest_dq, counts = h.together(
        lambda: (spark.table(lh.LOG_TABLE).where((F.col("source") == h.SRC_TXN) & F.col("batch_id").isin(batches))
                 .select("batch_id", "source_count", F.unix_micros("finished_at").alias("at")).collect()),
        lambda: _latest_dq(spark, batches).collect(),
        lambda: _counts(spark, {"bronze_rows": (h.BRONZE_TXN, in_batches), "silver_rows": (h.SILVER_TXN, in_range),
                                "quarantine_rows": (h.QUARANTINE, in_batches), "fact_rows": (h.GOLD_FACT, in_range)}))
    latest = h.latest_states((r.batch_id, r.source_count, None, r.at) for r in loads)
    dq = dq_summary([(r.rule_id, r.status, r.failed_count) for r in latest_dq])
    return {
        "source_rows": sum(n or 0 for n, _, _ in latest.values()) if latest else None,
        **counts,
        "dq_pass": dq[0], "dq_warn": dq[1], "dq_block": dq[2], "dq_issues": dq[3],
    }


def compact_ops(spark):
    files = spark.sql(" UNION ALL ".join(f"SELECT '{t}' AS t, count(*) AS n FROM {t}.files" for t in OPS_MAX_FILES))
    for table, n in files.collect():
        if n > OPS_MAX_FILES[table]:
            r = im.call(spark, table, "rewrite_data_files")[0]
            print(f"[run] gộp {table}: {n} file, ghi lại {r.rewritten_data_files_count} thành {r.added_data_files_count}")


def month_count(scope):
    """Số tháng của lần chạy; None với lần chạy một ngày, để "giây mỗi tháng" của Q10 không tính sai."""
    return None if scope and h.is_day(scope[0]) else len(scope)


def write(spark, run_id, dag_id, scope, status, started_at, failed_task=None, message=None, **counts):
    """Thêm một dòng vào pipeline_runs. scope: các tháng, [ngày], hoặc [] với DAG không xử lý giao dịch.
    started_at None: không biết lúc bắt đầu, thời gian chạy là 0."""
    lh.ensure_ops_table(spark, lh.RUNS_TABLE, lh.RUNS_COLS)
    finished = datetime.now(timezone.utc)
    started = started_at or finished
    if started.tzinfo is None:
        started = started.replace(tzinfo=timezone.utc)
    row = {"run_id": run_id, "dag_id": dag_id, "batch_id": h.batch_label(scope), "month_count": month_count(scope),
           "status": status, "failed_task": failed_task, "message": message and message[:MESSAGE_MAX],
           "started_at": started, "finished_at": finished,
           "duration_seconds": round((finished - started).total_seconds(), 1), **counts}
    names = [c.split()[0] for c in lh.RUNS_COLS.split(",")]
    spark.createDataFrame([tuple(row.get(c) for c in names)], lh.RUNS_COLS).writeTo(lh.RUNS_TABLE).append()
    return row


def failure_status(blocks, error):
    """blocks: mô tả các rule BLOCK mà chính lần chạy này ghi vào dq_results; error: thông báo lỗi của task.
    → (status, message). BLOCKED khi có rule BLOCK, hoặc khi job dừng vì kết quả của dữ liệu mà không tự
    ghi rule (thông báo bắt đầu bằng [BLOCK], VD Gold bị chặn bởi R13 của lần quét trước, dựng lại không
    trùng khớp); còn lại FAILED."""
    if blocks:
        return "BLOCKED", "; ".join(blocks)
    return ("BLOCKED" if str(error).startswith("[BLOCK]") else "FAILED"), error


def record_failure(run_id, dag_id, task_id, scope, error, started_at=None):
    """Ghi dòng thất bại của một lần chạy (gọi từ on_failure_callback) → (status, message), xem
    failure_status(): message liệt kê rule BLOCK kèm details, hoặc là thông báo lỗi của task."""
    spark = lh.get_spark("run_report_failure")
    try:
        rows = (spark.table(lh.DQ_TABLE).where(F.col("run_id") == run_id)
                .groupBy("batch_id", "rule_id")
                .agg(F.max_by(F.struct("status", "failed_count", "checked_count", "details"), "created_at").alias("r"))
                .where(F.col("r.status") == "BLOCK").orderBy("batch_id", "rule_id").collect())
        status, message = failure_status(
            [f"{b.batch_id} {b.rule_id} BLOCK {b.r.failed_count}/{b.r.checked_count}"
             + (f" ({b.r.details})" if b.r.details else "") for b in rows], error)
        write(spark, run_id, dag_id, scope, status, started_at, failed_task=task_id, message=message)
        return status, message
    finally:
        spark.stop()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    h.add_batch_args(ap)
    ap.add_argument("--started-at", type=datetime.fromisoformat,
                    help="thời điểm lần chạy DAG bắt đầu (ISO 8601), để tính thời gian chạy")
    args = ap.parse_args()
    try:
        scope = h.resolve_batches(args)
    except ValueError as e:
        ap.error(str(e))

    spark = lh.get_spark("run_report")
    try:
        row = write(spark, lh.run_id(), os.environ.get("AIRFLOW_CTX_DAG_ID", "manual"), scope, "SUCCESS",
                    args.started_at, **collect(spark, scope))
        if args.day:
            lh.mark_published(spark, lh.run_id())
        compact_ops(spark)
    finally:
        spark.stop()
    print(f"[run] {row['dag_id']} {row['batch_id']} {row['status']}: nguồn {row['source_rows']}, "
          f"bronze {row['bronze_rows']}, silver {row['silver_rows']}, quarantine {row['quarantine_rows']}, "
          f"fact {row['fact_rows']}; DQ {row['dq_pass']} PASS, {row['dq_warn']} WARN, {row['dq_block']} BLOCK"
          + (f" ({row['dq_issues']})" if row["dq_issues"] else "") + f"; {row['duration_seconds']:.0f}s")


if __name__ == "__main__":
    sys.exit(main())
