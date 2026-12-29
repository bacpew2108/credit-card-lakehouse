"""Đối soát giữa các tầng (R10, R11, mục 6 Design Doc), ghi kết quả vào ops.pipeline.dq_results.

    python reconcile.py src-bronze --month 2019-03
    python reconcile.py src-bronze --from 2010-01 --to 2019-10
    python reconcile.py bronze-silver --month 2019-03
    python reconcile.py silver-gold --month 2019-03
    python reconcile.py src-bronze --day 2019-10-15

src-bronze (R10.1): đếm lại giao dịch tháng M ở nguồn và ở Bronze ngay lúc chạy, nên vẫn kiểm tra
được khi extract bỏ qua tháng đã nạp thành công.
Tháng nạp theo ngày (dag_daily): R10.1, R10.2 xét từng batch ngày. Ở ngày cuối tháng (và khi nạp lại một ngày
của tháng đã đủ ngày), src-bronze còn so từng ngày của cả tháng với nguồn (chốt tháng, ghi R10.1 với batch là
tháng): giao dịch bị xóa ở nguồn sau khi nạp, hoặc ngày bị bỏ sót, làm chốt tháng BLOCK kèm danh sách ngày phải
chạy lại. Dòng đến muộn hoặc được sửa thì extract_jdbc.py đã tự nạp lại từ trước.
bronze-silver (R10.2): bronze = silver + quarantine của batch, kèm số bản ghi bị cách ly theo
R01–R03. silver_transactions.py gọi bronze_silver() sau mỗi nhóm batch.
silver-gold (R11): số dòng và tổng amount của tháng M ở Silver = fact = mart_monthly_kpi.
Có tháng lệch thì job ghi BLOCK rồi thoát với mã lỗi.
"""

import argparse
import sys
import time

from pyspark.sql import functions as F

from common import helpers as h
from common import lakehouse as lh
from quality import rules as dq

QUARANTINE_RULES = ("R01", "R02", "R03")


def src_bronze(spark, rid, batches):
    """R10.1 của các batch → các batch lệch. Mỗi nhóm batch là một câu đếm ở nguồn, các câu chạy cùng lúc."""
    src, bronze = {}, {}
    for part in h.by_kind(batches):
        label = h.source_batch(part)
        sql = [f"SELECT {label} AS b, count(*) AS n FROM transactions WHERE {h.source_filter(g)} GROUP BY 1"
               for g in h.batch_groups(part)]
        src |= {r["b"]: int(r["n"]) for r in lh.read_jdbc(spark, sql).collect()}
    for r in spark.table(h.BRONZE_TXN).where(F.col("_batch_id").isin(batches)).groupBy("_batch_id").count().collect():
        bronze[r["_batch_id"]] = r["count"]
    results = {}
    for b in batches:
        s, n = src.get(b, 0), bronze.get(b, 0)
        results[b] = [("R10.1", s, abs(s - n), f"nguồn {s} {'=' if s == n else '≠'} bronze {n}")]
    return [b for b, st in dq.record_batches(spark, rid, results).items() if st["R10.1"] == "BLOCK"]


def compare_days(source, bronze):
    """{ngày: số dòng} ở nguồn và Bronze của một tháng → (tổng số dòng lệch, details)."""
    bad = {d: (source.get(d, 0), bronze.get(d, 0)) for d in sorted(set(source) | set(bronze))
           if source.get(d, 0) != bronze.get(d, 0)}
    sign = "≠" if bad else "="
    details = f"nguồn {sum(source.values())} {sign} bronze {sum(bronze.values())}, {len(source)} ngày"
    if bad:
        details += "; lệch ở " + ", ".join(f"{d} (nguồn {s}, bronze {b})" for d, (s, b) in bad.items())
    return sum(abs(s - b) for s, b in bad.values()), details


def close_month(spark, rid, month):
    """Chốt một tháng nạp theo ngày: R10.1 của tháng, so từng ngày giữa nguồn và Bronze."""
    src = lh.read_jdbc(spark, "SELECT to_char(date, 'YYYY-MM-DD') AS d, count(*) AS n FROM transactions "
                              f"WHERE {h.batch_filter(month)} GROUP BY 1").collect()
    bronze = (spark.table(h.BRONZE_TXN).where(F.col("_batch_id").startswith(f"{month}-"))
              .groupBy("_batch_id").count().collect())
    failed, details = compare_days({r["d"]: int(r["n"]) for r in src}, {r["_batch_id"]: r["count"] for r in bronze})
    return dq.record(spark, rid, month, [("R10.1", sum(int(r["n"]) for r in src), failed, details)])["R10.1"]


def bronze_silver(spark, rid, batches, block_ratio=None, bronze_n=None):
    """Ghi R01–R03 (số bản ghi bị cách ly, theo lý do) và R10.2 của các batch cùng loại (tháng hoặc ngày), đếm mỗi
    bảng một lượt. bronze_n: {batch: số dòng Bronze} đã đếm sẵn. → {batch: (silver_n, quarantine_n, {rule_id: status})}."""
    in_batches = F.col("_batch_id").isin(batches)
    if bronze_n is None:
        bronze_n = {r["_batch_id"]: r["count"] for r in
                    spark.table(h.BRONZE_TXN).where(in_batches).groupBy("_batch_id").count().collect()}
    silver_n = {r.b: r["count"] for r in spark.table(h.SILVER_TXN).where(h.ts_filter(batches))
                .groupBy(F.date_format("transaction_ts", h.batch_format(batches)).alias("b")).count().collect()}
    by_reason = (spark.table(h.QUARANTINE).where(in_batches)
                 .groupBy("_batch_id", "rule_id", "reason").count().collect())
    results, q_n = {}, {}
    for batch in batches:
        total, rows = bronze_n.get(batch, 0), []
        for rule_id in QUARANTINE_RULES:
            reasons = sorted((r.reason, r["count"]) for r in by_reason
                             if r.rule_id == rule_id and r["_batch_id"] == batch)
            failed = sum(n for _, n in reasons)
            rows.append((rule_id, total, failed, "; ".join(f"{m}: {n}" for m, n in reasons) or None))
        q = q_n[batch] = sum(r["count"] for r in by_reason if r["_batch_id"] == batch)
        s = silver_n.get(batch, 0)
        rows.append(("R10.2", total, abs(total - s - q),
                     f"bronze {total} {'=' if total == s + q else '≠'} silver {s} + quarantine {q}"))
        results[batch] = rows
    status = dq.record_batches(spark, rid, results, block_ratio)
    return {b: (silver_n.get(b, 0), q_n[b], status[b]) for b in batches}


def r11_compare(silver, fact, mart):
    """(số dòng, tổng amount) của tháng ở Silver, fact, mart_monthly_kpi (None: không có dữ liệu)
    → (số cặp lệch trong 4 cặp so sánh, details)."""
    s, f, m = (x or (0, 0) for x in (silver, fact, mart))
    pairs = (s[0] == f[0], s[1] == f[1], f[0] == m[0], f[1] == m[1])
    details = f"silver {s[0]} dòng, {s[1]}; fact {f[0]} dòng, {f[1]}; mart {m[0]} dòng, {m[1]}"
    return pairs.count(False), details


def _totals(df, month_col):
    """{tháng: (số dòng, tổng amount)} của df theo cột month_col."""
    rows = (df.groupBy(F.date_format(month_col, "yyyy-MM").alias("m"))
              .agg(F.count(F.lit(1)).alias("n"), F.sum("amount").alias("amount")).collect())
    return {r.m: (r.n, r.amount or 0) for r in rows}


def silver_gold(spark, rid, months):
    """Ghi R11 cho các tháng (tổng hợp mỗi bảng một lần cho cả khoảng); trả về các tháng lệch."""
    start, end = h.month_bounds(months[0])[0], h.month_bounds(months[-1])[1]
    ts = F.col("transaction_ts")
    in_range = (ts >= F.lit(start).cast("timestamp_ntz")) & (ts < F.lit(end).cast("timestamp_ntz"))
    silver = _totals(spark.table(h.SILVER_TXN).where(in_range), "transaction_ts")
    fact = _totals(spark.table(h.GOLD_FACT).where(in_range), "transaction_ts")
    mart = {r.m: (r.txn_count, r.total_amount) for r in
            spark.table(h.MARTS["monthly_kpi"])
                 .where((F.col("month") >= F.lit(start).cast("date")) & (F.col("month") < F.lit(end).cast("date")))
                 .select(F.date_format("month", "yyyy-MM").alias("m"), "txn_count", "total_amount").collect()}
    results = {}
    for m in months:
        failed, details = r11_compare(silver.get(m), fact.get(m), mart.get(m))
        results[m] = [("R11", 4, failed, details)]
    return [m for m, st in dq.record_batches(spark, rid, results).items() if st["R11"] == "BLOCK"]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name, desc in (("src-bronze", "R10.1: số dòng nguồn = bronze"),
                       ("bronze-silver", "R10.2: bronze = silver + quarantine, kèm R01–R03"),
                       ("silver-gold", "R11: silver = fact = mart_monthly_kpi")):
        p = sub.add_parser(name, help=desc)
        h.add_batch_args(p)
        if name == "bronze-silver":
            dq.add_block_ratio_arg(p)
    args = ap.parse_args()
    try:
        h.resolve_batches(args)
    except ValueError as e:
        ap.error(str(e))

    spark = lh.get_spark(f"reconcile_{args.cmd.replace('-', '_')}")
    t0 = time.time()
    try:
        rid = lh.run_id()
        batches, statuses = lh.targets(spark, args)
        if args.cmd == "src-bronze":
            bad = src_bronze(spark, rid, batches)
            bad += [m for m in dq.closed_months(batches, h.active_batches(statuses)) if close_month(spark, rid, m) == "BLOCK"]
        elif args.cmd == "bronze-silver":
            bad = [b for part in h.by_kind(batches)
                   for b, (_, _, st) in bronze_silver(spark, rid, part, args.block_ratio).items() if st["R10.2"] == "BLOCK"]
        else:                               # R11 luôn xét theo tháng: fact, mart được dựng theo tháng
            batches = h.months_of(batches)
            bad = silver_gold(spark, rid, batches)
    finally:
        spark.stop()
    print(f"Đối soát {args.cmd} {len(batches)} batch ({batches[0]} → {batches[-1]}): "
          f"{len(bad)} batch lệch, {time.time() - t0:.0f}s")
    if bad:
        h.exit_block(f"[BLOCK] {'R11' if args.cmd == 'silver-gold' else 'R10'} lệch ở {', '.join(bad)}")


if __name__ == "__main__":
    sys.exit(main())
