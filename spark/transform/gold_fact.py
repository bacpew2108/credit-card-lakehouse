"""Fact của lớp Gold (mục 5.4 Design Doc, docs/data_model.md mục 3).

    python gold_fact.py --month 2019-03
    python gold_fact.py --from 2010-01 --to 2019-10
    python gold_fact.py --day 2019-11-01                  # chỉ ghi lại ngày này và các ngày vừa thay đổi
    python gold_fact.py --from-day 2019-10-01 --day 2019-10-31

Fact partition theo tháng. --month, --from/--to dựng lại trọn tháng. --day chỉ ghi đè các ngày vừa thay đổi: mỗi
đêm ghi một file riêng trong partition tháng, nên ghi lại một ngày là thay đúng file của ngày đó, không đụng tới
phần còn lại của tháng. dag_maintenance gộp các file ngày lại; ngày nào đã nằm chung file với ngày khác mà phải
ghi lại (giao dịch đến rất muộn) thì dựng lại cả tháng đó.

1. Dừng nếu có batch (tháng, hoặc bất kỳ ngày nào đã nạp của tháng) mà một rule từ nguồn đến Silver đang BLOCK trong ops.pipeline.dq_results
   (mục 4.1: chỉ dựng Gold khi không có rule BLOCK), nếu lần quét số thẻ R13 gần nhất là BLOCK
   (mục 6: chặn công bố), hoặc dimension tham chiếu chưa được dựng.
2. Cập nhật dim_merchant, dim_location, dim_txn_profile theo giao dịch của các tháng, trong cùng
   session (gold_dimensions.run_transactions).
3. Mỗi nhóm batch liền nhau (helpers.batch_groups: các tháng của một năm, các ngày của một tháng): tra khóa mọi
   dimension cho giao dịch Silver của nhóm rồi ghi đè đúng phần đó trong gold.card.fact_transaction, trong một commit,
   nên chạy lại không nhân đôi. Hai nhóm được ghi cùng lúc.
"""

import argparse
import sys
import time
from datetime import datetime

from pyspark.sql import functions as F

from common import helpers as h
from common import lakehouse as lh
from quality import rules as dq
from transform import gold_dimensions
from transform import gold_transforms as gt

PARALLEL = 2        # số nhóm ghi cùng lúc: các nhóm nằm ở partition khác nhau, mỗi nhóm chủ yếu là một task ghi
FACT_DDL = """
    transaction_id BIGINT, date_key INT, customer_key INT, card_key INT, merchant_key INT,
    location_key INT, mcc_key INT, txn_profile_key INT, transaction_ts TIMESTAMP_NTZ, txn_hour INT,
    customer_age_at_txn INT, amount DECIMAL(12,2), batch_id STRING"""


def ensure_fact(spark):
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {h.GOLD_FACT} ({FACT_DDL}
        ) USING iceberg
        PARTITIONED BY (months(transaction_ts))
        {lh.TABLE_PROPS}
    """)


def empty_dims(spark):
    """Các dimension tham chiếu chưa có bảng hoặc chưa có dữ liệu."""
    missing = [n for n in gold_dimensions.REFERENCE_DIMS if not spark.catalog.tableExists(h.GOLD_DIMS[n])]
    if missing:
        return missing
    # một truy vấn cho mọi dim thay vì mỗi dim một truy vấn
    parts = [f"SELECT '{n}' AS name, count_if({gold_dimensions.DIMS[n][0]} > 0) AS n FROM {h.GOLD_DIMS[n]}"
             for n in gold_dimensions.REFERENCE_DIMS]
    return [r.name for r in spark.sql(" UNION ALL ".join(parts)).collect() if not r.n]


def check_ready(spark, months, statuses):
    batches = h.expand_months(months, statuses)
    blocked, r13, missing = h.together(lambda: dq.blocked_batches(spark, batches, dq.SILVER_RULES),
                                       lambda: dq.latest_result(spark, "R13"), lambda: empty_dims(spark))
    if blocked:
        raise h.Blocked("[BLOCK] rule BLOCK, không dựng Gold: "
                        + "; ".join(f"{m}: {', '.join(r)}" for m, r in blocked.items()))
    if r13 is not None and r13.status == "BLOCK":
        raise h.Blocked(f"[BLOCK] R13 BLOCK ({r13.batch_id}), không dựng Gold cho tới khi quét lại PASS: "
                        f"{r13.details}")
    if missing:
        raise RuntimeError(f"{', '.join(h.GOLD_DIMS[n] for n in missing)} chưa có dữ liệu (make gold-ref)")


def straddles(files, batches):
    """files: [(min, max)] của transaction_ts trong từng file. True khi có file chứa cả giao dịch của nhóm batch liền
    nhau lẫn giao dịch ngoài nhóm: Iceberg chỉ thay được nguyên file, nên không ghi đè riêng nhóm được."""
    start, end = (datetime.fromisoformat(d) for d in (h.batch_bounds(batches[0])[0], h.batch_bounds(batches[-1])[1]))
    return any(lo < end and hi >= start and not (lo >= start and hi < end) for lo, hi in files)


def write_plan(files, batches):
    """Phần phải ghi, chia thành nhóm batch liền nhau (helpers.batch_groups), mỗi nhóm một lần ghi. Nhóm ngày thay
    được trọn file thì chỉ ghi các ngày đó, ngược lại ghi cả tháng của nó (một lần)."""
    months = {g[0][:7] for g in h.batch_groups(b for b in batches if h.is_day(b)) if straddles(files, g)}
    months |= {b for b in batches if not h.is_day(b)}
    return h.batch_groups(months | {b for b in batches if b[:7] not in months})


def file_ranges(spark, months):
    """(min, max) của transaction_ts trong từng file dữ liệu của fact thuộc các tháng."""
    ts = "readable_metrics.transaction_ts"
    start, end = h.month_bounds(months[0])[0], h.month_bounds(months[-1])[1]
    rows = (spark.table(f"{h.GOLD_FACT}.files")
            .selectExpr(f"CAST({ts}.lower_bound AS STRING) AS lo", f"CAST({ts}.upper_bound AS STRING) AS hi")
            .where(f"hi >= '{start}' AND lo < '{end}'").collect())
    return [(datetime.fromisoformat(r.lo), datetime.fromisoformat(r.hi)) for r in rows]


def check_silver(spark, batches):
    """Dừng trước khi ghi nếu có batch không có giao dịch nào trong Silver. Tháng thì chỉ cần xem danh sách partition
    trong metadata của bảng (số tháng tính từ 1970-01), không phải đọc dữ liệu."""
    for part in h.by_kind(batches):
        if h.is_day(part[0]):
            have = {r.b for r in spark.table(h.SILVER_TXN).where(h.ts_filter(part))
                    .select(F.date_format("transaction_ts", "yyyy-MM-dd").alias("b")).distinct().collect()}
        else:
            have = {h.add_months("1970-01", r.m) for r in spark.table(f"{h.SILVER_TXN}.partitions")
                    .where("record_count > 0").select(F.expr("partition.transaction_ts_month").alias("m")).collect()}
        if missing := [b for b in part if b not in have]:
            raise RuntimeError(f"{h.SILVER_TXN} không có giao dịch của {', '.join(missing)}")


def write_group(spark, batches, dims):
    """Ghi đè một nhóm batch liền nhau trong một commit."""
    t0 = time.time()
    scope = h.batch_scope(batches).format(t="")
    gt.fact(spark.table(h.SILVER_TXN).where(scope), dims).writeTo(h.GOLD_FACT).overwrite(F.expr(scope))
    print(f"[gold] ghi {h.batch_label(batches)}: {time.time() - t0:.1f}s")


def report(spark, batches):
    """In số dòng và số khóa −1 của từng batch, đọc lại từ fact sau khi ghi → tổng số dòng."""
    total = 0
    for part in h.by_kind(batches):
        rows = (spark.table(h.GOLD_FACT).where(h.ts_filter(part))
                .groupBy(F.date_format("transaction_ts", h.batch_format(part)).alias("b"))
                .agg(F.count(F.lit(1)).alias("n"), *[F.count_if(F.col(k) < 0).alias(k) for k in gt.KEYS])
                .orderBy("b").collect())
        for row in rows:
            unknown = ", ".join(f"{k} {row[k]}" for k in gt.KEYS if row[k])
            print(f"[gold] {row.b}: fact {row.n} dòng; khóa −1: {unknown or 'không có'}")
        total += sum(r.n for r in rows)
    return total


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    h.add_batch_args(ap)
    args = ap.parse_args()
    try:
        h.resolve_batches(args)
    except ValueError as e:
        ap.error(str(e))

    spark = lh.get_spark("gold_fact")
    try:
        t0 = time.time()
        batches, statuses = lh.targets(spark, args)
        months = h.months_of(batches)
        ensure_fact(spark)
        _, _, files = h.together(lambda: check_ready(spark, months, statuses), lambda: check_silver(spark, batches),
                                 lambda: file_ranges(spark, months) if args.day else [])
        todo = write_plan(files, batches) if args.day else h.batch_groups(months)
        written = [b for g in todo for b in g]
        gold_dimensions.run_transactions(spark, written, only_new=bool(args.day))
        dims = {name: spark.table(table).persist() for name, table in h.GOLD_DIMS.items()}
        h.run_parallel(lambda g: write_group(spark, g, dims), todo, PARALLEL)
        n = report(spark, written)
        for d in dims.values():
            d.unpersist()
        print(f"Đã dựng fact {len(written)} batch ({', '.join(h.batch_label(g) for g in todo)}), "
              f"{n} dòng, {time.time() - t0:.0f}s")
    except h.Blocked as e:
        blocked = str(e)
    else:
        blocked = None
    finally:
        spark.stop()
    if blocked:
        h.exit_block(blocked)


if __name__ == "__main__":
    sys.exit(main())
