"""Bronze → Silver cho giao dịch, theo từng batch tháng hoặc ngày (mục 5.3 và 6 Design Doc).

    python silver_transactions.py --month 2019-03
    python silver_transactions.py --from 2010-01 --to 2019-10
    python silver_transactions.py --day 2019-10-15 --lookback 3
    python silver_transactions.py --from-day 2019-10-01 --day 2019-10-31

Các batch M (tháng, hoặc ngày khi tháng được nạp theo ngày) liền nhau được xử lý chung theo nhóm
(helpers.batch_groups: các tháng của một năm, các ngày của một tháng), mỗi dòng vẫn được xét với batch của chính nó và
mỗi batch có kết quả rule riêng. Nhóm có transaction_id nằm ở hai batch thì xét lần lượt từng batch, vì bản được giữ
là bản nạp trước. Với mỗi nhóm:
1. Chỉ đọc bronze.card.transactions_raw của M nếu lần nạp Bronze gần nhất của M là SUCCESS.
2. Tách bản ghi vi phạm rule BLOCK (R01–R03, kể cả id đã có ở batch khác trong Silver) vào
   ops.pipeline.quarantine_transactions (ghi đè phần của M).
3. MERGE INTO silver.card.transactions trong phạm vi của M, chỉ ghi các dòng thay đổi.
4. Ghi ops.pipeline.dq_results: số bản ghi bị cách ly theo R01–R03 và đối soát R10.2
   (Bronze M = Silver M + quarantine M); lệch thì báo lỗi.
Sau các batch, cập nhật silver.card.merchants trong cùng session (bỏ qua bằng --skip-merchants).
"""

import argparse
import sys
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F

from common import helpers as h
from common import lakehouse as lh
from quality import reconcile
from quality import rules as dq
from transform import silver_merchants
from transform import silver_transforms as st

SILVER = h.SILVER_TXN
QUARANTINE = h.QUARANTINE

PARALLEL = 2        # số nhóm batch dựng cùng lúc
# Số dòng tối đa của một nhóm: khi có id trùng khoảng với batch khác, mọi id của nhóm được broadcast tới từng executor
# 1 GB (mark_batch); 7 triệu id thì hết bộ nhớ
MAX_ROWS = 2_500_000
SILVER_DDL = """
    transaction_id BIGINT, transaction_ts TIMESTAMP_NTZ, customer_id INT, card_id INT,
    amount DECIMAL(12,2), channel STRING, merchant_id INT, merchant_city STRING,
    merchant_state STRING, zip STRING, mcc_code INT, error_list ARRAY<STRING>, has_error BOOLEAN,
    is_refund BOOLEAN, is_online BOOLEAN, is_foreign BOOLEAN"""


def ensure_tables(spark):
    lh.ensure_silver_table(spark, SILVER, SILVER_DDL, partition="months(transaction_ts)")
    lh.ensure_bronze_table(spark, QUARANTINE, h.TXN_COLS, partition="_batch_id",
                           extra_ddl="rule_id STRING, reason STRING, run_id STRING, quarantined_at TIMESTAMP")


def shared_ids(spark, marked, scope, fmt):
    """True khi một id hợp lệ của nhóm có mặt ở hai batch của nhóm, trong Bronze hoặc giữa Bronze và Silver hiện có.
    Khi đó bản nào được giữ phụ thuộc thứ tự nạp, nên phải xét lần lượt từng batch."""
    if marked.where("_shared").limit(1).count():
        return True
    cur = spark.table(SILVER).where(scope.format(t="")).select(
        F.col("transaction_id").alias("_id"), F.col("transaction_ts").alias("_cur_ts"))
    if not cur.limit(1).count():
        return False
    # Dòng hợp lệ nằm trong khoảng của batch nó, nên khác batch nghĩa là hai thời điểm thuộc hai ngày (tháng) khác nhau
    return bool(marked.where(F.col("_rule").isNull()).select("_id", "_batch_id")
                .join(cur, "_id").where(F.date_format("_cur_ts", fmt) != F.col("_batch_id")).limit(1).count())


def process_group(spark, rid, batches, statuses, block_ratio):
    """Dựng Silver cho một nhóm batch liền nhau (helpers.batch_groups) trong một lượt → số dòng bị cách ly."""
    t0 = time.time()
    for b in batches:
        lh.require_bronze(spark, h.SRC_TXN, b, statuses)
    in_batches = F.col("_batch_id").isin(batches)
    bronze = spark.table(h.BRONZE_TXN).where(in_batches)
    scope = h.batch_scope(batches)
    # Chỉ tìm id đã có ở batch khác trong khoảng id của nhóm: id tăng dần theo thời gian, nên Iceberg bỏ qua gần hết file cũ
    # nhờ min/max của transaction_id thay vì đọc id của mọi giao dịch từng có
    id_ = st.to_num(F.col("id"), "bigint")
    ids = bronze.agg(F.min(id_).alias("lo"), F.max(id_).alias("hi"), F.count(id_).alias("n"),
                     F.countDistinct(id_).alias("n_distinct")).first()
    other_ids = (spark.table(SILVER).where(f"NOT ({scope.format(t='')})")
                 .where(F.col("transaction_id").between(ids.lo, ids.hi)).select("transaction_id"))
    if not other_ids.limit(1).count():
        other_ids = None        # trường hợp thường gặp: không có gì để so, bỏ được một shuffle và một join
    # Tính rule một lần rồi cache: cả phần ghi quarantine lẫn MERGE đều dùng lại
    marked = st.mark_batch(bronze, batches if len(batches) > 1 else batches[0], other_ids,
                           distinct=ids.n == ids.n_distinct).persist()
    bronze_n = {r["_batch_id"]: r["count"] for r in marked.groupBy("_batch_id").count().collect()}
    if len(batches) > 1 and shared_ids(spark, marked, scope, h.batch_format(batches)):
        marked.unpersist()
        print(f"[silver] {h.batch_label(batches)}: có transaction_id nằm ở hai batch, xét lần lượt từng batch")
        return sum(process_group(spark, rid, [b], statuses, block_ratio) for b in batches)
    valid, quarantine = st.split_marked(marked, bronze.columns)

    # Ghi đè theo điều kiện (không dùng overwritePartitions): khi một batch không còn bản ghi lỗi,
    # DataFrame rỗng vẫn phải xóa được các bản cách ly cũ của nó. Không có gì cũ lẫn mới thì
    # bỏ qua, để không tạo snapshot rỗng.
    if quarantine.limit(1).count() or spark.table(QUARANTINE).where(in_batches).limit(1).count():
        (quarantine.withColumn("run_id", F.lit(rid))
                   .withColumn("quarantined_at", F.lit(datetime.now(timezone.utc)))
                   .writeTo(QUARANTINE).overwrite(in_batches))

    # Dòng hợp lệ có transaction_ts nằm trong batch của nó (R03), nên nhãn batch suy được từ transaction_ts
    src = st.transactions(valid).withColumn("_batch_id", F.date_format("transaction_ts", h.batch_format(batches)))
    cols = [c for c in st.TXN_COLS if c != "transaction_id"]
    counts = lh.merge_changes(spark, src, SILVER, "transaction_id", cols, scope=scope, unique=True)
    marked.unpersist()

    result = reconcile.bronze_silver(spark, rid, batches, block_ratio, bronze_n)
    lines = {b: f"{b}: bronze {bronze_n.get(b, 0)}, silver {s}, quarantine {q}" for b, (s, q, _) in result.items()}
    if bad := [b for b, (_, _, status) in result.items() if status["R10.2"] == "BLOCK"]:
        raise h.Blocked("[BLOCK] R10 lệch – " + "; ".join(lines[b] for b in bad))
    for line in lines.values():
        print(f"[silver] {line}")
    print(f"[silver] {h.batch_label(batches)}: thêm {counts['I']}, sửa {counts['U']}, xóa {counts['D']}; "
          f"{time.time() - t0:.1f}s")
    return sum(q for _, q, _ in result.values())


def id_ranges(spark, groups):
    """[(id nhỏ nhất, id lớn nhất)] trong Bronze của từng nhóm batch; nhóm không có id nào thì vắng mặt."""
    of = {b: i for i, g in enumerate(groups) for b in g}
    id_ = st.to_num(F.col("id"), "bigint")
    rows = (spark.table(h.BRONZE_TXN).where(F.col("_batch_id").isin(list(of))).groupBy("_batch_id")
            .agg(F.min(id_).alias("lo"), F.max(id_).alias("hi")).collect())
    out = {}
    for r in rows:
        if r.lo is not None:
            lo, hi = out.get(of[r["_batch_id"]], (r.lo, r.hi))
            out[of[r["_batch_id"]]] = (min(lo, r.lo), max(hi, r.hi))
    return list(out.values())


def overlap(ranges):
    """True khi có hai khoảng [lo, hi] giao nhau."""
    ranges = sorted(ranges)
    return any(b[0] <= a[1] for a, b in zip(ranges, ranges[1:]))


def process_groups(spark, rid, batches, statuses, block_ratio):
    """Dựng mọi nhóm batch → tổng số dòng bị cách ly. Khi khoảng id của các nhóm rời nhau thì không id nào nằm ở hai
    nhóm, nên thứ tự không ảnh hưởng tới kết quả và PARALLEL nhóm được chạy cùng lúc; ngược lại chạy lần lượt."""
    rows = {r.b: r.n for r in spark.table(f"{h.BRONZE_TXN}.partitions").selectExpr(
        "partition._batch_id AS b", "record_count AS n").collect()}
    groups = h.batch_groups(batches, rows, MAX_ROWS)
    together = len(groups) > 1 and not overlap(id_ranges(spark, groups))
    return sum(h.run_parallel(lambda g: process_group(spark, rid, g, statuses, block_ratio), groups,
                              PARALLEL if together else 1))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    h.add_batch_args(ap)
    ap.add_argument("--skip-merchants", action="store_true", help="không tính lại silver.card.merchants")
    dq.add_block_ratio_arg(ap)
    args = ap.parse_args()
    try:
        h.resolve_batches(args)
    except ValueError as e:
        ap.error(str(e))

    spark = lh.get_spark("silver_transactions")
    try:
        ensure_tables(spark)
        rid, t0 = lh.run_id(), time.time()
        batches, statuses = lh.targets(spark, args)
        quarantined = process_groups(spark, rid, batches, statuses, args.block_ratio)
        print(f"Đã dựng Silver {len(batches)} batch ({batches[0]} → {batches[-1]}), "
              f"cách ly {quarantined} dòng, {time.time() - t0:.0f}s")
        if not args.skip_merchants:
            silver_merchants.run(spark, rid, batches[-1], changed=batches, statuses=statuses)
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
