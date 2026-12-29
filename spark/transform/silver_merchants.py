"""Suy ra silver.card.merchants từ silver.card.transactions (mục 5.3 Design Doc).

    python silver_merchants.py [--full]

Mỗi merchant lấy vị trí (city, state, zip) có nhiều giao dịch nhất; location_count > 1 là merchant nhiều vị trí,
ghi vào ops.pipeline.dq_results với rule I01 (chỉ ghi nhận, không chặn).

Không quét lại mọi giao dịch mỗi đêm: silver.card.merchant_locations giữ sẵn số giao dịch theo (kỳ, merchant, vị
trí), kỳ là một năm, một tháng hoặc một ngày (helpers.merchant_periods). Mỗi lần chạy chỉ đếm lại các kỳ có batch
vừa thay đổi, ghi đè đúng các kỳ đó, rồi cộng mọi kỳ và MERGE theo merchant_id những merchant có thay đổi. Ghi đè
theo kỳ nên chạy lại không cộng dồn hai lần. Chỉ các merchant có mặt trong kỳ vừa đếm lại được cộng và MERGE. Tổng số giao dịch trong bảng đếm luôn được so với Silver; lệch (VD
một lần chạy trước bị ngắt giữa chừng, một tháng vừa bị gỡ) thì đếm lại toàn bộ. --full: luôn đếm lại toàn bộ.

silver_transactions.py gọi run() ở cuối, trong cùng Spark session, để mỗi lần dựng Silver
giao dịch thì merchants cũng được cập nhật (bỏ qua bằng --skip-merchants).
"""

import argparse
import sys
import time

from pyspark.sql import functions as F

from common import helpers as h
from common import lakehouse as lh
from quality import rules as dq
from transform import silver_transforms as st

SOURCE = h.SILVER_TXN
SILVER = h.SILVER_MERCHANTS
LOCATIONS = h.SILVER_MERCHANT_LOCATIONS
DDL = """
    merchant_id INT, merchant_city STRING, merchant_state STRING, zip STRING,
    is_online BOOLEAN, is_foreign BOOLEAN, location_count INT, txn_count BIGINT"""
LOCATIONS_DDL = """
    period STRING, merchant_id INT, merchant_city STRING, merchant_state STRING, zip STRING,
    n BIGINT, last_seen TIMESTAMP_NTZ"""


def count_periods(spark, periods, wanted):
    """Đếm lại các kỳ wanted từ Silver. periods: {batch: kỳ} của mọi batch đang có."""
    batches = [b for b, p in periods.items() if p in wanted]
    txn = spark.table(SOURCE).where(h.ts_filter(batches))
    month, day = F.date_format("transaction_ts", "yyyy-MM"), F.date_format("transaction_ts", "yyyy-MM-dd")
    by_day = {b[:7]: p for b, p in periods.items() if h.is_day(b)}      # tháng nạp theo ngày → kiểu kỳ của nó
    period = F.substring(month, 1, 4)
    for m, p in by_day.items():
        period = F.when(month == m, day if h.is_day(p) else F.lit(m)).otherwise(period)
    return st.merchant_locations(txn.withColumn("period", period), "period")


def merchants_in(spark, periods):
    return (spark.table(LOCATIONS).where(F.col("period").isin(sorted(periods)) & F.col("merchant_id").isNotNull())
            .select("merchant_id").distinct())


def refresh_locations(spark, statuses, changed=None):
    """Đưa bảng đếm về khớp với Silver. changed: các batch vừa dựng lại; None thì đếm lại toàn bộ.
    → (số kỳ đã đếm lại, tổng số kỳ, các merchant có thể đã đổi: None là mọi merchant)."""
    periods = h.merchant_periods(h.active_batches(statuses))
    want = set(periods.values())
    have = {r.period for r in spark.sql(f"SELECT partition.period AS period FROM {LOCATIONS}.partitions").collect()}
    todo = want if changed is None else (want - have) | {periods[b] for b in changed if b in periods}
    stale = have - want                     # kỳ của batch đã gỡ, hoặc ngày vừa được gộp vào tháng
    # Merchant bị ảnh hưởng: có mặt trong các kỳ này trước hoặc sau khi đếm lại. Phải lấy phần "trước" ngay lúc này
    old = {r.merchant_id for r in merchants_in(spark, (todo | stale) & have).collect()} if (todo | stale) & have else set()
    if todo:
        (count_periods(spark, periods, todo).select("period", *st.LOCATION_GROUP, "n", "last_seen", "_batch_id")
            .withColumn("_updated_at", F.current_timestamp())
            .writeTo(LOCATIONS).overwrite(F.col("period").isin(sorted(todo | stale))))
    elif stale:
        spark.sql(f"DELETE FROM {LOCATIONS} WHERE period IN ({', '.join(repr(p) for p in sorted(stale))})")
    if todo == want:
        return len(todo), len(want), None
    keys = merchants_in(spark, todo or {""})
    if old:
        keys = keys.union(spark.createDataFrame([(i,) for i in sorted(old)], "merchant_id int")).distinct()
    return len(todo), len(want), keys


def run(spark, rid=None, batch_id=None, changed=None, statuses=None):
    """batch_id của kết quả I01: batch vừa dựng Silver; None thì lấy batch mới nhất trong bảng. changed: các batch
    vừa dựng lại, None thì đếm lại toàn bộ. statuses: kết quả latest_status đã đọc sẵn."""
    t0 = time.time()
    statuses = lh.latest_status(spark, h.SRC_TXN) if statuses is None else statuses
    lh.ensure_silver_table(spark, SILVER, DDL)
    lh.ensure_silver_table(spark, LOCATIONS, LOCATIONS_DDL, partition="period")
    done, total, keys = refresh_locations(spark, statuses, changed)
    counted = spark.table(LOCATIONS).agg(F.sum("n")).first()[0] or 0
    rows = spark.table(SOURCE).count()
    if counted != rows:
        print(f"[silver] {LOCATIONS}: đang đếm {counted} giao dịch, Silver có {rows}: đếm lại toàn bộ")
        done, total, keys = refresh_locations(spark, statuses)
    parts = spark.table(LOCATIONS)
    if keys is not None:
        keys = keys.persist()
        parts = parts.join(F.broadcast(keys), "merchant_id", "left_semi")
    src = st.merchants_from_locations(parts)
    cols = [c for c in st.MERCHANT_COLS if c != "merchant_id"]
    counts = lh.merge_changes(spark, src, SILVER, "merchant_id", cols, keys=keys)
    if keys is not None:
        keys.unpersist()
    row = spark.table(SILVER).selectExpr("count(*) AS n", "count_if(location_count > 1) AS multi",
                                         "max(_batch_id) AS batch").first()
    print(f"[silver] {SILVER}: {row.n} merchant, {row.multi} merchant nhiều vị trí "
          f"({row.multi / max(row.n, 1):.1%}); đếm lại {done}/{total} kỳ; thêm {counts['I']}, sửa {counts['U']}, "
          f"xóa {counts['D']}; {time.time() - t0:.1f}s")
    dq.record(spark, rid or lh.run_id(), batch_id or row.batch, [("I01", row.n, row.multi, None)])


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--full", action="store_true", help="đếm lại toàn bộ giao dịch")
    args = ap.parse_args()
    spark = lh.get_spark("silver_merchants")
    try:
        run(spark, changed=None if args.full else ())
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
