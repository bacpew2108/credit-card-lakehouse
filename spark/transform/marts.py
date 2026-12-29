"""6 bảng mart của lớp Gold (mục 5.4 Design Doc, docs/data_model.md mục 3).

    python marts.py --month 2019-03
    python marts.py --from 2010-01 --to 2019-10
    python marts.py --day 2019-10-15

Tổng hợp từ gold.card.fact_transaction join các dimension. Mỗi mart partition theo năm của cột month
(years(month)), nên mỗi năm là một file vài trăm KB thay vì 12 file vài KB (docs/week11.md: dashboard
phải mở 118 file nhỏ cho mỗi truy vấn). Job chỉ tính lại các tháng được yêu cầu từ fact; các tháng khác của
cùng năm được chép nguyên từ chính mart (vài chục nghìn dòng, rẻ hơn nhiều so với tổng hợp lại từ fact). Cả năm
được ghi đè trong một commit bằng điều kiện trên month, khớp trọn partition: chạy lại không nhân đôi, và tháng
không còn dòng nào của một mart cũng được xóa. Mart tạo từ trước tuần 11 (partition theo tháng) được đổi partition spec tại chỗ (partition
evolution); file cũ nằm trọn trong điều kiện ghi đè nên bị thay ở lần ghi đầu tiên.
"""

import argparse
import sys
import time

from pyspark.sql import functions as F

from common import helpers as h
from common import lakehouse as lh
from transform import gold_transforms as gt

PARTITION = "years(month)"
PARALLEL = 3        # số mart dựng cùng lúc khi phạm vi nhỏ: mỗi mart chỉ là vài task ngắn, chạy lần lượt thì cụm Spark rảnh
PARALLEL_MONTHS = 12        # phạm vi lớn hơn (nạp lịch sử) thì dựng lần lượt để không vượt bộ nhớ executor


def ensure_mart(spark, table, cols):
    body = ", ".join(f"{c} {t}" for c, t in cols)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} ({body}
        ) USING iceberg
        PARTITIONED BY ({PARTITION})
        {lh.TABLE_PROPS}
    """)
    ddl = spark.sql(f"SHOW CREATE TABLE {table}").first()[0]
    if "PARTITIONED BY (month)" in ddl:
        spark.sql(f"ALTER TABLE {table} REPLACE PARTITION FIELD month WITH {PARTITION}")
        print(f"[gold] {table}: đổi partition month → {PARTITION}")


def run(spark, months):
    years = h.whole_years(months)
    start, end = h.month_bounds(years[0])[0], h.month_bounds(years[-1])[1]
    # Không cache fact: cả 118 tháng là 13 triệu dòng, đọc lại từ Iceberg cho từng mart vẫn nhanh
    fact = spark.table(h.GOLD_FACT).where(h.ts_filter(months))
    if not fact.limit(1).count():
        raise RuntimeError(f"{h.GOLD_FACT} chưa có dữ liệu {months[0]} → {months[-1]} (make gold)")
    others = ~F.col("month").isin([h.parse_month(m) for m in months])      # các tháng giữ nguyên
    in_years = (F.col("month") >= F.lit(start).cast("date")) & (F.col("month") < F.lit(end).cast("date"))
    dims = {name: spark.table(table).persist() for name, table in h.GOLD_DIMS.items()}

    def write(item):
        name, (build, cols) = item
        t0 = time.time()
        table = h.MARTS[name]
        ensure_mart(spark, table, cols)
        # write.distribution-mode mặc định là hash: Spark gom mỗi partition (năm) về một task → một file mỗi năm
        names = [c for c, _ in cols]
        kept = spark.table(table).where(in_years & others).select(*names)
        build(fact, dims).select(*names).unionByName(kept).writeTo(table).overwrite(in_years)
        n = spark.table(table).where(in_years).count()
        print(f"[gold] {table}: {n} dòng cho {years[0][:4]}–{years[-1][:4]}; {time.time() - t0:.1f}s")

    h.run_parallel(write, gt.MARTS.items(), PARALLEL if len(months) <= PARALLEL_MONTHS else 1)
    for df in dims.values():
        df.unpersist()
    return years


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    h.add_batch_args(ap)
    args = ap.parse_args()
    try:
        h.resolve_batches(args)
    except ValueError as e:
        ap.error(str(e))

    spark = lh.get_spark("marts")
    try:
        t0 = time.time()
        months = h.months_of(lh.target_batches(spark, args))
        years = run(spark, months)
        print(f"Đã dựng 6 mart cho {len(months)} tháng ({months[0]} → {months[-1]}), ghi đè năm "
              f"{years[0][:4]}–{years[-1][:4]}, {time.time() - t0:.0f}s")
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
