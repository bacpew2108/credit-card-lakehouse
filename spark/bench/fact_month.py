"""Phần chạy trên Spark của phép so sánh chi phí engine (mục 11.2 Design Doc, sql/benchmark.py engine).

    python fact_month.py --month 2019-03 [--table ops.bench.fact_spark]

Dựng fact của một tháng từ Silver bằng đúng logic của gold_fact.py (gold_transforms.fact: tra khóa 7
dimension) rồi ghi đè partition của tháng vào bảng riêng trong ops.bench, không đụng tới fact thật. Bên
Trino làm cùng việc bằng một câu INSERT … SELECT. In một dòng "[json] {…}" với thời gian từng bước:
import pyspark, tạo session Spark Connect, biến đổi và ghi, đếm lại số dòng rồi dừng session.
"""

import time

T0 = time.time()

import argparse  # noqa: E402
import json  # noqa: E402
import sys  # noqa: E402

from pyspark.sql import functions as F  # noqa: E402

from common import helpers as h  # noqa: E402
from common import lakehouse as lh  # noqa: E402
from transform import gold_fact  # noqa: E402
from transform import gold_transforms as gt  # noqa: E402

T_IMPORT = time.time()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--month", required=True)
    ap.add_argument("--table", default="ops.bench.fact_spark")
    args = ap.parse_args()
    if not args.table.startswith("ops.bench."):
        ap.error("--table phải nằm trong ops.bench (không ghi vào fact thật)")
    scope = h.batch_scope(args.month).format(t="")      # kiểm tra định dạng tháng

    t1 = time.time()
    spark = lh.get_spark("bench_fact_month")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS ops.bench")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {args.table} ({gold_fact.FACT_DDL}
        ) USING iceberg
        PARTITIONED BY (months(transaction_ts))
        TBLPROPERTIES ('format-version' = '2')
    """)
    t2 = time.time()
    txn = spark.table(h.SILVER_TXN).where(scope)
    dims = {name: spark.table(table) for name, table in h.GOLD_DIMS.items()}
    gt.fact(txn, dims).writeTo(args.table).overwritePartitions()
    t3 = time.time()
    n = spark.table(args.table).where(scope).agg(F.count(F.lit(1))).first()[0]
    spark.stop()
    t4 = time.time()
    print("[json] " + json.dumps({
        "month": args.month, "rows": n, "import_s": round(T_IMPORT - T0, 2), "session_s": round(t2 - t1, 2),
        "write_s": round(t3 - t2, 2), "count_stop_s": round(t4 - t3, 2), "total_s": round(t4 - T0, 2)}), flush=True)


if __name__ == "__main__":
    sys.exit(main())
