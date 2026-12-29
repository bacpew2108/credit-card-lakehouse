"""Trích xuất core_card (PostgreSQL) qua JDBC vào lớp Bronze (mục 5.2 Design Doc).

    python extract_jdbc.py transactions --month 2019-03 [--force]
    python extract_jdbc.py transactions --from 2010-01 --to 2019-10 [--force]
    python extract_jdbc.py transactions --day 2019-10-15 --lookback 3
    python extract_jdbc.py transactions --from-day 2019-10-01 --day 2019-10-31
    python extract_jdbc.py reference [--batch-id ref_20261012] [--force]

Giao dịch: lọc theo date trong batch (tháng M hoặc ngày D), ghi đè đúng partition _batch_id của batch. Các batch
liền nhau được nạp theo nhóm (helpers.batch_groups): một câu đếm, một lần ghi, mỗi batch vẫn có dòng riêng trong
ingestion_log. Nạp theo tháng thì nhiều kết nối cùng đọc nguồn, mỗi kết nối một khoảng ngày.
--day nạp D (với --from-day A: mọi ngày từ A đến D) và những ngày đã nạp mà nguồn có thay đổi từ lần nạp đó (dòng đến muộn, dòng được sửa), dù là ngày
cũ bao lâu: so updated_at ở nguồn với watermark ghi trong ingestion_log (helpers.changed_batches). --lookback N
buộc nạp lại thêm các ngày đã nạp trong N ngày gần nhất. Một tháng chỉ nạp theo tháng hoặc theo ngày (helpers.day_window): --day bị
chặn khi tháng đã nạp nguyên tháng, --month bỏ qua tháng đang nạp theo ngày.
Tham chiếu: customers, cards ghi đè toàn bảng; số thẻ được token hóa bằng HMAC ngay tại đây,
cvv không được SELECT. PAN không bao giờ được ghi xuống warehouse.

Khách hàng trong danh sách xóa (ops.privacy.erasure_log, make erase) không được nạp lại: customers,
cards của họ bị loại ngay trong câu truy vấn nguồn (số dòng nguồn đếm cùng điều kiện), giao dịch giữ
lại với client_id, card_id = '-2', nên R10 vẫn so được số dòng nguồn với Bronze.
"""

import argparse
import os
import sys

from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import helpers as h
from common import lakehouse as lh

MARK = "to_char(max(updated_at), 'YYYY-MM-DD HH24:MI:SS.US')"
# Giao dịch của nguồn commit trễ có thể mang updated_at nhỏ hơn mốc đã thấy: khi tìm thay đổi thì lùi lại chừng này
OVERLAP = "10 minutes"


def extract_group(spark, batches, erased=(set(), set())):
    """Nạp một nhóm batch cùng loại (helpers.batch_groups) trong một lượt ghi → {batch: (số dòng nguồn, số dòng
    Bronze, checksum, watermark)}; batch nguồn không có dòng nào thì vắng mặt."""
    label = h.source_batch(batches)
    # Đọc watermark trước dữ liệu: dòng được thêm giữa hai câu truy vấn có updated_at lớn hơn watermark, nên lần
    # chạy sau sẽ nạp lại ngày này
    head = {r["b"]: (int(r["n"]), r["mark"]) for r in lh.read_jdbc(
        spark, f"SELECT {label} AS b, count(*) AS n, {MARK} AS mark FROM transactions "
               f"WHERE {h.source_filter(batches)} GROUP BY 1").collect()}
    batches = [b for b in batches if b in head]
    if not batches:
        return {}
    # Mỗi câu truy vấn là một kết nối. Nhóm tháng: mỗi tháng một câu, các tháng được đọc cùng lúc theo số nhân của
    # cụm. Nhóm ngày: vài nghìn dòng mỗi ngày nên đọc chung một câu
    days = h.is_day(batches[0])
    wheres = [h.source_filter(batches)] if days else [h.source_filter([m]) for m in batches]
    raw = lh.anonymize(lh.read_jdbc(spark, [h.select_text_sql("transactions", w) for w in wheres]),
                       "client_id", "card_id", *erased, str(lh.ERASED_ID))
    # date đã là chuỗi 'YYYY-MM-DD HH:MM:SS' và được lọc theo khoảng của batch, nên phần đầu của nó là nhãn batch
    df = lh.with_metadata(raw, h.SRC_TXN, F.substring("date", 1, len(batches[0])))
    out = df.writeTo(h.BRONZE_TXN)
    if not days:
        # Mỗi task đọc trọn một tháng, tức là đúng một partition: ghi thẳng, không cần gom lại qua shuffle
        out = out.option("distribution-mode", "none").option("fanout-enabled", "true")
    out.overwritePartitions()
    loaded = lh.checksum_by(spark.table(h.BRONZE_TXN).where(F.col("_batch_id").isin(batches)), "_batch_id", h.TXN_COLS)
    return {b: (head[b][0], *loaded.get(b, (0, "0")), head[b][1]) for b in batches}


def find_changes(spark, states):
    """Ngày phải nạp lại vì nguồn thay đổi (helpers.changed_batches). Chỉ hỏi nguồn các dòng mới hơn mốc lớn nhất đã
    thấy (index BRIN trên updated_at), không phải đếm lại từng ngày."""
    marks = [m for st, m in states.values() if m and st != h.REMOVED]
    source = {}
    if marks:
        source = {r["d"]: r["mark"] for r in lh.read_jdbc(
            spark, f"SELECT to_char(date, 'YYYY-MM-DD') AS d, {MARK} AS mark FROM transactions "
                   f"WHERE updated_at > TIMESTAMP '{max(marks)}' - INTERVAL '{OVERLAP}' GROUP BY 1").collect()}
    days, months = h.changed_batches(states, source)
    for m in months:
        print(f"[warn] {h.SRC_TXN} {m}: nguồn có thay đổi sau khi đã nạp nguyên tháng; nạp lại bằng "
              f"make rebuild FROM={m} TO={m} EXTRACT=1")
    return days


def run_transactions(spark, rid, args):
    lh.ensure_bronze_table(spark, h.BRONZE_TXN, h.TXN_COLS, partition="_batch_id")
    states = lh.batch_states(spark, h.SRC_TXN)
    statuses = {b: s for b, (s, _) in states.items()}
    done = {b for b, st in statuses.items() if st == "SUCCESS"}
    if args.day:
        window = h.day_window(args.day, args.lookback, statuses, args.from_day)
        changed = [d for d in find_changes(spark, states) if d not in window]
        if changed:
            print(f"[extract] nguồn có thay đổi ở {', '.join(changed)}: nạp lại cùng {args.day}")
        batches, force, total = sorted(window + changed), True, None
    else:
        months = h.resolve_months(args)
        by_day = [m for m in months if h.days_loaded(m, statuses)]
        for m in by_day:
            print(f"[skip] {h.SRC_TXN} {m}: tháng đang được nạp theo ngày (dag_daily)")
        batches, force, total = [m for m in months if m not in by_day], args.force, len(months)
    erased = lh.erased_customers(spark)
    n = sum(lh.run_batches(spark, rid, h.SRC_TXN, group, lambda todo: extract_group(spark, todo, erased), done, force)
            for group in h.batch_groups(batches))
    if total is None:
        print(f"Đã nạp {n} ngày ({h.batch_label(batches)})")
    else:
        print(f"Đã nạp {n}/{total} tháng ({months[0]} → {months[-1]})")


def extract_customers(spark, batch_id, erased_customers=()):
    where = lh.not_in_sql("id", erased_customers)
    src_n = lh.count_jdbc(spark, "customers", where)
    df = lh.with_metadata(lh.read_jdbc(spark, h.select_text_sql("customers", where)),
                          h.SRC_CUSTOMERS, batch_id)
    return (src_n, *lh.overwrite_table(spark, df, h.BRONZE_CUSTOMERS, h.CUSTOMER_COLS))


def extract_cards(spark, batch_id, secret, erased_customers=()):
    pan_udf = F.udf(lambda pan: h.protect_pan(pan, secret), T.StructType([
        T.StructField("card_token", T.StringType()),
        T.StructField("card_bin", T.StringType()),
        T.StructField("card_last4", T.StringType()),
    ]))
    where = lh.not_in_sql("client_id", erased_customers)
    src_n = lh.count_jdbc(spark, "cards", where)
    df = (lh.read_jdbc(spark, h.select_text_sql("cards", where))
            .withColumn("_pan", pan_udf("card_number"))
            .select(*[F.col(f"_pan.{c}").alias(c) if c in ("card_token", "card_bin", "card_last4")
                      else F.col(c) for c in h.CARD_COLS]))
    assert "card_number" not in df.columns and "cvv" not in df.columns
    df = lh.with_metadata(df, h.SRC_CARDS, batch_id)
    return (src_n, *lh.overwrite_table(spark, df, h.BRONZE_CARDS, h.CARD_COLS))


def run_reference(spark, rid, batch_id, force):
    secret = h.require_secret(os.environ.get("HMAC_SECRET"))
    lh.ensure_bronze_table(spark, h.BRONZE_CUSTOMERS, h.CUSTOMER_COLS)
    lh.ensure_bronze_table(spark, h.BRONZE_CARDS, h.CARD_COLS)
    erased, _ = lh.erased_customers(spark)
    lh.run_batch(spark, rid, h.SRC_CUSTOMERS, batch_id,
                 lambda: extract_customers(spark, batch_id, erased),
                 lh.loaded_batches(spark, h.SRC_CUSTOMERS), force)
    lh.run_batch(spark, rid, h.SRC_CARDS, batch_id,
                 lambda: extract_cards(spark, batch_id, secret, erased),
                 lh.loaded_batches(spark, h.SRC_CARDS), force)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    t = sub.add_parser("transactions", help="giao dịch theo tháng hoặc ngày → bronze.card.transactions_raw")
    h.add_batch_args(t)
    t.add_argument("--force", action="store_true")
    r = sub.add_parser("reference", help="customers, cards → bronze.*_raw")
    r.add_argument("--batch-id", default=h.ref_batch_id())
    r.add_argument("--force", action="store_true")
    args = ap.parse_args()

    try:
        if args.cmd == "transactions":
            h.resolve_batches(args)
        else:
            h.check_ref_batch_id(args.batch_id)
    except ValueError as e:
        ap.error(str(e))

    spark = lh.get_spark(f"extract_jdbc_{args.cmd}")
    rid = lh.run_id()
    blocked = None
    try:
        if args.cmd == "transactions":
            run_transactions(spark, rid, args)
        else:
            run_reference(spark, rid, args.batch_id, args.force)
    except h.Blocked as e:              # R10 lệch: kết quả của dữ liệu, Airflow không thử lại
        blocked = str(e)
    finally:
        spark.stop()
    if blocked:
        h.exit_block(blocked)


if __name__ == "__main__":
    sys.exit(main())
