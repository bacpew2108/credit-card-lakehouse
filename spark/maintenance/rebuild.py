"""Các bước riêng của dag_rebuild, và gỡ một tháng để đổi cách nạp: dựng lại Silver và Gold từ Bronze rồi chứng minh kết quả trùng khớp
(mục 8, 11.1 và tiêu chí "tính tái lập" ở mục 13 Design Doc).

    python rebuild.py snapshot
    python rebuild.py clean --from 2015-01 --to 2015-12
    python rebuild.py drop --month 2019-10
    python rebuild.py verify --from 2015-01 --to 2015-12 --before '{"silver.card.transactions": 123, …}'

snapshot: in id snapshot hiện tại của silver.card.transactions, gold.card.fact_transaction và
gold.card.mart_monthly_kpi thành một dòng JSON (dòng cuối của stdout, BashOperator đẩy vào XCom).
clean: xóa các tháng khỏi Silver giao dịch, fact và 6 mart, để bước sau dựng lại từ con số 0. Chỉ
xóa khi mọi tháng đều có Bronze nạp thành công, vì Bronze là nguồn duy nhất để dựng lại.
verify: với từng tháng, so bảng hiện tại với chính nó ở snapshot đã ghi lúc đầu (time travel): số
dòng, tổng amount và checksum mọi cột nghiệp vụ. Lệch số dòng hoặc tổng tiền thì job thoát với mã
lỗi. Chỉ lệch checksum thì cảnh báo: số liệu tổng không đổi nhưng nội dung dòng đã khác, thường do
dữ liệu tham chiếu hoặc logic biến đổi thay đổi từ lần dựng trước. Tháng chưa có ở snapshot cũ
(nạp lần đầu) không có gì để so.
drop: gỡ một tháng khỏi mọi tầng, kể cả Bronze và bảng cách ly, và ghi REMOVED vào ingestion_log. Dùng khi
chuyển tháng từ nạp nguyên tháng (dag_monthly) sang nạp theo ngày (dag_daily) hoặc ngược lại. Chỉ gỡ khi
nguồn còn ít nhất số giao dịch đang có trong Bronze, vì sau đó nguồn là nơi duy nhất để nạp lại.
"""

import argparse
import json
import sys

from pyspark.sql import functions as F

from common import helpers as h
from common import lakehouse as lh

# bảng: (cột xác định tháng, biểu thức số dòng, biểu thức tổng tiền)
TABLES = {
    h.SILVER_TXN: ("transaction_ts", "count(*)", "sum(amount)"),
    h.GOLD_FACT: ("transaction_ts", "count(*)", "sum(amount)"),
    h.MARTS["monthly_kpi"]: ("month", "sum(txn_count)", "sum(total_amount)"),
}


def compare(before, after, months):
    """before, after: {tháng: (số dòng, tổng tiền, checksum)} của một bảng trước và sau khi dựng lại.
    → {tháng: 'same' | 'content' (chỉ lệch checksum) | 'diff' (lệch số dòng, tổng tiền) | 'new'}."""
    out = {}
    for m in months:
        b, a = before.get(m), after.get(m)
        if b is None:
            out[m] = "new"
        elif a is None or b[:2] != a[:2]:
            out[m] = "diff"
        else:
            out[m] = "same" if b[2] == a[2] else "content"
    return out


def _in_range(col, months):
    """Điều kiện SQL: cột tháng (timestamp_ntz hoặc date) nằm trong các tháng đã cho."""
    start, end = h.month_bounds(months[0])[0], h.month_bounds(months[-1])[1]
    if col == "month":
        return f"month >= DATE '{start}' AND month < DATE '{end}'"
    return f"{col} >= TIMESTAMP_NTZ '{start} 00:00:00' AND {col} < TIMESTAMP_NTZ '{end} 00:00:00'"


def current_snapshot(spark, table):
    """Id snapshot hiện tại của bảng; None nếu bảng chưa có hoặc chưa có snapshot."""
    if not spark.catalog.tableExists(table):
        return None
    row = spark.table(f"{table}.refs").where(F.col("name") == "main").first()
    return row.snapshot_id if row else None


def totals(df, table, months):
    """{tháng: (số dòng, tổng tiền, checksum)} của df (bảng table ở một snapshot) trong các tháng."""
    month_col, n, amount = TABLES[table]
    cols = [c for c in df.columns if not c.startswith("_")]     # bỏ _batch_id, _updated_at
    rows = (df.where(_in_range(month_col, months))
              .groupBy(F.date_format(month_col, "yyyy-MM").alias("m"))
              .agg(F.expr(n).alias("n"), F.expr(amount).alias("amount"),
                   F.sum(F.xxhash64(*cols).cast("decimal(38,0)")).alias("checksum")).collect())
    return {r.m: (r.n, r.amount, r.checksum) for r in rows}


def clean(spark, months):
    statuses = lh.latest_status(spark, h.SRC_TXN)
    for b in h.expand_months(months, statuses):
        lh.require_bronze(spark, h.SRC_TXN, b, statuses)
    delete_months(spark, months)


def drop(spark, rid, month):
    batches = [b for b in h.active_batches(lh.latest_status(spark, h.SRC_TXN)) if b[:7] == month]
    if not batches:
        print(f"[rebuild] {month}: không có batch nào để gỡ")
        return
    in_batches = F.col("_batch_id").isin(batches)
    bronze_n = spark.table(h.BRONZE_TXN).where(in_batches).count()
    src_n = lh.count_jdbc(spark, "transactions", h.batch_filter(month))
    if src_n < bronze_n:
        raise h.Blocked(f"[BLOCK] nguồn chỉ còn {src_n} giao dịch của {month}, Bronze đang có {bronze_n}: "
                        "không gỡ, vì không nạp lại đủ được")
    delete_months(spark, [month])
    ids = ", ".join(f"'{b}'" for b in batches)
    for table in (h.QUARANTINE, h.BRONZE_TXN):
        spark.sql(f"DELETE FROM {table} WHERE _batch_id IN ({ids})")
    lh.log_removed(spark, rid, batches, f"gỡ {month} để nạp lại theo cách khác")
    print(f"[rebuild] gỡ {month}: {len(batches)} batch, {bronze_n} dòng Bronze; nguồn còn {src_n} dòng")


def delete_months(spark, months):
    """Xóa các tháng khỏi Silver giao dịch, fact và 6 mart."""
    targets = [(h.SILVER_TXN, "transaction_ts"), (h.GOLD_FACT, "transaction_ts")]
    targets += [(t, "month") for t in h.MARTS.values()]
    for table, col in targets:
        if not spark.catalog.tableExists(table):
            continue
        cond = _in_range(col, months)
        n = spark.table(table).where(cond).count()
        if n:
            spark.sql(f"DELETE FROM {table} WHERE {cond}")
        print(f"[rebuild] {table}: xóa {n} dòng của {months[0]} → {months[-1]}")


def verify(spark, months, before_ids):
    """So từng bảng với snapshot trước khi dựng lại → số tháng lệch số dòng hoặc tổng tiền."""
    bad = 0
    for table in TABLES:
        sid = before_ids.get(table)
        if sid is None:
            print(f"[rebuild] {table}: chưa có snapshot trước khi dựng lại (nạp lần đầu), không có gì để so")
            continue
        before = totals(spark.read.option("snapshot-id", sid).table(table), table, months)
        result = compare(before, totals(spark.table(table), table, months), months)
        by = {k: [m for m, v in result.items() if v == k] for k in ("same", "content", "diff", "new")}
        note = f"{len(by['same'])}/{len(months)} tháng trùng khớp số dòng, tổng tiền và checksum"
        if by["content"]:
            note += f"; {len(by['content'])} tháng khớp số dòng, tổng tiền nhưng lệch checksum ({', '.join(by['content'][:6])})"
        if by["new"]:
            note += f"; {len(by['new'])} tháng chưa có trước khi dựng lại"
        if by["diff"]:
            note += f"; LỆCH số dòng hoặc tổng tiền ở {len(by['diff'])} tháng ({', '.join(by['diff'][:6])})"
        print(f"[rebuild] {table} so với snapshot {sid}: {note}")
        bad += len(by["diff"])
    return bad


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("snapshot", help="in id snapshot hiện tại của Silver giao dịch, fact, mart_monthly_kpi")
    h.add_month_args(sub.add_parser("clean", help="xóa các tháng khỏi Silver giao dịch, fact, mart"))
    sub.add_parser("drop", help="gỡ một tháng khỏi mọi tầng để đổi cách nạp").add_argument("--month", required=True)
    v = sub.add_parser("verify", help="so kết quả dựng lại với snapshot trước đó")
    h.add_month_args(v)
    v.add_argument("--before", required=True, type=json.loads, help="JSON do lệnh snapshot in ra")
    args = ap.parse_args()
    months = None
    if args.cmd != "snapshot":
        try:
            months = [f"{h.parse_month(args.month):%Y-%m}"] if args.cmd == "drop" else h.resolve_months(args)
        except ValueError as e:
            ap.error(str(e))

    spark = lh.get_spark(f"rebuild_{args.cmd}")
    blocked = None
    try:
        if args.cmd == "snapshot":
            out = json.dumps({t: current_snapshot(spark, t) for t in TABLES})
        elif args.cmd == "clean":
            clean(spark, months)
        elif args.cmd == "drop":
            drop(spark, lh.run_id(), months[0])
        else:
            bad = verify(spark, months, args.before)
    except h.Blocked as e:
        blocked = str(e)
    finally:
        spark.stop()
    if blocked:
        h.exit_block(blocked)
    if args.cmd == "snapshot":
        print(out)
    elif args.cmd == "verify" and bad:
        h.exit_block(f"[BLOCK] dựng lại KHÔNG trùng khớp: {bad} cặp (bảng, tháng) lệch số dòng hoặc tổng tiền")


if __name__ == "__main__":
    sys.exit(main())
