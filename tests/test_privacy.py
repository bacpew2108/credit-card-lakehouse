"""Quyền xóa dữ liệu (spark/maintenance/erase_customer.py) và danh sách xóa ở các bước sau:
giao dịch của khách hàng đã xóa mang id −2, extract ẩn danh chúng, R04 không coi là lỗi, fact gắn khóa
−2 Deleted. Chạy Spark local (cần pyspark, Java 17)."""

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import functions as F  # noqa: E402

from common import lakehouse as lh  # noqa: E402
from maintenance import erase_customer as ec  # noqa: E402
from quality import rules as dq  # noqa: E402


def test_ids_sql_va_not_in_sql():
    assert ec.ids_sql(set()) == "NULL"
    assert ec.ids_sql({3, 1}) == "1, 3"
    assert ec.ids_sql({7}, quote=True) == "'7'"
    assert lh.not_in_sql("id", set()) == ""
    assert lh.not_in_sql("client_id", {12, 5}) == "client_id NOT IN (5, 12)"


def test_plan_chon_dung_dong_cua_khach_o_moi_tang():
    steps = {t: (op, cond, set_) for t, op, cond, set_ in ec.plan(1510, {1257, 4346}, {77}, {300, 301})}
    assert list(steps) == ["bronze.card.customers_raw", "bronze.card.cards_raw", "bronze.card.transactions_raw",
                           "ops.pipeline.quarantine_transactions", "silver.card.customers", "silver.card.cards",
                           "silver.card.transactions", "gold.card.dim_customer", "gold.card.dim_card",
                           "gold.card.fact_transaction"]
    # Bronze là chuỗi: so với id có nháy
    assert steps["bronze.card.transactions_raw"] == (
        "UPDATE", "client_id = '1510' OR card_id IN ('1257', '4346')", "client_id = '-2', card_id = '-2'")
    assert steps["silver.card.transactions"][1] == "customer_id = 1510 OR card_id IN (1257, 4346)"
    assert steps["gold.card.fact_transaction"] == (
        "UPDATE", "customer_key IN (77) OR card_key IN (300, 301)",
        "customer_key = -2, card_key = -2, customer_age_at_txn = NULL")
    assert {op for op, *_ in steps.values()} == {"DELETE", "UPDATE"}
    # khách hàng không có thẻ: IN (NULL) không khớp dòng nào, câu SQL vẫn hợp lệ
    assert "card_id IN (NULL)" in ec.plan(9, set(), set(), set())[6][2]


def test_bang_can_expire_chi_gom_mart_khi_khach_co_giao_dich():
    """Khách không có giao dịch (781/2.000 khách): mart không được dựng lại nên không expire, không
    kiểm tra time travel (snapshot trước lúc xóa của mart vẫn là snapshot hiện tại)."""
    steps = ec.plan(9, {11}, {5}, {6})
    counts = {t: 0 for t, *_ in steps} | {"bronze.card.customers_raw": 1, "silver.card.customers": 1,
                                          "bronze.card.cards_raw": 1}
    no_txn = ec.touched_tables(steps, counts, [])
    assert no_txn == ["bronze.card.customers_raw", "bronze.card.cards_raw", "silver.card.customers"]
    with_txn = ec.touched_tables(steps, counts, ["2019-01"])
    assert with_txn[:3] == no_txn and len(with_txn) == 3 + 6 and all("mart_" in t for t in with_txn[3:])


def test_lam_tiep_yeu_cau_bi_ngat_tu_trang_thai_da_luu():
    """Lần chạy trước bị ngắt sau khi ẩn danh Silver, fact, xóa dim_card: lúc này không còn tìm thấy
    tháng, khóa thẻ, file cũ từ dữ liệu; trạng thái đã lưu bù vào để vẫn dựng lại mart và kiểm tra."""
    marts = ["gold.card.mart_monthly_kpi", "gold.card.mart_card_monthly"]
    saved = {"card_ids": [11, 12], "customer_keys": [5], "card_keys": [6, 7], "months": ["2012-01", "2012-03"],
             "touched": ["bronze.card.customers_raw", "silver.card.transactions", *marts],
             "snapshots": {"silver.card.transactions": 100, "gold.card.mart_card_monthly": 200},
             "old_files": ["s3://silver/a.parquet"]}
    found = {"card_ids": {11}, "customer_keys": set(), "card_keys": set(), "months": [],
             "touched": ["gold.card.fact_transaction", *marts],
             "snapshots": {"gold.card.fact_transaction": 300, "gold.card.mart_card_monthly": 999,
                           "gold.card.mart_monthly_kpi": 400},
             "old_files": ["s3://gold/f.parquet"]}
    m = ec.merge_state(found, saved)
    assert (m["card_ids"], m["customer_keys"], m["card_keys"]) == ([11, 12], [5], [6, 7])
    assert m["months"] == ["2012-01", "2012-02", "2012-03"]
    assert m["touched"] == [*saved["touched"], "gold.card.fact_transaction"]
    # snapshot trước lúc xóa: ưu tiên giá trị đã lưu (999 là snapshot sau khi mart đã được dựng lại)
    assert m["snapshots"] == {"silver.card.transactions": 100, "gold.card.mart_card_monthly": 200,
                              "gold.card.fact_transaction": 300, "gold.card.mart_monthly_kpi": 400}
    assert m["old_files"] == ["s3://gold/f.parquet", "s3://silver/a.parquet"]
    # không có yêu cầu dở: trạng thái là những gì tìm thấy
    assert ec.merge_state(found, {})["months"] == [] and ec.merge_state(found, {})["card_keys"] == []


def test_lam_tiep_theo_dong_erasure_log_gan_nhat():
    state = {"card_ids": [11], "months": ["2012-01"]}
    assert ec.resume_state(None, {}) == ({}, False)                            # chưa có yêu cầu
    assert ec.resume_state("DONE", {"state": state}) == ({}, False)            # đã xong: không làm tiếp
    assert ec.resume_state("FAILED", {"rows": {}, "state": state}) == (state, False)
    assert ec.resume_state("STARTED", {"rows": {}, "state": state}) == (state, False)
    # dòng của bản cũ, không có state: không bị kẹt ở "không còn dữ liệu" mãi mãi, mà expire mọi bảng
    assert ec.resume_state("FAILED", {"rows": {}, "remaining": 0}) == ({}, True)
    assert ec.resume_state("STARTED", {}) == ({}, True)
    steps = ec.plan(9, {11}, {5}, {6})
    assert len(ec.all_tables(steps)) == len(steps) + 6


def test_anonymize_giu_so_dong_va_doi_id_thanh_tru_2(spark):
    df = spark.createDataFrame([("1", "1510", "1257"), ("2", "7", "1257"), ("3", "7", "9")],
                               "id string, client_id string, card_id string")
    out = lh.anonymize(df, "client_id", "card_id", {1510}, {1257, 4346}, "-2")
    assert sorted(tuple(r) for r in out.collect()) == [("1", "-2", "-2"), ("2", "-2", "-2"), ("3", "7", "9")]
    assert lh.anonymize(df, "client_id", "card_id", set(), set(), "-2") is df


def test_r04_khong_coi_giao_dich_da_an_danh_la_loi(fx):
    clean = [r.transaction_id for r in dq.txn_flags(fx.silver, fx.customers, fx.cards, fx.mccs).collect()
             if not any(r[x] for x in dq.txn_checks())]
    tid = clean[0]
    erased = (fx.silver
              .withColumn("customer_id", F.when(F.col("transaction_id") == tid, lh.ERASED_ID)
                          .otherwise(F.col("customer_id")))
              .withColumn("card_id", F.when(F.col("transaction_id") == tid, lh.ERASED_ID).otherwise(F.col("card_id"))))
    row = next(r for r in dq.txn_flags(erased, fx.customers, fx.cards, fx.mccs).collect()
               if r.transaction_id == tid)
    assert not any(row[x] for x in dq.txn_checks())
    # id lạ khác −2 vẫn là R04
    bad = erased.withColumn("customer_id", F.when(F.col("transaction_id") == tid, 999_999)
                            .otherwise(F.col("customer_id")))
    assert next(r for r in dq.txn_flags(bad, fx.customers, fx.cards, fx.mccs).collect()
                if r.transaction_id == tid).R04
