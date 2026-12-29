"""Xử lý phần thay đổi (tuần 11): batch phải nạp lại, phạm vi ghi của fact, bảng đếm merchant theo kỳ, chốt tháng."""

from datetime import datetime

import pytest

pytest.importorskip("pyspark")
from common import helpers as h  # noqa: E402
from common import lakehouse as lh  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from quality import rules as dq  # noqa: E402
from transform import gold_fact  # noqa: E402
from transform import silver_transforms as st  # noqa: E402

T1, T2, T3 = ("2026-12-16 01:00:00.000000", "2026-12-16 01:00:00.000001", "2026-12-17 01:00:00.000000")


# ---------------------------------------------------------------- ngày phải nạp lại

def test_only_days_changed_at_source_are_reloaded():
    states = {"2019-11-01": ("SUCCESS", T2), "2019-11-02": ("SUCCESS", T2), "2019-11-03": ("SUCCESS", T2)}
    assert h.changed_batches(states, {}) == ([], [])
    # dòng đã thấy ở lần nạp trước (bằng hoặc nhỏ hơn watermark) không làm nạp lại; mới hơn 1 micro giây thì có
    assert h.changed_batches(states, {"2019-11-01": T2, "2019-11-02": T1, "2019-11-03": T3}) == (["2019-11-03"], [])
    # ngày chưa từng nạp không tự nạp ở đây: ngày đó có lần chạy riêng
    assert h.changed_batches(states, {"2019-11-09": T3}) == ([], [])


def test_failed_unmarked_removed_and_monthly_batches():
    states = {"2019-09": ("SUCCESS", T1), "2019-08": ("SUCCESS", None), "2019-10": (h.REMOVED, T1),
              "2019-10-01": ("FAILED", T1), "2019-10-02": ("SUCCESS", None), "2019-10-03": (h.REMOVED, None)}
    days, months = h.changed_batches(states, {"2019-09-15": T3, "2019-08-01": T3, "2019-10-03": T3})
    assert days == ["2019-10-01", "2019-10-02"]
    assert months == ["2019-09"]        # nạp nguyên tháng: chỉ cảnh báo; tháng không có mốc thì không biết


# ---------------------------------------------------------------- phạm vi

def test_date_ranges_merge_adjacent_batches_only():
    assert h.date_ranges(["2019-11-05", "2019-10", "2019-11-01"]) == \
        [("2019-10-01", "2019-11-02"), ("2019-11-05", "2019-11-06")]
    assert h.date_ranges(h.iter_months("2010-01", "2019-10")) == [("2010-01-01", "2019-11-01")]


def test_ts_filter_selects_exactly_the_batches(spark):
    ts = ["2019-09-30 23:59:59", "2019-10-01 00:00:00", "2019-11-01 23:59:59", "2019-11-02 00:00:00"]
    df = spark.createDataFrame([(t,) for t in ts], "t string").select(
        F.col("t").cast("timestamp_ntz").alias("transaction_ts"))
    assert df.where(h.ts_filter(["2019-10", "2019-11-01"])).count() == 2


def day_file(d, last=None):
    return datetime.fromisoformat(f"{d} 00:00:05"), datetime.fromisoformat(f"{last or d} 23:59:59")


def test_fact_rewrites_one_day_when_it_has_its_own_file():
    files = [day_file("2019-11-01"), day_file("2019-11-02")]
    assert gold_fact.write_plan(files, ["2019-11-02", "2019-11-03"]) == [["2019-11-02", "2019-11-03"]]
    assert gold_fact.write_plan([], ["2019-11-01"]) == [["2019-11-01"]]


def test_fact_rewrites_the_month_when_files_were_compacted():
    files = [day_file("2019-11-01", "2019-11-07"), day_file("2019-11-08"), day_file("2019-10-01", "2019-10-31")]
    # ngày 08 có file riêng; ngày 03 nằm chung file: ghi cả tháng một lần, không ghi thêm ngày 08
    assert gold_fact.write_plan(files, ["2019-11-08"]) == [["2019-11-08"]]
    assert gold_fact.write_plan(files, ["2019-11-03", "2019-11-08"]) == [["2019-11"]]
    assert gold_fact.write_plan(files, ["2019-10-20", "2019-11-09"]) == [["2019-10"], ["2019-11-09"]]
    assert gold_fact.write_plan(files, ["2019-10"]) == [["2019-10"]]
    # biên: giao dịch đúng 00:00:00 ngày sau thuộc ngày sau
    midnight = [(datetime(2019, 11, 1), datetime(2019, 11, 2))]
    assert gold_fact.straddles(midnight, ["2019-11-01"]) and gold_fact.straddles(midnight, ["2019-11-02"])


def test_old_month_is_closed_again_when_one_of_its_days_is_reloaded():
    active = ["2019-10-08", "2019-10-31", "2019-11-01"]
    assert dq.closed_months(["2019-10-08", "2019-11-02"], active) == ["2019-10"]
    assert dq.closed_months(["2019-11-02"], active) == []


# ---------------------------------------------------------------- merchant

def test_merchant_periods():
    active = ["2018-12", "2019-09", "2019-10-30", "2019-10-31", "2019-11-01", "2019-11-02"]
    assert h.merchant_periods(active) == {
        "2018-12": "2018", "2019-09": "2019", "2019-10-30": "2019-10", "2019-10-31": "2019-10",
        "2019-11-01": "2019-11-01", "2019-11-02": "2019-11-02"}
    assert h.merchant_periods(["2019-01"]) == {"2019-01": "2019"}


def test_merchants_from_partial_counts_equal_a_full_count(spark):
    """Cộng số đếm của từng kỳ phải cho đúng kết quả như đếm một lượt, kể cả khi hòa và vị trí có NULL."""
    rows = [(1, "Akron", "OH", "1", "2019-10-01 10:00:00", "2019-10"), (1, "Akron", "OH", "1", "2019-11-01 10:00:00", "2019-11-01"),
            (1, "Boise", "ID", "2", "2019-10-02 10:00:00", "2019-10"), (1, "Boise", "ID", "2", "2019-11-02 10:00:00", "2019-11-02"),
            (2, "ONLINE", None, None, "2019-10-05 10:00:00", "2019-10"), (2, "ONLINE", None, None, "2019-11-01 11:00:00", "2019-11-01"),
            (3, "Rome", "Italy", None, "2019-11-02 12:00:00", "2019-11-02"), (None, "X", "CA", "9", "2019-11-02 12:00:00", "2019-11-02")]
    txn = spark.createDataFrame(rows, "merchant_id int, merchant_city string, merchant_state string, zip string, "
                                      "ts string, _batch_id string").withColumn("transaction_ts", F.col("ts").cast("timestamp_ntz"))
    parts = st.merchant_locations(txn.withColumn("period", F.col("_batch_id")), "period")
    key = lambda r: r.merchant_id                                                    # noqa: E731
    full, inc = (sorted(df.collect(), key=key) for df in (st.merchants(txn), st.merchants_from_locations(parts)))
    assert full == inc and len(full) == 3
    assert (full[0].merchant_city, full[0].location_count, full[0].txn_count) == ("Boise", 2, 4)    # hòa: gặp gần nhất
    assert parts.agg(F.sum("n")).first()[0] == len(rows)      # gồm cả dòng thiếu merchant_id, để so với Silver


# ---------------------------------------------------------------- thuộc tính bảng

def test_every_table_is_created_with_the_shared_storage_properties():
    assert "'write.parquet.compression-codec' = 'zstd'" in lh.TABLE_PROPS and "'format-version' = '2'" in lh.TABLE_PROPS
    root = __import__("pathlib").Path(lh.__file__).resolve().parent.parent
    bad = [p.name for d in ("common", "extract", "quality", "transform", "maintenance") for p in (root / d).glob("*.py")
           if "TBLPROPERTIES ('format-version'" in p.read_text(encoding="utf-8")]
    assert bad == []


def test_latest_states_takes_newest_load_per_batch():
    rows = [("2019-11-01", "SUCCESS", "m1", 10), ("2019-11-01", "FAILED", None, 20), ("2019-11-02", "SUCCESS", "m2", 5),
            ("2019-11-02", "FAILED", None, None)]
    assert h.latest_states(rows) == {"2019-11-01": ("FAILED", None, 20), "2019-11-02": ("SUCCESS", "m2", 5)}
    assert h.latest_states([]) == {}


def test_pending_days_are_loaded_but_not_published():
    states = {"2019-10": ("SUCCESS", None, 9),              # tháng nạp nguyên tháng không tính
              "2019-11-01": ("SUCCESS", "m", 10),           # đã công bố đúng lần nạp này
              "2019-11-02": ("SUCCESS", "m", 20),           # nạp lại sau lần công bố
              "2019-11-03": ("SUCCESS", "m", 30),           # chưa công bố lần nào
              "2019-11-04": ("FAILED", None, 40), "2019-11-05": ("REMOVED", None, 50)}
    published = {"2019-11-01": 10, "2019-11-02": 15, "2019-11-05": 1}
    assert h.pending_days(states, published) == {"2019-11-02": 20, "2019-11-03": 30}
