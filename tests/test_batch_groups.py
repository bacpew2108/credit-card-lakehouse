"""Kiểm thử nạp nhiều batch trong một lượt: chia nhóm, khoảng ngày, xét rule theo nhóm giống hệt xét từng batch."""

import threading
import time
from argparse import ArgumentParser
from types import SimpleNamespace

import pytest

pytest.importorskip("pyspark")
import alerts  # noqa: E402  (airflow/dags)
from common import helpers as h  # noqa: E402
from common import lakehouse as lh  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from quality import rules as dq  # noqa: E402
from transform import gold_fact, silver_transactions  # noqa: E402
from transform import silver_transforms as st  # noqa: E402


def parse(*argv):
    ap = ArgumentParser()
    h.add_batch_args(ap)
    return ap.parse_args(argv)


# ---------------------------------------------------------------- chia nhóm

def test_months_are_grouped_by_year():
    assert h.batch_groups(h.iter_months("2018-01", "2018-12")) == [h.iter_months("2018-01", "2018-12")]
    assert h.batch_groups(["2018-05"]) == [["2018-05"]]
    assert h.batch_groups(h.iter_months("2018-11", "2019-02")) == [["2018-11", "2018-12"], ["2019-01", "2019-02"]]
    assert h.batch_groups(["2019-03", "2019-01"]) == [["2019-01"], ["2019-03"]]        # thiếu tháng 2
    assert h.batch_groups([]) == []


def test_batch_groups_by_rows():
    months = h.iter_months("2018-01", "2018-05")
    rows = dict.fromkeys(months, 40)
    assert h.batch_groups(months, rows, 200) == [months]
    assert h.batch_groups(months, rows, 100) == [months[:2], months[2:4], months[4:]]
    assert h.batch_groups(months[:2], rows, 10) == [["2018-01"], ["2018-02"]]        # batch lớn hơn mức tối đa
    assert h.batch_groups(["2018-01", "2019-01"], rows, 200) == [["2018-01"], ["2019-01"]]


def test_days_are_grouped_by_month_and_never_mixed_with_months():
    assert h.batch_groups(["2019-10-31", "2019-11-01", "2019-11-02", "2019-11-05"]) == \
        [["2019-10-31"], ["2019-11-01", "2019-11-02"], ["2019-11-05"]]
    assert h.batch_groups(["2019-09", "2019-10-01", "2019-10-02"]) == [["2019-09"], ["2019-10-01", "2019-10-02"]]
    assert h.by_kind(["2019-09", "2019-10-01"]) == [["2019-09"], ["2019-10-01"]] and h.by_kind([]) == []


def test_scope_and_source_filter_of_a_group():
    assert h.batch_scope(["2018-11", "2018-12"]).format(t="") == (
        "transaction_ts >= TIMESTAMP_NTZ '2018-11-01 00:00:00' AND transaction_ts < TIMESTAMP_NTZ '2019-01-01 00:00:00'")
    assert h.batch_scope(["2019-10-15"]) == h.batch_scope("2019-10-15")
    assert h.source_filter(["2019-10-01", "2019-10-02", "2019-10-08"]) == (
        "((date >= TIMESTAMP '2019-10-01' AND date < TIMESTAMP '2019-10-03')"
        " OR (date >= TIMESTAMP '2019-10-08' AND date < TIMESTAMP '2019-10-09'))")


# ---------------------------------------------------------------- khoảng ngày

def test_day_range_arguments():
    assert h.resolve_batches(parse("--from-day", "2019-10-30", "--day", "2019-11-01")) == \
        ["2019-10-30", "2019-10-31", "2019-11-01"]
    for argv in (("--from-day", "2019-10-02", "--day", "2019-10-01"), ("--from-day", "2019-10-01"),
                 ("--from-day", "2019-10-01", "--month", "2019-10")):
        with pytest.raises(ValueError):
            h.resolve_batches(parse(*argv))


def test_day_window_of_a_range():
    done = {"2019-09-30": "SUCCESS", "2019-10-01": "SUCCESS"}
    # mọi ngày trong khoảng, kể cả ngày chưa nạp; lookback chỉ thêm ngày đã nạp
    assert h.day_window("2019-10-03", 1, done, "2019-10-02") == ["2019-10-02", "2019-10-03"]
    assert h.day_window("2019-10-03", 4, done, "2019-10-02") == ["2019-09-30", "2019-10-01", "2019-10-02", "2019-10-03"]
    # một tháng bất kỳ trong khoảng đã nạp nguyên tháng thì dừng
    with pytest.raises(h.Blocked, match="2019-09"):
        h.day_window("2019-10-02", 1, {"2019-09": "SUCCESS"}, "2019-09-30")


def test_alert_lists_every_day_of_the_range():
    assert alerts.run_batches({"day": "2019-10-03", "from_day": "2019-10-01", "lookback": 1}) == \
        ["2019-10-01", "2019-10-02", "2019-10-03"]


# ---------------------------------------------------------------- phần ghi của fact

def test_fact_rewrites_a_group_of_days_that_share_files():
    def file(first, last):
        return lh.datetime.fromisoformat(f"{first} 00:00:05"), lh.datetime.fromisoformat(f"{last} 23:59:59")
    five = h.iter_days("2019-11-01", "2019-11-05")
    # 5 ngày nằm chung một file: ghi lại đúng 5 ngày đó thì thay được cả file, một ngày thì phải dựng cả tháng
    assert gold_fact.write_plan([file("2019-11-01", "2019-11-05")], five) == [five]
    assert gold_fact.write_plan([file("2019-11-01", "2019-11-05")], ["2019-11-03"]) == [["2019-11"]]
    assert gold_fact.write_plan([file("2019-11-01", "2019-11-05")], ["2019-11-06"]) == [["2019-11-06"]]


# ---------------------------------------------------------------- Silver: nhóm giống hệt từng batch

def bronze(spark, rows):
    data = [(i, ts, "1", "2", amount, "Swipe Transaction", "3", "Akron", "OH", "44301.0", "5411", None, batch)
            for i, ts, amount, batch in rows]
    return spark.createDataFrame(data, ", ".join(f"{c} string" for c in h.TXN_COLS + ["_batch_id"]))


def result(df):
    return sorted((r["_batch_id"], r.id or "", r.date, *(r._rule or (None, None))) for r in df.collect())


@pytest.mark.parametrize("a, b", [("2019-10-15", "2019-10-16"), ("2018-12", "2019-01")])
def test_group_is_marked_like_single_batches(spark, a, b):
    in_a, in_b = (h.batch_bounds(x)[0] + " 10:00:00" for x in (a, b))
    rows = [("1", in_a, "$1", a), ("2", in_b, "$1", b),
            ("3", in_b, "$1", a), ("4", in_a, "$1", b),             # R03: đúng khoảng của batch kia vẫn là sai batch
            ("5", in_a, "N/A", a), (None, in_b, "$1", b),           # R02, R01
            ("6", in_b, "$1", b), ("6", in_b[:10] + " 09:00:00", "$1", b),      # trùng trong batch: giữ bản sớm hơn
            ("7", in_a, "$1", a)]                                   # đã có ở batch ngoài nhóm
    df, other = bronze(spark, rows), spark.createDataFrame([(7,)], "transaction_id bigint")
    group = st.mark_batch(df, [a, b], other)
    single = [st.mark_batch(df.where(F.col("_batch_id") == x), x, other) for x in (a, b)]
    assert result(group) == result(single[0].unionByName(single[1]))
    assert not group.where("_shared").count()


def test_id_in_two_batches_of_a_group_is_noticed(spark):
    a, b = "2019-10-15", "2019-10-16"
    rows = [("1", f"{a} 10:00:00", "$1", a), ("1", f"{b} 10:00:00", "$1", b),
            ("2", f"{a} 10:00:00", "$1", a), ("2", f"{b} 10:00:00", "N/A", b)]      # bản thứ hai lỗi R02: không tranh id
    shared = st.mark_batch(bronze(spark, rows), [a, b]).where("_shared").collect()
    assert {r.id for r in shared} == {"1"}


def test_distinct_ids_skip_the_window_with_the_same_result(spark):
    a, b = "2019-10-15", "2019-10-16"
    df = bronze(spark, [("1", f"{a} 10:00:00", "$1", a), ("2", f"{b} 10:00:00", "N/A", b), ("3", f"{a} 10:00:00", "$1", b)])
    assert result(st.mark_batch(df, [a, b], distinct=True)) == result(st.mark_batch(df, [a, b]))
    assert not st.mark_batch(df, [a, b], distinct=True).where("_shared").count()


def test_groups_run_together_only_when_id_ranges_are_apart():
    assert not silver_transactions.overlap([(1, 5), (6, 9)]) and not silver_transactions.overlap([(6, 9), (1, 5)])
    assert silver_transactions.overlap([(1, 5), (5, 9)]) and silver_transactions.overlap([(1, 100), (3, 4), (200, 300)])
    assert not silver_transactions.overlap([])


# ---------------------------------------------------------------- rule theo nhóm

def test_rules_by_batch_match_one_batch_at_a_time(fx):
    """Một batch có lỗi không làm đổi kết quả của batch khác trong cùng lượt quét."""
    ref = (fx.customers, fx.cards, fx.mccs)
    txn = fx.silver.withColumn("_batch", F.when(F.col("transaction_id") % 2 == 0, "even").otherwise("odd"))
    got = dq.summarize_by(dq.txn_flags(txn, *ref, "_batch"), dq.txn_checks(), "_batch", ["even", "odd", "none"])
    for name in ("even", "odd"):
        assert got[name] == dq.summarize(dq.txn_flags(txn.where(F.col("_batch") == name), *ref), dq.txn_checks())
    assert got["none"] == [(r, 0, 0, None) for r in dq.txn_checks()]        # batch không có dòng nào


# ---------------------------------------------------------------- ghi log nạp, chạy song song

class FakeSpark:
    """Giữ lại các dòng được ghi thêm vào ingestion_log."""

    def __init__(self):
        self.rows = []

    def createDataFrame(self, rows, _schema):
        self.rows += rows
        end = SimpleNamespace(append=lambda: None)
        df = SimpleNamespace(writeTo=lambda _t: end)
        df.coalesce = lambda _n: df
        return df


def logged(spark):
    return {r[2]: (r[6], r[7]) for r in spark.rows}


def test_only_the_bad_batch_of_a_group_is_failed():
    s = FakeSpark()
    with pytest.raises(h.Blocked, match="R10 src 2019-10-02: nguồn 5 dòng, Bronze 4 dòng"):
        lh.run_batches(s, "r", "src", ["2019-10-01", "2019-10-02", "2019-10-03"],
                       lambda todo: {"2019-10-01": (3, 3, "x", "m"), "2019-10-02": (5, 4, "y", "m"),
                                     "2019-10-03": (1, 1, "z", "m")})
    assert {b: status for b, (status, _) in logged(s).items()} == \
        {"2019-10-01": "SUCCESS", "2019-10-02": "FAILED", "2019-10-03": "SUCCESS"}


def test_empty_batch_and_failed_load():
    s = FakeSpark()
    with pytest.raises(RuntimeError, match="nguồn không có dữ liệu của src 2020-01"):
        lh.run_batches(s, "r", "src", ["2019-12", "2020-01"], lambda todo: {"2019-12": (3, 3, "x")})
    assert logged(s)["2019-12"][0] == "SUCCESS" and logged(s)["2020-01"][0] == "FAILED"

    def boom(_todo):
        raise OSError("mất kết nối")
    s = FakeSpark()
    with pytest.raises(OSError):
        lh.run_batches(s, "r", "src", ["2019-12", "2020-01"], boom)
    assert {st_ for st_, _ in logged(s).values()} == {"FAILED"} and "mất kết nối" in logged(s)["2019-12"][1]


def test_loaded_batches_are_skipped_unless_forced():
    seen = []

    def load(todo):
        seen.append(todo)
        return {b: (1, 1, "x") for b in todo}
    assert lh.run_batches(FakeSpark(), "r", "src", ["a", "b"], load, done={"a"}) == 1
    assert lh.run_batches(FakeSpark(), "r", "src", ["a", "b"], load, done={"a", "b"}) == 0
    assert lh.run_batches(FakeSpark(), "r", "src", ["a", "b"], load, done={"a"}, force=True) == 2
    assert seen == [["b"], ["a", "b"]]
    assert lh.run_batch(FakeSpark(), "r", "src", "a", lambda: (1, 1, "x")) is True


def test_run_parallel_keeps_order_and_stops_starting_work_after_an_error():
    assert h.run_parallel(lambda x: x * 2, [1, 2, 3], 2) == [2, 4, 6] and h.run_parallel(str, [1, 2], 1) == ["1", "2"]
    started, lock = [], threading.Lock()

    def work(x):
        with lock:
            started.append(x)
        if x == 0:
            raise ValueError("hỏng")
        time.sleep(0.2)
    with pytest.raises(ValueError):
        h.run_parallel(work, range(20), 2)
    assert len(started) < 6
    assert h.together(lambda: 1, lambda: "a") == [1, "a"]
