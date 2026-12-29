"""Kiểm thử cách nạp theo ngày (dag_daily): batch ngày, cửa sổ nạp lại, chốt tháng, R12 theo thứ, Q10."""

import re
from argparse import ArgumentParser
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
import alerts  # noqa: E402  (airflow/dags)
from common import helpers as h  # noqa: E402
from quality import reconcile, run_report  # noqa: E402
from quality import rules as dq  # noqa: E402
from transform import silver_transforms as st  # noqa: E402

REPO = Path(__file__).resolve().parent.parent


def parse(*argv):
    ap = ArgumentParser()
    h.add_batch_args(ap)
    return ap.parse_args(argv)


# ---------------------------------------------------------------- batch ngày

def test_day_batch_bounds_filter_and_scope():
    assert h.batch_bounds("2019-10-31") == ("2019-10-31", "2019-11-01")
    assert h.batch_bounds("2019-12") == ("2019-12-01", "2020-01-01")
    assert h.batch_filter("2019-12-31") == "date >= TIMESTAMP '2019-12-31' AND date < TIMESTAMP '2020-01-01'"
    assert h.batch_scope("2016-02-29").format(t="t.") == (
        "t.transaction_ts >= TIMESTAMP_NTZ '2016-02-29 00:00:00' AND t.transaction_ts < TIMESTAMP_NTZ '2016-03-01 00:00:00'")
    assert h.is_day("2019-10-15") and not h.is_day("2019-10") and not h.is_day("ref_20191015")
    assert h.is_month_end("2019-10-31") and h.is_month_end("2016-02-29") and not h.is_month_end("2019-10-30")


@pytest.mark.parametrize("bad", ["2019-02-29", "2019-10-32", "2019-10-1", "2019-10", "'; DROP TABLE x", None])
def test_parse_day_rejects_invalid_days(bad):
    with pytest.raises(ValueError):
        h.parse_day(bad)


def test_resolve_batches_accepts_exactly_one_way():
    assert h.resolve_batches(parse("--day", "2019-10-15", "--lookback", "3")) == ["2019-10-15"]
    assert h.resolve_batches(parse("--month", "2019-10")) == ["2019-10"]
    assert h.resolve_batches(parse("--from", "2019-09", "--to", "2019-10")) == ["2019-09", "2019-10"]
    for argv in (("--day", "2019-10-15", "--month", "2019-10"), ("--day", "2019-10-15", "--lookback", "0"), ()):
        with pytest.raises(ValueError):
            h.resolve_batches(parse(*argv))


def test_day_window_reloads_only_days_already_loaded():
    st_ = {"2019-09": "SUCCESS", "2019-10-13": "SUCCESS", "2019-10-14": "FAILED", "2019-10-15": "SUCCESS"}
    assert h.day_window("2019-10-16", 3, st_) == ["2019-10-14", "2019-10-15", "2019-10-16"]
    assert h.day_window("2019-10-16", 1, st_) == ["2019-10-16"]
    # ngày đầu tiên: 29, 30/09 thuộc tháng nạp nguyên tháng, không được nạp lại theo ngày
    assert h.day_window("2019-10-01", 3, {"2019-09": "SUCCESS"}) == ["2019-10-01"]
    # ngày bị bỏ sót (10) không tự nạp ở lần chạy của ngày 12; chốt tháng sẽ báo
    assert h.day_window("2019-10-12", 3, {"2019-10-11": "SUCCESS"}) == ["2019-10-11", "2019-10-12"]
    # qua ranh giới tháng giữa hai tháng đều nạp theo ngày
    assert h.day_window("2019-11-01", 3, {"2019-10-30": "SUCCESS", "2019-10-31": "SUCCESS"}) == \
        ["2019-10-30", "2019-10-31", "2019-11-01"]


def test_a_month_is_loaded_either_by_month_or_by_day():
    with pytest.raises(h.Blocked, match=r"^\[BLOCK\].*drop-month MONTH=2019-10"):
        h.day_window("2019-10-01", 3, {"2019-10": "SUCCESS"})
    # đã gỡ batch tháng thì nạp theo ngày được
    assert h.day_window("2019-10-01", 3, {"2019-10": h.REMOVED}) == ["2019-10-01"]
    st_ = {"2019-09": "SUCCESS", "2019-10": h.REMOVED, "2019-10-02": "SUCCESS", "2019-10-01": "SUCCESS",
           "2019-10-03": h.REMOVED}
    assert h.expand_months(["2019-08", "2019-09", "2019-10"], st_) == \
        ["2019-08", "2019-09", "2019-10-01", "2019-10-02"]
    assert h.months_of(["2019-11-01", "2019-10-31"]) == ["2019-10", "2019-11"]


# ---------------------------------------------------------------- Silver

def test_mark_batch_uses_the_day_as_its_range(spark):
    def row(i, ts, amount="$1.00"):
        return (i, ts, "1", "2", amount, "Swipe Transaction", "3", "Akron", "OH", "44301.0", "5411", None, "2019-10-15")
    b = spark.createDataFrame(
        [row("1", "2019-10-15 00:00:00"), row("2", "2019-10-15 23:59:59"), row("3", "2019-10-16 00:00:00"),
         row("4", "2019-10-14 23:59:59"), row("5", "2019-10-15 10:00:00", "N/A"), row("6", "2019-10-15 10:00:00")],
        ", ".join(f"{c} string" for c in h.TXN_COLS + ["_batch_id"]))
    other = spark.createDataFrame([(6,)], "transaction_id bigint")
    got = {r.id: r._rule and (r._rule.r, r._rule.m) for r in st.mark_batch(b, "2019-10-15", other).collect()}
    assert got == {"1": None, "2": None, "3": ("R03", "transaction_ts ngoài ngày 2019-10-15"),
                   "4": ("R03", "transaction_ts ngoài ngày 2019-10-15"), "5": ("R02", "amount không parse được"),
                   "6": ("R01", "transaction_id đã có ở ngày khác")}


# ---------------------------------------------------------------- R12, chốt tháng

def test_r12_of_a_day_compares_with_the_same_weekday():
    hist = {h.add_days("2019-10-15", -7 * k): (3500 + 10 * (k % 2), Decimal("1000.00") + k) for k in range(1, 9)}
    hist |= {h.add_days("2019-10-15", -k): (99999, Decimal("1")) for k in (1, 2, 3)}        # thứ khác: không xét
    assert dq.r12({**hist, "2019-10-15": (3505, Decimal("1004.00"))}, "2019-10-15")[:2] == (1, 0)
    assert dq.r12({**hist, "2019-10-15": (2000, Decimal("1004.00"))}, "2019-10-15")[:2] == (1, 1)
    del hist["2019-10-08"]
    assert dq.r12({**hist, "2019-10-15": (2000, Decimal("1"))}, "2019-10-15") == \
        (0, 0, "chưa đủ 8 ngày cùng thứ trước (7/8), không xét")


def test_month_is_closed_only_when_its_last_day_is_processed():
    assert dq.closed_months(["2019-10-29", "2019-10-30", "2019-10-31"]) == ["2019-10"]
    assert dq.closed_months(["2019-10-30", "2019-10-31", "2019-11-01"]) == ["2019-10"]
    assert dq.closed_months(["2019-10-28", "2019-10-29"]) == []
    assert dq.closed_months(["2019-10"]) == []          # nạp nguyên tháng: R10.1, R12 của tháng đã có sẵn


def test_closing_a_month_lists_the_days_to_rerun():
    src = {"2019-10-07": 10, "2019-10-08": 12, "2019-10-09": 7}
    assert reconcile.compare_days(src, dict(src)) == (0, "nguồn 29 = bronze 29, 3 ngày")
    failed, details = reconcile.compare_days(src, {"2019-10-07": 10, "2019-10-08": 9})
    assert failed == 10
    assert details == ("nguồn 29 ≠ bronze 19, 3 ngày; lệch ở 2019-10-08 (nguồn 12, bronze 9), "
                       "2019-10-09 (nguồn 7, bronze 0)")
    # thừa ở ngày này, thiếu ở ngày kia: tổng bằng nhau nhưng vẫn phải báo lệch
    assert reconcile.compare_days({"a": 5, "b": 5}, {"a": 6, "b": 4})[0] == 2


# ---------------------------------------------------------------- báo cáo lần chạy, cảnh báo

def test_daily_run_is_reported_by_day():
    start = datetime(2019, 10, 15, 1, tzinfo=timezone.utc)
    assert alerts.run_batches({"day": None, "lookback": 3}, start) == ["2019-10-15"]
    assert alerts.run_batches({"day": "2019-10-08", "lookback": 3}, start) == ["2019-10-08"]
    assert h.batch_label(["2019-10-15"]) == "2019-10-15"
    assert run_report.month_count(["2019-10-15"]) is None
    assert run_report.month_count(["2019-10"]) == 1 and run_report.month_count([]) == 0


# ---------------------------------------------------------------- Q10

def _duck(sql_name):
    """Chạy truy vấn Trino q10a/q10b trên DuckDB với các bảng ops giả lập, để kiểm tra phần gộp batch ngày."""
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("""
        CREATE TABLE log (batch_id VARCHAR, source VARCHAR, row_count BIGINT, status VARCHAR, finished_at INT);
        INSERT INTO log VALUES
            ('2019-09', 'core_card.transactions', 90, 'SUCCESS', 1),
            ('2019-10', 'core_card.transactions', 50, 'SUCCESS', 2),      -- nạp nguyên tháng rồi gỡ
            ('2019-10', 'core_card.transactions', NULL, 'REMOVED', 3),
            ('2019-10-01', 'core_card.transactions', 20, 'SUCCESS', 4),
            ('2019-10-01', 'core_card.transactions', 22, 'SUCCESS', 6),   -- nạp lại, có thêm 2 dòng muộn
            ('2019-10-02', 'core_card.transactions', 30, 'SUCCESS', 6),
            ('ref_20191001', 'core_card.cards', 7, 'SUCCESS', 1);
        CREATE TABLE dq (batch_id VARCHAR, rule_id VARCHAR, severity VARCHAR, status VARCHAR, failed_count BIGINT, created_at INT);
        INSERT INTO dq VALUES
            ('2019-09', 'R07', 'WARN', 'WARN', 4, 1), ('2019-09', 'R12', 'WARN', 'PASS', 0, 1),
            ('2019-10', 'R07', 'WARN', 'BLOCK', 99, 2),                   -- kết quả của batch tháng đã gỡ: bỏ qua
            ('2019-10', 'R12', 'WARN', 'PASS', 0, 7), ('2019-10', 'R11', 'BLOCK', 'PASS', 0, 7),
            ('2019-10-01', 'R07', 'WARN', 'BLOCK', 60, 4), ('2019-10-01', 'R07', 'WARN', 'WARN', 2, 6),
            ('2019-10-02', 'R07', 'WARN', 'WARN', 3, 6), ('2019-10-02', 'R12', 'WARN', 'WARN', 1, 6),
            ('2019-10-02', 'R14', 'WARN', 'PASS', 0, 6), ('2019-10-02', 'I01', 'INFO', 'INFO', 8, 6);
        CREATE TABLE qt (_batch_id VARCHAR); INSERT INTO qt VALUES ('2019-10-01'), ('2019-10-02');
        CREATE TABLE kpi (month DATE, txn_count BIGINT);
        INSERT INTO kpi VALUES (DATE '2019-09-01', 90), (DATE '2019-10-01', 50);""")
    sql = (REPO / "sql" / "queries" / f"{sql_name}.sql").read_text()
    for a, b in (("ops.pipeline.ingestion_log", "log"), ("ops.pipeline.dq_results", "dq"),
                 ("ops.pipeline.quarantine_transactions", "qt"), ("gold.card.mart_monthly_kpi", "kpi"),
                 ("format_datetime(k.month, 'yyyy-MM')", "strftime(k.month, '%Y-%m')"),
                 ("regexp_like(", "regexp_matches(")):
        sql = sql.replace(a, b)
    return [tuple(r) for r in con.execute(re.sub(r"max_by\((\w+), (\w+)\)", r"arg_max_null(\1, \2)", sql)).fetchall()]


def test_q10_merges_day_batches_and_ignores_removed_ones():
    #          tháng, nạp, cách ly, fact, WARN, BLOCK
    assert _duck("q10a_batches") == [("2019-09", 90, 0, 90, 1, 0), ("2019-10", 52, 2, 50, 1, 0)]
    assert {r[0]: r[2:] for r in _duck("q10b_rule_violations")} == {
        "R07": (2, 2, 9, 0), "R11": (1, 0, 0, 0), "R12": (2, 0, 0, 0), "R14": (1, 0, 0, 0)}
