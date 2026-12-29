"""Bộ đánh giá hiệu năng tuần 11 (sql/benchmark.py, sql/bench/*.sql) và mart partition theo năm
(helpers.whole_years): hàm thuần và tính đầy đủ của bộ truy vấn. Không cần stack chạy."""

import re
from datetime import date
from decimal import Decimal

import pytest

import benchmark as bm
from common import helpers as h

BENCH_FILES = sorted(bm.BENCH.glob("b*.sql"))


# ---------------------------------------------------------------- bộ truy vấn

def test_co_du_6_truy_van_dai_dien():
    # mục 11.2 Design Doc: lọc 1 tháng, tổng hợp 1 năm, star join, top-N MCC, phân khúc, quét toàn bảng
    assert [f.stem.split("_")[0] for f in BENCH_FILES] == ["b1", "b2", "b3", "b4", "b5", "b6"]


@pytest.mark.parametrize("path", BENCH_FILES, ids=lambda p: p.stem)
def test_moi_truy_van_co_ban_fact_va_bronze(path):
    title, parts = bm.parse_bench(path.read_text())
    assert title.startswith(path.stem.split("_")[0].upper() + ".")
    assert set(parts) <= {"fact", "bronze", "mart"}
    assert "{fact}" in parts["fact"] and "gold.card.fact_transaction" not in parts["fact"]
    assert "bronze.card.transactions_raw" in parts["bronze"]
    assert not re.search(r"\b(silver|gold)\.", parts["bronze"]), "C1 chỉ được đọc Bronze"
    if "mart" in parts:
        assert re.search(r"gold\.card\.mart_", parts["mart"]) and "fact_transaction" not in parts["mart"]


def test_truy_van_khong_co_mart_la_star_join_va_quet_toan_bang():
    # Q3 không có mart (mục 5.4); không mart nào có đủ 4 chiều của B3
    no_mart = {f.stem[:2] for f in BENCH_FILES if "mart" not in bm.parse_bench(f.read_text())[1]}
    assert no_mart == {"b3", "b6"}


def test_variant_thay_bang_fact_theo_cau_hinh():
    parts = {"fact": "SELECT 1 FROM {fact}", "bronze": "SELECT 2", "mart": "SELECT 3"}
    c = {c.id: c for c in bm.CONFIGS}
    assert bm.variant(c["C4"], parts) == "SELECT 1 FROM ops.bench.fact_year"
    assert bm.variant(c["C1"], parts) == "SELECT 2"
    assert bm.variant(c["C6"], parts) == "SELECT 3"
    assert bm.variant(c["C6"], {"fact": "x", "bronze": "y"}) is None


def test_cau_hinh_c2_c5_la_ban_sao_trong_ops_bench():
    fact = [c for c in bm.CONFIGS if c.kind == "fact"]
    assert [c.id for c in fact] == ["C2", "C3", "C4", "C5"]
    assert all(c.table.startswith("ops.bench.") for c in fact)
    assert bm.REFERENCE in {c.id for c in fact}


def test_parse_bench():
    text = "-- B9. Tiêu đề: mô tả\n-- dòng 2\n-- @fact\nSELECT 1\nFROM {fact}\n-- @mart\nSELECT 2\n"
    title, parts = bm.parse_bench(text)
    assert title == "B9. Tiêu đề: mô tả"
    assert parts == {"fact": "SELECT 1\nFROM {fact}", "mart": "SELECT 2"}


# ---------------------------------------------------------------- so kết quả, đo

def test_normalize_decimal_khac_do_chinh_xac_van_bang_nhau():
    a = bm.normalize([(1, Decimal("10.50"), date(2019, 3, 1), 0.1 + 0.2)])
    b = bm.normalize([(1, Decimal("10.5000"), date(2019, 3, 1), 0.3)])
    assert a == b
    assert bm.normalize([(Decimal("0.00"),)]) == bm.normalize([(Decimal("0"),)])
    assert bm.normalize([(Decimal("10.5"),)]) != bm.normalize([(Decimal("10.6"),)])


def test_rotate_moi_cau_hinh_lan_luot_chay_dau():
    items = ["C1", "C2", "C3"]
    firsts = [bm.rotate(items, k)[0] for k in range(3)]
    assert sorted(firsts) == items
    assert all(sorted(bm.rotate(items, k)) == items for k in range(5))
    assert bm.rotate([], 2) == []


def test_scan_metrics_cong_moi_phep_quet():
    info = {"queryStats": {"operatorSummaries": [
        {"operatorType": "ScanFilterAndProjectOperator",
         "connectorMetrics": {"dataFiles": {"total": 118}, "dataFileSizeBytes": {"total": 2000}}},
        {"operatorType": "TableScanOperator",
         "connectorMetrics": {"dataFiles": {"total": 1}, "dataFileSizeBytes": {"total": 50}}},
        {"operatorType": "HashAggregationOperator"},
        {"operatorType": "TableScanOperator", "connectorMetrics": {}},
    ]}}
    assert bm.scan_metrics(info) == (119, 2050)
    assert bm.scan_metrics({}) == (0, 0)


def test_substitute_marts():
    sql = "SELECT * FROM gold.card.mart_monthly_kpi k JOIN gold.card.mart_card_monthly c ON 1=1, gold.card.dim_card"
    out = bm.substitute_marts(sql, "year")
    assert "ops.bench.mart_monthly_kpi_year" in out and "ops.bench.mart_card_monthly_year" in out
    assert "gold.card.dim_card" in out


def test_mart_queries_chi_gom_truy_van_khong_doc_fact_dim():
    names = [q for q, _ in bm.mart_queries()]
    assert "q07_segment_spend" in names and "q05a_state" in names   # q05a nhắc dim_location trong chú thích
    assert "q03_hour_weekday" not in names and "q05b_top_city" not in names
    assert all("gold.card.mart_" in sql for _, sql in bm.mart_queries())


def test_engine_sql_dien_du_tham_so():
    sql = (bm.BENCH / "engine_fact_month.sql").read_text().format(
        table="ops.bench.fact_trino", start="2019-03-01", end="2019-04-01")
    assert "INSERT INTO ops.bench.fact_trino" in sql and "TIMESTAMP '2019-04-01 00:00:00'" in sql
    assert "{" not in sql
    # đủ 7 dimension mà gold_transforms.fact tra khóa
    assert len(re.findall(r"LEFT JOIN", sql)) == 7


def test_month_range():
    assert bm.month_range("2019-03") == ("2019-03-01", "2019-04-01")
    assert bm.month_range("2019-12") == ("2019-12-01", "2020-01-01")


def test_fmt_bytes():
    assert bm.fmt_bytes(512) == "512 B"
    assert bm.fmt_bytes(3 * 2**20) == "3.0 MiB"
    assert bm.fmt_bytes(None) == ""


# ---------------------------------------------------------------- mart theo năm

def test_whole_years_mo_rong_ra_tron_nam():
    assert h.whole_years(["2019-03"]) == h.iter_months("2019-01", "2019-12")
    assert h.whole_years(["2018-11", "2018-12", "2019-01"]) == h.iter_months("2018-01", "2019-12")
    assert h.whole_years(["2013-08", "2010-01"]) == h.iter_months("2010-01", "2013-12")
    assert h.whole_years([]) == []
