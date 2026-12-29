"""Danh mục dữ liệu cá nhân (sql/data_catalog.py, docs/data_catalog.csv): mọi cột của Silver, Gold theo DDL
trong code đều có mức dữ liệu cá nhân và cách xử lý; cột đã loại thì không còn trong bảng."""

import re

import pytest

import data_catalog as dc

pytest.importorskip("pyspark")
from common import helpers as h  # noqa: E402
from transform import gold_dimensions, gold_fact, silver_merchants, silver_reference, silver_transactions  # noqa: E402
from transform import gold_transforms as gt  # noqa: E402

TYPE = r"(?:INT|BIGINT|SMALLINT|STRING|DOUBLE|DECIMAL|DATE|BOOLEAN|TIMESTAMP_NTZ|TIMESTAMP|ARRAY)\b"


def ddl_columns(ddl):
    return set(re.findall(rf"\b([a-z_][a-z0-9_]*)\s+{TYPE}", ddl))


def short(table):
    return table.split(".")[-1]


def code_columns():
    """{(tầng, bảng): {cột}} theo DDL trong code của các job, như information_schema sẽ thấy."""
    out = {("bronze", short(h.BRONZE_CARDS)): set(h.CARD_COLS) | {"_ingested_at", "_source", "_batch_id"}}
    for table, (_, _, _, ddl, _) in silver_reference.TABLES.items():
        out["silver", short(table)] = ddl_columns(ddl)
    out["silver", short(h.SILVER_TXN)] = ddl_columns(silver_transactions.SILVER_DDL)
    out["silver", short(h.SILVER_MERCHANTS)] = ddl_columns(silver_merchants.DDL)
    out["silver", short(h.SILVER_MERCHANT_LOCATIONS)] = ddl_columns(silver_merchants.LOCATIONS_DDL)
    for name, (_, _, ddl) in gold_dimensions.DIMS.items():
        out["gold", short(h.GOLD_DIMS[name])] = ddl_columns(ddl)
    out["gold", short(h.GOLD_FACT)] = ddl_columns(gold_fact.FACT_DDL)
    for name, (_, cols) in gt.MARTS.items():
        out["gold", short(h.MARTS[name])] = {c for c, _ in cols}
    return out


def test_ddl_parser():
    assert ddl_columns("a INT, amount DECIMAL(12,2), b ARRAY<STRING>, ts TIMESTAMP_NTZ") == {"a", "amount", "b", "ts"}
    cols = code_columns()
    assert len(cols[("silver", "transactions")]) == 16 and len(cols[("gold", "fact_transaction")]) == 13


def test_catalog_csv_covers_every_silver_gold_column():
    rows = dc.read_catalog()
    assert dc.validate(rows) == []
    assert dc.coverage(rows, code_columns()) == []


def test_coverage_reports_missing_and_dropped_columns():
    rows = [{"layer": "gold", "table_name": "dim_x", "column_name": "a", "pii_level": "none", "treatment": "keep"},
            {"layer": "gold", "table_name": "dim_x", "column_name": "secret", "pii_level": "direct",
             "treatment": "drop"},
            {"layer": "silver", "table_name": "gone", "column_name": "a", "pii_level": "none", "treatment": "keep"}]
    issues = dc.coverage(rows, {("gold", "dim_x"): {"a", "b", "secret", "_batch_id"}})
    assert issues == ["gold.card.dim_x.secret: danh mục ghi drop nhưng cột vẫn có trong bảng",
                      "silver.card.gone: có trong danh mục nhưng không có bảng",
                      "gold.card.dim_x.b: chưa có trong danh mục"]
    bad = [{**rows[0], "pii_level": "high"}, rows[0]]
    assert len(dc.validate(bad)) == 2          # mức lạ, dòng trùng
    # dòng thiếu cột, danh mục rỗng: báo lỗi rõ ràng thay vì TypeError, SQL sai cú pháp
    missing = [rows[0], {**rows[0], "column_name": None}]
    assert any("thiếu tầng, bảng hoặc cột" in i for i in dc.validate(missing))
    assert dc.coverage(missing, {("gold", "dim_x"): {"a"}}) == []
    assert dc.validate([]) == ["danh mục không có dòng nào"]
    with pytest.raises(ValueError):
        dc.load_sql([])


def test_load_sql_escapes_and_casts():
    sql = dc.load_sql([{"layer": "gold", "table_name": "t", "column_name": "c", "pii_level": "none",
                        "treatment": "keep", "note": "khách's note"}, {**dict.fromkeys(dc.COLUMNS, "x"), "note": None}])
    assert sql.startswith("CREATE OR REPLACE TABLE ops.pipeline.data_catalog AS")
    assert "'khách''s note'" in sql and "'x', NULL)" in sql
    assert "CAST(note AS varchar) AS note" in sql
