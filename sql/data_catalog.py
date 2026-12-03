"""Danh mục dữ liệu cá nhân ops.pipeline.data_catalog (mục 7 Design Doc), nạp từ docs/data_catalog.csv.

    python sql/data_catalog.py load     # đối chiếu rồi nạp CSV vào ops.pipeline.data_catalog qua Trino
    python sql/data_catalog.py check    # chỉ đối chiếu CSV với cột thật của các bảng (không ghi gì)

Mỗi dòng là một cột: tầng, bảng, cột, mức dữ liệu cá nhân (direct: định danh trực tiếp, indirect: gián
tiếp, none: không) và cách xử lý (keep: giữ nguyên, mask: che, tokenize: token hóa, drop: loại bỏ).

Đối chiếu với information_schema của các catalog bronze, silver, gold (namespace card):
- mọi cột nghiệp vụ của mọi bảng Silver, Gold phải có trong danh mục (bỏ _batch_id, _updated_at);
- cột drop, tokenize không được có trong bảng (đã bị loại hoặc thay thế ở tầng đó), cột còn lại phải có.
Có chỗ lệch thì không nạp và thoát với mã lỗi. Bảng chỉ ghi qua Trino bằng user engineer (nhóm engineer
ghi được catalog ops, infra/trino/rules.json); CREATE OR REPLACE TABLE … AS thay cả bảng trong một commit.
"""

import argparse
import csv
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
CATALOG_CSV = REPO / "docs" / "data_catalog.csv"
TABLE = "ops.pipeline.data_catalog"
COLUMNS = ["layer", "table_name", "column_name", "pii_level", "treatment", "note"]
PII_LEVELS = {"direct", "indirect", "none"}
TREATMENTS = {"keep", "mask", "tokenize", "drop"}
ABSENT = {"drop", "tokenize"}                       # cột không còn ở bảng của tầng đó
FULL_COVERAGE = {"silver", "gold"}                  # tầng phải khai báo đủ mọi cột
TECHNICAL = {"_batch_id", "_updated_at"}


def read_catalog(path=CATALOG_CSV):
    with Path(path).open(encoding="utf-8", newline="") as f:
        return [{c: (r[c] or None) for c in COLUMNS} for r in csv.DictReader(f)]


def validate(rows):
    """Có ít nhất một dòng, giá trị hợp lệ và không trùng (tầng, bảng, cột) → danh sách lỗi."""
    issues, seen = ([] if rows else ["danh mục không có dòng nào"]), set()
    for r in rows:
        key = (r["layer"], r["table_name"], r["column_name"])
        if None in key:
            issues.append(f"thiếu tầng, bảng hoặc cột: {r}")
        if key in seen:
            issues.append(f"trùng {'.'.join(map(str, key))}")
        seen.add(key)
        if r["pii_level"] not in PII_LEVELS:
            issues.append(f"{'.'.join(map(str, key))}: pii_level {r['pii_level']!r} không thuộc {sorted(PII_LEVELS)}")
        if r["treatment"] not in TREATMENTS:
            issues.append(f"{'.'.join(map(str, key))}: treatment {r['treatment']!r} không thuộc {sorted(TREATMENTS)}")
    return issues


def coverage(rows, actual):
    """rows: dòng của danh mục; actual: {(tầng, bảng): {cột}} của các bảng đang có → danh sách lỗi."""
    issues = []
    listed = {}
    for r in rows:
        if None in (r["layer"], r["table_name"], r["column_name"]):
            continue                                 # validate() đã báo
        listed.setdefault((r["layer"], r["table_name"]), {})[r["column_name"]] = r["treatment"]
    for (layer, table), cols in sorted(listed.items()):
        if (layer, table) not in actual:
            issues.append(f"{layer}.card.{table}: có trong danh mục nhưng không có bảng")
            continue
        for col, treatment in sorted(cols.items()):
            present = col in actual[layer, table]
            if treatment in ABSENT and present:
                issues.append(f"{layer}.card.{table}.{col}: danh mục ghi {treatment} nhưng cột vẫn có trong bảng")
            elif treatment not in ABSENT and not present:
                issues.append(f"{layer}.card.{table}.{col}: có trong danh mục nhưng không có trong bảng")
    for (layer, table), cols in sorted(actual.items()):
        if layer in FULL_COVERAGE:
            for col in sorted(cols - TECHNICAL - set(listed.get((layer, table), {}))):
                issues.append(f"{layer}.card.{table}.{col}: chưa có trong danh mục")
    return issues


def actual_columns(conn):
    """{(tầng, bảng): {cột}} của mọi bảng trong namespace card của bronze, silver, gold."""
    out = {}
    for layer in ("bronze", "silver", "gold"):
        cur = conn.cursor()
        cur.execute(f"SELECT table_name, column_name FROM {layer}.information_schema.columns "
                    "WHERE table_schema = 'card'")
        for table, col in cur.fetchall():
            out.setdefault((layer, table), set()).add(col)
    return out


def sql_literal(v):
    return "NULL" if v is None else "'" + v.replace("'", "''") + "'"


def load_sql(rows):
    if not rows:
        raise ValueError("danh mục không có dòng nào")
    values = ",\n    ".join("(" + ", ".join(sql_literal(r[c]) for c in COLUMNS) + ")" for r in rows)
    # CAST: VALUES cho kiểu varchar(n), bảng Iceberg dùng varchar
    select = ", ".join(f"CAST({c} AS varchar) AS {c}" for c in COLUMNS)
    return (f"CREATE OR REPLACE TABLE {TABLE} AS\nSELECT {select}\n"
            f"FROM (VALUES\n    {values}\n) AS t ({', '.join(COLUMNS)})")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["load", "check"])
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=8082)
    args = ap.parse_args()

    import trino
    conn = trino.dbapi.connect(host=args.host, port=args.port, user="engineer", http_scheme="http")
    rows = read_catalog()
    # Đối chiếu với bảng chỉ khi bản thân danh mục hợp lệ (coverage cần khóa đủ, không trùng)
    issues = validate(rows) or coverage(rows, actual_columns(conn))
    for msg in issues:
        print(f"  {msg}")
    if issues:
        print(f"[catalog] {len(issues)} chỗ lệch giữa {CATALOG_CSV.relative_to(REPO)} và các bảng, không nạp")
        return 1
    by_level = {lvl: sum(r["pii_level"] == lvl for r in rows) for lvl in sorted(PII_LEVELS)}
    print(f"[catalog] {len(rows)} cột khớp với các bảng Bronze, Silver, Gold; theo mức: {by_level}")
    if args.cmd == "load":
        cur = conn.cursor()
        cur.execute(load_sql(rows))
        cur.fetchall()
        cur.execute(f"SELECT count(*) FROM {TABLE}")
        print(f"[catalog] đã nạp {cur.fetchone()[0]} dòng vào {TABLE}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
