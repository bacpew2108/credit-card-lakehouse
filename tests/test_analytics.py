"""Truy vấn Q1–Q10 (sql/run_queries.py), cấu hình dashboard Superset (infra/superset/dashboards.py) và
các hàm thuần của bộ demo (sql/run_demo.py): phép so sánh kết quả hai engine, sự đầy đủ của bộ truy vấn,
tham chiếu giữa chart và dataset. Không cần stack chạy."""

import re
from decimal import Decimal

import pytest

import run_demo as demo
import run_queries as rq

QUERY_FILES = sorted(rq.QUERIES.glob("q*.sql"))
# Truy vấn không có tính toán độc lập: dữ liệu vận hành chỉ có trong ops
NO_INDEPENDENT = {"q10c_pipeline_runs"}


# ---------------------------------------------------------------- compare()

COLS = ["k", "n", "amount", "pct"]


def test_compare_khop():
    t = [("a", 10, Decimal("1.50"), 12.35)]
    d = [("a", 10, Decimal("1.50"), 12.35)]
    assert rq.compare(["k"], COLS, t, COLS, d) == []


def test_compare_so_nguyen_va_decimal_phai_bang_tuyet_doi():
    t = [("a", 10, Decimal("1.50"), 12.35)]
    assert rq.compare(["k"], COLS, t, COLS, [("a", 11, Decimal("1.50"), 12.35)])
    assert rq.compare(["k"], COLS, t, COLS, [("a", 10, Decimal("1.51"), 12.35)])


def test_compare_so_thuc_lech_mot_don_vi_cuoi_duoc_chap_nhan():
    t = [("a", 1, Decimal(0), 12.35), ("b", 1, Decimal(0), 0.5)]
    assert rq.compare(["k"], COLS, t, COLS, [("a", 1, Decimal(0), 12.36), ("b", 1, Decimal(0), 0.5)]) == []
    assert rq.compare(["k"], COLS, t, COLS, [("a", 1, Decimal(0), 12.37), ("b", 1, Decimal(0), 0.5)])


def test_compare_bao_dong_thieu_va_khac_cot():
    t = [("a", 1, Decimal(0), 1.0), ("b", 2, Decimal(0), 1.0)]
    issues = rq.compare(["k"], COLS, t, COLS, [("a", 1, Decimal(0), 1.0)])
    assert any("chỉ có ở trino" in i for i in issues)
    assert rq.compare(["k"], COLS, t, ["k", "n", "amount", "ratio"], t)


def test_compare_null():
    t = [("a", None, Decimal(0), None)]
    assert rq.compare(["k"], COLS, t, COLS, [("a", None, Decimal(0), None)]) == []
    assert rq.compare(["k"], COLS, t, COLS, [("a", 0, Decimal(0), None)])


# ---------------------------------------------------------------- bộ truy vấn

def test_du_10_cau_hoi():
    asked = {int(re.match(r"q(\d+)", f.stem).group(1)) for f in QUERY_FILES}
    assert asked == set(range(1, 11))


@pytest.mark.parametrize("f", QUERY_FILES, ids=lambda f: f.stem)
def test_truy_van_co_khoa_va_tinh_doc_lap(f):
    text = f.read_text()
    keys = rq.keys_of(text)
    assert keys and all(re.search(rf"\b{k}\b", text) for k in keys)
    assert "Dashboard D" in text, "ghi rõ truy vấn phục vụ dashboard nào"
    assert (rq.INDEPENDENT / f.name).exists() or f.stem in NO_INDEPENDENT


def test_truy_van_chi_doc_gold_ops():
    """Vai trò analyst chỉ đọc gold, ops: truy vấn không được nhắc tới bronze, silver."""
    for f in QUERY_FILES:
        assert not re.search(r"\b(bronze|silver)\.", f.read_text()), f.stem


# ---------------------------------------------------------------- dashboard

def test_dashboard_tham_chieu_hop_le():
    pytest.importorskip("yaml")
    import dashboards as sd

    charts = [c for *_, rows, _ in sd.DASHBOARDS for row in rows for c in row]
    uuids = [c["uuid"] for c in charts]
    assert len(uuids) == len(set(uuids)), "uuid chart trùng"
    by_uuid = {sd.uid(f"dataset:{n}"): spec for n, spec in sd.DATASETS.items()}
    for c in charts:
        spec = by_uuid[c["dataset_uuid"]]
        names = {m["metric_name"] for m in spec["metrics"]}
        p = c["params"]
        used = p.get("metrics") or ([p["metric"]] if p.get("metric") else [])
        # metric SQL có nhãn (heatmap) không tham chiếu tên metric của dataset
        used = [m for m in used if isinstance(m, str)]
        assert set(used) <= names, f"{c['slice_name']}: metric {set(used) - names} không có trong dataset"
    for name in sd.DATASETS:
        assert (rq.QUERIES / f"{name}.sql").exists()


def test_dashboard_cot_cua_chart_co_trong_truy_van():
    """Trục, nhóm, bộ lọc, cột bảng của mỗi chart là cột tính toán của dataset hoặc có trong SQL."""
    pytest.importorskip("yaml")
    import dashboards as sd

    by_uuid = {sd.uid(f"dataset:{n}"): n for n in sd.DATASETS}
    for *_, rows, _ in sd.DASHBOARDS:
        for c in (c for row in rows for c in row):
            name = by_uuid[c["dataset_uuid"]]
            sql_text = (rq.QUERIES / f"{name}.sql").read_text()
            calc = {col["column_name"] for col in sd.DATASETS[name].get("columns", [])}
            p = c["params"]
            groupby = p.get("groupby") or []
            used = [p.get("x_axis"), *([groupby] if isinstance(groupby, str) else groupby), *p.get("all_columns", []),
                    *[f["subject"] for f in p.get("adhoc_filters", [])]]
            for col in filter(None, used):
                assert col in calc or re.search(rf"\b{col}\b", sql_text), f"{c['slice_name']}: cột {col}"


def test_du_4_dashboard():
    pytest.importorskip("yaml")
    import dashboards as sd

    assert [k for k, *_ in sd.DASHBOARDS] == ["d1", "d2", "d3", "d4"]
    assert len({slug for _, _, slug, *_ in sd.DASHBOARDS}) == 4


def test_dashboard_vua_khung_16_9():
    """Mỗi hàng kín 12 cột, các ô trong hàng cao bằng nhau, cả trang không cao hơn khung 16:9."""
    pytest.importorskip("yaml")
    import dashboards as sd

    width, height = sd.SCREEN
    assert abs(width / height - 16 / 9) < 0.01
    for key, *_, rows, _ in sd.DASHBOARDS:
        for row in rows:
            cells = sd.cells(row)
            assert sum(cell[0]["_width"] for cell in cells) == 12, key
            assert len({sd.cell_height(cell) for cell in cells}) == 1, key
        assert sd.dashboard_height(rows) <= height, key


def test_menu_co_lien_ket_toi_3_dashboard_con_lai():
    pytest.importorskip("yaml")
    import dashboards as sd

    for key, _, slug, _, label in sd.DASHBOARDS:
        text = sd.banner(key)
        assert f"**{label}**" in text and f"/{slug}/" not in text
        assert all(f"/{other}/" in text for k, _, other, *_ in sd.DASHBOARDS if k != key)


def test_slicer_khong_chon_thi_giu_nguyen_truy_van():
    pytest.importorskip("yaml")
    jinja2 = pytest.importorskip("jinja2")
    import dashboards as sd

    def render(sql, **chosen):
        env = jinja2.Environment(keep_trailing_newline=True)
        env.filters["where_in"] = lambda values: "(" + ", ".join(repr(v) for v in values) + ")"
        return env.from_string(sql).render(filter_values=lambda col: chosen.get(col, []))

    marked = 0
    for name in sd.DATASETS:
        text = (sd.QUERIES / f"{name}.sql").read_text()
        out = sd.slicer_sql(text)
        assert render(out) == sd.SLICER_MARK.sub("", text), name
        for m in sd.SLICER_MARK.finditer(text):
            marked += 1
            assert f"AND {m[2]} IN (2015)" in render(out, **{m[1]: [2015]}), name
    assert marked


def test_slicer_tro_dung_cot_va_moi_chart_deu_loc_duoc():
    pytest.importorskip("yaml")
    import dashboards as sd

    ids = {i: k for k, i in sd.CHART_IDS.items()}
    for key, _, _, rows, _ in sd.DASHBOARDS:
        charts = {c["_key"] for row in rows for c in row}
        filtered = set()
        for f, (col, _, dataset, _) in zip(sd.slicers(key, rows), sd.SLICERS[key], strict=True):
            assert dataset in sd.DATASETS and col in sd.slicer_columns(dataset), (key, col)
            applied = charts - {ids[i] for i in f["scope"]["excluded"]}
            assert applied, f"{key}: slicer {col} không tác động tới chart nào"
            filtered |= applied
        assert filtered == charts, (key, charts - filtered)


def test_bieu_do_duong_khong_co_cham():
    pytest.importorskip("yaml")
    import dashboards as sd

    lines = [c for *_, rows, _ in sd.DASHBOARDS for row in rows for c in row if c["viz_type"].endswith("_line")]
    assert lines and all(c["params"]["markerEnabled"] is False for c in lines)


# ---------------------------------------------------------------- demo

def test_demo_ts_range_qua_nam():
    assert demo.ts_range("2019-12", "2019-12") == ("transaction_ts >= TIMESTAMP '2019-12-01 00:00:00' "
                                                   "AND transaction_ts < TIMESTAMP '2020-01-01 00:00:00'")
    assert "TIMESTAMP_NTZ '2018-01-01" in demo.ts_range("2018-01", "2018-12", ntz=True)


def test_demo_meta_va_so_fingerprint():
    assert demo.meta("gold.card.fact_transaction", "files") == 'gold.card."fact_transaction$files"'
    before = {"t": {"2018-01": (1, 2, "ab"), "2018-02": (3, 4, "cd")}}
    assert demo.compare_fingerprints(before, before, ["2018-01", "2018-02"]) == ([("t", "2/2")], True)
    changed = {"t": {"2018-01": (1, 2, "ab"), "2018-02": (3, 4, "ff")}}
    assert demo.compare_fingerprints(before, changed, ["2018-01", "2018-02"]) == ([("t", "1/2")], False)
    # tháng không có ở trước (chưa nạp) không tính là trùng
    assert not demo.compare_fingerprints({"t": {}}, {"t": {}}, ["2018-01"])[1]


def test_demo_du_8_kich_ban():
    assert sorted(demo.SCENARIOS) == list(range(1, 9))


def test_bundle_du_thanh_phan():
    pytest.importorskip("yaml")
    import dashboards as sd

    contents = sd.bundle()
    assert "metadata.yaml" in contents
    assert sum(k.startswith("datasets/") for k in contents) == len(sd.DATASETS)
    assert sum(k.startswith("dashboards/") for k in contents) == len(sd.DASHBOARDS)
