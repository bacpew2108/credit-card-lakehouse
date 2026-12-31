"""Tạo kết nối Trino, dataset, chart và dashboard D1–D4 của Superset từ code (make dashboards).

    docker compose exec -T superset python /app/lakehouse/dashboards.py          # import
    docker compose exec -T superset python /app/lakehouse/dashboards.py check    # chạy thử truy vấn mọi chart
    docker compose exec -T superset python /app/lakehouse/dashboards.py load     # đo thời gian tải từng dashboard
    docker compose exec -T superset python /app/lakehouse/dashboards.py load 5 cached   # như trên, lượt đo dùng cache

Mỗi dataset là một truy vấn trong sql/queries (dataset ảo, SQL lấy nguyên từ file), nên dashboard hiển
thị đúng kết quả đã được đối chiếu bằng `make verify-queries`. Chú thích /*[cột] biểu thức*/ trong truy vấn
là chỗ gắn điều kiện của slicer (slicer_sql); khi không chọn gì, truy vấn chạy đúng như trong file. Mọi đối tượng có uuid cố định (uuid5
theo tên), import bằng ImportAssetsCommand với chế độ ghi đè: chạy lại thì cập nhật tại chỗ, không tạo
bản sao. Sau khi import, cột của từng dataset được lấy lại từ Trino (fetch_metadata), nên Gold phải có
dữ liệu trước khi chạy.

Superset kết nối Trino bằng user TRINO_USER (mặc định superset), thuộc nhóm analyst: chỉ đọc catalog
gold, ops (infra/trino/rules.json).
"""

import json
import os
import re
import statistics
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import yaml

HERE = Path(__file__).resolve().parent
# Trong container: thư mục mount ở LAKEHOUSE_QUERIES; trên host (pytest): sql/queries của repo
QUERIES = Path(os.environ.get("LAKEHOUSE_QUERIES", HERE.parent.parent / "sql" / "queries"))
NS = uuid.UUID("6f1c9a52-2d0e-4b8a-9c39-4f6f3c1d7a10")
VERSION = "1.0.0"


def uid(name):
    return str(uuid.uuid5(NS, name))


DATABASE = {
    "database_name": "Lakehouse (Trino)",
    "sqlalchemy_uri": f"trino://{os.environ.get('TRINO_USER', 'superset')}@trino:8080/gold",
    "cache_timeout": None,
    "expose_in_sqllab": True,
    "allow_run_async": False,
    "allow_ctas": False,
    "allow_cvas": False,
    "allow_dml": False,
    "allow_csv_upload": False,
    "extra": {"allows_virtual_table_explore": True},
    "uuid": uid("database"),
    "version": VERSION,
}


# ---------------------------------------------------------------- dataset

def metric(name, label, expression, fmt=",.0f"):
    return {"metric_name": name, "verbose_name": label, "expression": expression, "d3format": fmt,
            "metric_type": None, "description": None, "warning_text": None, "extra": {}}


def calc(name, expression, label=None, col_type="VARCHAR"):
    """Cột tính toán của dataset (nhãn để sắp xếp, nhãn hiển thị); kiểu DATE là cột thời gian."""
    return {"column_name": name, "verbose_name": label, "expression": expression, "type": col_type,
            "is_dttm": col_type == "DATE", "is_active": True, "groupby": True, "filterable": True, "extra": {}}


SUM_TXN = metric("sum_txn", "Số giao dịch", "SUM(txn_count)")
SUM_AMOUNT = metric("sum_amount", "Tổng giá trị (USD)", "SUM(total_amount)")
AVG_AMOUNT = metric("avg_amount", "Giá trị TB mỗi giao dịch (USD)",
                    "CAST(SUM(total_amount) AS double) / SUM(txn_count)", ",.2f")
YEAR_LABEL = calc("year_label", "CAST(year AS varchar)", "Năm")
SEGMENT_LABEL = """CASE segment
    WHEN '< 18' THEN '0–17' WHEN '< 30k' THEN '0–30k'
    WHEN 'Poor (< 580)' THEN '300–579' WHEN 'Fair (580–669)' THEN '580–669'
    WHEN 'Good (670–739)' THEN '670–739' WHEN 'Very Good (740–799)' THEN '740–799'
    WHEN 'Exceptional (≥ 800)' THEN '800–850' ELSE segment END"""


def max_of(col, label, fmt=",.2f"):
    """Truy vấn đã tính sẵn tỷ lệ, mỗi nhóm một dòng: metric chỉ lấy lại giá trị đó."""
    return metric(f"max_{col}", label, f"MAX({col})", fmt)


DATASETS = {
    "q01a_monthly_trend": {"main_dttm_col": "month", "slicers": ["year", "quarter"], "columns": [
        calc("quarter", "'Quý ' || CAST(quarter(month) AS varchar)", "Quý")], "metrics": [
        SUM_TXN, SUM_AMOUNT, AVG_AMOUNT, metric("month_count", "Số tháng", "COUNT(*)"),
        max_of("avg_amount", "Giá trị TB mỗi giao dịch (USD)")]},
    "q01b_seasonality": {"metrics": [max_of("avg_index", "Chỉ số mùa vụ TB", ".3f")],
                         "columns": [calc("month_label", "lpad(CAST(month_of_year AS varchar), 2, '0')", "Tháng")]},
    "q02_channel_mix": {"slicers": ["year"], "metrics": [SUM_TXN], "columns": [YEAR_LABEL]},
    "q03_hour_weekday": {"metrics": [SUM_TXN, SUM_AMOUNT], "columns": [
        # thêm (thứ tự ngày) ký tự không hiển thị U+200B ở đầu để thứ tự chữ trùng thứ tự ngày
        calc("day_label", "rpad('', day_of_week, chr(8203)) || day_name", "Ngày trong tuần"),
        calc("hour_label", "lpad(CAST(txn_hour AS varchar), 2, '0') || 'h'", "Giờ")]},
    "q04a_mcc_group": {"slicers": ["mcc_group"], "metrics": [SUM_TXN, SUM_AMOUNT, AVG_AMOUNT, max_of("pct_amount", "Tỷ trọng giá trị (%)")]},
    "q04b_top_mcc": {"metrics": [SUM_AMOUNT]},
    "q05a_state": {"slicers": ["merchant_state"], "metrics": [SUM_TXN, SUM_AMOUNT],
                   "columns": [calc("iso_code", "'US-' || merchant_state", "Bang")]},
    "q05b_top_city": {"metrics": [SUM_TXN, metric("sum_txn_k", "Số giao dịch (nghìn)", "SUM(txn_count) / 1000.0")],
                      "columns": [calc("city_label", "merchant_city || ', ' || merchant_state", "Thành phố")]},
    "q05c_online_foreign": {"slicers": ["year"], "metrics": [max_of("pct_online", "Online (%)"),
                                        max_of("pct_foreign", "Nước ngoài (%)", ",.3f")],
                            "columns": [YEAR_LABEL]},
    "q06a_error_rate": {"metrics": [max_of("pct_error", "Tỷ lệ lỗi (%)", ",.3f"),
                                    metric("sum_error", "Số giao dịch lỗi", "SUM(error_count)")]},
    "q06b_refund_by_group": {"slicers": ["mcc_group"], "metrics": [max_of("pct_refund", "Tỷ lệ hoàn tiền (%)")]},
    # Nhãn nhóm của mart ('< 18', 'Poor (< 580)'…) xếp theo bảng mã không đúng thứ tự: segment_label
    # đổi sang nhãn bắt đầu bằng khoảng giá trị để thứ tự chữ trùng thứ tự nhóm
    "q07_segment_spend": {"metrics": [
        metric("avg_spend", "Chi tiêu TB mỗi khách mỗi tháng (USD)",
               "CAST(SUM(total_amount) AS double) / SUM(customer_months)", ",.2f"),
        metric("sum_customer_months", "Số khách-tháng", "SUM(customer_months)")],
        "columns": [calc("segment_label", SEGMENT_LABEL, "Nhóm")]},
    "q08_card_brand_type": {"slicers": ["card_brand", "card_type"], "metrics": [
        SUM_TXN, SUM_AMOUNT, metric("sum_cards", "Số thẻ có giao dịch", "SUM(active_cards)"),
        metric("pct_credit_amount", "Tỷ trọng giá trị của thẻ Credit (%)",
               "100 * CAST(SUM(CASE WHEN card_type = 'Credit' THEN total_amount ELSE 0 END) AS double)"
               " / SUM(total_amount)", ".2f")]},
    "q09_utilization": {"metrics": [max_of("pct_card_months", "Tỷ lệ thẻ-tháng (%)"),
                                    metric("pct_over_limit", "Thẻ-tháng vượt hạn mức (%)",
                                           "MAX(CASE WHEN bucket_order = 6 THEN pct_card_months END)", ".2f")],
                        # '< 10%' xếp sau các nhãn bắt đầu bằng chữ số: đổi sang '0–10' để thứ tự chữ trùng thứ tự nhóm
                        "columns": [calc("bucket_label", "CASE bucket WHEN '< 10%' THEN '0–10' ELSE replace(bucket, '%', '') END",
                                         "Mức sử dụng hạn mức (%)")]},
    "q10a_batches": {"main_dttm_col": "batch_month", "slicers": ["year"], "metrics": [
        metric("batch_count", "Số batch tháng", "COUNT(*)"),
        metric("sum_ingested", "Số dòng nạp vào Bronze", "SUM(ingested_rows)"),
        metric("sum_quarantine", "Số bản ghi bị cách ly", "SUM(quarantine_rows)"),
        metric("sum_warn", "Số rule WARN", "SUM(dq_warn)"),
        metric("block_batches", "Số batch có rule BLOCK", "SUM(CASE WHEN dq_block > 0 THEN 1 ELSE 0 END)")],
        "columns": [calc("batch_month", "CAST(date_parse(batch_id || '-01', '%Y-%m-%d') AS date)", "Tháng",
                         "DATE"),
                    calc("year", "CAST(substr(batch_id, 1, 4) AS integer)", "Năm", "INTEGER")]},
    "q10b_rule_violations": {"slicers": ["severity"], "metrics": [metric("sum_violations", "Số vi phạm", "SUM(violations)")]},
    "q10c_pipeline_runs": {"slicers": ["dag_id"], "metrics": [metric("sum_runs", "Số lần chạy", "SUM(runs)"),
                                       max_of("avg_seconds", "Thời gian TB mỗi lần chạy (giây)", ",.0f")],
                           "columns": [calc("run_label", "dag_id || ' (' || status || ')'", "DAG (kết quả)")]},
}


SLICER_MARK = re.compile(r"/\*\[(\w+)\] (.+?)\*/")


def slicer_sql(sql_text):
    """Đổi mỗi chú thích /*[cột] biểu thức*/ thành điều kiện Jinja: slicer của cột có chọn giá trị thì thêm
    AND biểu thức IN (…), không chọn thì không thêm gì. where_in tự đặt nháy và thoát ký tự cho giá trị."""
    return SLICER_MARK.sub(lambda m: f"{{% if filter_values('{m[1]}') %}} AND {m[2]} IN "
                                     f"{{{{ filter_values('{m[1]}') | where_in }}}}{{% endif %}}", sql_text)


def slicer_columns(name):
    """Các slicer có tác dụng với dataset: có điểm gắn trong truy vấn, hoặc cột nằm trong kết quả (Superset tự lọc)."""
    marks = {m[1] for m in SLICER_MARK.finditer((QUERIES / f"{name}.sql").read_text())}
    return marks | set(DATASETS[name].get("slicers", []))


def dataset_config(name, spec):
    sql_text = (QUERIES / f"{name}.sql").read_text()
    first = sql_text.splitlines()[0].lstrip("- ").strip()
    return {
        "table_name": name,
        "main_dttm_col": spec.get("main_dttm_col"),
        "description": first,
        "default_endpoint": None,
        "offset": 0,
        "cache_timeout": None,
        "catalog": "gold",
        "schema": "card",
        "sql": slicer_sql(sql_text),
        "params": None,
        "template_params": None,
        "filter_select_enabled": True,
        "fetch_values_predicate": None,
        "extra": None,
        "normalize_columns": False,
        "always_filter_main_dttm": False,
        "uuid": uid(f"dataset:{name}"),
        "metrics": spec.get("metrics", []),
        "columns": spec.get("columns", []),
        "version": VERSION,
        "database_uuid": DATABASE["uuid"],
    }


# ---------------------------------------------------------------- chart

COLOR_SCHEME = "lakehouse"           # bộ màu khai báo trong superset_config.py

# Không đặt tên trục (đơn vị đã có trong tiêu đề chart), nên bỏ phần lề Superset chừa sẵn cho tên trục
NO_AXIS_TITLE = {"x_axis_title_margin": 0, "y_axis_title_margin": 0, "y_axis_title_position": "Left"}

NO_FILTER = {"time_range": "No filter", "adhoc_filters": []}


def where(col, value):
    """Bộ lọc đơn giản col = value của một chart (VD Q7: chỉ một loại phân khúc)."""
    return {"clause": "WHERE", "expressionType": "SIMPLE", "subject": col, "operator": "==",
            "comparator": value, "filterOptionName": f"filter_{col}_{value}"}


def chart(key, title, dataset, viz_type, params, description=None, filters=()):
    p = {"viz_type": viz_type, **NO_FILTER, **params}
    p["adhoc_filters"] = p["adhoc_filters"] + list(filters)
    return {"slice_name": title, "description": description, "viz_type": viz_type, "params": p,
            "query_context": None, "cache_timeout": None, "uuid": uid(f"chart:{key}"), "version": VERSION,
            "dataset_uuid": uid(f"dataset:{dataset}"), "_key": key}


def big_number(key, title, dataset, m, fmt="SMART_NUMBER", filters=()):
    """Đơn vị ghi trong tiêu đề: ô số tổng thấp, không đủ chỗ cho dòng chú thích dưới con số."""
    return chart(key, title, dataset, "big_number_total",
                 {"metric": m, "subheader": "", "header_font_size": 0.6, "subheader_font_size": 0.125,
                  "y_axis_format": fmt}, filters=filters)


def temporal_axis(x):
    """Trục thời gian theo tháng, nhãn dạng tháng/năm."""
    return {"time_grain_sqla": "P1M", "x_axis_time_format": "%m/%Y",
            "adhoc_filters": [{"clause": "WHERE", "comparator": "No filter", "expressionType": "SIMPLE",
                               "operator": "TEMPORAL_RANGE", "subject": x}]}


def line(key, title, dataset, x, metrics, fmt="SMART_NUMBER", temporal=False, **extra):
    params = {"x_axis": x, "metrics": metrics, "groupby": [], "row_limit": 10000, "show_legend": len(metrics) > 1,
              "legendOrientation": "top", "rich_tooltip": True, "y_axis_format": fmt, "markerEnabled": False,
              "color_scheme": COLOR_SCHEME,
              "x_axis_sort_asc": True, "truncateYAxis": False, **NO_AXIS_TITLE, **extra}
    if temporal:
        params.update(temporal_axis(x))
    return chart(key, title, dataset, "echarts_timeseries_line", params)


def bar(key, title, dataset, x, metrics, groupby=(), fmt="SMART_NUMBER", horizontal=False, stack=False,
        percent=False, sort_by_value=False, temporal=False, filters=(), **extra):
    params = {"x_axis": x, "metrics": metrics, "groupby": list(groupby), "row_limit": 10000,
              "orientation": "horizontal" if horizontal else "vertical", "show_legend": False,  # chú giải vẽ ở hàng tiêu đề (LEGENDS)
              "rich_tooltip": True, "y_axis_format": fmt,
              "show_value": not groupby, "stack": "Stack" if stack else None, "truncateYAxis": False,
              "color_scheme": COLOR_SCHEME, "xAxisLabelInterval": "0",  # hiện nhãn của mọi cột, không để ECharts tự lược bớt
              **NO_AXIS_TITLE, **extra}
    if temporal:
        params.update({**temporal_axis(x), "show_value": False, "xAxisLabelInterval": "auto"})
    if percent:
        params.update({"contributionMode": "row", "y_axis_format": ".0%"})
    if sort_by_value:
        params.update({"x_axis_sort": metrics[0], "x_axis_sort_asc": horizontal})
    else:
        params.update({"x_axis_sort_asc": True})
    return chart(key, title, dataset, "echarts_timeseries_bar", params, filters=filters)


def labeled(dataset, name):
    """Metric của dataset dưới dạng metric SQL có nhãn: heatmap hiện tên metric (sum_txn) ở chú giải,
    không dùng verbose_name của dataset."""
    m = next(m for m in DATASETS[dataset]["metrics"] if m["metric_name"] == name)
    return {"expressionType": "SQL", "sqlExpression": m["expression"], "label": m["verbose_name"],
            "hasCustomLabel": True, "optionName": f"metric_{name}"}


def heatmap(key, title, dataset, x, y, m, fmt="SMART_NUMBER", y_sort="alpha_asc", values=False,
            colors="lakehouse_navy"):
    """y_sort: trục y của ECharts vẽ phần tử đầu ở dưới cùng, nên alpha_desc đặt nhãn nhỏ nhất lên trên."""
    return chart(key, title, dataset, "heatmap_v2",
                 {"x_axis": x, "groupby": y, "metric": labeled(dataset, m), "row_limit": 10000,
                  "sort_x_axis": "alpha_asc", "sort_y_axis": y_sort, "normalize_across": "heatmap",
                  "linear_color_scheme": colors,
                  "show_legend": not values, "show_percentage": False, "show_values": values, "y_axis_format": fmt,
                  "bottom_margin": 40 if values else "auto", "value_bounds": [None, None],
                  "xscale_interval": -1, "yscale_interval": -1})


def table(key, title, dataset, columns, order_by, ascending=False):
    """columns: [(cột, tiêu đề, định dạng số hoặc None)]."""
    config = {c: {"customColumnName": label, **({"d3NumberFormat": fmt} if fmt else {})} for c, label, fmt in columns}
    return chart(key, title, dataset, "table",
                 {"query_mode": "raw", "all_columns": [c for c, _, _ in columns],
                  "order_by_cols": [f'["{order_by}", {str(ascending).lower()}]'], "row_limit": 200,
                  "server_pagination": False,
                  "include_search": False, "show_cell_bars": False, "table_timestamp_format": "smart_date",
                  "percent_metrics": [], "metrics": [], "groupby": [], "column_config": config})


def us_map(key, title, dataset, entity, m):
    """Bản đồ các bang của Mỹ, tô đậm theo m; entity là mã ISO 3166-2 (US-CA)."""
    return chart(key, title, dataset, "country_map",
                 {"select_country": "usa", "entity": entity, "metric": m, "number_format": ",d",
                  "linear_color_scheme": "lakehouse_navy"})


# ---------------------------------------------------------------- bố cục

# Mỗi dashboard nằm gọn trong một khung 16:9 (SCREEN), không phải cuộn. Lưới của Superset có 12 cột co giãn theo
# bề rộng, còn chiều cao là số đơn vị 8 px cố định, nên bố cục tính theo khung nhỏ nhất cần vừa: 1512 × 850.
SCREEN = (1512, 850)
GRID_UNIT, GRID_GAP = 8, 16         # px
BANNER, SLICER_BAR = 64, 48         # px: thanh tiêu đề kèm menu, thanh slicer; cả hai nằm ngoài lưới
KPI = 11                            # chiều cao hàng số tổng (đơn vị lưới)


def at(width, height, c, column=None):
    """Đặt chart c vào ô rộng width cột, cao height đơn vị. Các chart liền nhau cùng column xếp chồng trong một cột."""
    return c | {"_width": width, "_height": height, "_column": column}


def kpis(*charts):
    return [at(12 // len(charts), KPI, c) for c in charts]


def cells(row):
    """Các ô theo chiều ngang của một hàng: mỗi ô là danh sách chart xếp chồng (thường chỉ có một)."""
    out = []
    for c in row:
        if c["_column"] and out and out[-1][-1]["_column"] == c["_column"]:
            out[-1].append(c)
        else:
            out.append([c])
    return out


def cell_height(cell):
    """Chiều cao một ô (px), gồm khoảng cách giữa các chart xếp chồng."""
    return sum(c["_height"] * GRID_UNIT for c in cell) + GRID_GAP * (len(cell) - 1)


def dashboard_height(rows):
    """Chiều cao cả trang (px): thanh tiêu đề, thanh slicer và các hàng, kể cả khoảng cách."""
    return BANNER + SLICER_BAR + GRID_GAP + sum(max(map(cell_height, cells(row))) + GRID_GAP for row in rows)


# ---------------------------------------------------------------- dashboard D1, D2

D1_CHARTS = [
    kpis(big_number("d1_txn", "Tổng số giao dịch", "q01a_monthly_trend", "sum_txn", ",d"),
         big_number("d1_amount", "Tổng giá trị (USD)", "q01a_monthly_trend", "sum_amount", ",.0f"),
         big_number("d1_avg", "Giá trị trung bình mỗi giao dịch (USD)", "q01a_monthly_trend", "avg_amount", ",.2f"),
         big_number("d1_months", "Số tháng dữ liệu", "q01a_monthly_trend", "month_count", ",d")),
    [at(4, 36, line("d1_amount_month", "Q1. Tổng giá trị giao dịch theo tháng (USD)", "q01a_monthly_trend", "month",
                    ["sum_amount"], temporal=True, truncateYAxis=True)),
     at(4, 36, line("d1_txn_month", "Q1. Số giao dịch theo tháng", "q01a_monthly_trend", "month", ["sum_txn"],
                    temporal=True, truncateYAxis=True)),
     at(4, 36, bar("d1_season", "Q1. Chỉ số mùa vụ theo tháng (1 = trung bình năm)", "q01b_seasonality",
                   "month_label", ["max_avg_index"], fmt=".2f", y_axis_bounds=[0.8, 1.1]))],
    [at(4, 36, bar("d1_channel", "Q2. Cơ cấu kênh theo năm (%)", "q02_channel_mix",
                   "year_label", ["sum_txn"], groupby=["channel"], stack=True, percent=True)),
     at(8, 36, heatmap("d1_hour_weekday", "Q3. Số giao dịch theo giờ trong ngày × ngày trong tuần",
                       "q03_hour_weekday", "hour_label", "day_label", "sum_txn", y_sort="alpha_desc"))],
]

D2_CHARTS = [
    [at(3, 37, bar("d2_group_share", "Q4. Tỷ trọng giá trị theo nhóm ngành (%)", "q04a_mcc_group", "mcc_group",
                   ["max_pct_amount"], fmt=",.1~f", horizontal=True, sort_by_value=True,
                   y_axis_bounds=[0, 30])),
     at(3, 37, bar("d2_group_avg", "Q4. Giá trị TB mỗi giao dịch (USD)", "q04a_mcc_group", "mcc_group",
                   ["avg_amount"], fmt=",.1~f", horizontal=True, sort_by_value=True)),
     at(3, 37, bar("d2_refund", "Q6. Tỷ lệ hoàn tiền theo nhóm ngành (%)", "q06b_refund_by_group", "mcc_group",
                   ["max_pct_refund"], fmt=",.1~f", horizontal=True, sort_by_value=True)),
     at(3, 37, heatmap("d2_error_rate", "Q6. Tỷ lệ lỗi theo loại lỗi × kênh (%)", "q06a_error_rate", "channel",
                       "error_type", "max_pct_error", fmt=".2f", values=True, colors="lakehouse_cam"))],
    [at(4, 49, table("d2_top_mcc", "Q4. 15 ngành hàng (MCC) có tổng giá trị lớn nhất", "q04b_top_mcc",
                     [("mcc_code", "MCC", None), ("description", "Ngành hàng", None),
                      ("txn_count", "Số GD", ",d"), ("total_amount", "Giá trị (USD)", ",.0f"),
                      ("pct_amount", "%", ".2f"), ("avg_amount", "TB (USD)", ",.2f")],
                     "total_amount")),
     at(3, 49, us_map("d2_state", "Q5. Số giao dịch trong nước theo bang", "q05a_state", "iso_code", "sum_txn")),
     at(3, 49, bar("d2_top_city", "Q5. 20 thành phố nhiều giao dịch nhất (nghìn)", "q05b_top_city", "city_label",
                   ["sum_txn_k"], fmt=",.0f", horizontal=True, sort_by_value=True)),
     at(2, 23, bar("d2_online", "Q5. Tỷ lệ online (%)", "q05c_online_foreign", "year_label",
                    ["max_pct_online"], fmt=".0f", show_value=False, xAxisLabelInterval="auto",
                   y_axis_bounds=[0, 15]), column="geo"),
     at(2, 24, bar("d2_foreign", "Q5. Tỷ lệ nước ngoài (%)", "q05c_online_foreign", "year_label",
                    ["max_pct_foreign"], fmt=".1f", show_value=False, xAxisLabelInterval="auto"), column="geo")],
]

# ---------------------------------------------------------------- dashboard D3, D4

AGE, INCOME, SCORE = (where("segment_type", t) for t in ("age_band", "income_band", "credit_score_band"))

D3_CHARTS = [
    kpis(big_number("d3_spend", "Chi tiêu TB mỗi khách mỗi tháng (USD)", "q07_segment_spend", "avg_spend", ",.2f",
                    filters=[AGE]),
         big_number("d3_cards", "Số thẻ có giao dịch", "q08_card_brand_type", "sum_cards", ",d"),
         big_number("d3_credit", "Tỷ trọng giá trị của thẻ Credit (%)", "q08_card_brand_type", "pct_credit_amount",
                    ".2f"),
         big_number("d3_over_limit", "Thẻ-tháng vượt hạn mức (% của thẻ Credit)", "q09_utilization",
                    "pct_over_limit", ".2f")),
    [at(3, 36, bar("d3_age", "Q7. Chi tiêu khách-tháng theo tuổi (USD)", "q07_segment_spend", "segment_label",
                   ["avg_spend"], fmt=",.0f", filters=[AGE])),
     at(3, 36, bar("d3_income", "Q7. … theo thu nhập năm (USD)", "q07_segment_spend", "segment_label",
                   ["avg_spend"], fmt=",.0f", filters=[INCOME])),
     at(3, 36, bar("d3_score", "Q7. … theo điểm tín dụng (USD)", "q07_segment_spend", "segment_label",
                   ["avg_spend"], fmt=",.0f", filters=[SCORE])),
     at(3, 36, bar("d3_util", "Q9. Tỷ lệ thẻ-tháng theo mức dùng (%)", "q09_utilization", "bucket_label",
                   ["max_pct_card_months"], fmt=",.2~f"))],
    [at(3, 36, bar("d3_brand_amount", "Q8. Giá trị (USD)", "q08_card_brand_type",
                   "card_brand", ["sum_amount"], groupby=["card_type"], stack=True)),
     at(3, 36, bar("d3_brand_txn", "Q8. Số giao dịch", "q08_card_brand_type", "card_brand",
                   ["sum_txn"], groupby=["card_type"], stack=True)),
     at(4, 36, table("d3_brand_table", "Q8. Đóng góp của từng thương hiệu và loại thẻ", "q08_card_brand_type",
                     [("card_brand", "Thương hiệu", None), ("card_type", "Loại thẻ", None),
                      ("active_cards", "Số thẻ", ",d"), ("txn_count", "Số giao dịch", ",d"),
                      ("pct_txn", "% số GD", ".2f"), ("total_amount", "Giá trị (USD)", ",.0f"),
                      ("pct_amount", "% giá trị", ".2f")],
                     "total_amount")),
     at(2, 36, table("d3_util_table", "Q9. Chi tiết hạn mức", "q09_utilization",
                     [("bucket_label", "Mức (%)", None), ("card_months", "Thẻ-tháng", ",d"),
                      ("avg_util_pct", "TB (%)", ".2f")],
                     # mức sử dụng TB tăng theo nhóm: sắp theo cột hiển thị (bảng raw chỉ sắp được theo cột có
                     # trong bảng)
                     "avg_util_pct", ascending=True))],
]

D4_CHARTS = [
    kpis(big_number("d4_batches", "Batch tháng đã nạp", "q10a_batches", "batch_count", ",d"),
         big_number("d4_ingested", "Số giao dịch nạp vào Bronze", "q10a_batches", "sum_ingested", ",d"),
         big_number("d4_quarantine", "Bản ghi bị cách ly (R01–R03)", "q10a_batches", "sum_quarantine", ",d"),
         big_number("d4_block", "Batch có rule BLOCK", "q10a_batches", "block_batches", ",d")),
    [at(4, 34, line("d4_ingested_month", "Q10. Số dòng nạp vào Bronze mỗi batch tháng", "q10a_batches",
                    "batch_month", ["sum_ingested"], temporal=True, truncateYAxis=True)),
     at(4, 34, bar("d4_warn_month", "Q10. Số rule WARN mỗi batch tháng", "q10a_batches", "batch_month",
                    ["sum_warn"], fmt=",.1~f", temporal=True)),
     at(4, 34, bar("d4_runs", "Q10. Thời gian TB mỗi lần chạy theo DAG (giây)", "q10c_pipeline_runs", "run_label",
                   ["max_avg_seconds"], fmt=",.0f", horizontal=True, sort_by_value=True))],
    [at(4, 38, bar("d4_rules", "Q10. Số vi phạm theo rule", "q10b_rule_violations", "rule_id",
                   ["sum_violations"], fmt="d", horizontal=True, sort_by_value=True)),
     at(4, 38, table("d4_rules_table", "Q10. Kết quả rule mới nhất của từng tháng", "q10b_rule_violations",
                     [("rule_id", "Rule", None), ("severity", "Mức", None), ("months", "Tháng kiểm tra", ",d"),
                      ("months_violated", "Tháng vi phạm", ",d"), ("violations", "Số vi phạm", ",d"),
                      ("months_block", "Tháng BLOCK", ",d")],
                     "violations")),
     at(4, 38, table("d4_runs_table", "Q10. Các lần chạy pipeline (ops.pipeline.pipeline_runs)",
                     "q10c_pipeline_runs",
                     [("dag_id", "DAG", None), ("status", "Kết quả", None), ("runs", "Số lần chạy", ",d"),
                      ("months", "Số tháng", ",d"), ("avg_seconds", "TB (giây)", ",.0f"),
                      ("max_seconds", "Lâu nhất (giây)", ",.0f"), ("seconds_per_month", "Giây mỗi tháng", ",.1f")],
                     "dag_id", ascending=True))],
]

# (khóa, tiêu đề, slug, các hàng chart, nhãn trên menu)
DASHBOARDS = [
    ("d1", "D1 – Tổng quan giao dịch", "d1-tong-quan", D1_CHARTS, "D1 Giao dịch"),
    ("d2", "D2 – Ngành hàng, merchant và địa lý", "d2-nganh-hang-dia-ly", D2_CHARTS, "D2 Ngành hàng"),
    ("d3", "D3 – Khách hàng và thẻ", "d3-khach-hang-the", D3_CHARTS, "D3 Khách hàng"),
    ("d4", "D4 – Chất lượng dữ liệu và vận hành pipeline", "d4-chat-luong-van-hanh", D4_CHARTS, "D4 Vận hành"),
]

# Thanh tiêu đề: (tiêu đề lớn, dòng mô tả)
BANNERS = {
    "d1": ("D1 · TỔNG QUAN GIAO DỊCH",
           "Xu hướng, mùa vụ, kênh, khung giờ · Người dùng: Người phân tích · Tần suất: ngày / tháng"),
    "d2": ("D2 · NGÀNH HÀNG VÀ ĐỊA LÝ",
           "Ngành hàng, địa điểm, lỗi, hoàn tiền · Người dùng: Người phân tích · Tần suất: ngày / tháng"),
    "d3": ("D3 · KHÁCH HÀNG VÀ THẺ",
           "Phân khúc, thương hiệu thẻ, hạn mức · Người dùng: Người phân tích · Tần suất: tháng"),
    "d4": ("D4 · CHẤT LƯỢNG VÀ VẬN HÀNH",
           "Kết quả nạp, quy tắc chất lượng, thời gian chạy · Người dùng: Kỹ sư dữ liệu · Tần suất: ngày"),
}

# standalone=2: ẩn thanh điều hướng của Superset và thanh tiêu đề mặc định (dashboard có thanh tiêu đề riêng).
# Muốn sửa dashboard thì mở URL không có tham số này.
MENU_QUERY = "?standalone=2"

# ---------------------------------------------------------------- slicer

# Slicer của từng dashboard: (cột, nhãn, dataset lấy danh sách giá trị, giá trị thử khi check)
SLICERS = {
    "d1": [("year", "Năm", "q01a_monthly_trend", 2015), ("quarter", "Quý", "q01a_monthly_trend", "Quý 1")],
    "d2": [("year", "Năm", "q05c_online_foreign", 2015), ("mcc_group", "Nhóm ngành", "q04a_mcc_group", "Y tế"),
           ("merchant_state", "Bang", "q05a_state", "CA")],
    "d3": [("year", "Năm", "q01a_monthly_trend", 2015), ("card_brand", "Thương hiệu", "q08_card_brand_type", "Visa"),
           ("card_type", "Loại thẻ", "q08_card_brand_type", "Credit")],
    "d4": [("year", "Năm", "q10a_batches", 2015), ("severity", "Mức của rule", "q10b_rule_violations", "WARN"),
           ("dag_id", "DAG", "q10c_pipeline_runs", "dag_monthly")],
}
# Chart không theo một slicer dù dataset có cột đó: tỷ trọng thẻ Credit luôn là 0% hoặc 100% khi đã chọn loại thẻ
SLICER_SKIP = {("card_type", "d3_credit")}

# id tạm trong bundle, chỉ để slicer nêu chart không chịu tác động; khi import Superset đổi thành id thật
CHART_IDS = {c["_key"]: i for i, c in enumerate((c for *_, rows, _ in DASHBOARDS for row in rows for c in row), 1)}
DATASET_OF = {uid(f"dataset:{name}"): name for name in DATASETS}


def applies(col, c):
    """Slicer theo cột col có tác động tới chart c không."""
    return col in slicer_columns(DATASET_OF[c["dataset_uuid"]]) and (col, c["_key"]) not in SLICER_SKIP


def slicers(key, rows):
    """Cấu hình native filter: chọn được nhiều giá trị, để trống là lấy tất cả."""
    return [{
        "id": f"NATIVE_FILTER-{key}-{col}", "name": name, "type": "NATIVE_FILTER", "filterType": "filter_select",
        "targets": [{"datasetUuid": uid(f"dataset:{dataset}"), "column": {"name": col}}],
        "controlValues": {"multiSelect": True, "enableEmptyFilter": False, "defaultToFirstItem": False,
                          "inverseSelection": False, "searchAllOptions": False, "sortAscending": True},
        "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
        "cascadeParentIds": [], "description": "", "tabsInScope": [],
        "scope": {"rootPath": ["ROOT_ID"],
                  "excluded": [CHART_IDS[c["_key"]] for row in rows for c in row if not applies(col, c)]},
    } for col, name, dataset, _ in SLICERS[key]]


# ---------------------------------------------------------------- màu, CSS

# D2 không đặt bộ màu chung: bản đồ sẽ tô theo bộ màu đó (mỗi bang một màu) thay vì theo thang màu số lượng
SCHEME_OF = {"d2": ""}

# Màu theo đối tượng, không theo thứ hạng: lọc bớt nhóm thì các nhóm còn lại vẫn giữ màu
LABEL_COLORS = {"Swipe": "#2B5FA8", "Chip": "#2A9D8F", "Online": "#E09B2D",
                "Debit": "#2B5FA8", "Credit": "#2A9D8F", "Prepaid": "#E09B2D",
                "Số rule WARN": "#E09B2D", "sum_warn": "#E09B2D"}
# Chú giải của chart có nhiều nhóm, đặt ở góc phải hàng tiêu đề
LEGENDS = {"d1_channel": ["Swipe", "Chip", "Online"], "d3_brand_amount": ["Debit", "Credit", "Prepaid"],
           "d3_brand_txn": ["Debit", "Credit", "Prepaid"]}

CSS = """
/* thanh tiêu đề kèm menu, cố định ở đầu trang khi mở ở chế độ standalone; thanh slicer nằm ngay dưới */
.dashboard-markdown .dashboard-component-chart-holder {
  display: grid; grid-template-columns: 1fr auto; align-content: center; height: 64px; box-sizing: border-box;
  padding: 0 20px !important; overflow: hidden; background: #1f3f73 !important; border-radius: 0 !important; color: #fff; }
.dashboard-markdown h2 { margin: 0; font-size: 22px; line-height: 28px; font-weight: 700; color: #fff; }
.dashboard-markdown h2 + p { grid-column: 1; margin: 0; font-size: 12.5px; line-height: 18px; color: #fff; }
.dashboard-markdown p:last-of-type { grid-column: 2; grid-row: 1 / 3; margin: 0; display: flex; gap: 6px;
  align-items: center; }
.dashboard-markdown p:last-of-type > * { padding: 0 14px; line-height: 32px; border-radius: 16px; font-size: 13px;
  font-weight: 600; white-space: nowrap; color: #fff; background: rgba(255, 255, 255, .14); }
.dashboard-markdown p:last-of-type > strong { background: #fff; color: #1f3f73; }
.dashboard-markdown p:last-of-type > a:hover { background: rgba(255, 255, 255, .3); text-decoration: none; }
.standalone .dashboard-markdown { position: fixed; top: 0; left: 0; right: 0; z-index: 200; }
.standalone .dashboard-markdown .resizable-container { width: 100% !important; max-width: none !important; }
.standalone .dragdroppable-row:has(.dashboard-markdown) { margin-bottom: 0 !important; }
.standalone main > div > div:first-child { padding-top: 64px; }
.standalone .ant-tabs-ink-bar, .standalone main > div > div:first-child button:has(.anticon-setting) { display: none; }
.standalone main > div > div:first-child > div > div > div { padding-top: 8px; padding-bottom: 8px; }
/* slicer: chữ tiếng Việt (Superset 6.0 không có bản dịch tiếng Việt) */
.standalone .filter-item-wrapper .ant-select-selection-placeholder { font-size: 0; }
.standalone .filter-item-wrapper .ant-select-selection-placeholder::after { content: "Tất cả"; font-size: 13px; }
.standalone main > div > div:first-child .superset-button-primary,
.standalone main > div > div:first-child .superset-button-link {
  font-size: 0 !important; text-transform: none !important; }
.standalone main > div > div:first-child .superset-button-primary::after { content: "Áp dụng"; font-size: 13px; }
.standalone main > div > div:first-child .superset-button-link::after { content: "Bỏ chọn"; font-size: 13px; }
/* thẻ chứa chart: tiêu đề gọn, nút ⋮ chỉ hiện khi rê chuột vào thẻ */
.dashboard .header-title, .dashboard .header-title * {
  font-size: 13px !important; line-height: 18px !important; font-weight: 600; color: #24324a; }
.chart-slice > div:first-child { position: relative; }
.chart-slice .header-controls { opacity: 0; position: absolute; right: 0; top: 0; background: #fff; }
.chart-slice:hover .header-controls, .chart-slice .header-controls:focus-within { opacity: 1; }
/* số tổng: vạch xanh bên trái, con số lớn */
.dashboard-component-chart-holder:has([data-test-viz-type="big_number_total"]) {
  border-left: 5px solid #2b5fa8; padding-top: 12px !important; }
[data-test-viz-type="big_number_total"] .header-title * { font-weight: 500; color: #5a6577 !important; }
[data-test-viz-type="big_number_total"] .dashboard-chart,
[data-test-viz-type="big_number_total"] .dashboard-chart * { overflow: visible !important; }
[data-test-viz-type="big_number_total"] .header-line {
  font-size: 28px !important; line-height: 32px; font-weight: 700; color: #1f3f73 !important; }
/* bảng: 13–15 dòng vừa một ô, hàng tiêu đề nền xanh nhạt */
.dashboard table th, .dashboard table td {
  font-size: 11px !important; line-height: 13px !important; padding: 0 5px !important; }
.dashboard table th { background: #e3ebf7 !important; color: #24324a !important; }
/* heatmap: che chú giải một màu của ECharts (thừa, vì đã có thang màu hoặc số trong ô) */
[data-test-viz-type="heatmap_v2"] .dashboard-chart::before {
  content: ""; position: absolute; top: 0; left: 30%; width: 35%; height: 28px; background: #fff; z-index: 1; }
"""


def legend_css():
    """Chú giải nhóm màu ở góc phải hàng tiêu đề của chart, vẽ bằng SVG: chú giải của ECharts trong Superset luôn kèm
    hai nút All, Inv và chiếm một hàng của vùng vẽ."""
    out = []
    for chart_key, labels in LEGENDS.items():
        x, parts = 0, []
        for label in labels:
            parts.append(f"<rect x='{x}' y='4' width='10' height='10' rx='2' fill='{LABEL_COLORS[label]}'/>"
                         f"<text x='{x + 14}' y='13' font-size='11' font-family='Helvetica,Arial' fill='#444'>"
                         f"{label}</text>")
            x += 22 + 6 * len(label)
        svg = quote(f"<svg xmlns='http://www.w3.org/2000/svg' width='{x}' height='18'>{''.join(parts)}</svg>")
        title = next(c["slice_name"] for *_, rows, _ in DASHBOARDS for row in rows for c in row
                     if c["_key"] == chart_key)
        out.append(f'[data-test-chart-name="{title}"] .header-title {{\n'
                   f'  background: url("data:image/svg+xml,{svg}") no-repeat right 0; }}')
    return "\n".join(out) + "\n"


def banner(active):
    """Thanh tiêu đề: tên dashboard, dòng mô tả, menu (dashboard đang mở in đậm, các dashboard khác là liên kết)."""
    title, subtitle = BANNERS[active]
    menu = " ".join(f"**{label}**" if key == active else f"[{label}](/superset/dashboard/{slug}/{MENU_QUERY})"
                    for key, _, slug, _, label in DASHBOARDS)
    return f"## {title}\n\n{subtitle}\n\n{menu}"


def dashboard_config(key, title, slug, rows):
    grid = ["ROOT_ID", "GRID_ID"]
    transparent = {"background": "BACKGROUND_TRANSPARENT"}
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": title}},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
    }

    def add(type_, id_, parent, parents, meta):
        position[id_] = {"type": type_, "id": id_, "children": [], "parents": parents, "meta": meta}
        position[parent]["children"].append(id_)
        return [*parents, id_]

    path = add("ROW", f"ROW-{key}-menu", "GRID_ID", grid, transparent)
    add("MARKDOWN", f"MARKDOWN-{key}", path[-1], path, {"width": 12, "height": BANNER // GRID_UNIT, "code": banner(key)})
    for i, row in enumerate(rows, 1):
        row_path = add("ROW", f"ROW-{key}-{i}", "GRID_ID", grid, transparent)
        for cell in cells(row):
            path = row_path
            if len(cell) > 1:
                path = add("COLUMN", f"COLUMN-{key}-{i}-{cell[0]['_column']}", row_path[-1], row_path,
                           {"width": cell[0]["_width"], **transparent})
            for c in cell:
                add("CHART", f"CHART-{c['_key']}", path[-1], path,
                    {"width": c["_width"], "height": c["_height"], "chartId": CHART_IDS[c["_key"]], "uuid": c["uuid"],
                     "sliceName": c["slice_name"]})
    return {
        "dashboard_title": title, "description": None, "css": CSS + legend_css(), "slug": slug, "certified_by": "",
        "certification_details": "", "published": True, "uuid": uid(f"dashboard:{key}"), "position": position,
        "metadata": {"color_scheme": SCHEME_OF.get(key, COLOR_SCHEME), "filter_bar_orientation": "HORIZONTAL", "refresh_frequency": 0, "expanded_slices": {},
                     "label_colors": LABEL_COLORS, "shared_label_colors": [], "color_scheme_domain": [],
                     "timed_refresh_immune_slices": [], "cross_filters_enabled": False,
                     "native_filter_configuration": slicers(key, rows), "default_filters": "{}"},
        "version": VERSION,
    }


# ---------------------------------------------------------------- import

def bundle():
    """{đường dẫn trong bundle: nội dung YAML}, cùng cấu trúc với file export của Superset."""
    dump = lambda d: yaml.safe_dump(d, allow_unicode=True, sort_keys=False)  # noqa: E731
    contents = {"metadata.yaml": dump({"version": VERSION, "type": "assets",
                                       "timestamp": datetime.now(timezone.utc).isoformat()}),
                "databases/lakehouse_trino.yaml": dump(DATABASE)}
    for name, spec in DATASETS.items():
        contents[f"datasets/lakehouse_trino/{name}.yaml"] = dump(dataset_config(name, spec))
    for key, title, slug, rows, _ in DASHBOARDS:
        for row in rows:
            for c in row:
                c = {k: v for k, v in c.items() if not k.startswith("_")}
                contents[f"charts/{c['uuid']}.yaml"] = dump(c)
        contents[f"dashboards/{key}.yaml"] = dump(dashboard_config(key, title, slug, rows))
    return contents


def chart_query(params):
    """Query object tương đương truy vấn dashboard gửi cho một chart: cột nhóm, metric, thứ tự."""
    viz = params["viz_type"]
    metrics = params.get("metrics") or ([params["metric"]] if params.get("metric") else [])
    filters = [{"col": f["subject"], "op": f["operator"], "val": f["comparator"]}
               for f in params.get("adhoc_filters", []) if f["operator"] != "TEMPORAL_RANGE"]
    if viz == "table":
        return {"columns": params["all_columns"], "metrics": [], "row_limit": params["row_limit"],
                "filters": filters, "orderby": [json.loads(params["order_by_cols"][0])]}
    columns = {"big_number_total": [], "country_map": [params.get("entity")],
               "heatmap_v2": [params.get("x_axis"), params.get("groupby")]}.get(
        viz, [params.get("x_axis"), *params.get("groupby", [])])
    return {"columns": [c for c in columns if c], "metrics": metrics, "filters": filters,
            "row_limit": params.get("row_limit", 10000)}


def chart_payload(db, SqlaTable, c, force=True, selected=()):
    """selected: [(cột, giá trị)] là các slicer đang chọn, gửi đi như khi chọn trên dashboard."""
    query = chart_query(c["params"])
    query["filters"] = query["filters"] + [{"col": col, "op": "IN", "val": [value]} for col, value in selected]
    ds = db.session.query(SqlaTable).filter_by(uuid=uuid.UUID(c["dataset_uuid"])).one()
    return {"datasource": {"id": ds.id, "type": "table"}, "queries": [query],
            "result_type": "full", "result_format": "json", "force": force}


def run_chart(payload):
    """Chạy truy vấn của một chart qua ChartDataCommand (force: không dùng cache) → (đạt?, thông tin)."""
    from flask import g
    from superset.charts.schemas import ChartDataQueryContextSchema
    from superset.commands.chart.data.get_data_command import ChartDataCommand

    g.form_data = payload               # filter_values trong SQL của dataset đọc slicer từ đây (như API của dashboard)
    try:
        cmd = ChartDataCommand(ChartDataQueryContextSchema().load(payload))
        cmd.validate()
        q = cmd.run()["queries"][0]
        return q.get("status") == "success" and q.get("rowcount", 0) > 0, f"{q.get('rowcount')} dòng"
    except Exception as e:  # noqa: BLE001
        return False, str(e).splitlines()[0][:120]


def check(db, SqlaTable):
    """Chạy truy vấn của từng chart qua ChartDataCommand (cùng đường với dashboard, không dùng cache):
    bắt metric, cột sai và đo thời gian. Tổng thời gian chạy tuần tự là cận trên của thời gian dashboard
    chờ dữ liệu, vì trình duyệt gửi các truy vấn song song."""
    bad = 0
    for key, title, _, rows, _ in DASHBOARDS:
        times = []
        for c in (c for row in rows for c in row):
            payload = chart_payload(db, SqlaTable, c)
            t0 = time.time()
            ok, info = run_chart(payload)
            times.append(time.time() - t0)
            bad += not ok
            print(f"[check] {'OK ' if ok else 'LỖI'} {times[-1]:5.2f}s  {c['slice_name']}: {info}")
        print(f"[check] {title}: {len(times)} chart, chậm nhất {max(times):.2f}s, "
              f"chạy tuần tự {sum(times):.2f}s")
        bad += check_slicers(db, SqlaTable, key, rows)
    return bad


def check_slicers(db, SqlaTable, key, rows):
    """Chọn thử một giá trị ở từng slicer, chạy mọi chart mà slicer đó tác động: phải chạy được và có dữ liệu."""
    bad = 0
    for col, name, _, sample in SLICERS[key]:
        scope = [c for c in (c for row in rows for c in row) if applies(col, c)]
        res = [(c, *run_chart(chart_payload(db, SqlaTable, c, selected=[(col, sample)]))) for c in scope]
        failed = [f"{c['slice_name']} ({info})" for c, ok, info in res if not ok]
        bad += len(failed)
        print(f"[check] {'LỖI' if failed else 'OK '} slicer {name} = {sample}: {len(scope)} chart {failed or ''}")
    return bad


# Chrome mở tối đa 6 kết nối HTTP/1.1 tới một host: dashboard gửi truy vấn của các chart 6 cái một lúc
BROWSER_CONNECTIONS = 6


def load(app, db, SqlaTable, admin, override_user, runs, cached=False):
    """Đo thời gian dữ liệu của cả dashboard sẵn sàng: chạy truy vấn của mọi chart như khi mở dashboard,
    BROWSER_CONNECTIONS truy vấn song song, không dùng cache (trừ khi cached); một lượt làm nóng rồi runs lượt đo, in trung
    vị. Không gồm thời gian trình duyệt tải trang và vẽ biểu đồ."""
    def one(payload):
        with app.app_context(), override_user(admin):
            t0 = time.time()
            ok, _ = run_chart(payload)
            return ok, time.time() - t0

    bad = 0
    for key, title, _, rows, _ in DASHBOARDS:
        payloads = [chart_payload(db, SqlaTable, c, force=not cached) for row in rows for c in row]
        walls, slowest = [], []
        for i in range(runs + 1):
            t0 = time.time()
            with ThreadPoolExecutor(BROWSER_CONNECTIONS) as ex:
                res = list(ex.map(one, payloads))
            if i:                                       # lượt 0 là làm nóng
                walls.append(time.time() - t0)
                slowest.append(max(t for _, t in res))
            bad += sum(not ok for ok, _ in res)
        print(f"[load] {key} {len(payloads)} chart: trung vị {statistics.median(walls):.2f}s "
              f"(min {min(walls):.2f}s, max {max(walls):.2f}s, {runs} lượt, {BROWSER_CONNECTIONS} truy vấn song "
              f"song); chart chậm nhất trung vị {statistics.median(slowest):.2f}s")
        print("[json] " + json.dumps({"dashboard": title, "charts": len(payloads), "median_s": statistics.median(walls),
                                      "min_s": min(walls), "max_s": max(walls), "runs_s": walls,
                                      "slowest_chart_median_s": statistics.median(slowest)}, ensure_ascii=False))
    return bad


def main():
    from superset.app import create_app

    app = create_app()
    with app.app_context():
        from superset import db, security_manager
        from superset.commands.importers.v1.assets import ImportAssetsCommand
        from superset.connectors.sqla.models import SqlaTable
        from superset.models.dashboard import Dashboard
        from superset.utils.core import override_user

        admin = security_manager.find_user(username="admin")
        with override_user(admin):
            if sys.argv[1:] == ["check"]:
                return 1 if check(db, SqlaTable) else 0
            if sys.argv[1:2] == ["load"]:
                runs = int(sys.argv[2]) if len(sys.argv) > 2 else 5
                return 1 if load(app, db, SqlaTable, admin, override_user, runs, "cached" in sys.argv) else 0
            ImportAssetsCommand(bundle()).run()
            failed = []
            for name in DATASETS:
                ds = db.session.query(SqlaTable).filter_by(uuid=uuid.UUID(uid(f"dataset:{name}"))).one()
                try:
                    ds.fetch_metadata()
                    db.session.commit()
                except Exception as e:  # noqa: BLE001 – báo từng dataset, không dừng cả lượt
                    db.session.rollback()
                    failed.append(name)
                    print(f"[superset] {name}: không lấy được cột từ Trino: {e}")
            for key, title, slug, rows, _ in DASHBOARDS:
                d = db.session.query(Dashboard).filter_by(uuid=uuid.UUID(uid(f"dashboard:{key}"))).one()
                n = sum(len(r) for r in rows)
                print(f"[superset] {title}: {n} chart, http://localhost:8088/superset/dashboard/{d.slug}/{MENU_QUERY}")
        print(f"[superset] {len(DATASETS)} dataset, {len(DASHBOARDS)} dashboard")
        return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
