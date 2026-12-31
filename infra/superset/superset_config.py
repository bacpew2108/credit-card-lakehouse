import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET_DATABASE_URI"]

# Cache kết quả truy vấn của chart trong 1 giờ: dữ liệu chỉ đổi mỗi đêm một lần (dag_daily, 01:00) còn dashboard
# được mở nhiều lần trong ngày. Người mở đầu tiên trong giờ chạy truy vấn thật, các lượt sau lấy từ cache. Lưu ra
# file trong container (mất khi tạo lại container, không cần thêm Redis); nút "Force refresh" của dashboard bỏ qua cache.
DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "FileSystemCache",
    "CACHE_DIR": "/app/superset_home/chart_cache",
    "CACHE_DEFAULT_TIMEOUT": int(os.environ.get("CHART_CACHE_SECONDS", "3600")),
    "CACHE_KEY_PREFIX": "chart_",
    "CACHE_THRESHOLD": 2000,
}

# Jinja trong SQL của dataset: dashboards.py đổi các chú thích /*[cột] biểu thức*/ trong sql/queries thành điều kiện lọc
# theo slicer của dashboard
FEATURE_FLAGS = {"ENABLE_TEMPLATE_PROCESSING": True}

# Bộ màu của dashboard. Ba màu đầu (kênh, loại thẻ) phân biệt được với người mù màu; dải navy cho số lượng, dải cam cho
# tỷ lệ lỗi, đều một màu từ nhạt đến đậm
EXTRA_CATEGORICAL_COLOR_SCHEMES = [{
    "id": "lakehouse", "label": "Lakehouse", "description": "", "isDefault": True,
    "colors": ["#2B5FA8", "#2A9D8F", "#E09B2D", "#6B8E23", "#8A5FBF", "#C8553D", "#7A8B99"]}]
EXTRA_SEQUENTIAL_COLOR_SCHEMES = [
    {"id": "lakehouse_navy", "label": "Lakehouse navy", "description": "", "isDiverging": False, "isDefault": True,
     "colors": ["#EFF5FC", "#CBDDF1", "#93B7E0", "#5589C4", "#2B5FA8", "#1B3A6B"]},
    {"id": "lakehouse_cam", "label": "Lakehouse cam", "description": "", "isDiverging": False, "isDefault": False,
     "colors": ["#FFF7E8", "#FCE0AE", "#F5B95F", "#DE8A2B", "#A85A12"]}]

# Dashboard thiết kế trên nền sáng: chỉ dùng giao diện sáng, màu nhấn cùng tông với thanh tiêu đề
THEME_DEFAULT = {"algorithm": "default", "token": {"colorPrimary": "#2B5FA8"}}
THEME_DARK = None
