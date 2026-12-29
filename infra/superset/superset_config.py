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
