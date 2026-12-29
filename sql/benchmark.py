"""Đánh giá hiệu năng truy vấn có đối chứng (mục 11.2 Design Doc), chạy trên máy host với stack đang chạy.

    python sql/benchmark.py setup [--force]        # tạo bảng của C2–C5 và bản sao mart trong ops.bench
    python sql/benchmark.py queries [B1 B6]         # 6 truy vấn đại diện × cấu hình C1–C6
    python sql/benchmark.py marts                   # bố cục mart: partition tháng / năm / không partition
    python sql/benchmark.py engine [--month 2019-03] # một batch tháng: Spark và Trino INSERT … SELECT
    python sql/benchmark.py dashboards              # thời gian tải D1–D4 qua Superset (dashboards.py load)
    python sql/benchmark.py report                  # docs/benchmark.md từ các file docs/benchmark/<scale>/*.json
    python sql/benchmark.py all                     # setup, queries, marts, engine, dashboards, report
    python sql/benchmark.py drop                    # xóa mọi bảng trong ops.bench

Cấu hình (mục 11.2): C1 Bronze (mọi cột là chuỗi, partition theo _batch_id chứ không theo thời gian giao
dịch); C2 fact không partition; C3 fact partition theo tháng; C4 partition theo năm; C5 như C3 nhưng sắp
xếp theo transaction_ts rồi compaction; C6 truy vấn trên mart. C2–C5 là bản sao của fact do Trino tạo
(CTAS), nên chỉ khác nhau ở bố cục file, cùng codec và cùng cách ghi.

Truy vấn đại diện nằm trong sql/bench/b*.sql, mỗi file viết cùng một câu hỏi cho từng loại bảng
(-- @fact với {fact} thay bằng bảng của C2–C5, -- @bronze, -- @mart). Mỗi truy vấn chạy 1 lần làm nóng
trên mọi cấu hình, rồi --runs lượt; trong mỗi lượt các cấu hình chạy xoay vòng thứ tự để trạng thái máy
không thiên vị cấu hình nào. Chỉ số: thời gian Trino báo (elapsedTime, gồm lập kế hoạch), số file dữ liệu
và số byte đã đọc (connector metrics của Iceberg và physicalInputBytes, cùng số liệu EXPLAIN ANALYZE
VERBOSE in ra). Kết quả của mọi cấu hình phải trùng C3, nếu không thì cấu hình đó bị đánh dấu LỆCH.
"""

import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

from run_queries import print_table

ROOT = Path(__file__).resolve().parent
REPO = ROOT.parent
BENCH = ROOT / "bench"
QUERIES = ROOT / "queries"
OUT = REPO / "docs" / "benchmark" / "x1"
REPORT = REPO / "docs" / "benchmark.md"


def use_scale(scale):
    """Kết quả mỗi quy mô dữ liệu nằm riêng: docs/benchmark/<scale>/*.json → docs/benchmark[_<scale>].md."""
    global OUT, REPORT
    OUT = REPO / "docs" / "benchmark" / scale
    REPORT = REPO / "docs" / ("benchmark.md" if scale == "x1" else f"benchmark_{scale}.md")
COMPOSE = ["docker", "compose"]
FACT = "gold.card.fact_transaction"
NS = "ops.bench"
ROWS_PER_INSERT = 13_305_915   # fact ở quy mô gốc: một CTAS ghi được trong giới hạn bộ nhớ


@dataclass(frozen=True)
class Config:
    id: str
    label: str
    kind: str              # fact | bronze | mart
    table: str | None      # bảng fact của C2–C5
    create: str | None     # thuộc tính WITH (…) khi tạo bản sao
    optimize: bool = False


CONFIGS = [
    Config("C1", "Bronze: chuỗi, partition theo _batch_id", "bronze", "bronze.card.transactions_raw", None),
    Config("C2", "fact không partition", "fact", f"{NS}.fact_nopart", "partitioning = ARRAY[]"),
    Config("C3", "fact partition theo tháng", "fact", f"{NS}.fact_month",
           "partitioning = ARRAY['month(transaction_ts)']"),
    Config("C4", "fact partition theo năm", "fact", f"{NS}.fact_year", "partitioning = ARRAY['year(transaction_ts)']"),
    Config("C5", "C3 + sắp xếp theo transaction_ts, compaction", "fact", f"{NS}.fact_month_sorted",
           "partitioning = ARRAY['month(transaction_ts)'], sorted_by = ARRAY['transaction_ts']", optimize=True),
    Config("C6", "mart (gold.card.mart_*)", "mart", None, None),
]
REFERENCE = "C3"
MARTS = ["monthly_kpi", "mcc_monthly", "geo_monthly", "error_monthly", "customer_segment_monthly", "card_monthly"]
# bố cục mart so sánh ở lệnh marts: (tên, partitioning)
MART_LAYOUTS = [("month", "ARRAY['month']"), ("year", "ARRAY['year(month)']"), ("none", "ARRAY[]")]
BROWSER_CONNECTIONS = 6


# ---------------------------------------------------------------- hàm thuần (pytest)

def parse_bench(text):
    """Nội dung một file sql/bench/b*.sql → (tiêu đề, {loại: SQL}). Tiêu đề là dòng chú thích đầu tiên;
    mỗi phần bắt đầu bằng dòng '-- @fact', '-- @bronze' hoặc '-- @mart'."""
    lines = text.strip().splitlines()
    title = lines[0].lstrip("- ").strip()
    parts, current = {}, None
    for line in lines:
        m = re.match(r"^--\s*@(\w+)\s*$", line)
        if m:
            current = m[1]
            parts[current] = []
        elif current:
            parts[current].append(line)
    return title, {k: "\n".join(v).strip() for k, v in parts.items()}


def normalize(rows):
    """Chuẩn hóa kết quả để so giữa các cấu hình: Decimal so theo giá trị (bỏ khác biệt độ chính xác của
    kiểu), số thực làm tròn 6 chữ số, ngày thành chuỗi ISO."""
    def norm(v):
        if isinstance(v, bool) or v is None or isinstance(v, (int, str)):
            return v
        if isinstance(v, Decimal):
            return v.normalize() if v else Decimal(0)
        if isinstance(v, float):
            return round(v, 6)
        if isinstance(v, (date, datetime)):
            return v.isoformat()
        return v
    return [tuple(norm(v) for v in r) for r in rows]


def rotate(items, k):
    """Thứ tự chạy của lượt k: xoay vòng để không cấu hình nào luôn chạy đầu hoặc cuối."""
    k %= len(items) or 1
    return items[k:] + items[:k]


def scan_metrics(query_info):
    """JSON của /v1/query/{id} → (số file dữ liệu, tổng kích thước các file đó) trên mọi phép quét bảng
    Iceberg (gồm cả dimension), lấy từ connector metrics dataFiles, dataFileSizeBytes."""
    files = size = 0
    for op in query_info.get("queryStats", {}).get("operatorSummaries", []):
        cm = op.get("connectorMetrics") or {}
        if "dataFiles" in cm:
            files += cm["dataFiles"].get("total", 0)
            size += cm.get("dataFileSizeBytes", {}).get("total", 0)
    return files, size


def substitute_marts(sql_text, layout):
    """gold.card.mart_X → ops.bench.mart_X_<layout> (bản sao mart với bố cục khác)."""
    return re.sub(r"gold\.card\.mart_(\w+)", lambda m: f"{NS}.mart_{m[1]}_{layout}", sql_text)


def median(xs):
    return statistics.median(xs) if xs else None


def fmt_bytes(n):
    if n is None:
        return ""
    for unit, k in (("GiB", 2**30), ("MiB", 2**20), ("KiB", 2**10)):
        if n >= k:
            return f"{n / k:.1f} {unit}"
    return f"{n} B"


# ---------------------------------------------------------------- Trino

class Trino:
    def __init__(self, host, port, user="engineer"):
        import trino
        self.mod, self.host, self.port, self.user = trino, host, port, user

    def connect(self):
        return self.mod.dbapi.connect(host=self.host, port=self.port, user=self.user, http_scheme="http")

    def run(self, sql, conn=None, metrics=True):
        """→ (cột, dòng, chỉ số). Chỉ số: elapsed_ms (Trino), wall_s (phía client), input_bytes,
        rows_read và, nếu metrics, files, file_bytes của các bảng được quét."""
        cur = (conn or self.connect()).cursor()
        t0 = time.time()
        cur.execute(sql)
        rows = cur.fetchall()
        wall = time.time() - t0
        st = cur.stats
        out = {"elapsed_ms": st.get("elapsedTimeMillis"), "wall_s": round(wall, 3),
               "input_bytes": st.get("physicalInputBytes"), "rows_read": st.get("processedRows")}
        if metrics:
            out["files"], out["file_bytes"] = scan_metrics(self.query_info(cur.query_id))
        return [d[0] for d in cur.description or []], [tuple(r) for r in rows], out

    def query_info(self, query_id):
        req = urllib.request.Request(f"http://{self.host}:{self.port}/v1/query/{query_id}",
                                     headers={"X-Trino-User": self.user})
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.load(r)

    def rows(self, sql):
        return self.run(sql, metrics=False)[1]

    def exists(self, table):
        _, s, t = table.split(".")
        return bool(self.rows(f"SELECT 1 FROM ops.information_schema.tables "
                              f"WHERE table_schema = '{s}' AND table_name = '{t}'"))

    def table_stats(self, table):
        c, s, t = table.split(".")
        n, size = self.rows(f'SELECT count(*), sum(file_size_in_bytes) FROM {c}.{s}."{t}$files"')[0]
        parts = self.rows(f'SELECT count(*) FROM {c}.{s}."{t}$partitions"')[0][0]
        return {"table": table, "files": n, "bytes": size, "partitions": parts}


# ---------------------------------------------------------------- lưu kết quả

def save(name, payload):
    OUT.mkdir(parents=True, exist_ok=True)
    payload = {"measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **payload}
    (OUT / f"{name}.json").write_text(json.dumps(payload, ensure_ascii=False, indent=1, default=str) + "\n")
    print(f"\n→ {(OUT / f'{name}.json').relative_to(REPO)}")


def load(name):
    p = OUT / f"{name}.json"
    return json.loads(p.read_text()) if p.exists() else None


# ---------------------------------------------------------------- setup

def cmd_setup(t, args):
    t.run(f"CREATE SCHEMA IF NOT EXISTS {NS}", metrics=False)
    stats = []
    for c in CONFIGS:
        if c.kind != "fact":
            continue
        if args.force or not t.exists(c.table):
            t0 = time.time()
            t.run(f"DROP TABLE IF EXISTS {c.table}", metrics=False)
            if "ARRAY[]" in c.create:
                # Một câu INSERT ghi được tới khoảng 13 triệu dòng trong 500 MB bộ nhớ của Trino. Lớn hơn
                # thì chia theo khách hàng, không theo thời gian, để file nào cũng trải đủ 2010–2019.
                t.run(f"CREATE TABLE {c.table} WITH ({c.create}) AS SELECT * FROM {FACT} WITH NO DATA",
                      metrics=False)
                n = t.run(f"SELECT count(*) FROM {FACT}", metrics=False)[1][0][0]
                chunks = max(1, round(n / ROWS_PER_INSERT))
                for i in range(chunks):
                    t.run(f"INSERT INTO {c.table} SELECT * FROM {FACT} WHERE mod(abs(customer_key), {chunks}) = {i}",
                          metrics=False)
            else:
                # Ghi cả 118 partition trong một câu vượt giới hạn bộ nhớ 500 MB mỗi node của Trino
                # (mỗi partition một writer đang mở): tạo bảng rỗng rồi nạp từng năm
                t.run(f"CREATE TABLE {c.table} WITH ({c.create}) AS SELECT * FROM {FACT} WITH NO DATA",
                      metrics=False)
                for y in range(2010, 2020):
                    t.run(f"INSERT INTO {c.table} SELECT * FROM {FACT} WHERE transaction_ts >= "
                          f"TIMESTAMP '{y}-01-01 00:00:00' AND transaction_ts < TIMESTAMP '{y + 1}-01-01 00:00:00'",
                          metrics=False)
            if c.optimize:
                t.run(f"ALTER TABLE {c.table} EXECUTE optimize", metrics=False)
            print(f"[setup] {c.id} {c.table}: tạo, {time.time() - t0:.0f}s")
        stats.append({"config": c.id, **t.table_stats(c.table)})
    for name in MARTS:
        for layout, part in MART_LAYOUTS:
            table = f"{NS}.mart_{name}_{layout}"
            if args.force or not t.exists(table):
                t.run(f"DROP TABLE IF EXISTS {table}", metrics=False)
                t.run(f"CREATE TABLE {table} WITH (partitioning = {part}) AS SELECT * FROM gold.card.mart_{name}",
                      metrics=False)
    print("[setup] bản sao 6 mart × bố cục " + ", ".join(lay for lay, _ in MART_LAYOUTS))
    stats.append({"config": "C1", **t.table_stats("bronze.card.transactions_raw")})
    stats.append({"config": "fact thật", **t.table_stats(FACT)})
    marts = [t.table_stats(f"gold.card.mart_{n}") for n in MARTS]
    stats.append({"config": "C6", "table": "gold.card.mart_* (6 bảng)", "files": sum(m["files"] for m in marts),
                  "bytes": sum(m["bytes"] for m in marts), "partitions": max(m["partitions"] for m in marts)})
    stats.sort(key=lambda s: s["config"])
    print_table(["cấu hình", "bảng", "số file", "dung lượng", "partition"],
                [(s["config"], s["table"], s["files"], fmt_bytes(s["bytes"]), s["partitions"]) for s in stats])
    save("setup", {"tables": stats})


# ---------------------------------------------------------------- 6 truy vấn × C1–C6

def bench_files(only):
    files = sorted(BENCH.glob("b*.sql"))
    if only:
        files = [f for f in files if any(f.stem.upper().startswith(o.upper()) for o in only)]
    return files


def variant(c, parts):
    if c.kind == "fact":
        return parts["fact"].replace("{fact}", c.table)
    return parts.get(c.kind)


def cmd_queries(t, args):
    results = []
    for f in bench_files(args.only):
        title, parts = parse_bench(f.read_text())
        bid = f.stem.split("_")[0].upper()
        runnable = [(c, variant(c, parts)) for c in CONFIGS if variant(c, parts)]
        print(f"\n== {title}")
        outputs = {c.id: normalize(t.run(sql, metrics=False)[1]) for c, sql in runnable}   # làm nóng
        samples = {c.id: [] for c, _ in runnable}
        for k in range(args.runs):
            for c, sql in rotate(runnable, k):
                samples[c.id].append(t.run(sql)[2])
        row = {"id": bid, "title": title, "configs": {}}
        for c, _ in runnable:
            s = samples[c.id]
            row["configs"][c.id] = {
                "median_ms": median([x["elapsed_ms"] for x in s]), "runs_ms": [x["elapsed_ms"] for x in s],
                "files": median([x["files"] for x in s]), "file_bytes": median([x["file_bytes"] for x in s]),
                "input_bytes": median([x["input_bytes"] for x in s]), "rows_read": median([x["rows_read"] for x in s]),
                "result_rows": len(outputs[c.id]), "same_as_reference": outputs[c.id] == outputs[REFERENCE]}
        results.append(row)
        print_table(["cấu hình", "ms (trung vị)", "các lần (ms)", "file đọc", "byte đọc", "dòng đọc", "kết quả"],
                    [(cid, v["median_ms"], " ".join(map(str, v["runs_ms"])), v["files"], fmt_bytes(v["input_bytes"]),
                      v["rows_read"], f"{v['result_rows']} dòng, " + ("trùng C3" if v["same_as_reference"] else "LỆCH"))
                     for cid, v in row["configs"].items()])
    save("queries", {"runs": args.runs, "configs": [c.__dict__ for c in CONFIGS], "queries": results})
    return 0 if all(v["same_as_reference"] for r in results for v in r["configs"].values()) else 1


# ---------------------------------------------------------------- bố cục mart

def mart_queries():
    """Truy vấn dashboard (sql/queries) đọc mart và không đọc fact, dimension: các dataset mà D1–D4 dựng
    trên mart (q10a đọc thêm bảng ops)."""
    out = []
    for f in sorted(QUERIES.glob("q*.sql")):
        code = "\n".join(line for line in f.read_text().splitlines() if not line.lstrip().startswith("--"))
        if "gold.card.mart_" in code and not re.search(r"gold\.card\.(fact|dim)_", code):
            out.append((f.stem, code))
    return out


def cmd_marts(t, args):
    queries = mart_queries()
    layouts = [lay for lay, _ in MART_LAYOUTS]
    for lay in layouts:                                  # làm nóng
        for _, sql in queries:
            t.run(substitute_marts(sql, lay), metrics=False)
    seq = {lay: {q: [] for q, _ in queries} for lay in layouts}
    files = {lay: {} for lay in layouts}
    conc = {lay: [] for lay in layouts}

    def one(sql):
        return t.run(sql, metrics=False)[2]["elapsed_ms"]

    for k in range(args.rounds):
        for lay in rotate(layouts, k):
            for q, sql in queries:                       # tuần tự: thời gian và số file từng truy vấn
                st = t.run(substitute_marts(sql, lay))[2]
                seq[lay][q].append(st["elapsed_ms"])
                files[lay][q] = st["files"]
            t0 = time.time()                             # đồng thời: như dashboard gửi 6 truy vấn một lúc
            with ThreadPoolExecutor(BROWSER_CONNECTIONS) as ex:
                list(ex.map(one, [substitute_marts(sql, lay) for _, sql in queries]))
            conc[lay].append(round(time.time() - t0, 3))
    rows, summary = [], {}
    for lay in layouts:
        per_q = {q: median(v) for q, v in seq[lay].items()}
        summary[lay] = {"files_per_query": median(list(files[lay].values())), "files_total": sum(files[lay].values()),
                        "sum_median_ms": sum(per_q.values()), "concurrent_s": median(conc[lay]),
                        "concurrent_runs_s": conc[lay], "per_query_ms": per_q}
        rows.append((lay, summary[lay]["files_per_query"], summary[lay]["files_total"], summary[lay]["sum_median_ms"],
                     summary[lay]["concurrent_s"], " ".join(f"{x:.2f}" for x in conc[lay])))
    print(f"\n{len(queries)} truy vấn dashboard đọc mart ({', '.join(q for q, _ in queries)}), {args.rounds} lượt")
    print_table(["bố cục", "file/truy vấn", "file tổng", "tổng ms tuần tự (trung vị)",
                 f"{len(queries)} truy vấn, {BROWSER_CONNECTIONS} song song (s, trung vị)", "các lượt (s)"], rows)
    save("marts", {"rounds": args.rounds, "queries": [q for q, _ in queries], "layouts": summary})


# ---------------------------------------------------------------- Spark và Trino: một batch tháng

def month_range(month):
    y, m = map(int, month.split("-"))
    return f"{y:04d}-{m:02d}-01", (f"{y + m // 12:04d}-{m % 12 + 1:02d}-01")


def fact_fingerprint(t, table, start, end):
    cols = [r[0] for r in t.rows(f"SHOW COLUMNS FROM {FACT}")]
    return t.rows(f"SELECT count(*), sum(amount), to_hex(checksum(row({', '.join(cols)}))) FROM {table} "
                  f"WHERE transaction_ts >= TIMESTAMP '{start} 00:00:00' AND transaction_ts < TIMESTAMP '{end} 00:00:00'")[0]


SPARK_UI = "http://localhost:4040/api/v1/applications"


def spark_executors():
    """Số executor đang hoạt động của ứng dụng spark-connect (Spark UI của driver), không tính driver."""
    with urllib.request.urlopen(SPARK_UI, timeout=10) as r:
        app = json.load(r)[0]["id"]
    with urllib.request.urlopen(f"{SPARK_UI}/{app}/executors", timeout=10) as r:
        return sum(1 for e in json.load(r) if e["id"] != "driver" and e.get("isActive"))


def wait_no_executors(timeout):
    """Chờ executor được trả lại: dynamic allocation giữ executor rảnh 60s, hoặc 120s nếu executor còn
    giữ dữ liệu shuffle (spark.dynamicAllocation.shuffleTracking.timeout)."""
    t0 = time.time()
    while spark_executors() and time.time() - t0 < timeout:
        time.sleep(5)
    return round(time.time() - t0)


def run_spark(month):
    executors = spark_executors()
    t0 = time.time()
    p = subprocess.run([*COMPOSE, "exec", "-T", "airflow-scheduler", "python",
                        "/opt/airflow/spark/bench/fact_month.py", "--month", month], capture_output=True, text=True)
    wall = time.time() - t0
    js = [json.loads(line[7:]) for line in p.stdout.splitlines() if line.startswith("[json] ")]
    if p.returncode or not js:
        raise RuntimeError(f"fact_month.py lỗi (mã {p.returncode}): {(p.stdout + p.stderr)[-1500:]}")
    return {"wall_s": round(wall, 2), "executors_before": executors, **js[0]}


def run_trino_batch(t, table, start, end, insert_sql):
    conn = t.connect()
    t0 = time.time()
    t.run(f"DELETE FROM {table} WHERE transaction_ts >= TIMESTAMP '{start} 00:00:00' "
          f"AND transaction_ts < TIMESTAMP '{end} 00:00:00'", conn, metrics=False)
    t1 = time.time()
    _, rows, st = t.run(insert_sql, conn, metrics=False)
    t2 = time.time()
    return {"wall_s": round(t2 - t0, 2), "delete_s": round(t1 - t0, 2), "insert_s": round(t2 - t1, 2),
            "insert_elapsed_ms": st["elapsed_ms"], "rows": rows[0][0]}


def cmd_engine(t, args):
    start, end = month_range(args.month)
    table = f"{NS}.fact_trino"
    t.run(f"CREATE SCHEMA IF NOT EXISTS {NS}", metrics=False)
    if not t.exists(table):
        t.run(f"CREATE TABLE {table} WITH (partitioning = ARRAY['month(transaction_ts)']) AS "
              f"SELECT * FROM {FACT} WITH NO DATA", metrics=False)
    insert_sql = (BENCH / "engine_fact_month.sql").read_text().format(table=table, start=start, end=end)
    insert_sql = "\n".join(line for line in insert_sql.splitlines() if not line.startswith("--"))
    spark_all, trino = [], []
    print(f"[engine] tháng {args.month}: làm nóng")
    run_spark(args.month)
    run_trino_batch(t, table, start, end, insert_sql)
    for k in range(args.runs):
        for name in rotate(["spark", "trino"], k):
            r = run_spark(args.month) if name == "spark" else run_trino_batch(t, table, start, end, insert_sql)
            (spark_all if name == "spark" else trino).append(r)
            print(f"[engine] lượt {k + 1} {name}: {r['wall_s']}s"
                  + (f" ({r['executors_before']} executor sẵn)" if name == "spark" else ""))
    for k in range(args.cold):
        # Job phải xin executor mới, như khi cụm không giữ sẵn executor. Cụm giữ sẵn (minExecutors > 0 trong
        # infra/spark/spark-defaults.conf) thì không có trường hợp này
        waited = wait_no_executors(args.idle)
        if spark_executors():
            print(f"[engine] sau {waited}s cụm vẫn giữ executor: bỏ phép đo Spark lạnh")
            break
        spark_all.append(run_spark(args.month))
        print(f"[engine] Spark lạnh {k + 1}/{args.cold} (chờ {waited}s cho executor được trả lại): "
              f"{spark_all[-1]['wall_s']}s ({spark_all[-1]['executors_before']} executor sẵn)")
    spark = [r for r in spark_all if r["executors_before"]]
    cold = [r for r in spark_all if not r["executors_before"]]
    fp = {name: fact_fingerprint(t, tb, start, end)
          for name, tb in (("fact thật", FACT), ("spark", f"{NS}.fact_spark"), ("trino", table))}
    same = fp["spark"] == fp["fact thật"] and fp["trino"] == fp["fact thật"]

    def summ(rs, keys):
        return {k: median([r[k] for r in rs]) for k in keys}
    summary = {
        "spark": summ(spark, ["wall_s", "import_s", "session_s", "write_s", "count_stop_s", "total_s"]) if spark else None,
        "spark_cold": summ(cold, ["wall_s", "import_s", "session_s", "write_s", "count_stop_s", "total_s"]) if cold else None,
        "trino": summ(trino, ["wall_s", "delete_s", "insert_s", "insert_elapsed_ms"]),
    }
    print_table(["engine", "tổng (s, trung vị)", "chi tiết (trung vị)"], [
        ("Spark (executor sẵn)", summary["spark"]["wall_s"],
         f"import {summary['spark']['import_s']}s, session {summary['spark']['session_s']}s, "
         f"biến đổi + ghi {summary['spark']['write_s']}s, đếm + dừng {summary['spark']['count_stop_s']}s"),
        *([("Spark (executor lạnh)", summary["spark_cold"]["wall_s"],
            f"session {summary['spark_cold']['session_s']}s, biến đổi + ghi {summary['spark_cold']['write_s']}s")]
          if cold else []),
        ("Trino", summary["trino"]["wall_s"],
         f"DELETE {summary['trino']['delete_s']}s, INSERT … SELECT {summary['trino']['insert_s']}s"),
    ])
    print_table(["bảng", "số dòng", "tổng amount", "checksum"], [(k, *v) for k, v in fp.items()])
    print(f"  Spark, Trino cho kết quả {'TRÙNG' if same else 'KHÁC'} fact thật của tháng {args.month}")
    save("engine", {"month": args.month, "runs": len(spark), "cold_runs": len(cold), "trino_runs_n": len(trino),
                    "summary": summary,
                    "spark_runs": spark, "spark_cold_runs": cold, "trino_runs": trino,
                    "fingerprints": fp, "same_as_fact": same})
    return 0 if same else 1


# ---------------------------------------------------------------- dashboard qua Superset

def cmd_dashboards(t, args):
    load_before = os.getloadavg()[0]
    p = subprocess.run([*COMPOSE, "exec", "-T", "superset", "python", "/app/lakehouse/dashboards.py", "load",
                        str(args.runs)], capture_output=True, text=True)
    res = [json.loads(line[7:]) for line in p.stdout.splitlines() if line.startswith("[json] ")]
    for line in p.stdout.splitlines():
        if line.startswith("[load]"):
            print(line)
    if p.returncode or not res:
        sys.stderr.write((p.stdout + p.stderr)[-2000:])
        return 1
    # Tải trung bình 1 phút của máy chủ Docker trước và sau khi đo: số đo dashboard dao động 2–3 lần theo nó.
    save("dashboards", {"runs": args.runs, "connections": BROWSER_CONNECTIONS, "dashboards": res,
                        "host_load": [round(load_before, 1), round(os.getloadavg()[0], 1)],
                        "host_cpus": os.cpu_count()})
    return 0


# ---------------------------------------------------------------- báo cáo

def machine():
    p = subprocess.run(["docker", "info", "--format", "{{.NCPU}} {{.MemTotal}}"], capture_output=True, text=True)
    cpu, mem = (p.stdout.split() + ["?", "0"])[:2]
    return f"Docker Desktop {cpu} CPU, {int(mem) / 2**30:.1f} GiB RAM" if mem.isdigit() else "không rõ"


def cmd_report(t, args):
    lines = ["# Báo cáo hiệu năng", "",
             f"Sinh bởi `make bench` (`sql/benchmark.py report`) từ các file `{OUT.relative_to(REPO / 'docs')}/*.json`. Phương pháp, "
             "cách đọc và nhận xét ở [week11.md](week11.md).", "",
             f"Máy đo: {machine()}; Trino 480 (1 node), cụm Spark 2 worker × 2 nhân, 1 GB.", ""]
    setup, queries, marts, engine, dash = (load(n) for n in ("setup", "queries", "marts", "engine", "dashboards"))
    if setup:
        lines += ["## Cấu hình", "", "| Cấu hình | Bảng | Số file | Dung lượng | Partition |", "|---|---|---:|---:|---:|"]
        labels = {c.id: c.label for c in CONFIGS}
        for s in setup["tables"]:
            lines.append(f"| {s['config']} {labels.get(s['config'], '')} | `{s['table']}` | {s['files']} | "
                         f"{fmt_bytes(s['bytes'])} | {s['partitions']} |")
        lines.append("")
    if queries:
        ids = [c["id"] for c in queries["configs"]]
        lines += [f"## 6 truy vấn × C1–C6 (đo {queries['measured_at'][:10]})", "",
                  f"Thời gian Trino (ms), trung vị {queries['runs']} lần sau 1 lần làm nóng. `–`: cấu hình không "
                  "trả lời được câu hỏi này.", "",
                  "| Truy vấn | " + " | ".join(ids) + " |", "|---|" + "---:|" * len(ids)]
        for q in queries["queries"]:
            cells = [str(q["configs"][i]["median_ms"]) if i in q["configs"] else "–" for i in ids]
            lines.append(f"| {q['title'].split(':')[0]} | " + " | ".join(cells) + " |")
        lines += ["", "Số file dữ liệu đã quét / số byte đã đọc (gồm cả dimension):", "",
                  "| Truy vấn | " + " | ".join(ids) + " |", "|---|" + "---:|" * len(ids)]
        for q in queries["queries"]:
            cells = [f"{q['configs'][i]['files']} / {fmt_bytes(q['configs'][i]['input_bytes'])}"
                     if i in q["configs"] else "–" for i in ids]
            lines.append(f"| {q['title'].split(':')[0]} | " + " | ".join(cells) + " |")
        bad = [f"{q['id']} {i}" for q in queries["queries"] for i, v in q["configs"].items() if not v["same_as_reference"]]
        lines += ["", "Kết quả mọi cấu hình trùng C3: " + ("có." if not bad else "KHÔNG, lệch ở " + ", ".join(bad)), ""]
    if marts:
        lines += [f"## Bố cục mart (đo {marts['measured_at'][:10]})", "",
                  f"{len(marts['queries'])} truy vấn dashboard chỉ đọc mart ({', '.join(marts['queries'])}), "
                  f"bản sao mart trong `ops.bench`, {marts['rounds']} lượt xoay vòng.", "",
                  "| Bố cục | File mỗi truy vấn | Tổng ms chạy tuần tự | Chạy 6 song song (s) |", "|---|---:|---:|---:|"]
        for lay, v in marts["layouts"].items():
            lines.append(f"| {lay} | {v['files_per_query']} | {v['sum_median_ms']:.0f} | {v['concurrent_s']:.2f} |")
        lines.append("")
    if engine:
        s = engine["summary"]
        lines += [f"## Spark và Trino: fact của một batch tháng {engine['month']} (đo {engine['measured_at'][:10]})", "",
                  f"Trung vị {engine['runs']} lần sau 1 lần làm nóng"
                  + (f"; Spark lạnh: {engine['cold_runs']} lần, mỗi lần sau khi executor được trả lại."
                     if engine["cold_runs"] else "."), "",
                  "| Engine | Tổng (s) | Chi tiết |", "|---|---:|---|",
                  f"| Spark, executor sẵn | {s['spark']['wall_s']} | session {s['spark']['session_s']}s, biến đổi + ghi "
                  f"{s['spark']['write_s']}s |"]
        if s.get("spark_cold"):
            lines.append(f"| Spark, executor lạnh | {s['spark_cold']['wall_s']} | session {s['spark_cold']['session_s']}s, "
                         f"biến đổi + ghi {s['spark_cold']['write_s']}s |")
        lines += [f"| Trino | {s['trino']['wall_s']} | DELETE {s['trino']['delete_s']}s, INSERT … SELECT "
                  f"{s['trino']['insert_s']}s |", "",
                  f"Kết quả của Spark và Trino {'trùng' if engine['same_as_fact'] else 'KHÁC'} fact thật của tháng "
                  "(số dòng, tổng tiền, checksum mọi cột).", ""]
    if dash:
        lines += [f"## Thời gian tải dashboard qua Superset (đo {dash['measured_at'][:10]})", "",
                  f"Truy vấn của mọi chart, {dash['connections']} truy vấn song song, không cache; trung vị "
                  f"{dash['runs']} lượt sau 1 lượt làm nóng."
                  + (f" Tải trung bình của máy lúc đo: {dash['host_load'][0]} → {dash['host_load'][1]} "
                     f"trên {dash['host_cpus']} lõi." if "host_load" in dash else "")
                  + " Số đo này dao động 2–3 lần theo trạng thái máy, xem Lưu ý trong docs/week11.md.", "",
                  "| Dashboard | Số chart | Trung vị (s) | Min–max (s) |", "|---|---:|---:|---:|"]
        for d in dash["dashboards"]:
            lines.append(f"| {d['dashboard']} | {d['charts']} | {d['median_s']:.2f} | {d['min_s']:.2f}–{d['max_s']:.2f} |")
        lines.append("")
    REPORT.write_text("\n".join(lines))
    print(f"→ {REPORT.relative_to(REPO)}")


def cmd_drop(t, args):
    for (table,) in t.rows("SELECT table_name FROM ops.information_schema.tables WHERE table_schema = 'bench'"):
        t.run(f"DROP TABLE {NS}.{table}", metrics=False)
        print(f"[drop] {NS}.{table}")
    t.run(f"DROP SCHEMA IF EXISTS {NS}", metrics=False)


def cmd_all(t, args):
    args.only = []
    rc = 0
    for fn in (cmd_setup, cmd_queries, cmd_marts, cmd_engine, cmd_dashboards, cmd_report):
        print(f"\n{'=' * 100}\n{fn.__name__.removeprefix('cmd_')}\n{'=' * 100}")
        rc |= fn(t, args) or 0
    return rc


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["setup", "queries", "marts", "engine", "dashboards", "report", "all", "drop"])
    ap.add_argument("only", nargs="*", help="queries: chỉ chạy các truy vấn này, VD B1 B6")
    ap.add_argument("--scale", default="x1", help="quy mô dữ liệu, chỉ để tách nơi lưu kết quả (mặc định %(default)s)")
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=8082)
    ap.add_argument("--runs", type=int, default=5, help="số lần đo sau lần làm nóng (mặc định %(default)s)")
    ap.add_argument("--rounds", type=int, default=10, help="marts: số lượt (mặc định %(default)s)")
    ap.add_argument("--force", action="store_true", help="setup: tạo lại bảng đã có")
    ap.add_argument("--month", default="2019-03", help="engine: tháng của batch (mặc định %(default)s)")
    ap.add_argument("--cold", type=int, default=3, help="engine: số lần đo Spark khi chưa có executor")
    ap.add_argument("--idle", type=int, default=300, help="engine: chờ executor được trả lại tối đa bao nhiêu giây")
    args = ap.parse_args()
    use_scale(args.scale)
    t = Trino(args.host, args.port)
    fn = {"setup": cmd_setup, "queries": cmd_queries, "marts": cmd_marts, "engine": cmd_engine,
          "dashboards": cmd_dashboards, "report": cmd_report, "all": cmd_all, "drop": cmd_drop}[args.cmd]
    return fn(t, args) or 0


if __name__ == "__main__":
    sys.exit(main())
