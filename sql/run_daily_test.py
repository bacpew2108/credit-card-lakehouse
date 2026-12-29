"""Kịch bản chạy pipeline theo ngày (dag_daily), chạy trên máy host với stack đang chạy: make test-daily.

    python sql/run_daily_test.py run [--reset]   # ~1 giờ; --reset: xóa lịch sử chạy dag_daily của lần trước
    python sql/run_daily_test.py report          # dựng lại docs/daily_test.md từ docs/daily_test/results.json
    python sql/run_daily_test.py restore         # trả mọi giao dịch đang giữ tạm về nguồn (khi run bị ngắt)

Gỡ tháng 2019-10 (đã nạp nguyên tháng bằng dag_monthly) khỏi lakehouse rồi bật dag_daily: Airflow chạy bù lần
lượt 31 ngày. Trong lúc đó script tạo các sự cố thường gặp của hệ thống chạy mỗi đêm:

  1  Một đêm bình thường      ngày 01: số dòng nguồn = Bronze = Silver = fact
  2  Đủ một tháng             31 ngày cho kết quả trùng với cách nạp nguyên tháng (checksum mọi tầng)
  3  Chạy lại một ngày        chạy lại ngày 15: dữ liệu không đổi
  4  Nguồn thay đổi muộn      ngày 05 thiếu 5 giao dịch, có lại ngay đêm sau; ngày 08 thiếu 3 giao dịch, 12 ngày
                              sau mới có: cả hai phải tự được bổ sung. 3 giao dịch ngày 10 bị xóa ở nguồn sau khi
                              đã nạp: bước chốt tháng phải phát hiện
  5  Sự cố hạ tầng            ngày 16: kill driver Spark giữa lúc ghi Silver; sau ngày 18: tạm dừng DAG rồi bật lại
  6  Nguồn chưa có dữ liệu    ngày 12 trống: DAG phải chờ, không ghi gì
  7  Dữ liệu lỗi              ngày 22: 10 giao dịch có amount hỏng (cách ly); ngày 25: 60 giao dịch có kênh lạ,
                              vượt ngưỡng 1% (Gold không được dựng)
  8  File nhỏ                 số file, thời gian truy vấn sau 31 ngày, trước và sau dag_maintenance

Sự cố ở nguồn được tạo trên chính các giao dịch thật: bản gốc giữ trong bảng core_card.daily_test_hold rồi trả lại
nguyên vẹn. Script so checksum của nguồn trước và sau, và luôn trả lại khi lỗi hoặc bị ngắt.
"""

import argparse
import json
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from run_demo import COMPOSE, FACT, Demo, fmt_n, meta, ts_range

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "docs" / "daily_test" / "results.json"
REPORT = ROOT / "docs" / "daily_test.md"
DAG, MONTH, DAYS = "dag_daily", "2019-10", 31
SILVER, BRONZE = "silver.card.transactions", "bronze.card.transactions_raw"
MARTS = ["monthly_kpi", "mcc_monthly", "geo_monthly", "error_monthly", "customer_segment_monthly", "card_monthly"]
TITLES = {1: "Một đêm bình thường", 2: "Đủ một tháng", 3: "Chạy lại một ngày", 4: "Nguồn thay đổi muộn",
          5: "Sự cố hạ tầng", 6: "Nguồn chưa có dữ liệu", 7: "Dữ liệu lỗi", 8: "File nhỏ, bảo trì"}
TXN_COLS = ("id, date, client_id, card_id, amount, use_chip, merchant_id, merchant_city, merchant_state, zip, mcc, "
            "errors, created_at")


def day(n):
    return f"{MONTH}-{n:02d}"


def psql(service, db, sql):
    """Chạy SQL bằng psql trong container → danh sách dòng (tuple chuỗi). Lỗi thì dừng."""
    user = "$POSTGRES_USER"
    p = subprocess.run([*COMPOSE, "exec", "-T", service, "sh", "-c",
                        f'psql -q -v ON_ERROR_STOP=1 -U "{user}" -d "{db}" -At -F "|"'],
                       input=sql, capture_output=True, text=True)
    if p.returncode:
        raise RuntimeError(f"psql {service}: {p.stderr.strip()[-400:]}")
    return [tuple(line.split("|")) for line in p.stdout.splitlines() if line]


# ---------------------------------------------------------------- nguồn: giữ tạm, trả lại

class Source:
    """core_card.transactions. hold() lưu bản gốc của các dòng vào daily_test_hold trước khi xóa hoặc sửa."""

    def q(self, sql):
        return psql("postgres-source", "$POSTGRES_DB", sql)

    def prepare(self):
        if self.q("SELECT to_regclass('daily_test_hold') IS NOT NULL")[0][0] == "t":
            raise SystemExit("Bảng daily_test_hold còn từ lần chạy trước: chạy `make test-daily PART=restore` trước")
        self.q("CREATE TABLE daily_test_hold (LIKE transactions, reason text NOT NULL)")

    def fingerprint(self):
        # Bỏ updated_at: trả lại hoặc sửa một dòng thì cột này đổi, đúng như ở hệ thống thật
        return self.q("SELECT count(*), sum(hashtextextended((to_jsonb(t) - 'updated_at')::text, 0)::numeric) "
                      "FROM transactions t "
                      f"WHERE date >= '{MONTH}-01' AND date < '{MONTH}-01'::timestamp + interval '1 month'")[0]

    def count(self, d):
        return int(self.q(f"SELECT count(*) FROM transactions WHERE date >= '{d}' "
                          f"AND date < '{d}'::timestamp + interval '1 day'")[0][0])

    def hold(self, reason, d, n=None, change=None):
        """Giữ n giao dịch (None: tất cả) của ngày d; change None thì xóa khỏi nguồn, ngược lại UPDATE SET."""
        pick = (f"SELECT id FROM transactions WHERE date >= '{d}' AND date < '{d}'::timestamp + interval '1 day' "
                f"ORDER BY id" + (f" LIMIT {n}" if n else ""))
        ids = f"SELECT id FROM daily_test_hold WHERE reason = '{reason}'"
        self.q(f"BEGIN; INSERT INTO daily_test_hold SELECT t.*, '{reason}' FROM transactions t WHERE id IN ({pick}); "
               + (f"UPDATE transactions SET {change} WHERE id IN ({ids}); " if change
                  else f"DELETE FROM transactions WHERE id IN ({ids}); ") + "COMMIT;")
        return int(self.q(f"SELECT count(*) FROM daily_test_hold WHERE reason = '{reason}'")[0][0])

    def restore(self, reason=None):
        """Trả lại nguyên bản các dòng đang giữ (một lý do, hoặc tất cả)."""
        where = f"WHERE reason = '{reason}'" if reason else ""
        self.q(f"BEGIN; DELETE FROM transactions WHERE id IN (SELECT id FROM daily_test_hold {where}); "
               f"INSERT INTO transactions ({TXN_COLS}) SELECT {TXN_COLS} FROM daily_test_hold {where}; "
               f"DELETE FROM daily_test_hold {where}; COMMIT;")

    def finish(self):
        if self.q("SELECT to_regclass('daily_test_hold') IS NOT NULL")[0][0] != "t":
            return 0
        n = int(self.q("SELECT count(*) FROM daily_test_hold")[0][0])
        self.restore()
        self.q("DROP TABLE daily_test_hold")
        return n


# ---------------------------------------------------------------- Airflow (đọc thẳng metadata DB cho nhẹ)

class Runs:
    def q(self, sql):
        return psql("postgres-meta", "airflow", sql)

    def scheduled(self):
        """{ngày: (run_id, state)} của các lần chạy theo lịch."""
        return {r[0]: (r[1], r[2]) for r in self.q(
            "SELECT to_char(data_interval_start AT TIME ZONE 'UTC', 'YYYY-MM-DD'), run_id, state FROM dag_run "
            f"WHERE dag_id = '{DAG}' AND run_type = 'scheduled' ORDER BY 1")}

    def tasks(self, run_id):
        """{task: (state, số lần thử, giây)}."""
        return {r[0]: (r[1], int(r[2] or 0), float(r[3] or 0)) for r in self.q(
            f"SELECT task_id, coalesce(state, ''), try_number, duration FROM task_instance "
            f"WHERE dag_id = '{DAG}' AND run_id = '{run_id}'")}

    def state(self, run_id):
        rows = self.q(f"SELECT state FROM dag_run WHERE dag_id = '{DAG}' AND run_id = '{run_id}'")
        return rows[0][0] if rows else None

    def duration(self, dag, where):
        return [float(r[0]) for r in self.q(
            f"SELECT extract(epoch FROM end_date - start_date) FROM dag_run WHERE dag_id = '{dag}' AND {where}")]


class Test(Demo):
    def __init__(self, host, port):
        super().__init__(host, port)
        self.src, self.runs = Source(), Runs()
        self.data = {"started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "checks": []}

    def check(self, n, label, ok, detail=""):
        self.current = n
        super().check(f"({n}) {label}", ok, detail)
        self.data["checks"].append([n, label, bool(ok), str(detail)])
        self.save()

    def save(self):
        OUT.parent.mkdir(parents=True, exist_ok=True)
        OUT.write_text(json.dumps(self.data, ensure_ascii=False, indent=1) + "\n")

    def log(self, text):
        print(f"[{datetime.now():%H:%M:%S}] {text}", flush=True)

    # -------------------------------------------------------- chờ
    def wait(self, what, cond, timeout=1800, every=3):
        t0 = time.time()
        while time.time() - t0 < timeout:
            got = cond()
            if got:
                return got
            time.sleep(every)
        raise TimeoutError(f"quá {timeout}s chưa thấy: {what}")

    def wait_day(self, n, states=("success",)):
        """Chờ lần chạy của ngày n kết thúc; kết thúc ở trạng thái khác states thì dừng kịch bản."""
        d = day(n)

        def done():
            run = self.runs.scheduled().get(d)
            return run if run and run[1] in ("success", "failed") else None
        run_id, state = self.wait(f"{DAG} {d} kết thúc", done)
        if state not in states:
            bad = {t: s for t, s in self.runs.tasks(run_id).items() if s[0] not in ("success", "")}
            raise RuntimeError(f"{DAG} {d} kết thúc {state}: {bad}")
        self.log(f"{d} {state}")
        return run_id

    def trigger_day(self, d):
        run_id = f"test__{d}__{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
        self.airflow("dags", "trigger", DAG, "--run-id", run_id, "-c", json.dumps({"day": d}))
        state = self.wait(f"chạy lại {d}", lambda: s if (s := self.runs.state(run_id)) in ("success", "failed") else None)
        self.log(f"chạy lại {d}: {state}")
        return state

    def clear(self, run_id):
        self.airflow("dags", "clear", DAG, "--run-id", run_id, "--yes")

    # -------------------------------------------------------- số liệu lakehouse
    def rows_of(self, d):
        """Số dòng của ngày d ở (Bronze, cách ly, Silver, fact)."""
        nxt = f"TIMESTAMP '{d} 00:00:00' + INTERVAL '1' DAY"
        in_day = f"transaction_ts >= TIMESTAMP '{d} 00:00:00' AND transaction_ts < {nxt}"
        return self.one(f"SELECT (SELECT count(*) FROM {BRONZE} WHERE _batch_id = '{d}'), "
                        f"(SELECT count(*) FROM ops.pipeline.quarantine_transactions WHERE _batch_id = '{d}'), "
                        f"(SELECT count(*) FROM {SILVER} WHERE {in_day}), (SELECT count(*) FROM {FACT} WHERE {in_day})")

    def month_fact(self):
        return self.one(f"SELECT count(*), coalesce(sum(amount), 0) FROM {FACT} WHERE {ts_range(MONTH, MONTH)}")

    def fingerprints(self, month=MONTH):
        """{bảng: (số dòng, checksum)} của tháng ở mọi tầng, chỉ các cột nghiệp vụ. Fact: merchant_key thay bằng
        merchant_id, vì khóa thay thế của merchant chỉ xuất hiện trong tháng phụ thuộc thứ tự nạp."""
        def cols(table, skip):
            c, s, t = table.split(".")
            return [r[0] for r in self.rows(f"SELECT column_name FROM {c}.information_schema.columns WHERE "
                                            f"table_schema = '{s}' AND table_name = '{t}' ORDER BY ordinal_position")
                    if r[0] not in skip]
        tech = ("_batch_id", "_updated_at", "_ingested_at", "_source", "batch_id", "merchant_key")
        out = {}
        b = ", ".join(cols(BRONZE, tech))
        out[BRONZE] = self.one(f"SELECT count(*), to_hex(checksum(row({b}))) FROM {BRONZE} "
                               f"WHERE substr(_batch_id, 1, 7) = '{month}'")
        s = ", ".join(cols(SILVER, tech))
        out[SILVER] = self.one(f"SELECT count(*), to_hex(checksum(row({s}))) FROM {SILVER} "
                               f"WHERE {ts_range(month, month)}")
        f = ", ".join(f"f.{c}" for c in cols(FACT, tech))
        out[FACT] = self.one(f"SELECT count(*), to_hex(checksum(row({f}, m.merchant_id))) FROM {FACT} AS f "
                             f"LEFT JOIN gold.card.dim_merchant AS m ON f.merchant_key = m.merchant_key "
                             f"WHERE {ts_range(month, month, 'f.transaction_ts')}")
        for name in MARTS:
            t = f"gold.card.mart_{name}"
            out[t] = self.one(f"SELECT count(*), to_hex(checksum(row({', '.join(cols(t, ()))}))) FROM {t} "
                              f"WHERE month = DATE '{month}-01'")
        return {k: list(v) for k, v in out.items()}

    def files(self):
        """Số file dữ liệu của tháng ở Bronze, Silver, fact và của dq_results; thời gian truy vấn (trung vị 5)."""
        m = (int(MONTH[:4]) - 1970) * 12 + int(MONTH[5:]) - 1         # giá trị partition month() của Iceberg
        out = {}
        for label, table, where in (
                ("Bronze 2019-10", BRONZE, f"substr(partition._batch_id, 1, 7) = '{MONTH}'"),
                ("Silver 2019-10", SILVER, f"partition.transaction_ts_month = {m}"),
                ("fact 2019-10", FACT, f"partition.transaction_ts_month = {m}"),
                ("ops dq_results", "ops.pipeline.dq_results", "true")):
            n, size = self.one(f"SELECT count(*), coalesce(sum(file_size_in_bytes), 0) FROM {meta(table, 'files')} "
                               f"WHERE {where}")
            out[label] = {"files": n, "kib": round(size / 1024)}
        month = ts_range(MONTH, MONTH)
        queries = {"Silver 2019-10": f"SELECT count(*), sum(amount), count(DISTINCT card_id) FROM {SILVER} WHERE {month}",
                   "fact 2019-10": f"SELECT count(*), sum(amount), count(DISTINCT card_key) FROM {FACT} WHERE {month}",
                   "Bronze 2019-10": f"SELECT count(*), count(DISTINCT card_id) FROM {BRONZE} "
                                     f"WHERE _batch_id LIKE '{MONTH}%'",
                   "ops dq_results": "SELECT rule_id, max_by(status, created_at) FROM ops.pipeline.dq_results "
                                     "GROUP BY rule_id"}
        for label, sql in queries.items():
            self.q(sql)
            out[label]["ms"] = statistics.median(self.q(sql)[2]["elapsedTimeMillis"] for _ in range(5))
        return out


# ---------------------------------------------------------------- kịch bản

def prepare(t, reset):
    busy = t.busy_dags()
    if busy:
        raise SystemExit("Airflow đang có DAG chạy: " + "; ".join(busy))
    if t.runs.scheduled():
        if not reset:
            raise SystemExit(f"{DAG} đã có lịch sử chạy; chạy lại từ đầu thì thêm RESET=1 (xóa lịch sử của {DAG})")
        t.airflow("dags", "pause", DAG)
        t.airflow("dags", "delete", DAG, "--yes")
        t.airflow("dags", "reserialize")
    batches = {r[0] for r in t.rows(f"SELECT DISTINCT _batch_id FROM {BRONZE} WHERE substr(_batch_id, 1, 7) = '{MONTH}'")}
    if batches != {MONTH}:
        t.log(f"{MONTH} chưa được nạp nguyên tháng ({len(batches)} batch): nạp lại bằng dag_monthly để có mốc so sánh")
        drop_month(t)
        state, _ = t.trigger_and_wait("dag_monthly", {"month": MONTH})
        if state != "success":
            raise RuntimeError("dag_monthly không thành công, không có mốc so sánh")
    t.src.prepare()


def drop_month(t):
    t0 = time.time()
    p = subprocess.run([*COMPOSE, "exec", "-T", "airflow-scheduler", "python", "/opt/airflow/spark/maintenance/rebuild.py",
                        "drop", "--month", MONTH], capture_output=True, text=True)
    if p.returncode:
        raise RuntimeError(f"rebuild.py drop: {(p.stdout + p.stderr)[-800:]}")
    for line in p.stdout.splitlines():
        if line.startswith("[rebuild]"):
            print(f"  {line}")
    return round(time.time() - t0)


def scenario(t):
    src, runs, data = t.src, t.runs, t.data
    source0 = src.fingerprint()
    base = t.fingerprints()
    data["baseline"], data["source"] = base, list(source0)
    n_day = {n: src.count(day(n)) for n in range(1, DAYS + 1)}
    monthly = runs.duration("dag_monthly", f"state = 'success' AND (conf->>'month' = '{MONTH}' OR "
                                           f"data_interval_start = '{MONTH}-01')")
    data["monthly_seconds"] = monthly[-1] if monthly else None
    t.log(f"mốc so sánh (nạp nguyên tháng): {fmt_n(base[SILVER][0])} giao dịch")

    t.log(f"gỡ {MONTH} khỏi lakehouse")
    data["drop_seconds"] = drop_month(t)
    t.check(2, f"Gỡ {MONTH}: không tầng nào còn giao dịch của tháng",
            t.month_fact()[0] == 0 and t.one(f"SELECT count(*) FROM {SILVER} WHERE {ts_range(MONTH, MONTH)}")[0] == 0
            and t.one(f"SELECT count(*) FROM {BRONZE} WHERE substr(_batch_id, 1, 7) = '{MONTH}'")[0] == 0,
            f"{data['drop_seconds']}s")
    # Sau khi gỡ: rebuild.py drop từ chối gỡ khi nguồn thiếu so với Bronze
    t.log("giữ tạm ở nguồn: 5 giao dịch ngày 05, 3 giao dịch ngày 08, cả ngày 12; làm hỏng 10 amount ngày 22, "
          "60 kênh ngày 25")
    late, very_late = src.hold("late", day(5), 5), src.hold("very_late", day(8), 3)
    missing = src.hold("missing", day(12))
    src.hold("bad_amount", day(22), 10, "amount = 'N/A'")
    src.hold("bad_channel", day(25), 60, "use_chip = 'Contactless Transaction'")
    t.airflow("dags", "unpause", DAG)

    # 1. một đêm bình thường
    t.wait_day(1)
    got = t.rows_of(day(1))
    t.check(1, "Ngày 01: nguồn = Bronze = Silver + cách ly = fact", got == (n_day[1], 0, n_day[1], n_day[1]),
            f"nguồn {n_day[1]}, Bronze {got[0]}, cách ly {got[1]}, Silver {got[2]}, fact {got[3]}")

    # 4. đến muộn một, hai ngày
    t.wait_day(5)
    short = t.rows_of(day(5))
    src.restore("late")
    t.log(f"nguồn đã có lại {late} giao dịch của {day(5)}")
    t.wait_day(7)
    full = t.rows_of(day(5))
    t.check(4, f"Ngày 05 thiếu {late} giao dịch khi chạy, các đêm sau tự bổ sung tới fact",
            short[3] == n_day[5] - late and full == (n_day[5], 0, n_day[5], n_day[5]),
            f"fact {short[3]} → {full[3]}, nguồn {n_day[5]}")

    # 6. nguồn chưa có dữ liệu
    def sensor_waiting():
        run = runs.scheduled().get(day(12))
        return run and runs.tasks(run[0]).get("check_source_day", ("",))[0] == "up_for_reschedule"
    t.wait("ngày 12 chờ nguồn", sensor_waiting)
    time.sleep(90)
    still, ahead = sensor_waiting(), [d for d in runs.scheduled() if d > day(12)]
    empty = t.rows_of(day(12))
    t.check(6, "Ngày 12 chưa có ở nguồn: DAG chờ, không ghi gì, không chạy vượt sang ngày sau",
            still and not ahead and empty == (0, 0, 0, 0), f"sensor up_for_reschedule, {sum(empty)} dòng được ghi")
    src.restore("missing")
    t.log(f"nguồn đã có lại {missing} giao dịch của {day(12)}")
    t.wait_day(12)
    got = t.rows_of(day(12))
    t.check(6, "Nguồn có dữ liệu thì tự chạy tiếp", got == (n_day[12], 0, n_day[12], n_day[12]), f"fact {got[3]} dòng")

    # 5. sự cố hạ tầng: kill driver Spark
    def silver_running():
        run = runs.scheduled().get(day(16))
        return run and runs.tasks(run[0]).get("silver_transform", ("",))[0] == "running"
    t.wait("ngày 16 đang chạy silver_transform", silver_running, every=1)
    time.sleep(8)
    subprocess.run(["docker", "kill", "spark-connect"], capture_output=True)
    t.log("đã kill spark-connect khi ngày 16 đang dựng Silver")
    time.sleep(5)
    subprocess.run([*COMPOSE, "up", "-d", "--wait", "spark-connect"], capture_output=True)
    run = t.wait_day(16)
    tries = {k: v[1] for k, v in runs.tasks(run).items() if v[1] > 1 and k != "check_source_day"}
    got = t.rows_of(day(16))
    t.check(5, "Ngày 16 bị kill driver Spark: task tự thử lại, dữ liệu đủ và không nhân đôi",
            tries and got == (n_day[16], 0, n_day[16], n_day[16]),
            f"thử lại {tries}, fact {got[3]}/{n_day[16]} dòng")

    # 5. tạm dừng rồi bật lại
    t.wait_day(18)
    t.airflow("dags", "pause", DAG)
    t.log("tạm dừng DAG")
    time.sleep(180)
    paused = [d for d, (_, s) in runs.scheduled().items() if s == "success"]
    t.airflow("dags", "unpause", DAG)
    t.log(f"bật lại DAG (lúc dừng đã xong tới {max(paused)})")
    data["paused_at"] = max(paused)

    # 4. đến rất muộn: trả lại sau ngày 20, cách ngày 08 12 ngày
    t.wait_day(20)
    src.restore("very_late")
    t.log(f"nguồn đã có lại {very_late} giao dịch của {day(8)}")
    order = runs.q(f"SELECT to_char(data_interval_start AT TIME ZONE 'UTC', 'YYYY-MM-DD') FROM dag_run WHERE "
                   f"dag_id = '{DAG}' AND run_type = 'scheduled' ORDER BY start_date")
    order = [r[0] for r in order][:20]
    t.check(5, "Dừng DAG sau ngày 18 rồi bật lại: các ngày chạy bù đúng thứ tự, không sót",
            max(paused) <= day(19) and order == [day(n) for n in range(1, 21)], f"{len(order)} ngày liền nhau")

    # 7. bản ghi lỗi dưới ngưỡng
    t.wait_day(22)
    got = t.rows_of(day(8))
    t.check(4, f"{very_late} giao dịch ngày 08 đến muộn 12 ngày: đêm kế tiếp tự bổ sung tới fact",
            got == (n_day[8], 0, n_day[8], n_day[8]), f"fact {got[3]}/{n_day[8]}")
    got = t.rows_of(day(22))
    src.restore("bad_amount")
    t.log("nguồn đã sửa 10 amount của ngày 22")
    t.check(7, "Ngày 22 có 10 amount hỏng: chỉ 10 bản ghi đó bị cách ly, phần còn lại vào fact",
            got == (n_day[22], 10, n_day[22] - 10, n_day[22] - 10), f"cách ly {got[1]}, fact {got[3]}/{n_day[22]}")
    t.wait_day(24)
    got, before_block = t.rows_of(day(22)), t.month_fact()
    # 4. xóa ở nguồn sau khi đã nạp: updated_at không cho thấy, chỉ chốt tháng mới phát hiện được
    gone = src.hold("gone", day(10), 3)
    t.log(f"đã xóa {gone} giao dịch của {day(10)} ở nguồn")
    t.check(7, "Nguồn sửa xong, các đêm sau tự đưa 10 bản ghi ra khỏi vùng cách ly",
            got == (n_day[22], 0, n_day[22], n_day[22]), f"cách ly {got[1]}, fact {got[3]}/{n_day[22]}")

    # 7. vượt ngưỡng: BLOCK
    run25 = t.wait_day(25, states=("failed",))
    src.restore("bad_channel")
    t.log("nguồn đã sửa 60 kênh của ngày 25")
    tasks = runs.tasks(run25)
    # on_failure_callback ghi pipeline_runs sau khi task đã ở trạng thái failed (mở một Spark session)
    rep = t.wait("báo cáo BLOCKED của ngày 25", lambda: t.rows(
        f"SELECT status, failed_task, message FROM ops.pipeline.pipeline_runs WHERE dag_id = '{DAG}' "
        f"AND run_id = '{run25}' ORDER BY finished_at DESC LIMIT 1"), timeout=180)
    gold_built = tasks.get("gold_build", ("",))[0] in ("success", "running")
    blocked_fact = t.rows_of(day(25))[3]
    t.check(7, "Ngày 25 có 60 giao dịch kênh lạ (> 1%): BLOCK ở dq_silver, Gold không được dựng",
            rep and rep[0][0] == "BLOCKED" and rep[0][1] == "dq_silver" and "R07 BLOCK" in rep[0][2]
            and not gold_built, f"{rep[0][2][:110] if rep else 'không có báo cáo'}; không thử lại ("
                                f"{tasks['dq_silver'][1]} lần)")
    data["blocked"] = {"fact_day": blocked_fact, "month_before": [before_block[0], str(before_block[1])]}
    t.clear(run25)

    # chờ hết tháng; các ngày 26–30 bị chặn theo (nạp lại ngày 25 trước khi nguồn sửa) thì chạy lại
    cleared = [day(25)]

    def rest_done():
        sch = runs.scheduled()
        for n in range(25, DAYS):
            run = sch.get(day(n))
            if run and run[1] == "failed" and cleared.count(day(n)) < 3:
                cleared.append(day(n))
                t.log(f"{day(n)} cũng dừng: chạy lại")
                t.clear(run[0])
        return all(sch.get(day(n), ("", ""))[1] == "success" for n in range(25, DAYS))
    t.wait("các ngày 25–30 thành công", rest_done, timeout=3600, every=10)
    got = t.rows_of(day(25))
    t.check(7, "Nguồn sửa xong, chạy lại: ngày 25 vào đủ", got == (n_day[25], 0, n_day[25], n_day[25]),
            f"fact {got[3]}/{n_day[25]}; các lần phải chạy lại: {', '.join(cleared)}")

    # 4. chốt tháng
    run31 = t.wait_day(31, states=("failed", "success"))
    close = t.rows("SELECT max_by(status, created_at), max_by(details, created_at) FROM ops.pipeline.dq_results "
                   f"WHERE batch_id = '{MONTH}' AND rule_id = 'R10.1'")[0]
    t.check(4, f"{gone} giao dịch ngày 10 bị xóa ở nguồn sau khi nạp: chốt tháng BLOCK và chỉ đúng ngày",
            runs.state(run31) == "failed" and close[0] == "BLOCK" and day(10) in close[1]
            and close[1].count("(nguồn") == 1, close[1])
    state = t.trigger_day(day(10))
    t.clear(run31)
    time.sleep(5)
    t.wait("ngày 31 chạy lại xong", lambda: runs.state(run31) in ("success", "failed"))
    got, left = t.rows_of(day(10)), n_day[10] - gone
    t.check(4, "Chạy lại ngày 10 rồi chốt tháng: PASS, 3 giao dịch biến mất ở mọi tầng",
            state == "success" and runs.state(run31) == "success" and got == (left, 0, left, left),
            f"fact {got[3]}/{left}")
    src.restore("gone")
    state = t.trigger_day(day(31))
    got = t.rows_of(day(10))
    t.check(4, "Nguồn có lại 3 giao dịch đó: chạy ngày 31 tự nạp lại ngày 10",
            state == "success" and got == (n_day[10], 0, n_day[10], n_day[10]), f"fact {got[3]}/{n_day[10]}")

    # 2. so với nạp nguyên tháng
    final = t.fingerprints()
    data["daily"] = final
    same = {k: final[k] == base[k] for k in base}
    t.check(2, "Sau 31 ngày: số dòng và checksum mọi tầng trùng với nạp nguyên tháng", all(same.values()),
            f"{sum(same.values())}/{len(same)} bảng" + ("" if all(same.values()) else
                                                        f"; lệch {[k for k, v in same.items() if not v]}"))
    r11 = t.one(f"SELECT max_by(status, created_at), max_by(details, created_at) FROM ops.pipeline.dq_results "
                f"WHERE batch_id = '{MONTH}' AND rule_id = 'R11'")
    t.check(2, "R11 của tháng: Silver = fact = mart", r11[0] == "PASS", r11[1])
    t.check(2, "Nguồn trở lại nguyên vẹn sau kịch bản", src.fingerprint() == source0, f"{source0[0]} giao dịch")

    # 3. chạy lại một ngày
    state = t.trigger_day(day(15))
    again = t.fingerprints()
    t.check(3, "Chạy lại ngày 15: checksum mọi tầng không đổi", state == "success" and again == final,
            f"{sum(again[k] == final[k] for k in final)}/{len(final)} bảng")

    # 8. file nhỏ
    data["files_before"] = t.files()
    state, secs = t.trigger_and_wait("dag_maintenance", {})
    data["files_after"], data["maintenance_seconds"] = t.files(), round(secs)
    b, a = data["files_before"], data["files_after"]
    t.check(8, "dag_maintenance gộp file nhỏ của Silver, dữ liệu không đổi",
            state == "success" and a["Silver 2019-10"]["files"] <= b["Silver 2019-10"]["files"]
            and t.fingerprints() == final,
            "; ".join(f"{k} {b[k]['files']} → {a[k]['files']} file" for k in b))
    timings(t)


def timings(t):
    """Thời gian mỗi đêm: chỉ các ngày không có sự cố (mọi task chạy đúng một lần)."""
    nights, per_task = [], {}
    for d, (run_id, state) in t.runs.scheduled().items():
        tasks = t.runs.tasks(run_id)
        if state != "success" or any(v[1] > 1 for v in tasks.values()) or d in (day(12), t.data["paused_at"]):
            continue
        total = t.runs.duration(DAG, f"run_id = '{run_id}'")[0]
        # Đêm bị tạm dừng giữa chừng tính cả thời gian dừng: bỏ
        if d == day(19):
            continue
        nights.append((d, round(total, 1)))
        for k, v in tasks.items():
            per_task.setdefault(k, []).append(v[2])
    t.data["nights"] = nights
    t.data["task_seconds"] = {k: round(statistics.median(v), 1) for k, v in per_task.items()}
    t.data["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    t.save()


# ---------------------------------------------------------------- báo cáo

def vn(x, digits=0):
    return f"{x:,.{digits}f}".replace(",", " ").replace(".", ",").replace(" ", ".")


def report(data):
    ok = sum(c[2] for c in data["checks"])
    lines = ["# Kết quả kịch bản chạy theo ngày", "",
             f"Sinh bởi `make test-daily` từ [daily_test/results.json](daily_test/results.json), chạy "
             f"{data['started_at'][:16].replace('T', ' ')} UTC. {ok}/{len(data['checks'])} tiêu chí đạt. "
             "Cách làm và nhận xét: [week11.md](week11.md).", "",
             "| # | Tình huống | Tiêu chí | Kết quả | Chi tiết |", "|---|---|---|---|---|"]
    for n, label, good, detail in sorted(data["checks"], key=lambda c: c[0]):
        lines.append(f"| {n} | {TITLES[n]} | {label} | {'Đạt' if good else '**Không đạt**'} | "
                     f"{detail.replace('|', '/')} |")
    if data.get("nights"):
        secs = [s for _, s in data["nights"]]
        lines += ["", "## Thời gian mỗi đêm", "",
                  f"Trung vị {vn(statistics.median(secs))} giây trên {len(secs)} đêm không có sự cố "
                  f"({vn(min(secs))}–{vn(max(secs))} giây)."
                  + (f" Nạp nguyên tháng bằng `dag_monthly` mất {vn(data['monthly_seconds'])} giây."
                     if data.get("monthly_seconds") else ""), "",
                  "| Bước | Trung vị (giây) |", "|---|---:|"]
        order = ["check_source_day", "extract_to_bronze", "reconcile_src_bronze", "silver_transform", "dq_silver",
                 "gold_build", "refresh_marts", "reconcile_silver_gold", "publish_run_report"]
        lines += [f"| `{k}` | {vn(data['task_seconds'][k], 1)} |" for k in order if k in data["task_seconds"]]
    if data.get("files_after"):
        lines += ["", "## File nhỏ, trước và sau `dag_maintenance`", "",
                  "| Phạm vi | File trước | File sau | Dung lượng trước (KiB) | Dung lượng sau (KiB) | "
                  "Truy vấn trước (ms) | Truy vấn sau (ms) |", "|---|---:|---:|---:|---:|---:|---:|"]
        for k, b in data["files_before"].items():
            a = data["files_after"][k]
            lines.append(f"| {k} | {b['files']} | {a['files']} | {vn(b['kib'])} | {vn(a['kib'])} | "
                         f"{vn(b['ms'])} | {vn(a['ms'])} |")
    REPORT.write_text("\n".join(lines) + "\n")
    print(f"đã ghi {REPORT.relative_to(ROOT)}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", nargs="?", default="run", choices=("run", "report", "restore"))
    ap.add_argument("--reset", action="store_true", help=f"xóa lịch sử chạy {DAG} của lần trước rồi chạy lại từ đầu")
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=8082)
    args = ap.parse_args()
    if args.cmd == "report":
        return report(json.loads(OUT.read_text()))
    if args.cmd == "restore":
        print(f"đã trả {Source().finish()} giao dịch về nguồn")
        return 0

    t = Test(args.host, args.port)
    prepare(t, args.reset)
    try:
        scenario(t)
    except BaseException:
        t.log(f"kịch bản dừng giữa chừng: tạm dừng {DAG}, trả lại dữ liệu nguồn")
        t.airflow("dags", "pause", DAG)
        raise
    finally:
        n = t.src.finish()
        if n:
            t.log(f"đã trả {n} giao dịch còn giữ về nguồn")
        t.save()
    report(t.data)
    bad = [c for c in t.data["checks"] if not c[2]]
    print(f"\n{len(t.data['checks']) - len(bad)}/{len(t.data['checks'])} tiêu chí đạt")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
