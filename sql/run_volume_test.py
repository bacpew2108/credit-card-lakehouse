"""Chạy dag_daily qua 6 ngày có lượng giao dịch tăng dần: 10k, 50k, 100k, 150k, 200k, 500k (make test-volume).

    python sql/run_volume_test.py run       # sinh dữ liệu → chạy từng đêm → đối chiếu → docs/volume_test.md
    python sql/run_volume_test.py report    # dựng lại docs/volume_test.md từ docs/volume_test/results.json
    python sql/run_volume_test.py clean     # gỡ 2019-11 khỏi lakehouse và xóa giao dịch thử ở nguồn

Các ngày là 2019-11-01 → 06, ngay sau ngày cuối của bộ dữ liệu gốc, nên dữ liệu cũ không bị đụng tới. Giao dịch thử
là giao dịch thật của năm 2019, mỗi giao dịch dùng tối đa một lần: giữ giờ, khách hàng, thẻ, số tiền, merchant, kênh,
lỗi; đổi ngày và đổi id (từ ID_BASE trở lên). Bỏ thẻ hết hạn trước tháng 11/2019, vì đổi ngày sẽ làm chúng vi phạm R14.

Mỗi đêm: đưa giao dịch của ngày D vào PostgreSQL rồi chạy dag_daily cho D. Nguồn không có thay đổi ở ngày cũ nên mỗi
đêm chỉ phải xử lý đúng ngày D. results_before.json là số đo cùng kịch bản trước khi tối ưu (mỗi đêm nạp lại 3 ngày,
dựng lại fact cả tháng và mart cả năm), dùng làm cột so sánh. Số dòng, tổng tiền từng ngày được so với DuckDB trên file CSV.

run chạy tiếp được: ngày đã nạp và có kết quả trong results.json thì bỏ qua. Thêm một ngày vào cuối VOLUMES rồi
chạy lại thì chỉ ngày đó được nạp; giao dịch của các ngày trước giữ nguyên.

data/raw_volume chứa cả bộ gốc cộng các ngày thử, để đối chiếu Q1–Q10: make verify-queries DATA_DIR=data/raw_volume
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from run_daily_test import BRONZE, DAG, MONTH as LAST_MONTH, Source, Test, vn
from run_demo import COMPOSE, FACT, fmt_n

ROOT = Path(__file__).resolve().parent.parent
RAW, DATA = ROOT / "data" / "raw", ROOT / "data" / "raw_volume"
OUT = ROOT / "docs" / "volume_test" / "results.json"
BEFORE = OUT.with_name("results_before.json")
REPORT = ROOT / "docs" / "volume_test.md"
MONTH = "2019-11"
VOLUMES = {f"{MONTH}-{n:02d}": v for n, v in enumerate((10_000, 50_000, 100_000, 150_000, 200_000, 500_000), 1)}
LOOKBACK = 1                    # mặc định của dag_daily
ID_BASE = 1_000_000_000         # id gốc ≤ 23.761.874, bộ ×9 ≤ 264 triệu; cột INT tới 2,1 tỷ
STEPS = ["check_source_day", "extract_to_bronze", "reconcile_src_bronze", "silver_transform", "dq_silver",
         "gold_build", "refresh_marts", "reconcile_silver_gold", "publish_run_report"]


def day_ranges(volumes):
    """{ngày: (từ, đến)}: khoảng số thứ tự (từ 1, gồm hai đầu) của các giao dịch được chọn cho từng ngày."""
    out, start = {}, 1
    for d, n in volumes.items():
        out[d] = (start, start + n - 1)
        start += n
    return out


def window(d, volumes, lookback=LOOKBACK):
    """Số giao dịch dag_daily xử lý khi chạy ngày d: d và các ngày trước nó trong lookback."""
    days = list(volumes)
    i = days.index(d)
    return sum(volumes[x] for x in days[max(0, i - lookback + 1):i + 1])


# ---------------------------------------------------------------- dữ liệu

def generate(raw=RAW, out=DATA, volumes=VOLUMES, full=True):
    """Ghi out/day_<ngày>.csv cho từng ngày, cùng định dạng transactions_data.csv. full: thêm bộ gốc + các ngày thử."""
    import duckdb

    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()

    def read(name):
        return (f"read_csv('{raw / name}', all_varchar = true, header = true, "
                "delim = ',', quote = '\"', escape = '\"')")
    cases = " ".join(f"WHEN rn <= {last} THEN '{d}'" for d, (_, last) in day_ranges(volumes).items())
    total = sum(volumes.values())
    # md5(id) cho thứ tự ngẫu nhiên nhưng cố định: chạy lại ra đúng bộ dữ liệu cũ
    con.execute(f"""
        CREATE TEMP TABLE picked AS
        SELECT t.*, CASE {cases} END AS day FROM (
            SELECT t.*, row_number() OVER (ORDER BY md5(t.id), t.id) AS rn
            FROM {read('transactions_data.csv')} AS t
            JOIN {read('cards_data.csv')} AS c ON t.card_id = c.id
            WHERE t.date >= '2019-01-01' AND t.date < '2020-01-01'
              AND strptime(c.expires, '%m/%Y') >= DATE '{MONTH}-01') AS t
        WHERE rn <= {total}""")
    got = con.execute("SELECT count(*) FROM picked").fetchone()[0]
    if got != total:
        raise SystemExit(f"bộ gốc chỉ có {got} giao dịch phù hợp, cần {total}")
    con.execute(f"""
        CREATE TEMP TABLE new AS
        SELECT day, ({ID_BASE} + row_number() OVER (ORDER BY day, substr(date, 12), id::INTEGER))::VARCHAR AS id,
               day || substr(date, 11) AS date, * EXCLUDE (id, date, day, rn) FROM picked""")
    for d in volumes:
        con.execute(f"COPY (SELECT * EXCLUDE (day) FROM new WHERE day = '{d}' ORDER BY id::INTEGER) "
                    f"TO '{out / f'day_{d}.csv'}' (HEADER, DELIMITER ',')")
    if full:
        with open(out / "transactions_data.csv", "wb") as f:
            with open(raw / "transactions_data.csv", "rb") as src:
                shutil.copyfileobj(src, f, 8 << 20)
                src.seek(-1, os.SEEK_END)
                if src.read(1) != b"\n":
                    f.write(b"\n")
            for d in volumes:
                with open(out / f"day_{d}.csv", "rb") as src:
                    src.readline()
                    shutil.copyfileobj(src, f, 8 << 20)
        for name in ("users_data.csv", "cards_data.csv", "mcc_codes.json"):
            if (raw / name).exists():
                shutil.copy2(raw / name, out / name)


def expected(d, out=DATA):
    """(số giao dịch, tổng tiền) của một ngày, tính bằng DuckDB trên CSV."""
    import duckdb
    return duckdb.sql(f"SELECT count(*), sum(replace(amount, '$', '')::DECIMAL(12, 2)) FROM read_csv("
                      f"'{out / f'day_{d}.csv'}', all_varchar = true, header = true, delim = ',', quote = '\"', "
                      "escape = '\"')").fetchone()


def load_day(d):
    """COPY giao dịch của ngày d vào PostgreSQL → số giây."""
    path = DATA / f"day_{d}.csv"
    with open(path) as f:
        cols = f.readline().strip()
    t0 = time.time()
    with open(path, "rb") as f:
        p = subprocess.run([*COMPOSE, "exec", "-T", "postgres-source", "sh", "-c",
                            'psql -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" '
                            f'-c "COPY transactions ({cols}) FROM STDIN (FORMAT csv, HEADER MATCH)"'],
                           stdin=f, capture_output=True, text=True)
    if p.returncode:
        raise RuntimeError(f"COPY {d}: {p.stderr.strip()[-400:]}")
    return round(time.time() - t0, 1)


# ---------------------------------------------------------------- kịch bản

class VolumeTest(Test):
    def check(self, label, ok, detail=""):
        print(f"  [{'ĐẠT' if ok else 'KHÔNG ĐẠT'}] {label}: {detail}", flush=True)
        self.data["checks"].append([label, bool(ok), str(detail)])
        self.save()

    def save(self):
        OUT.parent.mkdir(parents=True, exist_ok=True)
        OUT.write_text(json.dumps(self.data, ensure_ascii=False, indent=1, default=str) + "\n")

    def night(self, d, lookback=LOOKBACK):
        """Chạy dag_daily cho ngày d → số đo của lần chạy."""
        run_id = f"volume__{d}__{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
        load = os.getloadavg()[0]
        self.airflow("dags", "trigger", DAG, "--run-id", run_id, "-c", json.dumps({"day": d, "lookback": lookback}))
        state = self.wait(f"{DAG} {d}", lambda: s if (s := self.runs.state(run_id)) in ("success", "failed") else None,
                          timeout=3600)
        tasks = self.runs.tasks(run_id)
        secs = self.runs.duration(DAG, f"run_id = '{run_id}'")[0]
        self.log(f"{d} (lookback {lookback}): {state}, {secs:.0f}s")
        return {"day": d, "state": state, "seconds": round(secs, 1), "window": window(d, VOLUMES, lookback),
                "processed": self.processed(run_id), "tasks": {k: round(v[2], 1) for k, v in tasks.items()}, "retries": sum(v[1] > 1 for v in tasks.values()),
                "load_before": round(load, 1), "load_after": round(os.getloadavg()[0], 1)}

    def processed(self, run_id):
        """Số giao dịch lần chạy thật sự nạp vào Bronze (mọi ngày)."""
        return int(self.one("SELECT coalesce(sum(row_count), 0) FROM ops.pipeline.ingestion_log "
                            f"WHERE run_id = '{run_id}'")[0])

    def day_amount(self, d):
        return self.one(f"SELECT coalesce(sum(amount), 0) FROM {FACT} WHERE transaction_ts >= TIMESTAMP '{d} 00:00:00' "
                        f"AND transaction_ts < TIMESTAMP '{d} 00:00:00' + INTERVAL '1' DAY")[0]

    def dq(self, d):
        """[(rule, trạng thái, vi phạm, số dòng xét, chi tiết)] các rule không PASS của ngày d, kết quả mới nhất."""
        return [list(r) for r in self.rows(
            "SELECT rule_id, max_by(status, created_at), max_by(failed_count, created_at), "
            "max_by(checked_count, created_at), max_by(details, created_at) FROM ops.pipeline.dq_results "
            f"WHERE batch_id = '{d}' GROUP BY rule_id HAVING max_by(status, created_at) <> 'PASS' ORDER BY rule_id")]


def prepare(t):
    busy = t.busy_dags()
    if busy:
        raise SystemExit("Airflow đang có DAG chạy: " + "; ".join(busy))
    if f"{LAST_MONTH}-31" not in t.runs.scheduled():
        raise SystemExit(f"{DAG} chưa chạy hết lịch tới {LAST_MONTH}-31: bật DAG lên sẽ kéo theo các lần chạy bù đó. "
                         "Chạy `make test-daily` trước")
    loaded = [r[0] for r in t.rows(f"SELECT DISTINCT _batch_id FROM {BRONZE} WHERE _batch_id >= '{MONTH}' "
                                   "AND _batch_id < '2020' ORDER BY 1")]
    old = json.loads(OUT.read_text()) if OUT.exists() else {}
    if loaded and loaded != done_days(old):
        raise SystemExit(f"{MONTH} đang có {', '.join(loaded)}, không khớp các đêm thành công trong {OUT.name}: "
                         "chạy `make test-volume PART=clean` rồi chạy lại")
    if loaded:
        t.data = resume(old)
    return [d for d in VOLUMES if d not in loaded]


def done_days(data):
    return [x["day"] for x in data.get("nights", []) if x["state"] == "success"]


def resume(old):
    """Kết quả cũ để chạy tiếp: giữ các đêm thành công và tiêu chí của riêng từng ngày, bỏ tiêu chí tổng (tính lại)."""
    days = done_days(old)
    return old | {"nights": [x for x in old["nights"] if x["day"] in days],
                  "checks": [c for c in old["checks"] if c[0][:10] in days or c[0].startswith("Chạy lại riêng")]}


def scenario(t, todo):
    data = t.data
    t.log(f"sinh dữ liệu từ data/raw; cần nạp: {', '.join(todo) or 'không có ngày nào'}")
    generate()
    old = t.fingerprints()                      # 2019-10 ở 9 bảng: không được đổi
    old_where = f"transaction_ts < TIMESTAMP '{MONTH}-01 00:00:00'"
    old_fact = t.one(f"SELECT count(*), sum(amount) FROM {FACT} WHERE {old_where}")
    t.airflow("dags", "unpause", DAG)
    data.setdefault("nights", [])
    for d in todo:
        n = VOLUMES[d]
        # Đã có đủ ở nguồn khi lần chạy trước dừng sau bước nạp nguồn
        load_s = 0 if t.src.count(d) == n else load_day(d)
        night = t.night(d) | {"rows": n, "source_load_seconds": load_s}
        want = expected(d)
        got, amount = t.rows_of(d), t.day_amount(d)
        night |= {"counts": got, "amount": amount, "dq": t.dq(d)}
        data["nights"].append(night)
        t.check(f"{d}, {fmt_n(n)} giao dịch: CSV = Bronze = Silver = fact, tổng tiền khớp",
                night["state"] == "success" and want == (n, Decimal(amount)) and got == (n, 0, n, n),
                f"Bronze {fmt_n(got[0])}, cách ly {got[1]}, Silver {fmt_n(got[2])}, fact {fmt_n(got[3])}; tổng tiền {amount}")
        t.check(f"{d}: chỉ xử lý ngày mới, không nạp lại ngày cũ không đổi", night["processed"] == n,
                f"nạp {fmt_n(night['processed'])} giao dịch")
        if night["state"] != "success":
            raise RuntimeError(f"{DAG} {d} thất bại: {night['tasks']}, {night['dq']}")

    total = sum(VOLUMES.values())
    got = [(t.rows_of(d)[3], Decimal(t.day_amount(d))) for d in VOLUMES]
    t.check(f"Sau {len(VOLUMES)} đêm, mọi ngày vẫn khớp CSV",
            got == [expected(d) for d in VOLUMES], "fact: " + ", ".join(fmt_n(n) for n, _ in got))
    r11 = t.one("SELECT max_by(status, created_at), max_by(details, created_at) FROM ops.pipeline.dq_results "
                f"WHERE batch_id = '{MONTH}' AND rule_id = 'R11'")
    t.check(f"R11 của {MONTH}: Silver = fact = mart", r11[0] == "PASS" and str(total) in r11[1], r11[1])
    new_fact = t.one(f"SELECT count(*), sum(amount) FROM {FACT} WHERE {old_where}")
    t.check("Dữ liệu cũ không đổi", new_fact == old_fact and t.fingerprints() == old,
            f"fact tới {LAST_MONTH}: {fmt_n(new_fact[0])} dòng; checksum {LAST_MONTH} trùng ở {len(old)} bảng")

    last, before = list(VOLUMES)[-1], t.fingerprints(MONTH)
    again = t.night(last, lookback=1)
    data.setdefault("reruns", []).append(again)
    t.check(f"Chạy lại riêng {last} (lookback 1): dữ liệu không đổi",
            again["state"] == "success" and t.fingerprints(MONTH) == before,
            f"checksum {MONTH} trùng ở {len(before)} bảng, {again['seconds']}s")
    data["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    t.save()


def clean():
    """Gỡ 2019-11 khỏi lakehouse trước, rồi mới xóa ở nguồn (rebuild.py drop từ chối khi nguồn thiếu)."""
    subprocess.run([*COMPOSE, "exec", "-T", "airflow-scheduler", "python",
                    "/opt/airflow/spark/maintenance/rebuild.py", "drop", "--month", MONTH], check=True)
    n = Source().q(f"WITH d AS (DELETE FROM transactions WHERE id > {ID_BASE} AND date >= '{MONTH}-01' RETURNING 1) "
                   "SELECT count(*) FROM d")[0][0]
    print(f"đã xóa {n} giao dịch thử ở nguồn")
    return 0


# ---------------------------------------------------------------- báo cáo

def vn_change(new, old):
    """81, 51 → '+59%'."""
    pct = round(100 * (new / old - 1))
    return f"{'+' if pct > 0 else '−' if pct < 0 else ''}{abs(pct)}%"


def report(data):
    ok = sum(c[1] for c in data["checks"])
    nights = data["nights"]
    old = {x["day"]: x for x in json.loads(BEFORE.read_text())["nights"]} if BEFORE.exists() else {}
    lines = ["# Kết quả chạy theo ngày với lượng giao dịch tăng dần", "",
             "Sinh bởi `make test-volume` từ [volume_test/results.json](volume_test/results.json), chạy "
             f"{data['started_at'][:16].replace('T', ' ')} UTC. {ok}/{len(data['checks'])} tiêu chí đạt. "
             "Cách làm và nhận xét: [week11.md](week11.md).", "",
             "## Thời gian mỗi đêm", "",
             "| Ngày | Giao dịch mới | Xử lý trước tối ưu | Xử lý sau tối ưu | Trước (giây) | Sau (giây) | Thay đổi | Tải máy trước – sau |",
             "|---|---:|---:|---:|---:|---:|---:|---:|"]
    for x in nights:
        b = old.get(x["day"])
        lines.append(f"| {x['day']} | {vn(x['rows'])} | {vn(b['window']) if b else ''} | {vn(x['processed'])} | "
                     f"{vn(b['seconds']) if b else ''} | {vn(x['seconds'])} | "
                     f"{vn_change(x['seconds'], b['seconds']) if b else ''} | "
                     f"{vn(x['load_before'], 1)} – {vn(x['load_after'], 1)} |")
    for x in data.get("reruns", []):
        lines.append(f"| {x['day']}, chạy lại riêng ngày này | 0 | | {vn(x['processed'])} | | {vn(x['seconds'])} | | "
                     f"{vn(x['load_before'], 1)} – {vn(x['load_after'], 1)} |")
    lines += ["", "## Thời gian từng bước, trước → sau tối ưu (giây)", "",
              "| Bước | " + " | ".join(x["day"][5:] for x in nights) + " |", "|---|" + "---:|" * len(nights)]
    lines += [f"| `{s}` | " + " | ".join(
        (f"{vn(old[x['day']]['tasks'].get(s, 0), 1)} → " if x["day"] in old else "") + vn(x["tasks"].get(s, 0), 1)
        for x in nights) + " |" for s in STEPS]
    lines += ["", "## Tiêu chí", "", "| Tiêu chí | Kết quả | Chi tiết |", "|---|---|---|"]
    lines += [f"| {label} | {'Đạt' if good else '**Không đạt**'} | {detail} |" for label, good, detail in data["checks"]]
    lines += ["", "## Rule chất lượng không PASS", "", "| Ngày | Rule | Trạng thái | Vi phạm / số dòng xét | Chi tiết |",
              "|---|---|---|---:|---|"]
    lines += [f"| {x['day']} | {r[0]} | {r[1]} | {vn(r[2])} / {vn(r[3])} | {r[4] or ''} |" for x in nights for r in x["dq"]]
    REPORT.write_text("\n".join(lines) + "\n")
    print(f"đã ghi {REPORT.relative_to(ROOT)}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", nargs="?", default="run", choices=("run", "report", "clean"))
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=8082)
    args = ap.parse_args()
    if args.cmd == "report":
        return report(json.loads(OUT.read_text()))
    if args.cmd == "clean":
        return clean()
    t = VolumeTest(args.host, args.port)
    todo = prepare(t)
    try:
        scenario(t, todo)
    finally:
        t.airflow("dags", "pause", DAG)
    report(t.data)
    bad = [c for c in t.data["checks"] if not c[1]]
    print(f"\n{len(t.data['checks']) - len(bad)}/{len(t.data['checks'])} tiêu chí đạt")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
