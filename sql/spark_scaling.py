"""So thời gian pipeline khi cụm Spark có 1 worker và 2 worker (docs/benchmark_spark_plan.md), chạy trên máy host.

    python sql/spark_scaling.py trial --scale x1   # chạy thử: mỗi cấu hình một lần M, một ngày D, một lần G
    python sql/spark_scaling.py run --scale x1     # đo thật: 4 lượt A → B → B → A; bị ngắt thì chạy lại lệnh này
    python sql/spark_scaling.py run --scale x1 --baseline /tmp/goc/spark --order DBACCABD
    python sql/spark_scaling.py report             # docs/benchmark_spark_workers.md từ các file JSON của x1, x5

Cấu hình A là 1 worker (dừng spark-worker-2), B là 2 worker như docker-compose.yml. C và D (tùy chọn) là 1 và 2 worker
nhưng chạy job từ một bản khác của thư mục spark/, đặt sẵn trong container airflow-scheduler (--baseline), để so hai
bản code trên cùng dữ liệu. Công việc: Y nạp 12 tháng của 2018 trong một lần chạy, W nạp 5 ngày 2019-10-01 → 05 trong
một lần chạy (--from-day; ở C, D là 5 lần chạy một ngày, vì bản kia không có tham số này), D nạp từng ngày 2019-10-01
→ 05, M nạp nguyên tháng 2019-10, G dựng lại 6 mart từ cả 118 tháng. Trừ G, mỗi lần nạp gọi lần lượt các bước của DAG
thẳng trong container airflow-scheduler, không qua bộ lập lịch. Trong mỗi lượt, lần đầu của mỗi công việc là lần làm
nóng, không tính vào kết quả.

Sau mỗi lần nạp, script so số dòng và checksum của mọi tầng (Trino) với lần đầu tiên của cùng công việc; lệch thì
dừng. Kết quả ghi sau từng lần đo vào docs/benchmark/<scale>/spark_workers.json. Lượt bị ngắt được đo lại từ đầu, số
đo dở chuyển sang mục discarded kèm lý do. Khi kết thúc hoặc gặp lỗi, script luôn bật lại spark-worker-2.
"""

import argparse
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from benchmark import MARTS, spark_executors
from run_daily_test import BRONZE, FACT, MONTH, SILVER, Runs, Source, Test, day
from run_demo import COMPOSE, ts_range

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "docs" / "benchmark"
REPORT = ROOT / "docs" / "benchmark_spark_workers.md"
SOURCE_ROWS = {"x1": 13_305_915, "x5": 66_529_575}
WORKERS = {"A": 1, "B": 2, "C": 1, "D": 2}
JOBS = "/opt/airflow/spark"
ORDER = {"run": "ABBA", "trial": "AB"}
REPEAT = {"run": {"Y": 3, "M": 3, "W": 3, "D": 5, "G": 3}, "trial": {"Y": 1, "M": 1, "W": 1, "D": 1, "G": 1}}
KINDS = {"Y": "Nạp 12 tháng một lần", "M": "Nạp nguyên tháng", "W": "Nạp 5 ngày một lần", "D": "Nạp từng ngày",
         "G": "Dựng lại 6 mart, 118 tháng"}
YEAR = ("2018-01", "2018-12")
DAYS = 5
MASTER = "http://localhost:8090/json/"
SPARK_CONTAINERS = ["spark-worker-1", "spark-worker-2", "spark-connect"]
MIN_FREE_GB = 10
STEPS = ["check_source", "extract_to_bronze", "reconcile_src_bronze", "silver_transform", "dq_silver", "gold_build",
         "refresh_marts", "reconcile_silver_gold", "publish_run_report"]


class Stop(Exception):
    """Dừng phép đo có lý do rõ ràng (bước lỗi, checksum lệch, hết đĩa)."""


# ---------------------------------------------------------------- hàm thuần (pytest)

def summary(xs):
    """→ (trung vị, nhỏ nhất, lớn nhất)."""
    return statistics.median(xs), min(xs), max(xs)


def verdict(a, b, who="2 worker"):
    """Kết luận từ thời gian của A (1 worker) và B (2 worker): chỉ nói nhanh hơn khi hai khoảng không chồng nhau.
    who là tên của bên B trong câu kết luận."""
    if max(b) < min(a):
        return f"{who} nhanh hơn"
    if max(a) < min(b):
        return f"{who} chậm hơn"
    return "không thấy khác biệt rõ"


def repeat_of(repeat, config):
    """Số lần đo của một cấu hình: C, D bỏ G (mart không phải thứ được so) và D (đã nằm trong W: 5 lần chạy một ngày)."""
    return repeat if config in "AB" else {k: n for k, n in repeat.items() if k not in "DG"}


def days_of(runs, config):
    """{ngày: [giây]} của từng lần chạy một ngày. Ở C, D các lần chạy một ngày nằm trong W, trừ ngày đầu của mỗi loạt
    để giống cách đo của A, B."""
    out = {}
    if config in "AB":
        for r in counted(runs, "D", config):
            out.setdefault(r["label"], []).append(r["total_s"])
    else:
        for r in counted(runs, "W", config):
            for n, s in enumerate(r["steps"]["each_day"][1:], 2):
                out.setdefault(day(n), []).append(s)
    return out


def few_lines(results, names):
    """Lời nhắc cho quy mô có cấu hình chỉ đo một lượt (2 lần tính kết quả mỗi công việc)."""
    few = [names[s] for s, d in results.items() if min(d["order"].count(c) for c in set(d["order"])) < 2]
    if not few:
        return []
    return ["", f"Ở {', '.join(few)} có cấu hình chỉ đo một lượt, tức 2 lần đo cho mỗi công việc (nạp từng ngày: mỗi ngày một "
                "lần). Cùng một cấu hình đo ở hai lượt có thể lệch nhau 10–15%, nên các chênh lệch dưới khoảng 20% ở đó "
                "chưa chắc chắn, dù hai khoảng không chồng nhau."]


def baseline_lines(results, names):
    """Bảng so bản code hiện tại (A, B) với bản trong --baseline (C, D), cùng số worker."""
    rows = []
    for old, new in (("D", "B"), ("C", "A")):
        for scale, d in results.items():
            for kind in "YMWD":
                if kind == "D":
                    a, b = days_of(d["runs"], old), days_of(d["runs"], new)
                    end = verdict_by_day(a, b, "bản hiện tại") if a and b else None
                    a, b = ([x for xs in m.values() for x in xs] for m in (a, b))
                else:
                    a, b = ([r["total_s"] for r in counted(d["runs"], kind, c)] for c in (old, new))
                    end = verdict(a, b, "bản hiện tại") if a and b else None
                if end:
                    rows.append(f"| {KINDS[kind]} | {names[scale]} | {WORKERS[old]} | {cell(a)} | {cell(b)} | "
                                f"{num(speedup(a, b), 2)} | {end} |")
    if not rows:
        return []
    return ["", "## So với cách nạp từng batch một", "",
            "Bản so sánh xử lý lần lượt từng tháng, từng ngày; 5 ngày là 5 lần chạy. Cùng dữ liệu, cùng số worker, và mỗi "
            "lần đo đều cho cùng số dòng, checksum. Tăng tốc là trung vị của bản so sánh chia trung vị của bản hiện tại.", "",
            "| Công việc | Quy mô | Số worker | Từng batch một | Bản hiện tại | Tăng tốc | Kết luận |",
            "|---|---|---:|---:|---:|---:|---|", *rows]


def verdict_by_day(a, b, who="2 worker"):
    """a, b: {ngày: [giây]}. Mỗi ngày có số giao dịch khác nhau nên so trong từng ngày; chỉ kết luận khi mọi ngày
    cho cùng một kết quả."""
    found = {verdict(a[d], b[d], who) for d in a}
    return found.pop() if len(found) == 1 else "không thấy khác biệt rõ"


def speedup(a, b):
    """Mức tăng tốc: trung vị của A chia trung vị của B."""
    return statistics.median(a) / statistics.median(b)


def counted(runs, kind, config):
    """Các lần đo được tính (bỏ lần làm nóng) của một công việc ở một cấu hình."""
    return [r for r in runs if r["kind"] == kind and r["config"] == config and not r["warmup"]]


def complete_blocks(runs, repeat, order):
    """Số lượt đã đo đủ, tính từ lượt đầu tiên."""
    n = 0
    for i, config in enumerate(order):
        got = [r for r in runs if r["block"] == i]
        if any(sum(r["kind"] == k for r in got) != c for k, c in repeat_of(repeat, config).items()) or \
                any(r["config"] != config for r in got):
            break
        n += 1
    return n


def mismatches(first, now):
    """Các bảng có số dòng hoặc checksum khác lần đầu tiên."""
    return sorted(t for t in first.keys() | now.keys() if first.get(t) != now.get(t))


# ---------------------------------------------------------------- máy, cụm Spark

def host_state():
    out = subprocess.run(["sysctl", "-n", "vm.swapusage"], capture_output=True, text=True).stdout
    swap = re.search(r"used = ([\d.]+)M", out)
    return {"load": round(os.getloadavg()[0], 1), "swap_mb": round(float(swap[1])) if swap else None,
            "free_gb": round(shutil.disk_usage(ROOT).free / 1e9, 1)}


def container_state():
    """{container: [OOMKilled, số lần khởi động lại]}."""
    p = subprocess.run(["docker", "inspect", "-f", "{{.Name}} {{.State.OOMKilled}} {{.RestartCount}}",
                        *SPARK_CONTAINERS], capture_output=True, text=True, check=True)
    rows = [line.split() for line in p.stdout.splitlines()]
    return {name.lstrip("/"): [oom == "true", int(n)] for name, oom, n in rows}


def alive_workers():
    with urllib.request.urlopen(MASTER, timeout=10) as r:
        return sum(w["state"] == "ALIVE" for w in json.load(r)["workers"])


def set_workers(n):
    subprocess.run([*COMPOSE, "start" if n == 2 else "stop", "spark-worker-2"], check=True, capture_output=True)
    t0 = time.time()
    while alive_workers() != n or spark_executors() > n:
        if time.time() - t0 > 180:
            raise Stop(f"chờ 180 giây mà Spark master chưa có đúng {n} worker")
        time.sleep(2)


class Sampler(threading.Thread):
    """Đọc số executor từ Spark UI mỗi 2 giây trong lúc job chạy."""

    def __init__(self):
        super().__init__(daemon=True)
        self.seen, self.done = [], threading.Event()

    def run(self):
        while not self.done.is_set():
            try:
                self.seen.append(spark_executors())
            except OSError:
                pass            # Spark UI bận: bỏ mẫu này
            self.done.wait(2)

    def stop(self):
        self.done.set()
        self.join()
        return self.seen


# ---------------------------------------------------------------- chạy job

def job(*args, jobs=JOBS):
    """Chạy một job Spark trong airflow-scheduler, code ở thư mục jobs → số giây."""
    t0 = time.time()
    p = subprocess.run([*COMPOSE, "exec", "-T", "-e", f"PYTHONPATH={jobs}", "airflow-scheduler", "python",
                        f"{jobs}/{args[0]}", *args[1:]], capture_output=True, text=True)
    if p.returncode:
        raise Stop(f"{' '.join(args)} thoát với mã {p.returncode}:\n{(p.stdout + p.stderr)[-3000:]}")
    return round(time.time() - t0, 2)


def check_source(src, first, interval):
    t0 = time.time()
    found = src.q(f"SELECT EXISTS (SELECT 1 FROM transactions WHERE date >= '{first}'::timestamp "
                  f"AND date < '{first}'::timestamp + interval '1 {interval}')")[0][0]
    if found != "t":
        raise Stop(f"nguồn không có giao dịch từ {first}")
    return round(time.time() - t0, 2)


def load_steps(src, scope, first, interval, jobs=JOBS, force=False):
    """9 bước của dag_monthly, dag_daily cho một phạm vi → {bước: giây}. force: nạp lại cả batch đã có trong Bronze."""
    started = datetime.now(timezone.utc).isoformat(timespec="seconds")
    ratio = ["--block-ratio", "0.01"]
    out = {"check_source": check_source(src, first, interval)}
    for name, args in (
            ("extract_to_bronze", ["extract/extract_jdbc.py", "transactions", *scope, *(["--force"] if force else [])]),
            ("reconcile_src_bronze", ["quality/reconcile.py", "src-bronze", *scope]),
            ("silver_transform", ["transform/silver_transactions.py", *scope, *ratio]),
            ("dq_silver", ["quality/rules.py", "transactions", *scope, *ratio]),
            ("gold_build", ["transform/gold_fact.py", *scope]),
            ("refresh_marts", ["transform/marts.py", *scope]),
            ("reconcile_silver_gold", ["quality/reconcile.py", "silver-gold", *scope]),
            ("publish_run_report", ["quality/run_report.py", *scope, "--started-at", started])):
        out[name] = job(*args, jobs=jobs)
    return out


class Bench:
    def __init__(self, scale, mode, host, port, baseline=None, order=None):
        self.mode, self.order, self.repeat = mode, order or ORDER[mode], REPEAT[mode]
        self.baseline = baseline
        if not set(self.order) <= set(WORKERS) or (set(self.order) & {"C", "D"} and not baseline):
            raise SystemExit("--order chỉ gồm A, B, C, D; có C hoặc D thì phải có --baseline")
        self.path = OUT / scale / ("spark_workers.json" if mode == "run" else "spark_workers_trial.json")
        self.t, self.src = Test(host, port), Source()
        self.data = {"scale": scale, "mode": mode, "started_at": self.now(), "host_cpus": os.cpu_count(),
                     "order": self.order, "fingerprints": {}, "runs": [], "discarded": [], "failures": []}
        if mode == "run" and self.path.exists():
            self.data = json.loads(self.path.read_text())
            if not self.order.startswith(self.data["order"]):       # được nối thêm lượt vào cuối
                raise SystemExit(f"{self.path.relative_to(ROOT)} đang ghi thứ tự {self.data['order']}, không phải "
                                 f"{self.order}: chuyển file đó đi nơi khác để đo lại từ đầu")
            self.data["order"] = self.order

    @staticmethod
    def now():
        return datetime.now(timezone.utc).isoformat(timespec="seconds")

    def save(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(self.data, ensure_ascii=False, indent=1, default=str) + "\n")

    def check_ready(self):
        n = int(self.src.q("SELECT count(*) FROM transactions")[0][0])
        want = SOURCE_ROWS[self.data["scale"]]
        if n != want:
            raise SystemExit(f"nguồn có {n} giao dịch, quy mô {self.data['scale']} phải là {want}: sai project Compose?")
        if busy := Runs().q("SELECT dag_id FROM dag_run WHERE state IN ('running', 'queued')"):
            raise SystemExit(f"Airflow đang có DAG chạy: {busy}")
        if on := Runs().q("SELECT dag_id FROM dag WHERE NOT is_paused AND dag_id IN "
                          "('dag_monthly', 'dag_daily', 'dag_maintenance')"):
            raise SystemExit(f"còn DAG đang bật, tắt bằng make dag-off: {on}")
        print(f"nguồn {n:,} giao dịch, không có DAG nào chạy".replace(",", "."), flush=True)

    def month_state(self):
        """Số dòng, checksum của tháng ở Bronze, Silver, fact, 6 mart; thêm tổng tiền trong fact."""
        return {**self.t.fingerprints(), "tổng tiền fact": [str(v) for v in self.t.month_fact()]}

    def year_state(self):
        """Số dòng, checksum của 12 tháng ở Bronze, Silver, fact, 6 mart, và số file của ba bảng lớn."""
        a, b = YEAR
        ts = ts_range(a, b)
        out = {}
        for t, where in ((BRONZE, f"_batch_id BETWEEN '{a}' AND '{b}'"), (SILVER, ts), (FACT, ts)):
            cols = ", ".join(r[0] for r in self.t.rows(f"SHOW COLUMNS FROM {t}")
                             if r[0] not in ("_ingested_at", "_updated_at"))
            out[t] = list(self.t.one(f"SELECT count(*), to_hex(checksum(row({cols}))) FROM {t} WHERE {where}"))
            c, s, n = t.split(".")
            out[f"số file {t}"] = list(self.t.one(f'SELECT count(*) FROM {c}.{s}."{n}$files"'))
        return {**out, **self.marts_state()}

    def marts_state(self):
        """Số dòng, checksum của cả 6 mart (mọi tháng)."""
        out = {}
        for name in MARTS:
            t = f"gold.card.mart_{name}"
            cols = ", ".join(r[0] for r in self.t.rows(f"SHOW COLUMNS FROM {t}"))
            out[t] = list(self.t.one(f"SELECT count(*), to_hex(checksum(row({cols}))) FROM {t}"))
        return out

    def measure(self, block, kind, rep, label, work, state):
        """Chạy work() có bấm giờ, lấy checksum, so với lần đầu của cùng nhãn rồi lưu."""
        config = self.order[block]
        before = host_state()
        if before["free_gb"] < MIN_FREE_GB:
            raise Stop(f"đĩa chỉ còn {before['free_gb']} GB trống, dưới ngưỡng {MIN_FREE_GB} GB")
        sampler = Sampler()
        sampler.start()
        t0, at = time.time(), self.now()
        try:
            steps = work()
        finally:
            total, seen = round(time.time() - t0, 2), sampler.stop()
        run = {"block": block, "config": config, "kind": kind, "label": label, "rep": rep,
               "warmup": self.mode == "run" and rep == 1, "at": at, "total_s": total, "steps": steps,
               "executors_max": max(seen, default=None),
               "executors_mean": round(statistics.mean(seen), 2) if seen else None,
               "host_before": before, "host_after": host_state(), "containers": container_state()}
        if (run["executors_max"] or 0) > WORKERS[config]:
            raise Stop(f"cấu hình {config} có {run['executors_max']} executor")
        now = json.loads(json.dumps(state(), default=str))
        bad = mismatches(self.data["fingerprints"].setdefault(label, now), now)
        run["same_result"] = not bad
        self.data["runs"].append(run)
        self.save()
        print(f"[{datetime.now():%H:%M:%S}] lượt {block + 1} {config} {label} lần {rep}: {total:.1f}s, tối đa "
              f"{run['executors_max']} executor, kết quả {'khớp' if not bad else 'LỆCH ở ' + ', '.join(bad)}"
              f"{' (làm nóng)' if run['warmup'] else ''}", flush=True)
        if bad:
            raise Stop(f"{label}: kết quả khác lần đầu ở {', '.join(bad)}")

    def drop(self):
        return job("maintenance/rebuild.py", "drop", "--month", MONTH)

    def load_month(self, jobs=JOBS):
        return load_steps(self.src, ["--month", MONTH], f"{MONTH}-01", "month", jobs)

    def load_day(self, d, jobs=JOBS):
        return load_steps(self.src, ["--day", d, "--lookback", "1"], d, "day", jobs)

    def load_days(self, jobs=JOBS):
        """5 ngày: một lần chạy với --from-day, hoặc 5 lần chạy một ngày với bản code so sánh → {bước: tổng giây}."""
        if jobs == JOBS:
            return load_steps(self.src, ["--from-day", day(1), "--day", day(DAYS), "--lookback", "1"], day(1), "day")
        each = [self.load_day(day(n), jobs) for n in range(1, DAYS + 1)]
        return {**{s: round(sum(e[s] for e in each), 2) for s in STEPS}, "each_day": [round(sum(e.values()), 2) for e in each]}

    def load_year(self, jobs=JOBS):
        return load_steps(self.src, ["--from", YEAR[0], "--to", YEAR[1]], f"{YEAR[0]}-01", "month", jobs, force=True)

    def block(self, i):
        set_workers(WORKERS[self.order[i]])
        print(f"[{datetime.now():%H:%M:%S}] lượt {i + 1}/{len(self.order)}: cấu hình {self.order[i]}, "
              f"{WORKERS[self.order[i]]} worker", flush=True)
        jobs = JOBS if self.order[i] in "AB" else self.baseline
        repeat = repeat_of(self.repeat, self.order[i])
        for rep in range(1, repeat["Y"] + 1):
            job("maintenance/rebuild.py", "clean", "--from", YEAR[0], "--to", YEAR[1])
            self.measure(i, "Y", rep, "2018", lambda: self.load_year(jobs), self.year_state)
        for rep in range(1, repeat["M"] + 1):
            self.drop()
            self.measure(i, "M", rep, MONTH, lambda: self.load_month(jobs), self.month_state)
        for rep in range(1, repeat["W"] + 1):
            self.drop()
            self.measure(i, "W", rep, day(DAYS), lambda: self.load_days(jobs), self.month_state)
        if repeat.get("D"):
            self.drop()
        for n in range(1, repeat.get("D", 0) + 1):
            self.measure(i, "D", n, day(n), lambda: self.load_day(day(n)), self.month_state)
        self.drop()
        self.load_month()           # không tính giờ: trả tháng 10 đủ dữ liệu cho G và cho lượt sau
        for rep in range(1, repeat.get("G", 0) + 1):
            self.measure(i, "G", rep, "118 tháng", lambda: {"refresh_marts": job(
                "transform/marts.py", "--from", "2010-01", "--to", MONTH)}, self.marts_state)

    def run(self):
        self.check_ready()
        done = complete_blocks(self.data["runs"], self.repeat, self.order)
        partial = [r for r in self.data["runs"] if r["block"] >= done]
        if partial:
            self.data["discarded"] += [{**r, "reason": "lượt bị ngắt giữa chừng, đo lại từ đầu"} for r in partial]
            self.data["runs"] = [r for r in self.data["runs"] if r["block"] < done]
        try:
            for i in range(done, len(self.order)):
                self.block(i)
            self.data["finished_at"] = self.now()
        except Stop as e:
            self.data["failures"].append({"at": self.now(), "error": str(e), "containers": container_state()})
            raise
        finally:
            self.save()
            set_workers(2)


# ---------------------------------------------------------------- báo cáo

def num(x, digits=1):
    return f"{x:.{digits}f}".replace(".", ",")


def cell(xs):
    m, lo, hi = summary(xs)
    return f"{num(m)} ({num(lo)}–{num(hi)})"


def compare_row(label, scale, a, b, conclusion):
    s = speedup(a, b)
    return (f"| {label} | {scale} | {cell(a)} | {cell(b)} | {num(s, 2)} | {num(s / 2 * 100, 0)}% | {conclusion} |")


def report_lines(results):
    """results: {scale: nội dung spark_workers.json} → các dòng Markdown."""
    names = {"x1": "×1", "x5": "×5"}
    lines = ["# So sánh cụm Spark 1 worker và 2 worker", "",
             "Sinh bởi `python sql/spark_scaling.py report` từ `benchmark/<quy mô>/spark_workers.json`. Cách đo ở "
             "[benchmark_spark_plan.md](benchmark_spark_plan.md).", "",
             "- Mỗi worker có 2 nhân và chứa một executor 1 GB.",
             "- Mỗi quy mô đo nhiều lượt, các cấu hình xen kẽ nhau để chênh lệch không đến từ việc máy chậm dần. Lần "
             "đầu của mỗi công việc trong lượt là lần làm nóng, không tính.",
             "- Các bước được gọi trực tiếp, không qua bộ lập lịch Airflow, nên không so trực tiếp với thời gian "
             "chạy của DAG.", "", "## Kết quả", "",
             "Thời gian tính bằng giây: trung vị (nhỏ nhất – lớn nhất). Tăng tốc là trung vị của 1 worker chia trung vị "
             "của 2 worker; hiệu suất là tăng tốc chia 2.", "",
             "| Công việc | Quy mô | 1 worker | 2 worker | Tăng tốc | Hiệu suất | Kết luận |",
             "|---|---|---:|---:|---:|---:|---|"]
    days = ["## Nạp từng ngày", "", "| Ngày | Quy mô | 1 worker | 2 worker | Tăng tốc | Hiệu suất | Kết luận |",
            "|---|---|---:|---:|---:|---:|---|"]
    for kind, title in KINDS.items():
        for scale, d in results.items():
            ra, rb = (counted(d["runs"], kind, c) for c in "AB")
            if not ra or not rb:
                continue
            a, b = [r["total_s"] for r in ra], [r["total_s"] for r in rb]
            conclusion = verdict(a, b)
            if kind == "D":
                by = [days_of(d["runs"], c) for c in "AB"]
                conclusion = verdict_by_day(*by)
                days += [compare_row(lab, names[scale], by[0][lab], by[1][lab], verdict(by[0][lab], by[1][lab]))
                         for lab in by[0]]
            lines.append(compare_row(f"{title} ({len(a)} lần đo)", names[scale], a, b, conclusion))
    lines += ["", "Chỉ kết luận nhanh hơn khi khoảng nhỏ nhất – lớn nhất của hai cấu hình không chồng nhau. Với nạp "
              "từng ngày, điều này phải đúng ở cả bốn ngày.", *few_lines(results, names), *baseline_lines(results, names), "", *days, "", "## Thời gian từng bước", "",
              "Trung vị, tính bằng giây.", ""]
    head = [(k, s) for k in "YMWD" for s in results if counted(results[s]["runs"], k, "A")]
    short = {"Y": "12 tháng", "M": "Tháng", "W": "5 ngày", "D": "Ngày"}
    lines += ["| Bước | " + " | ".join(f"{short[k]} {names[s]}, 1 worker | 2 worker"
                                       for k, s in head) + " |", "|---|" + "---:|" * (2 * len(head))]
    for step in STEPS:
        cells = [num(statistics.median([r["steps"][step] for r in counted(results[s]["runs"], k, c)]))
                 for k, s in head for c in "AB"]
        lines.append(f"| `{step}` | " + " | ".join(cells) + " |")
    lines += ["", "## Điều kiện đo", "", "| | " + " | ".join(names[s] for s in results) + " |",
              "|---|" + "---|" * len(results)]

    def row(label, f):
        lines.append(f"| {label} | " + " | ".join(f(d) for d in results.values()) + " |")

    def span(d, key):
        xs = [r[w][key] for r in d["runs"] for w in ("host_before", "host_after") if r[w][key] is not None]
        return min(xs), max(xs)

    row("Thời gian đo (UTC)", lambda d: f"{d['started_at'][:16]} → {d.get('finished_at', '')[:16]}".replace("T", " "))
    row("Tải của máy (trung bình 1 phút)", lambda d: "{}–{} trên {} lõi".format(
        *(num(x) for x in span(d, "load")), d["host_cpus"]))
    row("Swap đang dùng (GB)", lambda d: "–".join(num(x / 1024) for x in span(d, "swap_mb")))
    row("Thứ tự các lượt (A: 1 worker, B: 2 worker; C, D: bản so sánh, 1 và 2 worker)", lambda d: d["order"])
    for c, n in (("A", 1), ("B", 2)):
        row(f"Executor khi có {n} worker (nhiều nhất / trung bình)", lambda d: "{} / {}".format(
            max(r["executors_max"] for r in d["runs"] if r["config"] == c),
            num(statistics.mean(r["executors_mean"] for r in d["runs"] if r["config"] == c), 2)))
    row("Container Spark hết bộ nhớ", lambda d: "có" if any(
        s[0] for r in d["runs"] for s in r["containers"].values()) else "không")
    row("Số dòng, checksum giữa các lần đo", lambda d: "{}/{} lần khớp".format(
        sum(r["same_result"] for r in d["runs"]), len(d["runs"])))
    row("Lần đo bị bỏ (ngoài làm nóng)", lambda d: str(len(d["discarded"])))
    return lines + [""]


def cmd_report():
    results = {s: json.loads(p.read_text()) for s in SOURCE_ROWS if (p := OUT / s / "spark_workers.json").exists()}
    text = "\n".join(report_lines(results))
    REPORT.write_text(text)
    print(text)
    print(f"→ {REPORT.relative_to(ROOT)}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=("trial", "run", "report"))
    ap.add_argument("--scale", choices=SOURCE_ROWS, default="x1")
    ap.add_argument("--baseline", help="thư mục spark/ khác trong container airflow-scheduler, cho cấu hình C, D")
    ap.add_argument("--order", help="thứ tự các lượt, VD ABBA (mặc định của run) hoặc DBACCABD")
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=8082)
    args = ap.parse_args()
    if args.cmd == "report":
        return cmd_report()
    try:
        Bench(args.scale, args.cmd, args.host, args.port, args.baseline, args.order).run()
    except Stop as e:
        raise SystemExit(f"DỪNG: {e}")


if __name__ == "__main__":
    sys.exit(main())
