"""Một đêm với Spark bật theo nhu cầu, chạy trên máy host (make night DAY=YYYY-MM-DD, make spark-on, make spark-off).

    python sql/run_night.py run --day 2019-11-07    # bật Spark → dag_daily cho ngày đó → tắt Spark
    python sql/run_night.py on | off

Spark chỉ làm việc vài phút mỗi đêm, nhưng driver, master và hai worker giữ bộ nhớ cả ngày. Ở đây bốn container đó chỉ
chạy trong lúc có job; Trino và Superset vẫn chạy để phục vụ dashboard. Trên cloud, cụm Spark theo job (VD EMR
Serverless, Dataproc) làm đúng việc này. Không để Airflow tự bật tắt container: muốn vậy phải đưa Docker socket vào
scheduler, tức là cho nó toàn quyền trên máy.

off từ chối khi còn DAG đang chạy. Đã tắt Spark mà Airflow tới lịch chạy thì task thử lại 2 lần rồi báo lỗi, vì vậy
chỉ dùng cách này khi các DAG theo lịch đang tắt hoặc được gọi qua make night.
"""

import argparse
import json
import re
import subprocess
import sys
import time
from datetime import datetime, timezone

from run_daily_test import DAG, MONTH, Runs
from run_demo import COMPOSE

SPARK = ["spark-master", "spark-worker-1", "spark-worker-2", "spark-connect"]
UNIT = {"B": 1 / 2**20, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024}


def mib(text):
    """'1.5GiB / 2GiB' → 1536.0 (phần đang dùng)."""
    n, unit = re.match(r"([\d.]+)\s*([A-Za-z]+)", text).groups()
    return float(n) * UNIT[unit]


def memory(names=()):
    """Tổng bộ nhớ (MiB) các container đang chạy đang dùng; names rỗng là mọi container."""
    p = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}", *names],
                       capture_output=True, text=True, check=True)
    return round(sum(mib(line.split("\t")[1]) for line in p.stdout.splitlines()))


def running_dags():
    return [r[0] for r in Runs().q("SELECT dag_id || ' ' || run_id FROM dag_run WHERE state IN ('running', 'queued')")]


def on():
    t0 = time.time()
    subprocess.run([*COMPOSE, "up", "-d", "--wait", *SPARK], check=True, capture_output=True)
    print(f"đã bật Spark sau {time.time() - t0:.0f} giây")


def off():
    if busy := running_dags():
        raise SystemExit("không tắt Spark, còn DAG đang chạy: " + "; ".join(busy))
    used = memory(SPARK)
    subprocess.run([*COMPOSE, "stop", *SPARK], check=True, capture_output=True)
    print(f"đã tắt Spark, trả lại {used} MiB bộ nhớ")


def run(day):
    runs = Runs()
    if f"{MONTH}-31" not in runs.scheduled():
        raise SystemExit(f"{DAG} còn các lần chạy bù theo lịch tới {MONTH}-31: chạy `make test-daily` trước")
    airflow = [*COMPOSE, "exec", "-T", "airflow-scheduler", "airflow", "dags"]
    run_id = f"night__{day}__{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
    t0 = time.time()
    on()
    try:
        subprocess.run([*airflow, "unpause", DAG], check=True, capture_output=True)
        subprocess.run([*airflow, "trigger", DAG, "--run-id", run_id, "-c", json.dumps({"day": day})],
                       check=True, capture_output=True)
        while (state := runs.state(run_id)) not in ("success", "failed"):
            time.sleep(3)
    finally:
        subprocess.run([*airflow, "pause", DAG], check=True, capture_output=True)
    secs = runs.duration(DAG, f"run_id = '{run_id}'")[0]
    print(f"{DAG} {day}: {state}, {secs:.0f} giây")
    off()
    print(f"Spark chỉ chạy {time.time() - t0:.0f} giây cho cả đêm")
    return state == "success"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=("run", "on", "off"))
    ap.add_argument("--day")
    args = ap.parse_args()
    if args.cmd == "run":
        if not args.day:
            ap.error("thiếu --day (make night DAY=YYYY-MM-DD)")
        return 0 if run(args.day) else 1
    return on() if args.cmd == "on" else off()


if __name__ == "__main__":
    sys.exit(main())
