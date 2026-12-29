"""Phần dùng chung của các DAG: operator của job Spark, tham số mặc định của task và chuỗi task từ
Silver đến báo cáo lần chạy.

dag_monthly gọi các job với một tháng (--month M), dag_rebuild với một khoảng tháng (--from A
--to B), dag_daily với một ngày (--day D --lookback N); các bước từ Silver trở đi giống nhau nên được
dựng ở đây.
"""

from datetime import timedelta
from functools import cached_property

from airflow.providers.common.compat.sdk import AirflowFailException
from airflow.providers.standard.hooks.subprocess import SubprocessHook
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param

from alerts import notify_failure
from common import helpers as h      # spark/common, qua PYTHONPATH của container

JOB = "python /opt/airflow/spark"


class _KeepResultHook(SubprocessHook):
    """SubprocessHook giữ lại kết quả lần chạy (mã thoát, dòng cuối của output) cho JobOperator."""

    result = None

    def run_command(self, *args, **kwargs):
        self.result = super().run_command(*args, **kwargs)
        return self.result


class JobOperator(BashOperator):
    """BashOperator chạy một job Spark. Job thoát với h.BLOCK_EXIT khi dừng vì kết quả của dữ liệu (rule
    BLOCK, đối soát lệch, dựng lại không trùng khớp): task thất bại ngay, không thử lại, vì chạy lại cũng
    ra cùng kết quả; thông báo lỗi là dòng [BLOCK] cuối cùng job in ra (h.exit_block), để
    on_failure_callback ghi đúng lý do. Lỗi khác (Spark Connect mất kết nối…) vẫn được thử lại."""

    @cached_property
    def subprocess_hook(self):
        return _KeepResultHook()

    def execute(self, context):
        try:
            return super().execute(context)
        except Exception as e:
            # BashOperator chỉ báo "non-zero exit code"; mã thoát và dòng cuối nằm ở kết quả của hook
            result = self.subprocess_hook.result
            if result is not None and result.exit_code == h.BLOCK_EXIT:
                line = (result.output or "").strip()
                raise AirflowFailException(line if line.startswith("[BLOCK]") else
                                           f"[BLOCK] job dừng vì kết quả của dữ liệu (mã {h.BLOCK_EXIT})") from e
            raise


# Mọi task Spark dùng pool spark (1 slot): job của các DAG không chạy chồng lên nhau trên cụm Spark
DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "pool": "spark",
    "on_failure_callback": notify_failure,
}
BLOCK_RATIO = "--block-ratio {{ params.block_ratio }}"
MONTH_PATTERN = r"^\d{4}-(0[1-9]|1[0-2])$"
DAY_PATTERN = r"^\d{4}-(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01])$"


def block_ratio_param():
    return Param(0.01, type="number", minimum=0, maximum=1,
                 description="tỷ lệ vi phạm của rule xét từng bản ghi mà vượt quá thì BLOCK")


def transform_tasks(scope):
    """silver_transform → dq_silver → gold_build → refresh_marts → reconcile_silver_gold cho phạm vi
    scope ('--month M', '--from A --to B' hoặc '--day D --lookback N'). Gọi trong khối `with DAG`; trả về danh sách task đã nối."""
    tasks = [
        JobOperator(task_id="silver_transform",
                    bash_command=f"{JOB}/transform/silver_transactions.py {scope} {BLOCK_RATIO}"),
        JobOperator(task_id="dq_silver",
                    bash_command=f"{JOB}/quality/rules.py transactions {scope} {BLOCK_RATIO}"),
        JobOperator(task_id="gold_build", bash_command=f"{JOB}/transform/gold_fact.py {scope}"),
        JobOperator(task_id="refresh_marts", bash_command=f"{JOB}/transform/marts.py {scope}"),
        JobOperator(task_id="reconcile_silver_gold",
                    bash_command=f"{JOB}/quality/reconcile.py silver-gold {scope}"),
    ]
    for up, down in zip(tasks, tasks[1:]):
        up >> down
    return tasks


# Lúc lần chạy thật sự bắt đầu. `airflow dags test` đặt start_date bằng ngày logic (VD 2019-03-15) và
# run_after bằng lúc gọi lệnh; lần chạy của scheduler thì start_date là lúc bắt đầu, run_after là
# cuối khoảng dữ liệu hoặc lúc trigger. Giá trị lớn hơn trong hai giá trị đúng cho cả hai trường hợp.
RUN_STARTED = "{{ ([dag_run.start_date, dag_run.run_after] | max).isoformat() }}"


def publish_run_report(scope):
    """Task cuối: ghi một dòng SUCCESS vào ops.pipeline.pipeline_runs. Lần chạy thất bại do
    on_failure_callback ghi (alerts.py)."""
    return JobOperator(
        task_id="publish_run_report",
        bash_command=f"{JOB}/quality/run_report.py {scope} --started-at '{RUN_STARTED}'",
    )
