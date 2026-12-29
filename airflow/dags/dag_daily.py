"""dag_daily: luồng xử lý giao dịch theo ngày, chạy 01:00 mỗi đêm cho ngày vừa kết thúc (docs/week11.md).

check_source_day → extract_to_bronze → reconcile_src_bronze → silver_transform → dq_silver
→ gold_build → refresh_marts → reconcile_silver_gold → publish_run_report

Theo lịch, mỗi lần chạy xử lý một ngày. Tham số from_day (chạy tay) gom mọi ngày từ from_day đến day vào một lần chạy:
mỗi ngày vẫn có batch, đối soát và kết quả rule riêng, nhưng các job chỉ khởi động một lần và ghi theo nhóm ngày.

Cùng các job với dag_monthly, khác ở phạm vi:
- Bronze, Silver và rule chất lượng xử lý theo ngày: _batch_id là ngày D (VD 2019-10-15).
- Mỗi đêm nạp D cùng những ngày cũ mà nguồn có thay đổi từ lần nạp trước (dòng đến muộn, dòng được sửa), dù muộn
  bao lâu: extract_jdbc.py so updated_at ở nguồn với mốc đã ghi. Các bước sau xử lý D và mọi ngày còn dang dở
  (đã vào Bronze nhưng chưa tới Gold), kể cả của đêm trước bị dừng giữa chừng.
- Giao dịch bị xóa ở nguồn không để lại dấu vết trong updated_at: bước chốt tháng (reconcile src-bronze ở ngày cuối
  tháng) phát hiện, task thất bại kèm danh sách ngày lệch, chạy lại các ngày đó bằng tham số day.
- Gold chỉ ghi lại các ngày vừa xử lý trong fact, và tính lại tháng của chúng trong mart.

Một tháng chỉ được nạp theo tháng hoặc theo ngày. Bộ dữ liệu kết thúc ở 2019-10, nên DAG này bắt đầu từ
2019-10-01: bật lên là catchup chạy lần lượt 31 ngày. Nếu dag_monthly đã nạp 2019-10 thì gỡ tháng đó trước
(make drop-month MONTH=2019-10), không thì extract_to_bronze dừng với [BLOCK].
"""

from datetime import datetime, timedelta

from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.sdk import DAG, CronDataIntervalTimetable, Param

from pipeline_tasks import (DAY_PATTERN, DEFAULT_ARGS, JOB, JobOperator, block_ratio_param, publish_run_report,
                            transform_tasks)

# Lần chạy lúc 01:00 ngày D+1 có data_interval = [D 01:00, D+1 01:00): ngày cần xử lý là D. Chờ tới 01:00
# chứ không chạy trước nửa đêm, để ngày D đã đủ giao dịch ở nguồn
DAY = "{{ params.day or data_interval_start.strftime('%Y-%m-%d') }}"
FROM_DAY = "{{ params.from_day or params.day or data_interval_start.strftime('%Y-%m-%d') }}"
SCOPE = f"--from-day {FROM_DAY} --day {DAY} --lookback {{{{ params.lookback }}}}"

with DAG(
    dag_id="dag_daily",
    schedule=CronDataIntervalTimetable("0 1 * * *", timezone="UTC"),
    start_date=datetime(2019, 10, 1),
    end_date=datetime(2019, 11, 1),      # lần chạy cuối xử lý 2019-10-31, ngày cuối của bộ dữ liệu
    catchup=True,
    max_active_runs=1,                   # các ngày chạy lần lượt: hai lần chạy cùng ghi đè partition tháng của fact
    default_args=DEFAULT_ARGS,
    params={
        "day": Param(None, type=["null", "string"], pattern=DAY_PATTERN,
                     description="YYYY-MM-DD; để trống thì lấy ngày của data_interval_start"),
        "from_day": Param(None, type=["null", "string"], pattern=DAY_PATTERN,
                          description="YYYY-MM-DD; xử lý mọi ngày từ ngày này đến day trong một lần chạy, để trống "
                                      "thì chỉ chạy day"),
        "lookback": Param(1, type="integer", minimum=1, maximum=31,
                          description="buộc nạp lại các ngày đã nạp trong số ngày gần nhất này (1: chỉ ngày đang "
                                      "chạy; ngày có thay đổi ở nguồn luôn được nạp lại)"),
        "block_ratio": block_ratio_param(),
    },
    tags=["pipeline"],
) as dag:
    check_source_day = SqlSensor(
        task_id="check_source_day",
        conn_id="core_card",
        sql=f"""
            SELECT coalesce(bool_and(EXISTS (SELECT 1 FROM transactions
                                             WHERE date >= d AND date < d + interval '1 day')), true)
            FROM generate_series('{FROM_DAY}'::timestamp, '{DAY}'::timestamp, interval '1 day') AS d""",
        mode="reschedule",
        poke_interval=timedelta(minutes=5),
        timeout=timedelta(hours=20),     # hết hạn trước lần chạy đêm sau: task thất bại, có cảnh báo
        pool="default_pool",
    )
    extract_to_bronze = JobOperator(
        task_id="extract_to_bronze",
        bash_command=f"{JOB}/extract/extract_jdbc.py transactions {SCOPE}",
    )
    reconcile_src_bronze = JobOperator(
        task_id="reconcile_src_bronze",
        bash_command=f"{JOB}/quality/reconcile.py src-bronze {SCOPE}",
    )
    transform = transform_tasks(SCOPE)

    check_source_day >> extract_to_bronze >> reconcile_src_bronze >> transform[0]
    transform[-1] >> publish_run_report(SCOPE)
