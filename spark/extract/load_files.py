"""Nạp file tham chiếu từ bucket landing vào Bronze (mục 5.2 Design Doc).

    python load_files.py mcc [--batch-id ref_20261012] [--force]

File chỉ vài trăm dòng nên job đọc bằng boto3 (có sẵn trong image Airflow) rồi tạo
DataFrame, không cần thêm hadoop-aws/S3A vào image.
"""

import argparse
import json
import os
import sys

import boto3

from common import helpers as h
from common import lakehouse as lh

def read_jsonl(bucket, key):
    s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"])  # khóa lấy từ AWS_* trong env
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    return [json.loads(line) for line in body.splitlines() if line.strip()]


def load_mcc(spark, batch_id):
    records = read_jsonl(h.MCC_BUCKET, h.MCC_KEY)
    rows = [tuple(None if r.get(c) is None else str(r[c]) for c in h.MCC_COLS) for r in records]
    df = spark.createDataFrame(rows, ", ".join(f"{c} string" for c in h.MCC_COLS))
    df = lh.with_metadata(df, h.SRC_MCC, batch_id)
    return (len(records), *lh.overwrite_table(spark, df, h.BRONZE_MCC, h.MCC_COLS))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("dataset", choices=["mcc"])
    ap.add_argument("--batch-id", default=h.ref_batch_id())
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()
    try:
        h.check_ref_batch_id(args.batch_id)
    except ValueError as e:
        ap.error(str(e))

    spark = lh.get_spark("load_files_mcc")
    blocked = None
    try:
        lh.ensure_bronze_table(spark, h.BRONZE_MCC, h.MCC_COLS)
        lh.run_batch(spark, lh.run_id(), h.SRC_MCC, args.batch_id,
                     lambda: load_mcc(spark, args.batch_id),
                     lh.loaded_batches(spark, h.SRC_MCC), args.force)
    except h.Blocked as e:              # R10 lệch: kết quả của dữ liệu, Airflow không thử lại
        blocked = str(e)
    finally:
        spark.stop()
    if blocked:
        h.exit_block(blocked)


if __name__ == "__main__":
    sys.exit(main())
