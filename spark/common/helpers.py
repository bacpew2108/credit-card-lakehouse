"""Hằng số và hàm thuần dùng chung: không import pyspark, nên pytest chạy được trên máy host."""

import hmac
import re
import sys
from datetime import date, datetime, timezone
from hashlib import sha256

MONTH_RE = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")

# Mã thoát của job khi dừng vì kết quả của dữ liệu (rule BLOCK, đối soát lệch). Task Airflow nhận mã này
# thì thất bại ngay, không thử lại (JobOperator trong airflow/dags/pipeline_tasks.py): chạy lại cũng ra
# cùng kết quả. Mọi lỗi khác (mã 1) vẫn được thử lại.
BLOCK_EXIT = 3


class Blocked(RuntimeError):
    """Job dừng vì kết quả của dữ liệu, không phải vì lỗi hạ tầng; main() bắt và gọi exit_block()."""


def exit_block(message):
    """In lý do (một dòng, bắt đầu bằng [BLOCK]) ra stderr rồi thoát với BLOCK_EXIT. Đây là dòng cuối
    job in ra: JobOperator đưa nó vào thông báo lỗi của task, on_failure_callback ghi vào pipeline_runs."""
    line = " ".join(str(message).split())
    sys.stdout.flush()      # stdout qua pipe được đệm: xả trước, để dòng [BLOCK] thật sự là dòng cuối
    print(line if line.startswith("[BLOCK]") else f"[BLOCK] {line}", file=sys.stderr, flush=True)
    sys.exit(BLOCK_EXIT)

# Cột nghiệp vụ của từng bảng Bronze, theo đúng thứ tự trong bảng (docs/data_model.md mục 1)
TXN_COLS = [
    "id", "date", "client_id", "card_id", "amount", "use_chip", "merchant_id",
    "merchant_city", "merchant_state", "zip", "mcc", "errors",
]
CUSTOMER_COLS = [
    "id", "current_age", "retirement_age", "birth_year", "birth_month", "gender", "address",
    "latitude", "longitude", "per_capita_income", "yearly_income", "total_debt",
    "credit_score", "num_credit_cards",
]
# cards ở nguồn: lấy card_number để token hóa, KHÔNG lấy cvv
CARD_SRC_COLS = [
    "id", "client_id", "card_brand", "card_type", "card_number", "expires", "has_chip",
    "num_cards_issued", "credit_limit", "acct_open_date", "year_pin_last_changed",
]
CARD_COLS = [
    "id", "client_id", "card_brand", "card_type", "card_token", "card_bin", "card_last4",
    "expires", "has_chip", "num_cards_issued", "credit_limit", "acct_open_date",
    "year_pin_last_changed",
]
MCC_COLS = ["mcc", "description"]

# Bronze giữ mọi cột ở dạng chuỗi: ép ::text ngay trong câu truy vấn nguồn
CORE_CARD_TEXT_COLS = {"transactions": TXN_COLS, "customers": CUSTOMER_COLS, "cards": CARD_SRC_COLS}

# Bảng Bronze (catalog bronze, namespace card) và tên nguồn ghi trong ops.pipeline.ingestion_log
# (Silver tra lần nạp theo tên nguồn)
BRONZE_TXN = "bronze.card.transactions_raw"
BRONZE_CUSTOMERS = "bronze.card.customers_raw"
BRONZE_CARDS = "bronze.card.cards_raw"
BRONZE_MCC = "bronze.card.mcc_codes_raw"
SRC_TXN = "core_card.transactions"
SRC_CUSTOMERS = "core_card.customers"
SRC_CARDS = "core_card.cards"
MCC_BUCKET, MCC_KEY = "landing", "reference/mcc_codes/mcc_codes.jsonl"
SRC_MCC = f"s3://{MCC_BUCKET}/{MCC_KEY}"

SILVER_TXN = "silver.card.transactions"
SILVER_CUSTOMERS = "silver.card.customers"
SILVER_CARDS = "silver.card.cards"
SILVER_MCC = "silver.card.mcc_codes"
SILVER_MERCHANTS = "silver.card.merchants"
QUARANTINE = "ops.pipeline.quarantine_transactions"

GOLD_FACT = "gold.card.fact_transaction"
GOLD_DIMS = {name: f"gold.card.dim_{name}"
             for name in ("customer", "card", "merchant", "location", "mcc", "date", "txn_profile")}
MARTS = {name: f"gold.card.mart_{name}"
         for name in ("monthly_kpi", "mcc_monthly", "geo_monthly", "error_monthly",
                      "customer_segment_monthly", "card_monthly")}


def parse_month(month):
    """'2019-03' → date(2019, 3, 1); sai định dạng thì báo lỗi."""
    m = MONTH_RE.match(month or "")
    if not m:
        raise ValueError(f"tháng phải có dạng YYYY-MM, nhận được {month!r}")
    return date(int(m[1]), int(m[2]), 1)


def next_month(d):
    return date(d.year + d.month // 12, d.month % 12 + 1, 1)


def month_bounds(month):
    """Khoảng [đầu tháng M, đầu tháng M+1) dạng 'YYYY-MM-DD'."""
    start = parse_month(month)
    return start.isoformat(), next_month(start).isoformat()


def add_months(month, k):
    """'2019-03' cộng k tháng (k có thể âm) → 'YYYY-MM'."""
    d = parse_month(month)
    i = d.year * 12 + d.month - 1 + k
    return f"{i // 12:04d}-{i % 12 + 1:02d}"


def iter_months(first, last):
    """Danh sách tháng từ first đến last (tính cả hai đầu)."""
    d, end = parse_month(first), parse_month(last)
    if d > end:
        raise ValueError(f"{first} sau {last}")
    out = []
    while d <= end:
        out.append(f"{d:%Y-%m}")
        d = next_month(d)
    return out


def batch_label(months):
    """Nhãn batch của một lần chạy: ['2019-03'] → '2019-03'; nhiều tháng → '2010-01..2018-12';
    không có tháng → None."""
    if not months:
        return None
    return months[0] if len(months) == 1 else f"{months[0]}..{months[-1]}"


def add_month_args(ap):
    """Thêm --month, --from, --to vào argparse; đọc lại bằng resolve_months(args)."""
    ap.add_argument("--month")
    ap.add_argument("--from", dest="first")
    ap.add_argument("--to", dest="last")


def resolve_months(args):
    """Danh sách tháng từ --month M hoặc --from A --to B (chỉ được dùng một trong hai cách)."""
    if args.month and not (args.first or args.last):
        return [f"{parse_month(args.month):%Y-%m}"]
    if args.first and args.last and not args.month:
        return iter_months(args.first, args.last)
    raise ValueError("dùng --month M hoặc --from A --to B")


def select_text_sql(table, where=""):
    """SELECT các cột nghiệp vụ của bảng core_card, mọi cột ép sang text."""
    cols = ", ".join(f"{c}::text AS {c}" for c in CORE_CARD_TEXT_COLS[table])
    return f"SELECT {cols} FROM {table}" + (f" WHERE {where}" if where else "")


def month_filter(month):
    """Điều kiện lọc giao dịch tháng M (dùng index transactions_date_idx)."""
    start, end = month_bounds(month)  # đã kiểm tra định dạng nên ghép chuỗi an toàn
    return f"date >= TIMESTAMP '{start}' AND date < TIMESTAMP '{end}'"


def month_scope(month):
    """Điều kiện SQL giới hạn bảng Silver giao dịch trong tháng M, viết với tiền tố {t} trước tên
    cột (xem lakehouse.merge_changes); Iceberg chỉ quét partition của M."""
    start, end = month_bounds(month)
    return (f"{{t}}transaction_ts >= TIMESTAMP_NTZ '{start} 00:00:00' "
            f"AND {{t}}transaction_ts < TIMESTAMP_NTZ '{end} 00:00:00'")


def ref_batch_id(day=None):
    """_batch_id của dữ liệu tham chiếu: ref_YYYYMMDD (mặc định là hôm nay, UTC)."""
    day = day or datetime.now(timezone.utc).date()
    return f"ref_{day:%Y%m%d}"


def check_ref_batch_id(batch_id):
    if not batch_id.startswith("ref_"):
        raise ValueError("--batch-id phải bắt đầu bằng ref_")
    return batch_id


def require_secret(secret):
    if not secret or secret == "change_me":
        raise ValueError("HMAC_SECRET chưa được đặt trong .env (make secrets)")
    return secret


def protect_pan(card_number, secret):
    """PAN → (card_token, card_bin, card_last4).

    card_token = hex(HMAC-SHA256(secret, card_number)), 64 ký tự. Khóa là chuỗi HMAC_SECRET
    nguyên văn (UTF-8). Đổi khóa thì toàn bộ token đổi theo.
    """
    if card_number is None:
        return None, None, None
    pan = card_number.strip()
    token = hmac.new(secret.encode(), pan.encode(), sha256).hexdigest()
    return token, pan[:6], pan[-4:]
