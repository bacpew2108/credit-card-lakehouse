"""Hằng số và hàm thuần dùng chung: không import pyspark, nên pytest chạy được trên máy host."""

import hmac
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256

MONTH_RE = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")
DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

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
# Số giao dịch theo (kỳ, merchant, vị trí): merchants được cộng lại từ đây, không phải quét mọi giao dịch
SILVER_MERCHANT_LOCATIONS = "silver.card.merchant_locations"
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


def whole_years(months):
    """Mở rộng danh sách tháng ra trọn các năm chứa chúng: ['2019-03'] → ['2019-01', …, '2019-12'];
    ['2018-11', '2019-02'] → 24 tháng 2018-01 → 2019-12. Mart partition theo năm nên được tính và ghi
    lại theo trọn năm (transform/marts.py)."""
    if not months:
        return []
    return iter_months(f"{min(months)[:4]}-01", f"{max(months)[:4]}-12")


def batch_label(months):
    """Nhãn batch của một lần chạy: ['2019-03'] → '2019-03'; nhiều tháng → '2010-01..2018-12';
    không có tháng → None. Batch ngày cũng vậy: ['2019-10-15'] → '2019-10-15'."""
    if not months:
        return None
    return months[0] if len(months) == 1 else f"{months[0]}..{months[-1]}"


# ---------------------------------------------------------------- batch giao dịch: tháng hoặc ngày
#
# _batch_id của giao dịch là 'YYYY-MM' (dag_monthly, dag_rebuild) hoặc 'YYYY-MM-DD' (dag_daily). Mỗi tháng
# chỉ được nạp theo MỘT cách: có cả batch tháng lẫn batch ngày thì Bronze chứa mỗi giao dịch hai lần. Cách
# nạp của tháng suy từ ops.pipeline.ingestion_log (statuses: {batch: trạng thái lần nạp gần nhất}); batch
# đã bị gỡ khỏi lakehouse (rebuild.py drop) có trạng thái REMOVED, coi như chưa từng nạp.

REMOVED = "REMOVED"


def parse_day(day):
    """'2019-10-15' → date; sai định dạng hoặc ngày không tồn tại thì báo lỗi."""
    if not DAY_RE.match(day or ""):
        raise ValueError(f"ngày phải có dạng YYYY-MM-DD, nhận được {day!r}")
    return date.fromisoformat(day)


def is_day(batch):
    return bool(DAY_RE.match(batch or ""))


def add_days(day, k):
    return (parse_day(day) + timedelta(days=k)).isoformat()


def batch_bounds(batch):
    """Khoảng [đầu, cuối) của batch tháng hoặc batch ngày, dạng 'YYYY-MM-DD'."""
    return (parse_day(batch).isoformat(), add_days(batch, 1)) if is_day(batch) else month_bounds(batch)


def months_of(batches):
    """Các tháng chứa các batch, tăng dần: ['2019-09-30', '2019-10-01'] → ['2019-09', '2019-10']."""
    return sorted({b[:7] for b in batches})


def is_month_end(day):
    return add_days(day, 1)[:7] != day[:7]


def active_batches(statuses):
    """Các batch giao dịch đang có trong lakehouse (kể cả lần nạp gần nhất FAILED), tăng dần."""
    return sorted(b for b, st in statuses.items() if st != REMOVED)


def days_loaded(month, statuses):
    """Các batch ngày của tháng; rỗng nếu tháng được nạp nguyên tháng hoặc chưa nạp."""
    return [b for b in active_batches(statuses) if is_day(b) and b[:7] == month]


def expand_months(months, statuses):
    """Batch thật của các tháng: tháng nạp theo ngày → các batch ngày đã nạp, tháng khác giữ nguyên."""
    return [b for m in months for b in (days_loaded(m, statuses) or [m])]


def iter_days(first, last):
    """Danh sách ngày từ first đến last (tính cả hai đầu)."""
    n = (parse_day(last) - parse_day(first)).days
    if n < 0:
        raise ValueError(f"{first} sau {last}")
    return [add_days(first, k) for k in range(n + 1)]


def batch_groups(batches, rows=None, max_rows=None):
    """Chia các batch thành nhóm để xử lý chung một lượt: các tháng liền nhau trong cùng một năm, các ngày liền nhau
    trong cùng một tháng. Mỗi nhóm chỉ gồm một loại batch và là một khoảng thời gian liền mạch.

    rows ({batch: số dòng}) và max_rows: nhóm dừng trước batch làm tổng số dòng vượt max_rows, cho các bước có bộ nhớ
    tăng theo cỡ nhóm. Một batch lớn hơn max_rows vẫn là một nhóm."""
    groups, total = [], 0
    for b in sorted(batches):
        last = groups[-1][-1] if groups else None
        size = 7 if is_day(b) else 4        # ngày: cùng 'YYYY-MM'; tháng: cùng 'YYYY'
        n = (rows or {}).get(b, 0)
        if (last and is_day(last) == is_day(b) and last[:size] == b[:size] and batch_bounds(last)[1] == batch_bounds(b)[0]
                and (max_rows is None or total + n <= max_rows)):
            groups[-1].append(b)
            total += n
        else:
            groups.append([b])
            total = n
    return groups


def run_parallel(fn, items, workers):
    """[fn(x) cho từng x], tối đa workers việc cùng lúc (1: lần lượt). Một việc lỗi thì không bắt đầu thêm việc mới,
    chờ các việc đang chạy xong rồi ném lỗi đó ra."""
    if workers == 1:
        return [fn(x) for x in items]
    with ThreadPoolExecutor(workers) as ex:
        jobs = [ex.submit(fn, x) for x in items]
        try:
            return [j.result() for j in jobs]
        except BaseException:
            ex.shutdown(wait=True, cancel_futures=True)
            raise


def together(*fns):
    """Kết quả của các hàm không tham số, chạy cùng lúc: vài truy vấn nhỏ độc lập, mỗi câu chỉ dùng một phần cụm."""
    return run_parallel(lambda f: f(), fns, len(fns))


def by_kind(batches):
    """Tách batch tháng và batch ngày → danh sách các phần không rỗng."""
    days = [b for b in batches if is_day(b)]
    return [part for part in ([b for b in batches if not is_day(b)], days) if part]


def day_window(day, lookback, statuses, first=None):
    """Các batch mà lần chạy của ngày D xử lý: mọi ngày từ first đến D (mặc định chỉ D), cùng những ngày đã nạp theo
    ngày trong lookback ngày gần nhất (tính cả D), để giao dịch đến muộn được bổ sung. Ngày chưa nạp nằm ngoài
    first → D không được tự nạp ở đây: ngày đó có lần chạy riêng. Có tháng đã nạp nguyên tháng thì dừng."""
    asked = iter_days(first or day, day)
    active = set(active_batches(statuses))
    for month in months_of(asked):
        if month in active:
            raise Blocked(f"[BLOCK] tháng {month} đã được nạp nguyên tháng, nạp thêm batch ngày {day} sẽ nhân đôi "
                          f"giao dịch. Gỡ batch tháng trước: make drop-month MONTH={month}")
    recent = {add_days(day, -k) for k in range(lookback)}
    return sorted({*asked, *(recent & active)})


def changed_batches(states, source):
    """Batch phải nạp lại vì nguồn đã thay đổi, dù là ngày cũ bao lâu.

    states: {batch: (trạng thái, watermark)}, watermark là updated_at lớn nhất của batch ở nguồn lúc nạp (chuỗi
    'YYYY-MM-DD HH24:MI:SS.US', None nếu chưa ghi). source: {ngày: updated_at lớn nhất} của các dòng vừa thay đổi.
    → (các ngày phải nạp lại, các tháng nạp nguyên tháng có thay đổi: chỉ cảnh báo). So đúng watermark của từng
    batch, nên một dòng đã nạp không bao giờ làm ngày đó bị nạp lại lần nữa. Ngày mà lần nạp gần nhất FAILED, hoặc
    nạp trước khi có watermark, cũng được nạp lại."""
    days, months = [], []
    for b, (status, mark) in sorted(states.items()):
        if status == REMOVED:
            continue
        if is_day(b):
            if status != "SUCCESS" or mark is None or source.get(b, "") > mark:
                days.append(b)
        elif MONTH_RE.match(b) and mark is not None and any(d[:7] == b and w > mark for d, w in source.items()):
            months.append(b)
    return days, months


def date_ranges(batches):
    """Các khoảng [đầu, cuối) 'YYYY-MM-DD' phủ đúng các batch, gộp các batch liền nhau:
    ['2019-10', '2019-11-01', '2019-11-05'] → [('2019-10-01', '2019-11-02'), ('2019-11-05', '2019-11-06')]."""
    out = []
    for start, end in sorted(batch_bounds(b) for b in batches):
        if out and start <= out[-1][1]:
            out[-1] = (out[-1][0], max(end, out[-1][1]))
        else:
            out.append((start, end))
    return out


def ts_filter(batches, col="transaction_ts"):
    """Điều kiện SQL: col (timestamp_ntz) thuộc một trong các batch; Iceberg chỉ đọc partition liên quan."""
    return "(" + " OR ".join(f"({col} >= TIMESTAMP_NTZ '{a} 00:00:00' AND {col} < TIMESTAMP_NTZ '{b} 00:00:00')"
                             for a, b in date_ranges(batches)) + ")"


def latest_states(rows):
    """rows: (batch_id, trạng thái, watermark, thời điểm nạp) của mọi lần nạp → {batch_id: (trạng thái, watermark,
    thời điểm)} của lần nạp gần nhất."""
    out = {}
    for batch, status, mark, at in rows:
        if at is not None and (batch not in out or at > out[batch][2]):
            out[batch] = (status, mark, at)
    return out


def pending_days(states, published):
    """{ngày: thời điểm nạp} của các batch ngày có lần nạp Bronze mới hơn lần công bố cuối: ngày vừa nạp trong lần chạy
    này, cùng ngày của những lần chạy trước bị dừng giữa chừng. published: {ngày: lần nạp đã công bố}."""
    return {b: at for b, (status, _, at) in states.items()
            if is_day(b) and status == "SUCCESS" and published.get(b, -1) < at}


def merchant_periods(active):
    """{batch: kỳ} của silver.card.merchant_locations. Kỳ càng thô thì bảng càng nhỏ, nhưng thay đổi một batch
    phải đếm lại trọn kỳ của nó: tháng nạp nguyên tháng → năm; ngày của tháng đang chạy → chính ngày đó (mỗi đêm
    chỉ đếm ngày mới); ngày của các tháng trước → tháng."""
    day_months = months_of([b for b in active if is_day(b)])
    current = day_months[-1] if day_months else None
    return {b: (b[:4] if not is_day(b) else b if b[:7] == current else b[:7]) for b in active}


def add_month_args(ap):
    """Thêm --month, --from, --to vào argparse; đọc lại bằng resolve_months(args)."""
    ap.add_argument("--month")
    ap.add_argument("--from", dest="first")
    ap.add_argument("--to", dest="last")


def add_batch_args(ap):
    """Như add_month_args, thêm --day, --from-day và --lookback của dag_daily; đọc lại bằng resolve_batches(args)."""
    add_month_args(ap)
    ap.add_argument("--day", help="một ngày YYYY-MM-DD thay cho --month")
    ap.add_argument("--from-day", help="với --day: xử lý mọi ngày từ ngày này đến --day trong một lần chạy")
    ap.add_argument("--lookback", type=int, default=1,
                    help="với --day: buộc nạp lại các ngày đã nạp trong số ngày gần nhất này (tính cả --day); ngày "
                         "có thay đổi ở nguồn thì luôn được nạp lại")


def resolve_batches(args):
    """Các ngày với --day (và --from-day), ngược lại như resolve_months(args). Batch thật (cửa sổ ngày, các ngày của tháng nạp
    theo ngày) còn phụ thuộc ingestion_log: xem lakehouse.target_batches()."""
    if args.day:
        if args.month or args.first or args.last:
            raise ValueError("dùng --day D, --month M hoặc --from A --to B")
        if args.lookback < 1:
            raise ValueError("--lookback phải từ 1")
        return iter_days(args.from_day or args.day, args.day)
    if args.from_day:
        raise ValueError("--from-day chỉ dùng cùng --day")
    return resolve_months(args)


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


def batch_filter(batch):
    """Điều kiện lọc giao dịch của một batch (tháng hoặc ngày) ở nguồn (dùng index transactions_date_idx)."""
    start, end = batch_bounds(batch)  # đã kiểm tra định dạng nên ghép chuỗi an toàn
    return f"date >= TIMESTAMP '{start}' AND date < TIMESTAMP '{end}'"


def source_filter(batches):
    """Như batch_filter cho nhiều batch; các batch liền nhau gộp thành một khoảng."""
    return "(" + " OR ".join(f"(date >= TIMESTAMP '{a}' AND date < TIMESTAMP '{b}')"
                             for a, b in date_ranges(batches)) + ")"


def source_batch(batches):
    """Biểu thức SQL nguồn cho nhãn batch của một giao dịch (batches chỉ gồm một loại batch)."""
    return f"to_char(date, '{'YYYY-MM-DD' if is_day(batches[0]) else 'YYYY-MM'}')"


def batch_format(batches):
    """Mẫu date_format của Spark cho nhãn batch của một giao dịch (batches chỉ gồm một loại batch)."""
    return "yyyy-MM-dd" if is_day(batches[0]) else "yyyy-MM"


def batch_scope(batch):
    """Điều kiện SQL giới hạn bảng Silver giao dịch trong một batch, hoặc trong một nhóm batch liền nhau
    (batch_groups), viết với tiền tố {t} trước tên cột (xem lakehouse.merge_changes); Iceberg chỉ quét partition của
    các tháng đó."""
    batches = [batch] if isinstance(batch, str) else batch
    start, end = batch_bounds(batches[0])[0], batch_bounds(batches[-1])[1]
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
