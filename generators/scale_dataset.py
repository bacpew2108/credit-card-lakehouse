"""Sinh bộ dữ liệu nguồn lớn gấp N lần từ data/raw để đo hiệu năng ở quy mô lớn hơn (tuần 11).

Mỗi khách hàng gốc được nhân thành N khách hàng. Bản sao thứ k (k = 1..N-1) có:
- id khách hàng + k·CUSTOMER_OFFSET, id thẻ + k·CARD_OFFSET, id giao dịch + k·TXN_OFFSET. Bản k = 0 là
  dữ liệu gốc, giữ nguyên.
- Số thẻ khác: giữ 6 chữ số đầu (BIN, quyết định hãng thẻ), đổi phần giữa (card_number_copy).
- Giao dịch lệch k giây. Dữ liệu gốc luôn ở giây 00, nên bản sao vẫn cùng phút, cùng giờ, cùng tháng:
  vẫn 118 tháng như cũ, chỉ mỗi tháng dày gấp N.
- Số tiền nhân (1 + 0,03·k), làm tròn 2 chữ số, giữ dấu (hoàn tiền vẫn âm). Bản sao không trùng hệt
  bản gốc, nên file Parquet không nén tốt hơn dữ liệu thật một cách giả tạo.
Merchant, MCC, lỗi, thuộc tính khách hàng và thẻ giữ nguyên. Kết quả là bộ dữ liệu có cùng phân phối,
cùng định dạng file với data/raw: seed_source.py và phần đối chiếu độc lập (DuckDB) đọc được nguyên văn.

    python generators/scale_dataset.py --factor 5 --out data/raw_x5
    make scale-data FACTOR=5            # rồi: make seed DATA_DIR=data/raw_x5 …
"""

import argparse
import shutil
import time
from pathlib import Path

CODE_DIR = Path(__file__).resolve().parents[1]
CUSTOMER_OFFSET = 10_000     # id khách hàng gốc ≤ 1.999
CARD_OFFSET = 10_000         # id thẻ gốc ≤ 6.145
TXN_OFFSET = 30_000_000      # id giao dịch gốc ≤ 23.761.874; cột INT nên N ≤ 70
AMOUNT_STEP = 0.03
MAX_FACTOR = 9               # k là một chữ số giây, giữ trong cùng phút


def card_number_copy(number: str, k: int) -> str:
    """Số thẻ của bản sao k: giữ 6 chữ số đầu, cộng k·7.919 vào phần còn lại (mod 10^độ dài)."""
    if k == 0:
        return number
    head, tail = number[:6], number[6:]
    return head + f"{(int(tail) + k * 7_919) % 10 ** len(tail):0{len(tail)}d}"


# card_number_copy viết bằng SQL (test so hai bản với nhau)
CARD_COPY_SQL = ("CASE WHEN k = 0 THEN c.card_number ELSE left(c.card_number, 6) || lpad(("
                 "(substr(c.card_number, 7)::BIGINT + k * 7919) % pow(10, length(c.card_number) - 6)::BIGINT"
                 ")::VARCHAR, (length(c.card_number) - 6)::INTEGER, '0') END")


def scale(src: Path, out: Path, factor: int, con=None) -> dict:
    import duckdb

    if not 1 <= factor <= MAX_FACTOR:
        raise ValueError(f"factor phải trong 1..{MAX_FACTOR}")
    out.mkdir(parents=True, exist_ok=True)
    con = con or duckdb.connect()
    con.execute(f"CREATE TEMP TABLE k AS SELECT range::INTEGER AS k FROM range({factor})")

    def read(name):
        # Khai báo định dạng, không để DuckDB đoán: 21 nghìn dòng đầu file gốc không có ô nào bọc "…"
        return (f"read_csv('{src / name}', all_varchar = true, header = true, "
                "delim = ',', quote = '\"', escape = '\"')")

    def copy(sql, name):
        con.execute(f"COPY ({sql}) TO '{out / name}' (HEADER, DELIMITER ',')")

    copy(f"""SELECT (u.id::INTEGER + k * {CUSTOMER_OFFSET})::VARCHAR AS id, u.* EXCLUDE (id)
             FROM {read('users_data.csv')} AS u, k ORDER BY k, u.id::INTEGER""", "users_data.csv")
    copy(f"""SELECT (c.id::INTEGER + k * {CARD_OFFSET})::VARCHAR AS id,
                    (c.client_id::INTEGER + k * {CUSTOMER_OFFSET})::VARCHAR AS client_id,
                    c.card_brand, c.card_type, {CARD_COPY_SQL} AS card_number,
                    c.* EXCLUDE (id, client_id, card_brand, card_type, card_number)
             FROM {read('cards_data.csv')} AS c, k ORDER BY k, c.id::INTEGER""", "cards_data.csv")
    # Thứ tự theo thời gian như file gốc: Postgres nạp theo thứ tự này, nên giao dịch của một tháng
    # nằm liền nhau trên đĩa và trích xuất theo khoảng date đọc tuần tự.
    copy(f"""SELECT (t.id::INTEGER + k * {TXN_OFFSET})::VARCHAR AS id,
                    strftime(t.date::TIMESTAMP + to_seconds(k), '%Y-%m-%d %H:%M:%S') AS date,
                    (t.client_id::INTEGER + k * {CUSTOMER_OFFSET})::VARCHAR AS client_id,
                    (t.card_id::INTEGER + k * {CARD_OFFSET})::VARCHAR AS card_id,
                    CASE WHEN k = 0 THEN t.amount ELSE '$' || printf('%.2f',
                        round(replace(t.amount, '$', '')::DECIMAL(12, 2) * (1 + {AMOUNT_STEP} * k), 2)) END AS amount,
                    t.* EXCLUDE (id, date, client_id, card_id, amount)
             FROM {read('transactions_data.csv')} AS t, k
             ORDER BY t.date, k, t.id::INTEGER""", "transactions_data.csv")
    for name in ("mcc_codes.json",):
        shutil.copyfile(src / name, out / name)

    stats = {}
    for name in ("users_data.csv", "cards_data.csv", "transactions_data.csv"):
        stats[name] = con.execute(f"SELECT count(*) FROM {read(name).replace(str(src), str(out))}").fetchone()[0]
    dup = con.execute(f"""SELECT count(*) - count(DISTINCT card_number)
                          FROM {read('cards_data.csv').replace(str(src), str(out))}""").fetchone()[0]
    if dup:
        raise ValueError(f"{dup} số thẻ bị trùng sau khi nhân bản")
    return stats


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--src", type=Path, default=CODE_DIR / "data" / "raw")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--factor", type=int, default=5)
    args = ap.parse_args()
    t0 = time.time()
    stats = scale(args.src, args.out, args.factor)
    for name, n in stats.items():
        print(f"{args.out / name}: {n:,} dòng")
    print(f"Xong sau {time.time() - t0:.0f} giây")


if __name__ == "__main__":
    main()
