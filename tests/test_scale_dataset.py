"""Kiểm thử generators/scale_dataset.py trên bộ dữ liệu nhỏ cùng định dạng với data/raw."""

import csv
import json

import pytest

import scale_dataset as sd
import seed_source as ss

USERS = ("id,current_age,retirement_age,birth_year,birth_month,gender,address,latitude,longitude,"
         "per_capita_income,yearly_income,total_debt,credit_score,num_credit_cards\n"
         "825,53,66,1966,11,Female,462 Rose Lane,34.15,-117.76,$29278,$59696,$127613,787,5\n"
         "1746,53,68,1966,12,Female,3606 Federal Boulevard,40.76,-73.74,$37891,$77254,$191349,701,5\n")
CARDS = ("id,client_id,card_brand,card_type,card_number,expires,cvv,has_chip,num_cards_issued,"
         "credit_limit,acct_open_date,year_pin_last_changed,card_on_dark_web\n"
         "2731,825,Visa,Debit,4956965974959986,12/2020,393,YES,2,$21968,04/2014,2014,No\n"
         "42,1746,Mastercard,Debit (Prepaid),5722874738736011,03/2009,75,YES,1,$28,09/2008,2009,No\n")
TXNS = ("id,date,client_id,card_id,amount,use_chip,merchant_id,merchant_city,merchant_state,zip,mcc,errors\n"
        "7475327,2010-01-01 00:01:00,825,2731,$-77.00,Swipe Transaction,59935,Beulah,ND,58523.0,5499,\n"
        # nhiều dòng không có ô bọc "…" trước dòng đầu tiên có, như file gốc
        + "".join(f"{i},2010-01-01 00:01:00,825,2731,$1.00,Swipe Transaction,59935,Beulah,ND,58523.0,5499,\n"
                  for i in range(1, 30_001)) +
        "7475328,2010-01-31 23:59:00,1746,42,$14.57,Online Transaction,67570,ONLINE,,,5311,"
        '"Bad PIN,Insufficient Balance"\n')


@pytest.fixture
def scaled(tmp_path):
    src, out = tmp_path / "raw", tmp_path / "raw_x3"
    src.mkdir()
    (src / "users_data.csv").write_text(USERS)
    (src / "cards_data.csv").write_text(CARDS)
    (src / "transactions_data.csv").write_text(TXNS)
    (src / "mcc_codes.json").write_text(json.dumps({"5499": "Misc Food Stores"}))
    stats = sd.scale(src, out, 3)
    return out, stats


def rows(path):
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


def test_card_number_copy():
    assert sd.card_number_copy("4956965974959986", 0) == "4956965974959986"
    c1 = sd.card_number_copy("4956965974959986", 1)
    assert c1[:6] == "495696" and len(c1) == 16 and c1 != "4956965974959986"
    assert sd.card_number_copy("5722874738736011", 4)[:6] == "572287"
    # phần đuôi quay vòng, vẫn đủ số chữ số
    assert sd.card_number_copy("4000009999999999", 1) == "4000000000007918"


def test_counts_and_unique_ids(scaled):
    out, stats = scaled
    assert stats == {"users_data.csv": 6, "cards_data.csv": 6, "transactions_data.csv": 3 * 30_002}
    for name in ("users_data.csv", "cards_data.csv", "transactions_data.csv"):
        ids = [r["id"] for r in rows(out / name)]
        assert len(set(ids)) == len(ids)
    cards = {r["id"]: r["card_number"] for r in rows(out / "cards_data.csv")}
    assert len(set(cards.values())) == 6
    for k in range(3):   # bản SQL cho cùng kết quả với card_number_copy
        assert cards[str(2731 + k * sd.CARD_OFFSET)] == sd.card_number_copy("4956965974959986", k)
        assert cards[str(42 + k * sd.CARD_OFFSET)] == sd.card_number_copy("5722874738736011", k)


def test_transactions_keep_format_month_and_references(scaled):
    out, _ = scaled
    # seed_source đẩy nguyên file vào COPY nên tiêu đề phải đúng thứ tự cột
    assert ss.csv_header(out / "transactions_data.csv") == ss.TXN_COLS
    txns = rows(out / "transactions_data.csv")
    customers = {r["id"] for r in rows(out / "users_data.csv")}
    cards = {r["id"]: r["client_id"] for r in rows(out / "cards_data.csv")}
    for t in txns:
        assert t["client_id"] in customers and cards[t["card_id"]] == t["client_id"]
    last = [t for t in txns if t["date"].startswith("2010-01-31 23:59")]
    assert sorted(t["date"] for t in last) == ["2010-01-31 23:59:00", "2010-01-31 23:59:01", "2010-01-31 23:59:02"]
    by_id = {t["id"]: t for t in txns}
    assert by_id["7475327"]["amount"] == "$-77.00"
    assert by_id[str(7475327 + sd.TXN_OFFSET)]["amount"] == "$-79.31"
    assert by_id[str(7475328 + 2 * sd.TXN_OFFSET)]["amount"] == "$15.44"
    assert by_id[str(7475328 + sd.TXN_OFFSET)]["errors"] == "Bad PIN,Insufficient Balance"
    assert by_id[str(7475327 + sd.TXN_OFFSET)]["errors"] == "" and by_id["7475328"]["merchant_state"] == ""
    assert (out / "mcc_codes.json").exists()


def test_original_rows_unchanged(scaled):
    out, _ = scaled
    with (out / "transactions_data.csv").open(newline="") as f:
        lines = f.read().splitlines()
    assert "7475327,2010-01-01 00:01:00,825,2731,$-77.00,Swipe Transaction,59935,Beulah,ND,58523.0,5499," in lines


def test_factor_limits(tmp_path):
    with pytest.raises(ValueError):
        sd.scale(tmp_path, tmp_path / "o", 10)
