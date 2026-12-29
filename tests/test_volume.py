"""Kịch bản 5 ngày tăng dần (sql/run_volume_test.py): chia giao dịch theo ngày, cửa sổ nạp lại, dữ liệu sinh ra."""

import csv
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "sql"))
vt = pytest.importorskip("run_volume_test")


def test_volumes():
    assert list(vt.VOLUMES.values()) == [10_000, 50_000, 100_000, 150_000, 200_000, 500_000]
    assert list(vt.VOLUMES)[0] == "2019-11-01" and list(vt.VOLUMES)[-1] == "2019-11-06"


def test_day_ranges():
    assert vt.day_ranges({"a": 2, "b": 3}) == {"a": (1, 2), "b": (3, 5)}


def test_window():
    assert [vt.window(d, vt.VOLUMES, lookback=3) for d in vt.VOLUMES] == \
        [10_000, 60_000, 160_000, 300_000, 450_000, 850_000]
    assert vt.window("2019-11-05", vt.VOLUMES) == 200_000


def test_generate(tmp_path):
    raw, out = tmp_path / "raw", tmp_path / "out"
    raw.mkdir()
    (raw / "cards_data.csv").write_text("id,expires\n1,12/2022\n2,06/2019\n")
    rows = [f"{i},2019-03-{i % 28 + 1:02d} 10:{i:02d}:00,7,{1 if i < 40 else 2},$-{i}.50,Swipe Transaction,5,\"A, B\",CA,,1,"
            for i in range(50)] + ["99,2018-03-01 10:00:00,7,1,$1.00,Swipe Transaction,5,X,CA,,1,"]
    head = "id,date,client_id,card_id,amount,use_chip,merchant_id,merchant_city,merchant_state,zip,mcc,errors"
    (raw / "transactions_data.csv").write_text("\n".join([head, *rows]))       # không có xuống dòng ở cuối file
    volumes = {"2019-11-01": 5, "2019-11-02": 20}
    vt.generate(raw, out, volumes)
    seen = []
    for d, n in volumes.items():
        with open(out / f"day_{d}.csv") as f:
            got = list(csv.DictReader(f))
        assert len(got) == n and {r["date"][:10] for r in got} == {d}
        assert all(r["card_id"] == "1" and int(r["id"]) > vt.ID_BASE for r in got)      # thẻ 2 đã hết hạn
        seen += [(r["amount"], r["merchant_city"]) for r in got]
        assert vt.expected(d, out)[0] == n
    assert len(set(seen)) == 25                                                # không dùng lại giao dịch nào
    with open(out / "transactions_data.csv") as f:
        full = list(csv.DictReader(f))
    assert len(full) == 51 + 25 and len({r["id"] for r in full}) == 76


def test_generate_adding_a_day_keeps_previous_days(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "cards_data.csv").write_text("id,expires\n1,12/2022\n")
    (raw / "transactions_data.csv").write_text("id,date,client_id,card_id,amount\n" + "".join(
        f"{i},2019-03-{i % 28 + 1:02d} 10:{i:02d}:00,7,1,${i}.50\n" for i in range(50)))
    vt.generate(raw, tmp_path / "a", {"2019-11-01": 5, "2019-11-02": 20}, full=False)
    vt.generate(raw, tmp_path / "b", {"2019-11-01": 5, "2019-11-02": 20, "2019-11-03": 25}, full=False)
    for d in ("2019-11-01", "2019-11-02"):
        assert (tmp_path / "a" / f"day_{d}.csv").read_text() == (tmp_path / "b" / f"day_{d}.csv").read_text()


def test_resume_keeps_finished_nights_only():
    old = {"nights": [{"day": "2019-11-01", "state": "success"}, {"day": "2019-11-02", "state": "failed"}],
           "checks": [["2019-11-01, 10: khớp", True, ""], ["2019-11-02, 50: khớp", False, ""], ["Sau 2 đêm", True, ""],
                      ["Chạy lại riêng 2019-11-01", True, ""]]}
    got = vt.resume(old)
    assert vt.done_days(old) == ["2019-11-01"] == [x["day"] for x in got["nights"]]
    assert [c[0] for c in got["checks"]] == ["2019-11-01, 10: khớp", "Chạy lại riêng 2019-11-01"]
