"""So sánh 1 và 2 worker (sql/spark_scaling.py): trung vị, mức tăng tốc, quy tắc kết luận, chạy tiếp sau khi ngắt."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "sql"))
ss = pytest.importorskip("spark_scaling")


def test_summary_speedup():
    assert ss.summary([3, 1, 2, 10]) == (2.5, 1, 10)
    assert ss.speedup([90, 100, 110], [40, 50, 60]) == 2


def test_verdict_needs_disjoint_ranges():
    assert ss.verdict([100, 110], [80, 99]) == "2 worker nhanh hơn"
    assert ss.verdict([80, 99], [100, 110]) == "2 worker chậm hơn"
    assert ss.verdict([100, 110], [80, 100]) == "không thấy khác biệt rõ"      # chạm nhau cũng là chồng nhau
    assert ss.verdict([80, 120], [90, 100]) == "không thấy khác biệt rõ"


def test_verdict_by_day_needs_every_day():
    a = {"d2": [100, 110], "d3": [200, 210]}
    assert ss.verdict_by_day(a, {"d2": [80, 90], "d3": [150, 160]}) == "2 worker nhanh hơn"
    assert ss.verdict_by_day(a, {"d2": [80, 90], "d3": [150, 205]}) == "không thấy khác biệt rõ"
    assert ss.verdict_by_day(a, {"d2": [80, 90], "d3": [300, 310]}) == "không thấy khác biệt rõ"


def runs(order, repeat):
    return [{"block": i, "config": c, "kind": k, "rep": n + 1, "warmup": n == 0}
            for i, c in enumerate(order) for k, times in ss.repeat_of(repeat, c).items() for n in range(times)]


def test_counted_drops_warmup():
    rs = runs("ABBA", ss.REPEAT["run"])
    assert {k: len(ss.counted(rs, k, "A")) for k in "YMWDG"} == {"Y": 4, "M": 4, "W": 4, "D": 8, "G": 4}
    assert len(ss.counted(rs, "M", "B")) == 4


def test_complete_blocks():
    rs = runs("ABBA", ss.REPEAT["run"])
    per_block = len(rs) // 4
    assert ss.complete_blocks(rs, ss.REPEAT["run"], "ABBA") == 4
    assert ss.complete_blocks(rs[:-1], ss.REPEAT["run"], "ABBA") == 3
    assert ss.complete_blocks(rs[:per_block + 2], ss.REPEAT["run"], "ABBA") == 1
    assert ss.complete_blocks([], ss.REPEAT["run"], "ABBA") == 0


def test_baseline_blocks_skip_marts_and_single_days():
    rs = runs("DBBD", ss.REPEAT["run"])
    assert {r["kind"] for r in rs if r["config"] == "D"} == {"Y", "M", "W"}
    assert ss.complete_blocks(rs, ss.REPEAT["run"], "DBBD") == 4 and ss.complete_blocks(rs[:-1], ss.REPEAT["run"], "DBBD") == 3


def test_mismatches():
    first = {"bronze": [1, "x"], "fact": [1, "y"]}
    assert ss.mismatches(first, dict(first)) == []
    assert ss.mismatches(first, {"bronze": [1, "x"], "fact": [1, "z"]}) == ["fact"]
    assert ss.mismatches(first, {"bronze": [1, "x"]}) == ["fact"]


def test_report_lines():
    rs = runs("ABBA", ss.REPEAT["run"])
    for r in rs:
        slow = 2 if r["config"] == "A" else 1
        r.update(label=ss.day(r["rep"]) if r["kind"] == "D" else r["kind"], total_s=100 * slow + r["rep"],
                 steps={s: 10 * slow for s in ss.STEPS}, executors_max=ss.WORKERS[r["config"]], executors_mean=1,
                 same_result=True, containers={"spark-worker-1": [False, 0]},
                 host_before={"load": 2.0, "swap_mb": 1024}, host_after={"load": 3.5, "swap_mb": 2048})
    data = {"order": "ABBA", "runs": rs, "discarded": [], "started_at": "2026-12-28T12:00:00+00:00",
            "finished_at": "2026-12-28T13:00:00+00:00", "host_cpus": 8}
    text = "\n".join(ss.report_lines({"x1": data, "x5": data}))
    assert "| Nạp nguyên tháng (4 lần đo) | ×1 | 202,5 (202,0–203,0) | 102,5 (102,0–103,0) | 1,98 | 99% | " \
           "2 worker nhanh hơn |" in text
    assert text.count("| 2019-10-0") == 8 and "68/68 lần khớp" in text and "2,0–3,5 trên 8 lõi" in text
    assert "từng batch một" not in text.lower()          # không có cấu hình C, D thì không có bảng so sánh


def test_report_compares_with_the_baseline_code():
    rs = runs("DBBD", ss.REPEAT["run"])
    for r in rs:
        old = r["config"] == "D"
        r.update(label=ss.day(r["rep"]) if r["kind"] == "D" else r["kind"], total_s=(300 if old else 100) + r["rep"],
                 steps={"each_day": [90, 60, 61, 62, 63]} if old and r["kind"] == "W" else {})
        if r["kind"] == "D":
            r["total_s"] = 40
    text = "\n".join(ss.baseline_lines({"x1": {"runs": rs}}, {"x1": "×1"}))
    assert "| Nạp 12 tháng một lần | ×1 | 2 | 302,5 (302,0–303,0) | 102,5 (102,0–103,0) | 2,95 | bản hiện tại nhanh hơn |" in text
    # một ngày: bỏ ngày đầu (90 giây) của mỗi loạt
    assert "| Nạp từng ngày | ×1 | 2 | 61,5 (60,0–63,0) | 40,0 (40,0–40,0) | 1,54 | bản hiện tại nhanh hơn |" in text
