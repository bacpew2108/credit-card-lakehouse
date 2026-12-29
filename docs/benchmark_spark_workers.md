# So sánh cụm Spark 1 worker và 2 worker

Sinh bởi `python sql/spark_scaling.py report` từ `benchmark/<quy mô>/spark_workers.json`. Cách đo ở [benchmark_spark_plan.md](benchmark_spark_plan.md).

- Mỗi worker có 2 nhân và chứa một executor 1 GB.
- Mỗi quy mô đo nhiều lượt, các cấu hình xen kẽ nhau để chênh lệch không đến từ việc máy chậm dần. Lần đầu của mỗi công việc trong lượt là lần làm nóng, không tính.
- Các bước được gọi trực tiếp, không qua bộ lập lịch Airflow, nên không so trực tiếp với thời gian chạy của DAG.

## Kết quả

Thời gian tính bằng giây: trung vị (nhỏ nhất – lớn nhất). Tăng tốc là trung vị của 1 worker chia trung vị của 2 worker; hiệu suất là tăng tốc chia 2.

| Công việc | Quy mô | 1 worker | 2 worker | Tăng tốc | Hiệu suất | Kết luận |
|---|---|---:|---:|---:|---:|---|
| Nạp 12 tháng một lần (4 lần đo) | ×1 | 80,1 (74,2–88,1) | 63,0 (61,4–67,2) | 1,27 | 64% | 2 worker nhanh hơn |
| Nạp 12 tháng một lần (2 lần đo) | ×5 | 204,6 (204,0–205,2) | 154,0 (151,6–156,4) | 1,33 | 66% | 2 worker nhanh hơn |
| Nạp nguyên tháng (4 lần đo) | ×1 | 51,8 (49,0–54,3) | 43,0 (35,8–44,7) | 1,20 | 60% | 2 worker nhanh hơn |
| Nạp nguyên tháng (2 lần đo) | ×5 | 72,6 (70,7–74,5) | 59,0 (58,4–59,6) | 1,23 | 62% | 2 worker nhanh hơn |
| Nạp 5 ngày một lần (4 lần đo) | ×1 | 40,8 (36,4–43,9) | 35,0 (32,5–35,9) | 1,17 | 58% | 2 worker nhanh hơn |
| Nạp 5 ngày một lần (2 lần đo) | ×5 | 47,6 (47,1–48,0) | 41,0 (40,0–41,9) | 1,16 | 58% | 2 worker nhanh hơn |
| Nạp từng ngày (8 lần đo) | ×1 | 45,1 (39,9–49,0) | 39,0 (36,2–43,9) | 1,16 | 58% | không thấy khác biệt rõ |
| Nạp từng ngày (4 lần đo) | ×5 | 47,1 (46,0–48,7) | 41,0 (39,4–44,9) | 1,15 | 57% | 2 worker nhanh hơn |
| Dựng lại 6 mart, 118 tháng (4 lần đo) | ×1 | 45,0 (43,1–49,0) | 36,0 (34,4–42,3) | 1,25 | 63% | 2 worker nhanh hơn |
| Dựng lại 6 mart, 118 tháng (2 lần đo) | ×5 | 152,5 (152,0–152,9) | 112,0 (110,3–113,7) | 1,36 | 68% | 2 worker nhanh hơn |

Chỉ kết luận nhanh hơn khi khoảng nhỏ nhất – lớn nhất của hai cấu hình không chồng nhau. Với nạp từng ngày, điều này phải đúng ở cả bốn ngày.

Ở ×5 có cấu hình chỉ đo một lượt, tức 2 lần đo cho mỗi công việc (nạp từng ngày: mỗi ngày một lần). Cùng một cấu hình đo ở hai lượt có thể lệch nhau 10–15%, nên các chênh lệch dưới khoảng 20% ở đó chưa chắc chắn, dù hai khoảng không chồng nhau.

## So với cách nạp từng batch một

Bản so sánh xử lý lần lượt từng tháng, từng ngày; 5 ngày là 5 lần chạy. Cùng dữ liệu, cùng số worker, và mỗi lần đo đều cho cùng số dòng, checksum. Tăng tốc là trung vị của bản so sánh chia trung vị của bản hiện tại.

| Công việc | Quy mô | Số worker | Từng batch một | Bản hiện tại | Tăng tốc | Kết luận |
|---|---|---:|---:|---:|---:|---|
| Nạp 12 tháng một lần | ×1 | 2 | 244,4 (227,4–263,7) | 63,0 (61,4–67,2) | 3,88 | bản hiện tại nhanh hơn |
| Nạp nguyên tháng | ×1 | 2 | 71,0 (68,8–72,9) | 43,0 (35,8–44,7) | 1,65 | bản hiện tại nhanh hơn |
| Nạp 5 ngày một lần | ×1 | 2 | 290,8 (285,8–291,0) | 35,0 (32,5–35,9) | 8,31 | bản hiện tại nhanh hơn |
| Nạp từng ngày | ×1 | 2 | 57,5 (54,1–62,4) | 39,0 (36,2–43,9) | 1,48 | bản hiện tại nhanh hơn |
| Nạp 12 tháng một lần | ×5 | 2 | 431,4 (422,1–440,6) | 154,0 (151,6–156,4) | 2,80 | bản hiện tại nhanh hơn |
| Nạp nguyên tháng | ×5 | 2 | 79,5 (78,4–80,6) | 59,0 (58,4–59,6) | 1,35 | bản hiện tại nhanh hơn |
| Nạp 5 ngày một lần | ×5 | 2 | 274,9 (272,2–277,7) | 41,0 (40,0–41,9) | 6,71 | bản hiện tại nhanh hơn |
| Nạp từng ngày | ×5 | 2 | 54,9 (52,5–61,9) | 41,0 (39,4–44,9) | 1,34 | bản hiện tại nhanh hơn |
| Nạp 12 tháng một lần | ×1 | 1 | 189,5 (148,2–208,3) | 80,1 (74,2–88,1) | 2,37 | bản hiện tại nhanh hơn |
| Nạp nguyên tháng | ×1 | 1 | 57,3 (54,4–59,0) | 51,8 (49,0–54,3) | 1,11 | bản hiện tại nhanh hơn |
| Nạp 5 ngày một lần | ×1 | 1 | 258,6 (236,2–264,5) | 40,8 (36,4–43,9) | 6,34 | bản hiện tại nhanh hơn |
| Nạp từng ngày | ×1 | 1 | 51,9 (46,5–55,1) | 45,1 (39,9–49,0) | 1,15 | không thấy khác biệt rõ |
| Nạp 12 tháng một lần | ×5 | 1 | 412,3 (407,7–417,0) | 204,6 (204,0–205,2) | 2,02 | bản hiện tại nhanh hơn |
| Nạp nguyên tháng | ×5 | 1 | 75,6 (73,6–77,7) | 72,6 (70,7–74,5) | 1,04 | không thấy khác biệt rõ |
| Nạp 5 ngày một lần | ×5 | 1 | 250,2 (248,3–252,1) | 47,6 (47,1–48,0) | 5,26 | bản hiện tại nhanh hơn |
| Nạp từng ngày | ×5 | 1 | 49,5 (47,5–53,5) | 47,1 (46,0–48,7) | 1,05 | không thấy khác biệt rõ |

## Nạp từng ngày

| Ngày | Quy mô | 1 worker | 2 worker | Tăng tốc | Hiệu suất | Kết luận |
|---|---|---:|---:|---:|---:|---|
| 2019-10-02 | ×1 | 44,2 (42,0–46,4) | 39,4 (37,0–41,9) | 1,12 | 56% | 2 worker nhanh hơn |
| 2019-10-03 | ×1 | 42,5 (39,9–45,1) | 38,8 (36,7–41,0) | 1,10 | 55% | không thấy khác biệt rõ |
| 2019-10-04 | ×1 | 46,0 (43,2–48,8) | 39,6 (37,0–42,1) | 1,16 | 58% | 2 worker nhanh hơn |
| 2019-10-05 | ×1 | 47,0 (45,0–49,0) | 40,1 (36,2–43,9) | 1,17 | 59% | 2 worker nhanh hơn |
| 2019-10-02 | ×5 | 46,0 (46,0–46,0) | 39,7 (39,7–39,7) | 1,16 | 58% | 2 worker nhanh hơn |
| 2019-10-03 | ×5 | 47,1 (47,1–47,1) | 39,4 (39,4–39,4) | 1,20 | 60% | 2 worker nhanh hơn |
| 2019-10-04 | ×5 | 48,7 (48,7–48,7) | 42,3 (42,3–42,3) | 1,15 | 58% | 2 worker nhanh hơn |
| 2019-10-05 | ×5 | 47,0 (47,0–47,0) | 44,9 (44,9–44,9) | 1,05 | 52% | 2 worker nhanh hơn |

## Thời gian từng bước

Trung vị, tính bằng giây.

| Bước | 12 tháng ×1, 1 worker | 2 worker | 12 tháng ×5, 1 worker | 2 worker | Tháng ×1, 1 worker | 2 worker | Tháng ×5, 1 worker | 2 worker | 5 ngày ×1, 1 worker | 2 worker | 5 ngày ×5, 1 worker | 2 worker | Ngày ×1, 1 worker | 2 worker | Ngày ×5, 1 worker | 2 worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `check_source` | 0,2 | 0,1 | 0,2 | 0,1 | 0,2 | 0,1 | 0,1 | 0,1 | 0,2 | 0,1 | 0,1 | 0,1 | 0,2 | 0,1 | 0,1 | 0,1 |
| `extract_to_bronze` | 8,9 | 6,2 | 28,7 | 15,2 | 3,8 | 2,9 | 5,8 | 4,7 | 2,8 | 2,2 | 3,9 | 2,8 | 3,0 | 2,4 | 3,3 | 2,3 |
| `reconcile_src_bronze` | 3,2 | 2,8 | 5,6 | 4,2 | 2,3 | 1,6 | 2,3 | 1,6 | 2,2 | 1,9 | 2,5 | 1,7 | 2,2 | 1,9 | 2,2 | 1,5 |
| `silver_transform` | 29,1 | 20,1 | 101,6 | 83,4 | 15,7 | 13,2 | 31,2 | 22,9 | 10,7 | 9,1 | 16,1 | 14,0 | 10,7 | 10,2 | 15,4 | 12,6 |
| `dq_silver` | 5,6 | 5,7 | 9,0 | 8,1 | 5,0 | 3,8 | 6,5 | 5,9 | 3,8 | 3,2 | 4,0 | 3,9 | 4,3 | 3,3 | 4,0 | 4,0 |
| `gold_build` | 15,2 | 13,0 | 28,6 | 20,6 | 10,4 | 9,0 | 11,7 | 10,4 | 6,8 | 6,6 | 7,3 | 6,8 | 11,1 | 9,7 | 9,4 | 9,1 |
| `refresh_marts` | 10,2 | 9,3 | 21,9 | 15,2 | 7,0 | 5,9 | 7,9 | 8,2 | 6,3 | 5,3 | 7,7 | 5,9 | 6,4 | 5,8 | 6,9 | 6,1 |
| `reconcile_silver_gold` | 4,0 | 3,6 | 6,4 | 4,7 | 3,3 | 2,3 | 3,8 | 2,5 | 2,7 | 2,5 | 2,7 | 2,0 | 2,8 | 2,3 | 2,6 | 2,3 |
| `publish_run_report` | 3,3 | 2,6 | 2,7 | 2,5 | 3,7 | 3,3 | 3,2 | 2,7 | 4,1 | 3,4 | 3,2 | 3,9 | 3,9 | 3,2 | 3,6 | 3,2 |

## Điều kiện đo

| | ×1 | ×5 |
|---|---|---|
| Thời gian đo (UTC) | 2026-12-28 21:11 → 2026-12-29 00:25 | 2026-12-29 01:49 → 2026-12-29 04:15 |
| Tải của máy (trung bình 1 phút) | 4,8–17,6 trên 8 lõi | 4,6–13,0 trên 8 lõi |
| Swap đang dùng (GB) | 1,6–2,6 | 1,8–2,4 |
| Thứ tự các lượt (A: 1 worker, B: 2 worker; C, D: bản so sánh, 1 và 2 worker) | DBACABDC | DBAC |
| Executor khi có 1 worker (nhiều nhất / trung bình) | 1 / 1,00 | 1 / 1,00 |
| Executor khi có 2 worker (nhiều nhất / trung bình) | 2 / 2,00 | 2 / 2,00 |
| Container Spark hết bộ nhớ | không | không |
| Số dòng, checksum giữa các lần đo | 104/104 lần khớp | 52/52 lần khớp |
| Lần đo bị bỏ (ngoài làm nóng) | 0 | 0 |
