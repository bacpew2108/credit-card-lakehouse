# So sánh cụm Spark 1 worker và 2 worker

Sinh bởi `python sql/spark_scaling.py report` từ `benchmark/<quy mô>/spark_workers.json`. Cách đo ở [benchmark_spark_plan.md](benchmark_spark_plan.md).

- Mỗi worker có 2 nhân và chứa một executor 1 GB.
- Mỗi quy mô đo 4 lượt theo thứ tự 1 worker, 2 worker, 2 worker, 1 worker. Lần đầu của mỗi công việc trong lượt là lần làm nóng, không tính.
- Các bước được gọi trực tiếp, không qua bộ lập lịch Airflow, nên không so trực tiếp với thời gian chạy của DAG.

## Kết quả

Thời gian tính bằng giây: trung vị (nhỏ nhất – lớn nhất). Tăng tốc là trung vị của 1 worker chia trung vị của 2 worker; hiệu suất là tăng tốc chia 2.

| Công việc | Quy mô | 1 worker | 2 worker | Tăng tốc | Hiệu suất | Kết luận |
|---|---|---:|---:|---:|---:|---|
| Nạp nguyên tháng (6 lần đo) | ×1 | 40,8 (37,5–44,1) | 47,4 (46,2–48,4) | 0,86 | 43% | 2 worker chậm hơn |
| Nạp nguyên tháng (6 lần đo) | ×5 | 75,7 (68,8–86,4) | 100,4 (82,5–116,5) | 0,75 | 38% | không thấy khác biệt rõ |
| Nạp từng ngày (8 lần đo) | ×1 | 39,7 (37,1–45,5) | 44,7 (42,6–49,0) | 0,89 | 44% | không thấy khác biệt rõ |
| Nạp từng ngày (8 lần đo) | ×5 | 81,6 (73,3–101,2) | 94,9 (81,5–113,3) | 0,86 | 43% | không thấy khác biệt rõ |
| Dựng lại 6 mart, 118 tháng (4 lần đo) | ×1 | 37,2 (36,6–38,8) | 30,0 (29,4–34,8) | 1,24 | 62% | 2 worker nhanh hơn |
| Dựng lại 6 mart, 118 tháng (4 lần đo) | ×5 | 151,0 (137,6–161,8) | 115,5 (107,7–145,3) | 1,31 | 65% | không thấy khác biệt rõ |

Chỉ kết luận nhanh hơn khi khoảng nhỏ nhất – lớn nhất của hai cấu hình không chồng nhau. Với nạp từng ngày, điều này phải đúng ở cả bốn ngày.

## Nạp từng ngày

| Ngày | Quy mô | 1 worker | 2 worker | Tăng tốc | Hiệu suất | Kết luận |
|---|---|---:|---:|---:|---:|---|
| 2019-10-02 | ×1 | 39,8 (38,4–41,2) | 45,6 (45,2–46,0) | 0,87 | 44% | 2 worker chậm hơn |
| 2019-10-03 | ×1 | 41,3 (37,1–45,5) | 44,7 (42,7–46,7) | 0,92 | 46% | không thấy khác biệt rõ |
| 2019-10-04 | ×1 | 40,2 (37,2–43,1) | 46,3 (43,7–49,0) | 0,87 | 43% | 2 worker chậm hơn |
| 2019-10-05 | ×1 | 39,5 (38,0–41,0) | 43,4 (42,6–44,2) | 0,91 | 45% | 2 worker chậm hơn |
| 2019-10-02 | ×5 | 81,4 (73,3–89,5) | 92,3 (81,5–103,1) | 0,88 | 44% | không thấy khác biệt rõ |
| 2019-10-03 | ×5 | 83,4 (74,3–92,5) | 98,3 (83,3–113,3) | 0,85 | 42% | không thấy khác biệt rõ |
| 2019-10-04 | ×5 | 81,6 (75,8–87,5) | 96,6 (86,7–106,6) | 0,84 | 42% | không thấy khác biệt rõ |
| 2019-10-05 | ×5 | 87,9 (74,6–101,2) | 94,7 (84,0–105,5) | 0,93 | 46% | không thấy khác biệt rõ |

## Thời gian từng bước

Trung vị, tính bằng giây.

| Bước | Tháng ×1, 1 worker | 2 worker | Tháng ×5, 1 worker | 2 worker | Ngày ×1, 1 worker | 2 worker | Ngày ×5, 1 worker | 2 worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `check_source` | 0,1 | 0,2 | 0,1 | 0,1 | 0,2 | 0,2 | 0,1 | 0,2 |
| `extract_to_bronze` | 2,5 | 3,1 | 5,3 | 6,9 | 9,1 | 9,2 | 35,3 | 35,9 |
| `reconcile_src_bronze` | 1,4 | 1,5 | 1,8 | 2,0 | 1,5 | 1,6 | 2,2 | 2,2 |
| `silver_transform` | 13,3 | 15,1 | 30,9 | 41,0 | 8,4 | 10,1 | 15,2 | 19,9 |
| `dq_silver` | 3,7 | 4,5 | 6,6 | 10,3 | 2,9 | 3,5 | 4,2 | 5,6 |
| `gold_build` | 9,7 | 11,6 | 15,5 | 19,9 | 8,2 | 10,0 | 10,9 | 14,0 |
| `refresh_marts` | 4,6 | 5,7 | 7,6 | 11,2 | 4,3 | 5,1 | 6,0 | 8,2 |
| `reconcile_silver_gold` | 2,1 | 2,3 | 3,1 | 3,9 | 1,9 | 1,9 | 2,5 | 3,2 |
| `publish_run_report` | 3,1 | 3,3 | 3,8 | 4,2 | 3,2 | 3,0 | 3,5 | 4,1 |

## Điều kiện đo

| | ×1 | ×5 |
|---|---|---|
| Thời gian đo (UTC) | 2026-12-28 13:05 → 2026-12-28 13:47 | 2026-12-28 15:33 → 2026-12-28 17:16 |
| Tải của máy (trung bình 1 phút) | 2,6–6,6 trên 8 lõi | 3,5–13,9 trên 8 lõi |
| Swap đang dùng (GB) | 0,9–1,1 | 1,4–2,7 |
| Executor khi có 1 worker (nhiều nhất / trung bình) | 1 / 1,00 | 1 / 1,00 |
| Executor khi có 2 worker (nhiều nhất / trung bình) | 2 / 1,99 | 2 / 1,99 |
| Container Spark hết bộ nhớ | không | không |
| Số dòng, checksum giữa các lần đo | 48/48 lần khớp | 48/48 lần khớp |
| Lần đo bị bỏ (ngoài làm nóng) | 0 | 0 |
