# Báo cáo hiệu năng

Sinh bởi `make bench` (`sql/benchmark.py report`) từ các file `benchmark/x1/*.json`. Phương pháp, cách đọc và nhận xét ở [week11.md](week11.md).

Máy đo: Docker Desktop 8 CPU, 13.6 GiB RAM; Trino 480 (1 node), cụm Spark 2 worker × 2 nhân, 1 GB.

## Cấu hình

| Cấu hình | Bảng | Số file | Dung lượng | Partition |
|---|---|---:|---:|---:|
| C1 Bronze: chuỗi, partition theo _batch_id | `bronze.card.transactions_raw` | 118 | 189.9 MiB | 118 |
| C2 fact không partition | `ops.bench.fact_nopart` | 3 | 198.3 MiB | 1 |
| C3 fact partition theo tháng | `ops.bench.fact_month` | 118 | 200.9 MiB | 118 |
| C4 fact partition theo năm | `ops.bench.fact_year` | 10 | 199.5 MiB | 10 |
| C5 C3 + sắp xếp theo transaction_ts, compaction | `ops.bench.fact_month_sorted` | 118 | 171.5 MiB | 118 |
| C6 mart (gold.card.mart_*) | `gold.card.mart_* (6 bảng)` | 60 | 4.7 MiB | 10 |
| fact thật  | `gold.card.fact_transaction` | 118 | 194.3 MiB | 118 |

## 6 truy vấn × C1–C6 (đo 2026-12-28)

Thời gian Trino (ms), trung vị 5 lần sau 1 lần làm nóng. `–`: cấu hình không trả lời được câu hỏi này.

| Truy vấn | C1 | C2 | C3 | C4 | C5 | C6 |
|---|---:|---:|---:|---:|---:|---:|
| B1. Lọc 1 tháng (Q1) | 107 | 273 | 81 | 126 | 91 | 55 |
| B2. Tổng hợp 1 năm (Q1, Q2) | 129 | 367 | 176 | 319 | 168 | 57 |
| B3. Star join 4 dimension (Q4, Q7, Q8) | 344 | 494 | 353 | 628 | 334 | 113 |
| B4. Top-N theo MCC (Q4) | 895 | 1102 | 824 | 798 | 1039 | 80 |
| B5. Phân khúc khách hàng (Q7) | 1936 | 782 | 586 | 464 | 775 | 123 |
| B6. Quét toàn bảng (Q3) | 2623 | 838 | 1136 | 563 | 714 | 137 |

Số file dữ liệu đã quét / số byte đã đọc (gồm cả dimension):

| Truy vấn | C1 | C2 | C3 | C4 | C5 | C6 |
|---|---:|---:|---:|---:|---:|---:|
| B1. Lọc 1 tháng (Q1) | 1 / 1.7 MiB | 3 / 88.9 MiB | 1 / 1.8 MiB | 1 / 7.8 MiB | 1 / 1.5 MiB | 1 / 4.0 KiB |
| B2. Tổng hợp 1 năm (Q1, Q2) | 12 / 19.9 MiB | 4 / 73.2 MiB | 13 / 21.0 MiB | 2 / 7.8 MiB | 13 / 18.0 MiB | 1 / 4.1 KiB |
| B3. Star join 4 dimension (Q4, Q7, Q8) | 14 / 16.9 MiB | 7 / 71.1 MiB | 122 / 17.9 MiB | 14 / 6.6 MiB | 122 / 15.3 MiB | 10 / 190.0 KiB |
| B4. Top-N theo MCC (Q4) | 120 / 189.9 MiB | 4 / 33.6 MiB | 119 / 200.9 MiB | 11 / 34.4 MiB | 119 / 171.5 MiB | 10 / 170.9 KiB |
| B5. Phân khúc khách hàng (Q7) | 119 / 190.0 MiB | 3 / 98.1 MiB | 118 / 200.9 MiB | 10 / 102.9 MiB | 118 / 171.5 MiB | 10 / 194.7 KiB |
| B6. Quét toàn bảng (Q3) | 118 / 189.9 MiB | 4 / 28.6 MiB | 119 / 200.9 MiB | 11 / 31.3 MiB | 119 / 171.5 MiB | 10 / 205.5 KiB |

Kết quả mọi cấu hình trùng C3: có.

## Bố cục mart (đo 2026-12-28)

13 truy vấn dashboard chỉ đọc mart (q01a_monthly_trend, q01b_seasonality, q02_channel_mix, q04a_mcc_group, q04b_top_mcc, q05a_state, q05c_online_foreign, q06a_error_rate, q06b_refund_by_group, q07_segment_spend, q08_card_brand_type, q09_utilization, q10a_batches), bản sao mart trong `ops.bench`, 10 lượt xoay vòng.

| Bố cục | File mỗi truy vấn | Tổng ms chạy tuần tự | Chạy 6 song song (s) |
|---|---:|---:|---:|
| month | 118 | 2082 | 1.27 |
| year | 10 | 1276 | 0.79 |
| none | 1 | 1170 | 0.78 |

## Spark và Trino: fact của một batch tháng 2019-03 (đo 2026-12-28)

Trung vị 5 lần sau 1 lần làm nóng; Spark lạnh: 3 lần, mỗi lần sau khi executor được trả lại.

| Engine | Tổng (s) | Chi tiết |
|---|---:|---|
| Spark, executor sẵn | 4.15 | session 0.66s, biến đổi + ghi 2.65s |
| Spark, executor lạnh | 11.57 | session 0.62s, biến đổi + ghi 9.93s |
| Trino | 1.72 | DELETE 0.28s, INSERT … SELECT 1.58s |

Kết quả của Spark và Trino trùng fact thật của tháng (số dòng, tổng tiền, checksum mọi cột).

## Thời gian tải dashboard qua Superset (đo 2026-12-28)

Truy vấn của mọi chart, 6 truy vấn song song, không cache; trung vị 5 lượt sau 1 lượt làm nóng. Tải trung bình của máy lúc đo: 2.5 → 6.1 trên 8 lõi. Số đo này dao động 2–3 lần theo trạng thái máy, xem Lưu ý trong docs/week11.md.

| Dashboard | Số chart | Trung vị (s) | Min–max (s) |
|---|---:|---:|---:|
| D1 – Tổng quan giao dịch | 9 | 2.36 | 1.38–2.94 |
| D2 – Ngành hàng, merchant và địa lý | 9 | 1.41 | 1.30–1.98 |
| D3 – Khách hàng và thẻ | 12 | 1.15 | 0.80–1.30 |
| D4 – Chất lượng dữ liệu và vận hành pipeline | 10 | 1.83 | 1.76–2.71 |
