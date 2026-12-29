# Báo cáo hiệu năng

Sinh bởi `make bench` (`sql/benchmark.py report`) từ các file `benchmark/x1/*.json`. Phương pháp, cách đọc và nhận xét ở [week11.md](week11.md).

Máy đo: Docker Desktop 8 CPU, 13.6 GiB RAM; Trino 480 (1 node), cụm Spark 2 worker × 2 nhân, 1 GB.

## Cấu hình

| Cấu hình | Bảng | Số file | Dung lượng | Partition |
|---|---|---:|---:|---:|
| C1 Bronze: chuỗi, partition theo _batch_id | `bronze.card.transactions_raw` | 118 | 210.3 MiB | 118 |
| C2 fact không partition | `ops.bench.fact_nopart` | 2 | 197.4 MiB | 1 |
| C3 fact partition theo tháng | `ops.bench.fact_month` | 118 | 200.9 MiB | 118 |
| C4 fact partition theo năm | `ops.bench.fact_year` | 10 | 199.7 MiB | 10 |
| C5 C3 + sắp xếp theo transaction_ts, compaction | `ops.bench.fact_month_sorted` | 118 | 171.4 MiB | 118 |
| C6 mart (gold.card.mart_*) | `gold.card.mart_* (6 bảng)` | 60 | 5.0 MiB | 10 |
| fact thật  | `gold.card.fact_transaction` | 118 | 204.3 MiB | 118 |

## 6 truy vấn × C1–C6 (đo 2026-12-15)

Thời gian Trino (ms), trung vị 5 lần sau 1 lần làm nóng. `–`: cấu hình không trả lời được câu hỏi này.

| Truy vấn | C1 | C2 | C3 | C4 | C5 | C6 |
|---|---:|---:|---:|---:|---:|---:|
| B1. Lọc 1 tháng (Q1) | 107 | 226 | 85 | 117 | 83 | 38 |
| B2. Tổng hợp 1 năm (Q1, Q2) | 99 | 363 | 182 | 325 | 191 | 42 |
| B3. Star join 4 dimension (Q4, Q7, Q8) | 354 | 496 | 323 | 638 | 358 | – |
| B4. Top-N theo MCC (Q4) | 754 | 1219 | 696 | 559 | 628 | 68 |
| B5. Phân khúc khách hàng (Q7) | 2181 | 880 | 463 | 423 | 400 | 88 |
| B6. Quét toàn bảng (Q3) | 2037 | 846 | 624 | 450 | 571 | – |

Số file dữ liệu đã quét / số byte đã đọc (gồm cả dimension):

| Truy vấn | C1 | C2 | C3 | C4 | C5 | C6 |
|---|---:|---:|---:|---:|---:|---:|
| B1. Lọc 1 tháng (Q1) | 1 / 1.9 MiB | 2 / 87.7 MiB | 1 / 1.8 MiB | 1 / 8.0 MiB | 1 / 1.5 MiB | 1 / 3.9 KiB |
| B2. Tổng hợp 1 năm (Q1, Q2) | 12 / 22.0 MiB | 3 / 72.5 MiB | 13 / 21.1 MiB | 2 / 7.9 MiB | 13 / 18.0 MiB | 1 / 3.9 KiB |
| B3. Star join 4 dimension (Q4, Q7, Q8) | 14 / 18.8 MiB | 6 / 70.9 MiB | 122 / 17.9 MiB | 14 / 6.6 MiB | 122 / 15.3 MiB | – |
| B4. Top-N theo MCC (Q4) | 120 / 210.3 MiB | 3 / 33.4 MiB | 119 / 200.9 MiB | 11 / 34.3 MiB | 119 / 171.4 MiB | 10 / 180.0 KiB |
| B5. Phân khúc khách hàng (Q7) | 119 / 210.4 MiB | 2 / 97.4 MiB | 118 / 200.9 MiB | 10 / 103.2 MiB | 118 / 171.4 MiB | 10 / 214.8 KiB |
| B6. Quét toàn bảng (Q3) | 118 / 210.3 MiB | 3 / 28.5 MiB | 119 / 200.9 MiB | 11 / 31.2 MiB | 119 / 171.5 MiB | – |

Kết quả mọi cấu hình trùng C3: có.

## Bố cục mart (đo 2026-12-15)

13 truy vấn dashboard chỉ đọc mart (q01a_monthly_trend, q01b_seasonality, q02_channel_mix, q04a_mcc_group, q04b_top_mcc, q05a_state, q05c_online_foreign, q06a_error_rate, q06b_refund_by_group, q07_segment_spend, q08_card_brand_type, q09_utilization, q10a_batches), bản sao mart trong `ops.bench`, 10 lượt xoay vòng.

| Bố cục | File mỗi truy vấn | Tổng ms chạy tuần tự | Chạy 6 song song (s) |
|---|---:|---:|---:|
| month | 118 | 1286 | 0.97 |
| year | 10 | 932 | 0.54 |
| none | 1 | 972 | 0.43 |

## Spark và Trino: fact của một batch tháng 2019-03 (đo 2026-12-15)

Trung vị 5 lần sau 1 lần làm nóng; Spark lạnh: 3 lần, mỗi lần sau khi executor được trả lại.

| Engine | Tổng (s) | Chi tiết |
|---|---:|---|
| Spark, executor sẵn | 3.66 | session 0.62s, biến đổi + ghi 2.47s |
| Spark, executor lạnh | 10.98 | session 0.66s, biến đổi + ghi 9.58s |
| Trino | 1.48 | DELETE 0.22s, INSERT … SELECT 1.32s |

Kết quả của Spark và Trino trùng fact thật của tháng (số dòng, tổng tiền, checksum mọi cột).

## Thời gian tải dashboard qua Superset (đo 2026-12-15)

Truy vấn của mọi chart, 6 truy vấn song song, không cache; trung vị 5 lượt sau 1 lượt làm nóng. Tải trung bình của máy lúc đo: 4.6 → 9.0 trên 8 lõi. Số đo này dao động 2–3 lần theo trạng thái máy, xem Lưu ý trong docs/week11.md.

| Dashboard | Số chart | Trung vị (s) | Min–max (s) |
|---|---:|---:|---:|
| D1 – Tổng quan giao dịch | 9 | 1.41 | 1.07–2.18 |
| D2 – Ngành hàng, merchant và địa lý | 9 | 2.19 | 1.10–2.93 |
| D3 – Khách hàng và thẻ | 12 | 1.53 | 0.83–2.33 |
| D4 – Chất lượng dữ liệu và vận hành pipeline | 10 | 1.38 | 1.20–2.19 |
