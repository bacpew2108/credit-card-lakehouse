# Báo cáo hiệu năng

Sinh bởi `make bench` (`sql/benchmark.py report`) từ các file `benchmark/x5/*.json`. Phương pháp, cách đọc và nhận xét ở [week11.md](week11.md).

Máy đo: Docker Desktop 8 CPU, 13.6 GiB RAM; Trino 480 (1 node), cụm Spark 2 worker × 2 nhân, 1 GB.

## Cấu hình

| Cấu hình | Bảng | Số file | Dung lượng | Partition |
|---|---|---:|---:|---:|
| C1 Bronze: chuỗi, partition theo _batch_id | `bronze.card.transactions_raw` | 118 | 872.2 MiB | 118 |
| C2 fact không partition | `ops.bench.fact_nopart` | 10 | 1.1 GiB | 1 |
| C3 fact partition theo tháng | `ops.bench.fact_month` | 118 | 1.0 GiB | 118 |
| C4 fact partition theo năm | `ops.bench.fact_year` | 20 | 1.0 GiB | 10 |
| C5 C3 + sắp xếp theo transaction_ts, compaction | `ops.bench.fact_month_sorted` | 118 | 872.5 MiB | 118 |
| C6 mart (gold.card.mart_*) | `gold.card.mart_* (6 bảng)` | 60 | 23.3 MiB | 10 |
| fact thật  | `gold.card.fact_transaction` | 118 | 1.1 GiB | 118 |

## 6 truy vấn × C1–C6 (đo 2026-12-15)

Thời gian Trino (ms), trung vị 5 lần sau 1 lần làm nóng. `–`: cấu hình không trả lời được câu hỏi này.

| Truy vấn | C1 | C2 | C3 | C4 | C5 | C6 |
|---|---:|---:|---:|---:|---:|---:|
| B1. Lọc 1 tháng (Q1) | 212 | 3322 | 161 | 365 | 140 | 67 |
| B2. Tổng hợp 1 năm (Q1, Q2) | 2642 | 3712 | 1229 | 1635 | 1752 | 75 |
| B3. Star join 4 dimension (Q4, Q7, Q8) | 3654 | 4339 | 2476 | 3321 | 2763 | – |
| B4. Top-N theo MCC (Q4) | 13866 | 6676 | 6838 | 6535 | 12433 | 173 |
| B5. Phân khúc khách hàng (Q7) | 23059 | 9406 | 8884 | 9929 | 19450 | 425 |
| B6. Quét toàn bảng (Q3) | 55856 | 6178 | 6775 | 6020 | 12781 | – |

Số file dữ liệu đã quét / số byte đã đọc (gồm cả dimension):

| Truy vấn | C1 | C2 | C3 | C4 | C5 | C6 |
|---|---:|---:|---:|---:|---:|---:|
| B1. Lọc 1 tháng (Q1) | 1 / 4.1 MiB | 10 / 503.0 MiB | 1 / 2.3 MiB | 2 / 42.8 MiB | 1 / 2.3 MiB | 1 / 3.9 KiB |
| B2. Tổng hợp 1 năm (Q1, Q2) | 12 / 25.2 MiB | 11 / 423.6 MiB | 13 / 49.6 MiB | 3 / 40.8 MiB | 13 / 33.5 MiB | 1 / 4.0 KiB |
| B3. Star join 4 dimension (Q4, Q7, Q8) | 14 / 45.1 MiB | 15 / 369.9 MiB | 123 / 37.4 MiB | 25 / 36.2 MiB | 123 / 37.1 MiB | – |
| B4. Top-N theo MCC (Q4) | 120 / 174.2 MiB | 11 / 171.0 MiB | 119 / 180.6 MiB | 21 / 170.5 MiB | 119 / 179.5 MiB | 10 / 187.3 KiB |
| B5. Phân khúc khách hàng (Q7) | 119 / 385.5 MiB | 10 / 547.4 MiB | 118 / 560.8 MiB | 20 / 529.3 MiB | 118 / 411.7 MiB | 10 / 222.3 KiB |
| B6. Quét toàn bảng (Q3) | 118 / 233.4 MiB | 11 / 172.3 MiB | 119 / 208.4 MiB | 21 / 145.0 MiB | 119 / 186.3 MiB | – |

Kết quả mọi cấu hình trùng C3: có.

## Bố cục mart (đo 2026-12-15)

13 truy vấn dashboard chỉ đọc mart (q01a_monthly_trend, q01b_seasonality, q02_channel_mix, q04a_mcc_group, q04b_top_mcc, q05a_state, q05c_online_foreign, q06a_error_rate, q06b_refund_by_group, q07_segment_spend, q08_card_brand_type, q09_utilization, q10a_batches), bản sao mart trong `ops.bench`, 10 lượt xoay vòng.

| Bố cục | File mỗi truy vấn | Tổng ms chạy tuần tự | Chạy 6 song song (s) |
|---|---:|---:|---:|
| month | 118 | 5098 | 3.34 |
| year | 10 | 1672 | 2.42 |
| none | 1 | 1883 | 1.21 |

## Spark và Trino: fact của một batch tháng 2019-03 (đo 2026-12-15)

Trung vị 5 lần sau 1 lần làm nóng; Spark lạnh: 3 lần, mỗi lần sau khi executor được trả lại.

| Engine | Tổng (s) | Chi tiết |
|---|---:|---|
| Spark, executor sẵn | 7.59 | session 0.78s, biến đổi + ghi 5.76s |
| Spark, executor lạnh | 15.27 | session 0.71s, biến đổi + ghi 13.14s |
| Trino | 6.21 | DELETE 0.37s, INSERT … SELECT 5.83s |

Kết quả của Spark và Trino trùng fact thật của tháng (số dòng, tổng tiền, checksum mọi cột).

## Thời gian tải dashboard qua Superset (đo 2026-12-15)

Truy vấn của mọi chart, 6 truy vấn song song, không cache; trung vị 5 lượt sau 1 lượt làm nóng. Tải trung bình của máy lúc đo: 6.6 → 11.8 trên 8 lõi. Số đo này dao động 2–3 lần theo trạng thái máy, xem Lưu ý trong docs/week11.md.

| Dashboard | Số chart | Trung vị (s) | Min–max (s) |
|---|---:|---:|---:|
| D1 – Tổng quan giao dịch | 9 | 4.08 | 2.97–5.47 |
| D2 – Ngành hàng, merchant và địa lý | 9 | 4.42 | 3.99–5.42 |
| D3 – Khách hàng và thẻ | 12 | 4.96 | 4.61–6.00 |
| D4 – Chất lượng dữ liệu và vận hành pipeline | 10 | 1.94 | 1.06–2.15 |
