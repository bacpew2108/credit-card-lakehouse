# Báo cáo hiệu năng

Sinh bởi `make bench` (`sql/benchmark.py report`) từ các file `benchmark/x5/*.json`. Phương pháp, cách đọc và nhận xét ở [week11.md](week11.md).

Máy đo: Docker Desktop 8 CPU, 13.6 GiB RAM; Trino 480 (1 node), cụm Spark 2 worker × 2 nhân, 1 GB.

## Cấu hình

| Cấu hình | Bảng | Số file | Dung lượng | Partition |
|---|---|---:|---:|---:|
| C1 Bronze: chuỗi, partition theo _batch_id | `bronze.card.transactions_raw` | 118 | 799.1 MiB | 118 |
| C2 fact không partition | `ops.bench.fact_nopart` | 15 | 1.1 GiB | 1 |
| C3 fact partition theo tháng | `ops.bench.fact_month` | 118 | 1.0 GiB | 118 |
| C4 fact partition theo năm | `ops.bench.fact_year` | 20 | 1.0 GiB | 10 |
| C5 C3 + sắp xếp theo transaction_ts, compaction | `ops.bench.fact_month_sorted` | 118 | 872.7 MiB | 118 |
| C6 mart (gold.card.mart_*) | `gold.card.mart_* (6 bảng)` | 60 | 22.0 MiB | 10 |
| fact thật  | `gold.card.fact_transaction` | 118 | 1007.6 MiB | 118 |

## 6 truy vấn × C1–C6 (đo 2026-12-28)

Thời gian Trino (ms), trung vị 5 lần sau 1 lần làm nóng. `–`: cấu hình không trả lời được câu hỏi này.

| Truy vấn | C1 | C2 | C3 | C4 | C5 | C6 |
|---|---:|---:|---:|---:|---:|---:|
| B1. Lọc 1 tháng (Q1) | 203 | 1088 | 179 | 276 | 126 | 63 |
| B2. Tổng hợp 1 năm (Q1, Q2) | 965 | 2200 | 717 | 1081 | 615 | 107 |
| B3. Star join 4 dimension (Q4, Q7, Q8) | 2342 | 3941 | 1628 | 2673 | 1894 | 487 |
| B4. Top-N theo MCC (Q4) | 5821 | 4267 | 5284 | 5046 | 5572 | 171 |
| B5. Phân khúc khách hàng (Q7) | 12124 | 7194 | 3931 | 6087 | 8296 | 178 |
| B6. Quét toàn bảng (Q3) | 42138 | 5214 | 4528 | 4032 | 5306 | 623 |

Số file dữ liệu đã quét / số byte đã đọc (gồm cả dimension):

| Truy vấn | C1 | C2 | C3 | C4 | C5 | C6 |
|---|---:|---:|---:|---:|---:|---:|
| B1. Lọc 1 tháng (Q1) | 1 / 3.8 MiB | 15 / 503.8 MiB | 1 / 2.3 MiB | 2 / 42.8 MiB | 1 / 2.3 MiB | 1 / 4.1 KiB |
| B2. Tổng hợp 1 năm (Q1, Q2) | 12 / 22.1 MiB | 16 / 423.4 MiB | 13 / 49.6 MiB | 3 / 40.8 MiB | 13 / 33.5 MiB | 1 / 4.1 KiB |
| B3. Star join 4 dimension (Q4, Q7, Q8) | 14 / 42.1 MiB | 19 / 369.4 MiB | 122 / 37.3 MiB | 24 / 36.2 MiB | 122 / 37.1 MiB | 10 / 949.8 KiB |
| B4. Top-N theo MCC (Q4) | 120 / 175.1 MiB | 16 / 169.6 MiB | 119 / 180.6 MiB | 21 / 170.8 MiB | 119 / 179.5 MiB | 10 / 176.4 KiB |
| B5. Phân khúc khách hàng (Q7) | 119 / 358.1 MiB | 15 / 547.6 MiB | 118 / 560.7 MiB | 20 / 529.4 MiB | 118 / 411.7 MiB | 10 / 204.3 KiB |
| B6. Quét toàn bảng (Q3) | 118 / 202.1 MiB | 16 / 172.1 MiB | 119 / 208.4 MiB | 21 / 145.0 MiB | 119 / 186.3 MiB | 10 / 1.0 MiB |

Kết quả mọi cấu hình trùng C3: có.

## Bố cục mart (đo 2026-12-28)

13 truy vấn dashboard chỉ đọc mart (q01a_monthly_trend, q01b_seasonality, q02_channel_mix, q04a_mcc_group, q04b_top_mcc, q05a_state, q05c_online_foreign, q06a_error_rate, q06b_refund_by_group, q07_segment_spend, q08_card_brand_type, q09_utilization, q10a_batches), bản sao mart trong `ops.bench`, 10 lượt xoay vòng.

| Bố cục | File mỗi truy vấn | Tổng ms chạy tuần tự | Chạy 6 song song (s) |
|---|---:|---:|---:|
| month | 118 | 2504 | 1.77 |
| year | 10 | 1508 | 1.03 |
| none | 1 | 1756 | 0.96 |

## Spark và Trino: fact của một batch tháng 2019-03 (đo 2026-12-28)

Trung vị 5 lần sau 1 lần làm nóng; Spark lạnh: 3 lần, mỗi lần sau khi executor được trả lại.

| Engine | Tổng (s) | Chi tiết |
|---|---:|---|
| Spark, executor sẵn | 6.99 | session 0.69s, biến đổi + ghi 5.3s |
| Spark, executor lạnh | 14.1 | session 0.66s, biến đổi + ghi 12.53s |
| Trino | 4.77 | DELETE 0.33s, INSERT … SELECT 4.44s |

Kết quả của Spark và Trino trùng fact thật của tháng (số dòng, tổng tiền, checksum mọi cột).

## Thời gian tải dashboard qua Superset (đo 2026-12-28)

Truy vấn của mọi chart, 6 truy vấn song song, không cache; trung vị 5 lượt sau 1 lượt làm nóng. Tải trung bình của máy lúc đo: 2.5 → 6.7 trên 8 lõi. Số đo này dao động 2–3 lần theo trạng thái máy, xem Lưu ý trong docs/week11.md.

| Dashboard | Số chart | Trung vị (s) | Min–max (s) |
|---|---:|---:|---:|
| D1 – Tổng quan giao dịch | 9 | 3.47 | 3.15–4.18 |
| D2 – Ngành hàng, merchant và địa lý | 9 | 4.35 | 3.78–6.18 |
| D3 – Khách hàng và thẻ | 12 | 3.02 | 1.99–3.52 |
| D4 – Chất lượng dữ liệu và vận hành pipeline | 10 | 2.84 | 2.44–3.40 |
