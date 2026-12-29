# Kết quả chạy theo ngày với lượng giao dịch tăng dần

Sinh bởi `make test-volume` từ [volume_test/results.json](volume_test/results.json), chạy 2026-12-16 18:17 UTC. 16/16 tiêu chí đạt. Cách làm và nhận xét: [week11.md](week11.md).

## Thời gian mỗi đêm

| Ngày | Giao dịch mới | Xử lý trước tối ưu | Xử lý sau tối ưu | Trước (giây) | Sau (giây) | Thay đổi | Tải máy trước – sau |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2019-11-01 | 10.000 | 10.000 | 10.000 | 51 | 81 | +58% | 5,4 – 7,6 |
| 2019-11-02 | 50.000 | 60.000 | 50.000 | 52 | 78 | +48% | 7,6 – 8,3 |
| 2019-11-03 | 100.000 | 160.000 | 100.000 | 67 | 92 | +38% | 8,3 – 10,4 |
| 2019-11-04 | 150.000 | 300.000 | 150.000 | 82 | 102 | +24% | 10,0 – 9,1 |
| 2019-11-05 | 200.000 | 450.000 | 200.000 | 101 | 103 | +2% | 8,8 – 10,1 |
| 2019-11-06 | 500.000 | 850.000 | 500.000 | 113 | 107 | −5% | 9,8 – 8,8 |
| 2019-11-06, chạy lại riêng ngày này | 0 | | 500.000 | | 97 | | 9,1 – 9,0 |

## Thời gian từng bước, trước → sau tối ưu (giây)

| Bước | 11-01 | 11-02 | 11-03 | 11-04 | 11-05 | 11-06 |
|---|---:|---:|---:|---:|---:|---:|
| `check_source_day` | 0,7 → 0,9 | 0,5 → 0,7 | 0,6 → 0,8 | 0,6 → 0,9 | 0,7 → 0,9 | 0,6 → 0,7 |
| `extract_to_bronze` | 3,1 → 11,5 | 3,1 → 5,1 | 4,5 → 5,8 | 6,6 → 7,0 | 7,4 → 8,5 | 11,0 → 9,9 |
| `reconcile_src_bronze` | 1,8 → 3,6 | 1,8 → 2,5 | 2,5 → 3,3 | 2,7 → 3,6 | 2,8 → 3,5 | 3,5 → 3,7 |
| `silver_transform` | 18,1 → 23,5 | 18,1 → 19,2 | 21,9 → 21,8 | 27,3 → 29,1 | 34,4 → 28,6 | 44,3 → 31,0 |
| `dq_silver` | 3,0 → 5,5 | 3,8 → 6,6 | 5,4 → 7,0 | 6,8 → 8,4 | 7,1 → 7,4 | 8,8 → 7,9 |
| `gold_build` | 9,0 → 15,9 | 9,5 → 16,8 | 11,5 → 21,3 | 14,8 → 20,7 | 17,4 → 20,6 | 17,7 → 21,6 |
| `refresh_marts` | 7,8 → 7,7 | 7,5 → 9,1 | 9,4 → 13,9 | 12,9 → 14,2 | 18,3 → 15,3 | 15,2 → 14,5 |
| `reconcile_silver_gold` | 1,7 → 3,1 | 1,9 → 5,0 | 2,7 → 6,0 | 2,8 → 5,7 | 5,0 → 6,5 | 4,6 → 6,0 |
| `publish_run_report` | 2,1 → 5,1 | 3,0 → 5,9 | 2,8 → 6,8 | 2,5 → 6,9 | 3,2 → 5,7 | 2,9 → 6,4 |

## Tiêu chí

| Tiêu chí | Kết quả | Chi tiết |
|---|---|---|
| 2019-11-01, 10,000 giao dịch: CSV = Bronze = Silver = fact, tổng tiền khớp | Đạt | Bronze 10,000, cách ly 0, Silver 10,000, fact 10,000; tổng tiền 430626.54 |
| 2019-11-01: chỉ xử lý ngày mới, không nạp lại ngày cũ không đổi | Đạt | nạp 10,000 giao dịch |
| 2019-11-02, 50,000 giao dịch: CSV = Bronze = Silver = fact, tổng tiền khớp | Đạt | Bronze 50,000, cách ly 0, Silver 50,000, fact 50,000; tổng tiền 2116063.37 |
| 2019-11-02: chỉ xử lý ngày mới, không nạp lại ngày cũ không đổi | Đạt | nạp 50,000 giao dịch |
| 2019-11-03, 100,000 giao dịch: CSV = Bronze = Silver = fact, tổng tiền khớp | Đạt | Bronze 100,000, cách ly 0, Silver 100,000, fact 100,000; tổng tiền 4251489.84 |
| 2019-11-03: chỉ xử lý ngày mới, không nạp lại ngày cũ không đổi | Đạt | nạp 100,000 giao dịch |
| 2019-11-04, 150,000 giao dịch: CSV = Bronze = Silver = fact, tổng tiền khớp | Đạt | Bronze 150,000, cách ly 0, Silver 150,000, fact 150,000; tổng tiền 6399849.23 |
| 2019-11-04: chỉ xử lý ngày mới, không nạp lại ngày cũ không đổi | Đạt | nạp 150,000 giao dịch |
| 2019-11-05, 200,000 giao dịch: CSV = Bronze = Silver = fact, tổng tiền khớp | Đạt | Bronze 200,000, cách ly 0, Silver 200,000, fact 200,000; tổng tiền 8510493.87 |
| 2019-11-05: chỉ xử lý ngày mới, không nạp lại ngày cũ không đổi | Đạt | nạp 200,000 giao dịch |
| 2019-11-06, 500,000 giao dịch: CSV = Bronze = Silver = fact, tổng tiền khớp | Đạt | Bronze 500,000, cách ly 0, Silver 500,000, fact 500,000; tổng tiền 21354490.98 |
| 2019-11-06: chỉ xử lý ngày mới, không nạp lại ngày cũ không đổi | Đạt | nạp 500,000 giao dịch |
| Sau 6 đêm, mọi ngày vẫn khớp CSV | Đạt | fact: 10,000, 50,000, 100,000, 150,000, 200,000, 500,000 |
| R11 của 2019-11: Silver = fact = mart | Đạt | silver 1010000 dòng, 43063013.83; fact 1010000 dòng, 43063013.83; mart 1010000 dòng, 43063013.83 |
| Dữ liệu cũ không đổi | Đạt | fact tới 2019-10: 13,305,915 dòng; checksum 2019-10 trùng ở 9 bảng |
| Chạy lại riêng 2019-11-06 (lookback 1): dữ liệu không đổi | Đạt | checksum 2019-11 trùng ở 9 bảng, 96.9s |

## Rule chất lượng không PASS

| Ngày | Rule | Trạng thái | Vi phạm / số dòng xét | Chi tiết |
|---|---|---|---:|---|
| 2019-11-01 | I01 | INFO | 16.182 / 74.831 |  |
| 2019-11-01 | R07 | WARN | 10 / 10.000 | kênh lạ: 0; Online nhưng merchant_city khác ONLINE: 0; không phải Online nhưng merchant_city = ONLINE: 10 |
| 2019-11-01 | R12 | WARN | 1 / 1 | số giao dịch z = +133.48; tổng tiền z = +44.39 |
| 2019-11-02 | I01 | INFO | 16.182 / 74.831 |  |
| 2019-11-02 | R07 | WARN | 58 / 50.000 | kênh lạ: 0; Online nhưng merchant_city khác ONLINE: 0; không phải Online nhưng merchant_city = ONLINE: 58 |
| 2019-11-02 | R12 | WARN | 1 / 1 | số giao dịch z = +1109.21; tổng tiền z = +420.84 |
| 2019-11-03 | I01 | INFO | 16.182 / 74.831 |  |
| 2019-11-03 | R07 | WARN | 109 / 100.000 | kênh lạ: 0; Online nhưng merchant_city khác ONLINE: 0; không phải Online nhưng merchant_city = ONLINE: 109 |
| 2019-11-03 | R12 | WARN | 1 / 1 | số giao dịch z = +1741.06; tổng tiền z = +665.52 |
| 2019-11-04 | I01 | INFO | 16.182 / 74.831 |  |
| 2019-11-04 | R07 | WARN | 158 / 150.000 | kênh lạ: 0; Online nhưng merchant_city khác ONLINE: 0; không phải Online nhưng merchant_city = ONLINE: 158 |
| 2019-11-04 | R12 | WARN | 1 / 1 | số giao dịch z = +2202.69; tổng tiền z = +1830.60 |
| 2019-11-04 | R14 | WARN | 1 / 150.000 | trước tháng mở thẻ: 1; sau tháng hết hạn: 0 |
| 2019-11-05 | I01 | INFO | 16.182 / 74.831 |  |
| 2019-11-05 | R07 | WARN | 171 / 200.000 | kênh lạ: 0; Online nhưng merchant_city khác ONLINE: 0; không phải Online nhưng merchant_city = ONLINE: 171 |
| 2019-11-05 | R12 | WARN | 1 / 1 | số giao dịch z = +3134.81; tổng tiền z = +2169.40 |
| 2019-11-06 | I01 | INFO | 16.182 / 74.831 |  |
| 2019-11-06 | R07 | WARN | 442 / 500.000 | kênh lạ: 0; Online nhưng merchant_city khác ONLINE: 0; không phải Online nhưng merchant_city = ONLINE: 442 |
| 2019-11-06 | R12 | WARN | 1 / 1 | số giao dịch z = +10197.30; tổng tiền z = +7666.46 |
