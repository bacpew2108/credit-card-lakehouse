# Kết quả kịch bản chạy theo ngày

Sinh bởi `make test-daily` từ [daily_test/results.json](daily_test/results.json), chạy 2026-12-16 18:30 UTC. 20/20 tiêu chí đạt. Cách làm và nhận xét: [week11.md](week11.md).

| # | Tình huống | Tiêu chí | Kết quả | Chi tiết |
|---|---|---|---|---|
| 1 | Một đêm bình thường | Ngày 01: nguồn = Bronze = Silver + cách ly = fact | Đạt | nguồn 3363, Bronze 3363, cách ly 0, Silver 3363, fact 3363 |
| 2 | Đủ một tháng | Gỡ 2019-10: không tầng nào còn giao dịch của tháng | Đạt | 9s |
| 2 | Đủ một tháng | Sau 31 ngày: số dòng và checksum mọi tầng trùng với nạp nguyên tháng | Đạt | 9/9 bảng |
| 2 | Đủ một tháng | R11 của tháng: Silver = fact = mart | Đạt | silver 117374 dòng, 4990303.88; fact 117374 dòng, 4990303.88; mart 117374 dòng, 4990303.88 |
| 2 | Đủ một tháng | Nguồn trở lại nguyên vẹn sau kịch bản | Đạt | 117374 giao dịch |
| 3 | Chạy lại một ngày | Chạy lại ngày 15: checksum mọi tầng không đổi | Đạt | 9/9 bảng |
| 4 | Nguồn thay đổi muộn | Ngày 05 thiếu 5 giao dịch khi chạy, các đêm sau tự bổ sung tới fact | Đạt | fact 3857 → 3862, nguồn 3862 |
| 4 | Nguồn thay đổi muộn | 3 giao dịch ngày 08 đến muộn 12 ngày: đêm kế tiếp tự bổ sung tới fact | Đạt | fact 3478/3478 |
| 4 | Nguồn thay đổi muộn | 3 giao dịch ngày 10 bị xóa ở nguồn sau khi nạp: chốt tháng BLOCK và chỉ đúng ngày | Đạt | nguồn 117371 ≠ bronze 117374, 31 ngày; lệch ở 2019-10-10 (nguồn 3884, bronze 3887) |
| 4 | Nguồn thay đổi muộn | Chạy lại ngày 10 rồi chốt tháng: PASS, 3 giao dịch biến mất ở mọi tầng | Đạt | fact 3884/3884 |
| 4 | Nguồn thay đổi muộn | Nguồn có lại 3 giao dịch đó: chạy ngày 31 tự nạp lại ngày 10 | Đạt | fact 3887/3887 |
| 5 | Sự cố hạ tầng | Ngày 16 bị kill driver Spark: task tự thử lại, dữ liệu đủ và không nhân đôi | Đạt | thử lại {'silver_transform': 2}, fact 3496/3496 dòng |
| 5 | Sự cố hạ tầng | Dừng DAG sau ngày 18 rồi bật lại: các ngày chạy bù đúng thứ tự, không sót | Đạt | 20 ngày liền nhau |
| 6 | Nguồn chưa có dữ liệu | Ngày 12 chưa có ở nguồn: DAG chờ, không ghi gì, không chạy vượt sang ngày sau | Đạt | sensor up_for_reschedule, 0 dòng được ghi |
| 6 | Nguồn chưa có dữ liệu | Nguồn có dữ liệu thì tự chạy tiếp | Đạt | fact 3906 dòng |
| 7 | Dữ liệu lỗi | Ngày 22 có 10 amount hỏng: chỉ 10 bản ghi đó bị cách ly, phần còn lại vào fact | Đạt | cách ly 10, fact 3477/3487 |
| 7 | Dữ liệu lỗi | Nguồn sửa xong, các đêm sau tự đưa 10 bản ghi ra khỏi vùng cách ly | Đạt | cách ly 0, fact 3487/3487 |
| 7 | Dữ liệu lỗi | Ngày 25 có 60 giao dịch kênh lạ (> 1%): BLOCK ở dq_silver, Gold không được dựng | Đạt | 2019-10-25 R07 BLOCK 66/3862 (kênh lạ: 60; Online nhưng merchant_city khác ONLINE: 0; không phải Online nhưng ; không thử lại (1 lần) |
| 7 | Dữ liệu lỗi | Nguồn sửa xong, chạy lại: ngày 25 vào đủ | Đạt | fact 3862/3862; các lần phải chạy lại: 2019-10-25 |
| 8 | File nhỏ, bảo trì | dag_maintenance gộp file nhỏ của Silver, dữ liệu không đổi | Đạt | Bronze 2019-10 31 → 31 file; Silver 2019-10 35 → 1 file; fact 2019-10 31 → 1 file; ops dq_results 128 → 2 file |

## Thời gian mỗi đêm

Trung vị 90 giây trên 25 đêm không có sự cố (76–112 giây). Nạp nguyên tháng bằng `dag_monthly` mất 84 giây.

| Bước | Trung vị (giây) |
|---|---:|
| `check_source_day` | 0,8 |
| `extract_to_bronze` | 4,6 |
| `reconcile_src_bronze` | 3,2 |
| `silver_transform` | 21,5 |
| `dq_silver` | 7,4 |
| `gold_build` | 20,5 |
| `refresh_marts` | 12,6 |
| `reconcile_silver_gold` | 4,9 |
| `publish_run_report` | 6,9 |

## File nhỏ, trước và sau `dag_maintenance`

| Phạm vi | File trước | File sau | Dung lượng trước (KiB) | Dung lượng sau (KiB) | Truy vấn trước (ms) | Truy vấn sau (ms) |
|---|---:|---:|---:|---:|---:|---:|
| Bronze 2019-10 | 31 | 31 | 2.554 | 2.554 | 140 | 87 |
| Silver 2019-10 | 35 | 1 | 2.678 | 1.900 | 133 | 94 |
| fact 2019-10 | 31 | 1 | 2.250 | 1.737 | 102 | 92 |
| ops dq_results | 128 | 2 | 447 | 38 | 169 | 91 |
