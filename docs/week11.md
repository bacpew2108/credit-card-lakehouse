# Tuần 11 – Hiệu năng, kiểm thử

## Tóm tắt

Toàn bộ hệ thống được đo ở quy mô gốc (×1) và quy mô ×5, mỗi quy mô trên một hệ thống vừa xóa sạch rồi nạp lại theo README. Ở cả hai, mọi kiểm tra đều đạt: kết quả mọi cấu hình trùng nhau, đối chiếu Q1–Q10 khớp 16/16, R11 PASS 118/118 tháng, phân quyền đúng 14/14, R13 không thấy số thẻ nào.

| | ×1 (13,3 triệu giao dịch) | ×5 (66,5 triệu) |
|---|---:|---:|
| **Nạp lại từ đầu** | 37 phút | 87 phút |
| – nạp lịch sử 108 tháng | 19,6 phút | 48,7 phút |
| – 10 tháng 2019 | 11,7 phút | 29,5 phút |
| **Lọc 1 tháng:** fact không partition | 273 ms | 1.088 ms |
| – fact partition theo tháng | 81 ms | 179 ms |
| – mart | 55 ms | 63 ms |
| **Quét toàn bảng:** fact không partition | 838 ms | 5.214 ms |
| – fact partition theo tháng | 1.136 ms | 4.528 ms |
| **13 truy vấn mart, chạy tuần tự:** partition theo tháng | 2.082 ms | 2.504 ms |
| – partition theo năm | 1.276 ms | 1.508 ms |
| **Xử lý 1 tháng:** Trino | 1,7 s | 4,8 s |
| – Spark, executor sẵn | 4,2 s | 7,0 s |
| **Tải dashboard** (nhanh nhất – chậm nhất trong D1–D4) | 1,2–2,4 s | 2,8–4,4 s |
| **Nạp 12 tháng trong một lần chạy** (2 worker) | 63 s | 154 s |
| **Nạp 5 ngày trong một lần chạy** (2 worker) | 35 s | 41 s |

- Fact partition theo tháng là lựa chọn đúng, và dữ liệu càng lớn càng rõ: lọc 1 tháng nhanh hơn không partition 3,4 lần ở ×1, 6,1 lần ở ×5. Khi quét toàn bảng thì hai cách lệch nhau dưới 1,5 lần, tức trong mức nhiễu.
- Mart partition theo năm nhanh hơn theo tháng 1,6 lần ở ×1, 1,7 lần ở ×5.
- Trino nhanh hơn Spark 2,4 lần ở ×1, nhưng chỉ còn 1,5 lần ở ×5.
- Gom nhiều tháng, nhiều ngày vào một lượt xử lý nhanh hơn làm lần lượt 2,0–3,9 lần với 12 tháng và 5,3–8,3 lần với 5 ngày. Worker thứ hai nhanh hơn ở mọi công việc nhưng chỉ 1,1–1,4 lần, cao nhất khi dựng lại mart của cả 118 tháng ở ×5 (1,4 lần), đều dưới ngưỡng nhiễu 1,5 lần.
- Cả 4 dashboard có trung vị dưới 5 giây ở hai quy mô. D2 ở ×5 gần ngưỡng nhất (4,35 s).
- Bảng sắp xếp theo thời gian (C5) nhỏ hơn 15–17% nhưng không nhanh hơn, và ở ×5 chậm gấp đôi ở truy vấn phân khúc khách hàng.

Pipeline chạy được theo ngày (`dag_daily`, mỗi đêm một lần), ngoài cách chạy theo tháng. Kịch bản 31 đêm của 2019-10 ở ×1, có 8 tình huống, đạt 20/20 tiêu chí:

| # | Tình huống | Kết quả |
|---|---|---|
| 1 | Một đêm bình thường | 3.363 giao dịch, khớp từ nguồn tới fact |
| 2 | Đủ 31 đêm | Số dòng và checksum trùng với nạp nguyên tháng ở 9/9 bảng |
| 3 | Chạy lại một ngày | Dữ liệu không đổi ở 9/9 bảng |
| 4 | Nguồn thay đổi muộn | Giao dịch đến muộn 1 hay 12 ngày đều tự bổ sung ở đêm kế tiếp. Giao dịch bị xóa ở nguồn: chốt tháng chặn lại và chỉ đúng ngày cần chạy lại |
| 5 | Spark bị kill, DAG bị tạm dừng | Tự thử lại, chạy bù đúng thứ tự, không sót, không nhân đôi |
| 6 | Nguồn chưa có dữ liệu | DAG chờ, không ghi gì; có dữ liệu thì tự chạy tiếp |
| 7 | Dữ liệu lỗi | 10 số tiền hỏng: chỉ cách ly 10 dòng đó. 60 kênh lạ (trên 1%): dừng trước Gold |
| 8 | File nhỏ | `dag_maintenance` gộp Silver của tháng từ 35, fact từ 31, xuống 1 file |

Mỗi đêm mất khoảng 1 phút rưỡi (trung vị 90 giây), gần bằng thời gian nạp nguyên cả tháng một lần (84 giây).

Sau đó, 5 phần của hệ thống được tối ưu rồi đo lại. Với code mới, nạp theo ngày vẫn trùng checksum với nạp nguyên tháng ở 9/9 bảng:

| Phần | Trước | Sau | Kết quả |
|---|---|---|---|
| Bỏ phần tính lại thừa | Mỗi đêm dựng lại fact cả tháng, mart cả năm, quét mọi giao dịch để tính merchant | Chỉ ghi ngày mới trong fact, tính tháng mới trong mart, đếm merchant của ngày mới | Lượng phải xử lý giảm, thời gian không giảm (bên dưới) |
| Chỉ lấy phần thay đổi ở nguồn | Luôn nạp lại 3 ngày gần nhất | Hỏi nguồn ngày nào có dòng mới hoặc vừa sửa | 6 đêm thử xử lý 1,01 triệu thay vì 1,83 triệu giao dịch (giảm 45%). Giao dịch muộn bao lâu cũng được nhận |
| Tài nguyên theo nhu cầu | Spark chạy 24/24, bộ nhớ sát giới hạn | `make night` bật Spark, chạy xong thì tắt; nới giới hạn bộ nhớ | Trả lại 4,5–5,5 GB RAM ngoài giờ chạy |
| Phía đọc | Dashboard tải lại từ đầu mỗi lần mở | Cache 1 giờ, gộp bảng vận hành sớm | Mở lại dashboard mất 0,09–0,14 giây |
| Lưu trữ | GZIP, giữ mọi file metadata cũ | ZSTD, giữ 20 file metadata gần nhất | Dữ liệu đang dùng giảm 5% (644 → 614 MiB) |

6 ngày có lượng giao dịch tăng dần vẫn chạy đúng (16/16 tiêu chí, [volume_test.md](volume_test.md)), nhưng **không nhanh hơn**:

| Ngày | Giao dịch mới | Xử lý trước | Xử lý sau | Trước | Sau |
|---|---:|---:|---:|---:|---:|
| 01/11/2019 | 10.000 | 10.000 | 10.000 | 51 giây | 81 giây |
| 02/11/2019 | 50.000 | 60.000 | 50.000 | 52 giây | 78 giây |
| 03/11/2019 | 100.000 | 160.000 | 100.000 | 67 giây | 92 giây |
| 04/11/2019 | 150.000 | 300.000 | 150.000 | 82 giây | 102 giây |
| 05/11/2019 | 200.000 | 450.000 | 200.000 | 101 giây | 103 giây |
| 06/11/2019 | 500.000 | 850.000 | 500.000 | 113 giây | 107 giây |

Ở quy mô này, phần lớn thời gian mỗi đêm là chi phí cố định của hàng chục truy vấn nhỏ chứ không phải khối lượng dữ liệu, nên xử lý ít dữ liệu hơn không làm đêm ngắn đi. Bù lại, thời gian tăng chậm hơn theo lượng giao dịch: từ ngày 10.000 tới ngày 500.000 chỉ thêm 26 giây, trước đó là 62 giây. Một phần chênh lệch là do máy thiếu RAM lúc đo lại (Lưu ý).

## Demo cuối mốc

Báo cáo hiệu năng ở hai quy mô: [benchmark.md](benchmark.md) là quy mô gốc (13,3 triệu giao dịch), [benchmark_x5.md](benchmark_x5.md) là quy mô ×5 (66,5 triệu); cả hai sinh bằng `make bench`. Số liệu benchmark dưới đây là lần đo ngày 28/12, mỗi quy mô đo trên một hệ thống vừa dựng lại từ đầu, khi cụm Spark trả executor lúc rảnh (`minExecutors` 0). Số đo 1 và 2 worker, gom nhóm và làm lần lượt nằm ở [benchmark_spark_workers.md](benchmark_spark_workers.md).
- **6 truy vấn × C1–C6** (mục 11.2 Design Doc): đủ 34 cặp truy vấn × cấu hình ở mỗi quy mô (B3, B6 không có mart). Kết quả của mọi cấu hình trùng C3 từng dòng.
  - Mart (C6) nhanh nhất ở mọi câu hỏi nó trả lời được. Ở ×5, top MCC mất 171 ms so với 5.284 ms trên fact partition theo tháng.
  - Partition theo tháng (C3) là cấu hình fact tốt nhất, và càng rõ khi dữ liệu lớn. Ở ×5, lọc 1 tháng trên C3 mất 179 ms, trên fact không partition (C2) mất 1.088 ms, tức nhanh gấp 6 lần. Khi quét toàn bảng, C3 chậm hơn C2 1,4 lần ở ×1 và nhanh hơn 1,2 lần ở ×5, đều trong mức nhiễu.
  - Ở quy mô gốc, mỗi file tháng chỉ 1,7 MB, dưới ngưỡng 3 MB của Trino, nên Trino đọc nguyên file: quét toàn bảng trên C3 đọc 201 MiB, trên C2 chỉ 28,6 MiB. Ở ×5, file tháng 8,9 MB, vượt ngưỡng, nên C3 chỉ đọc 208 MiB so với 172 MiB của C2. Chênh lệch biến mất đúng như dự đoán.
- **Bố cục mart:** 13 truy vấn dashboard đọc mart, chạy trên bản sao mart với 3 bố cục, 10 lượt xoay vòng:

  | Bố cục mart | File mỗi truy vấn | Tuần tự ×1 | Song song ×1 | Tuần tự ×5 | Song song ×5 |
  |---|---:|---:|---:|---:|---:|
  | Partition theo tháng (trước tuần 11) | 118 | 2.082 ms | 1,27 s | 2.504 ms | 1,77 s |
  | Partition theo năm (dùng từ tuần 11) | 10 | 1.276 ms | 0,79 s | 1.508 ms | 1,03 s |
  | Không partition | 1 | 1.170 ms | 0,78 s | 1.756 ms | 0,96 s |

  Cột "Song song" là 6 truy vấn chạy cùng lúc, như khi trình duyệt mở dashboard. 6 mart thật đã chuyển sang partition theo năm, R11 khớp cả 118 tháng.
- **Spark và Trino xử lý một batch tháng** (fact 2019-03, tra khóa 7 dimension). Cả hai cho kết quả trùng fact thật, so số dòng, tổng tiền và checksum mọi cột:

  | | ×1 (118.548 dòng) | ×5 (592.740 dòng) |
  |---|---:|---:|
  | Trino `INSERT … SELECT` | 1,7 s | 4,8 s |
  | Spark, executor sẵn | 4,2 s | 7,0 s |
  | Spark, phải xin executor | 11,6 s | 14,1 s |

- **Hai truy vấn dashboard quét fact** (Q3, top thành phố) được viết lại: gộp fact theo khóa trước rồi mới join dimension. Đo xen kẽ 6 lần: Q3 từ 3.407 xuống 2.103 ms, top thành phố từ 4.140 xuống 2.608 ms, kết quả không đổi.
- **Dashboard qua Superset:** truy vấn của mọi chart, 6 truy vấn song song, không cache, trung vị 5 lượt:

  | Dashboard | ×1 | ×5 |
  |---|---:|---:|
  | D1 Tổng quan giao dịch | 2,36 s | 3,47 s |
  | D2 Ngành hàng, merchant và địa lý | 1,41 s | 4,35 s |
  | D3 Khách hàng và thẻ | 1,15 s | 3,02 s |
  | D4 Chất lượng dữ liệu và vận hành | 1,83 s | 2,84 s |

  Đều dưới 5 giây. Tải trung bình của máy khi đo là 2,5–6,1 ở ×1, 2,5–6,7 ở ×5. D2 ở ×5 gần ngưỡng nhất, và là dashboard duy nhất có lượt vượt 5 giây (6,2 s).
- **Chạy lại toàn bộ trên máy sạch theo README**, hai lần. Lần ×1 nạp từ `data/raw`, lần ×5 nạp từ `data/raw_x5`. Cả hai lần đều `make clean` xóa mọi volume rồi làm đúng các bước của README:

  | Bước | ×1 | ×5 |
  |---|---:|---:|
  | `make clean`, `make up` (18 container healthy), `make smoke` | 1 phút | 1 phút |
  | `make seed` | 45 giây | 2 phút 49 giây |
  | `dag_reference` | 28 giây | 34 giây |
  | `dag_rebuild` 108 tháng 2010-01 → 2018-12 | 19,6 phút | 48,7 phút |
  | `dag_monthly` catchup 10 tháng 2019 | 11,7 phút (50–85 giây/tháng) | 29,5 phút (156–197 giây/tháng) |
  | `dag_maintenance` lần đầu | 1,7 phút | 2,3 phút |
  | Tổng, từ lúc xóa tới khi bảo trì xong | 37 phút | 87 phút |

  Dữ liệu gấp 5 thì thời gian nạp gấp khoảng 2,5 lần, vì mỗi tháng có một phần chi phí cố định: khởi động task, xin executor Spark, commit Iceberg. Cột ×1 là lần nạp ngày 16/12, lúc máy nhẹ tải. Lần nạp ×1 trước đó (13/12, máy tải nặng) mất khoảng 55 phút và từng cho tỉ lệ sai là 1,6–1,8 lần.

  Kết quả kiểm tra, giống nhau ở cả hai lần:
  - Fact đủ dòng (13.305.915 và 66.529.575), không dòng nào trỏ tới khóa unknown. R11 PASS cả 118 tháng, không bản ghi nào bị cách ly.
  - `make verify-queries` khớp 16/16 với tính toán độc lập bằng DuckDB trên chính bộ CSV đã nạp. `make roles` đúng 14/14.
  - `make catalog` khớp 178 cột. `make dashboards` tạo đủ 17 dataset, 4 dashboard, 40 chart chạy được.
  - Mỗi mart có 10 file, một partition spec. R13 quét toàn bộ bucket (691 MiB ở ×1, 3,2 GB ở ×5), không object nào chứa số thẻ.
- **Kiểm thử sau các thay đổi:**
  - `make demo S=7` đạt 6/6 tiêu chí: chạy lại `dag_monthly` 2019-06 (134 giây) và `dag_rebuild` cả năm 2018 có xóa trước (303 giây; tuần 10 là 397 giây) vẫn trùng số dòng, tổng tiền, checksum ở 5 bảng, gồm hai mart.
  - 232 test qua.
- **6 ngày 10k, 50k, 100k, 150k, 200k, 500k giao dịch** (`make test-volume`, khoảng 14 phút): 16/16 tiêu chí đạt, với code đã tối ưu, chạy liền mạch cả 6 đêm từ trạng thái sạch.
  - Từng ngày, số dòng và tổng tiền trong fact khớp với DuckDB tính trên CSV. Dữ liệu tới 2019-10 không đổi.
  - Mỗi đêm chỉ xử lý đúng số giao dịch của ngày đó.
  - Chạy lại riêng ngày 06 (500.000 giao dịch, 97 giây): dữ liệu không đổi ở 9/9 bảng.
  - R12 cảnh báo cả 6 ngày, đúng thiết kế: ngày thường chỉ có 3–4 nghìn giao dịch. R12 chỉ cảnh báo nên pipeline không dừng.
- **Chạy theo ngày, kịch bản 31 đêm ở ×1** (`make test-daily RESET=1`, 72 phút, [daily_test.md](daily_test.md)): 20/20 tiêu chí đạt, với code đã tối ưu. Sau kịch bản, đưa 2019-10 về cách nạp nguyên tháng (`make drop-month` rồi `dag_monthly`, 103 giây):
  - `make verify-queries` khớp 16/16, `make roles` đúng 14/14, `make catalog` khớp 185 cột, mọi chart của 4 dashboard chạy được.
  - Trước khi tối ưu, `dag_rebuild` 2019-09 → 2019-10 có xóa trước, gồm một tháng nạp nguyên tháng và một tháng nạp theo ngày, dựng lại trùng số dòng, tổng tiền và checksum ở Silver, fact và `mart_monthly_kpi` (358 giây). Phép thử này chưa chạy lại với code mới.
- **Tối ưu lưu trữ:**

  | Dữ liệu đang dùng (MiB) | GZIP | ZSTD cấp 9 |
  |---|---:|---:|
  | Bronze | 210,7 | 190,3 |
  | Silver | 222,7 | 223,0, gồm 10,0 của bảng mới `merchant_locations` |
  | Gold | 210,5 | 200,5 |

- **Dashboard sau khi tối ưu** (trung vị 5 lượt, tải máy 9–13):

  | Dashboard | Không cache | Có cache |
  |---|---:|---:|
  | D1 Tổng quan giao dịch | 1,32 s | 0,09 s |
  | D2 Ngành hàng, merchant và địa lý | 0,77–1,05 s | 0,09 s |
  | D3 Khách hàng và thẻ | 0,81–1,25 s | 0,12 s |
  | D4 Chất lượng dữ liệu và vận hành | 1,31–2,83 s | 0,14 s |

## Sản phẩm

| Sản phẩm | File |
|---|---|
| Benchmark: tạo cấu hình, đo C1–C6, bố cục mart, Spark/Trino, dashboard, sinh báo cáo | [sql/benchmark.py](../sql/benchmark.py) |
| 6 truy vấn đại diện, mỗi file viết cùng câu hỏi cho fact, Bronze, mart | [sql/bench/b1–b6](../sql/bench) |
| Fact một tháng bằng Trino (`INSERT … SELECT`) và bằng Spark | [engine_fact_month.sql](../sql/bench/engine_fact_month.sql), [spark/bench/fact_month.py](../spark/bench/fact_month.py) |
| Báo cáo hiệu năng hai quy mô và số liệu gốc (JSON từng phép đo) | [benchmark.md](benchmark.md), [benchmark_x5.md](benchmark_x5.md), [docs/benchmark/x1, x5](benchmark) |
| Sinh bộ dữ liệu nguồn lớn gấp N lần | [generators/scale_dataset.py](../generators/scale_dataset.py) |
| Mart partition theo năm, chỉ tính lại tháng thay đổi, đổi partition spec tại chỗ | [spark/transform/marts.py](../spark/transform/marts.py), [helpers.py](../spark/common/helpers.py) (`whole_years`) |
| Đo thời gian tải dashboard (`dashboards.py load`) | [infra/superset/dashboards.py](../infra/superset/dashboards.py) |
| Q3, top thành phố: gộp trước rồi join | [q03_hour_weekday.sql](../sql/queries/q03_hour_weekday.sql), [q05b_top_city.sql](../sql/queries/q05b_top_city.sql) |
| DAG chạy theo ngày | [airflow/dags/dag_daily.py](../airflow/dags/dag_daily.py) |
| Batch ngày ở mọi job: trích xuất, Silver, DQ, đối chiếu, báo cáo; chốt tháng | [helpers.py](../spark/common/helpers.py) (`day_window`, `resolve_batches`), [extract_jdbc.py](../spark/extract/extract_jdbc.py), [rules.py](../spark/quality/rules.py), [reconcile.py](../spark/quality/reconcile.py) (`close_month`) |
| Gỡ một tháng khỏi mọi tầng | [rebuild.py](../spark/maintenance/rebuild.py) (`drop`) |
| Kịch bản chạy theo ngày, kết quả | [sql/run_daily_test.py](../sql/run_daily_test.py), [daily_test.md](daily_test.md), [daily_test/results.json](daily_test/results.json) |
| Kiểm thử (tổng 232) | [tests/test_benchmark.py](../tests/test_benchmark.py), [tests/test_scale_dataset.py](../tests/test_scale_dataset.py), [tests/test_daily.py](../tests/test_daily.py), [tests/test_volume.py](../tests/test_volume.py), [tests/test_incremental.py](../tests/test_incremental.py), [tests/test_batch_groups.py](../tests/test_batch_groups.py), [tests/test_spark_scaling.py](../tests/test_spark_scaling.py) |
| Kịch bản 6 ngày tăng dần, kết quả | [sql/run_volume_test.py](../sql/run_volume_test.py), [volume_test.md](volume_test.md), [volume_test/results.json](volume_test/results.json); số đo trước khi tối ưu: [results_before.json](volume_test/results_before.json) |
| Nhận biết thay đổi ở nguồn: cột `updated_at`, trigger, index | [01_core_card.sql](../infra/postgres-source/init/01_core_card.sql), [extract_jdbc.py](../spark/extract/extract_jdbc.py) (`find_changes`) |
| Trạng thái từng ngày: đã nạp, đã công bố, còn dang dở | [lakehouse.py](../spark/common/lakehouse.py) (`targets`, `mark_published`) |
| Ghi đè đúng ngày trong fact; đếm merchant theo kỳ | [gold_fact.py](../spark/transform/gold_fact.py) (`write_plan`), [silver_merchants.py](../spark/transform/silver_merchants.py) |
| Spark bật theo nhu cầu | [sql/run_night.py](../sql/run_night.py) |
| Kiểu nén, giới hạn metadata cho mọi bảng | [lakehouse.py](../spark/common/lakehouse.py) (`STORAGE_PROPS`), [iceberg_maintenance.py](../spark/maintenance/iceberg_maintenance.py) (`set_properties`) |
| Cache dashboard | [superset_config.py](../infra/superset/superset_config.py) |
| Lệnh `bench`, `bench-drop`, `marts`, `scale-data`, `drop-month`, `test-daily`, `test-volume`, `night`, `spark-on`, `spark-off`, `recompress` | [Makefile](../Makefile) |

## Cách dùng

```bash
make bench                       # setup → 6 truy vấn × C1–C6 → bố cục mart → Spark/Trino → dashboard → docs/benchmark.md (~35 phút)
make bench PART=queries          # một phần: setup | queries | marts | engine | dashboards | report
make bench PART=queries RUNS=10  # đổi số lần đo
make bench PART=setup FORCE=1    # tạo lại các bảng cấu hình từ fact hiện tại
make bench-drop                  # xóa ops.bench (khoảng 800 MB ở ×1, 4 GB ở ×5)
make marts FROM=2010-01 TO=2019-10   # chỉ dựng lại 6 mart từ fact
```

Quy mô ×5. Sinh dữ liệu, rồi làm các bước của README với `DATA_DIR=data/raw_x5`:

```bash
make scale-data FACTOR=5               # data/raw → data/raw_x5 (6 GB, 85 giây)
make clean && make up && make smoke
make seed DATA_DIR=data/raw_x5         # rồi dag_reference, rebuild, dag_monthly, dag_maintenance như README
make verify-queries DATA_DIR=data/raw_x5
make bench SCALE=x5                    # → docs/benchmark/x5/*.json, docs/benchmark_x5.md (~55 phút)
```

Quay về quy mô gốc: `make clean`, rồi làm lại README với `data/raw` mặc định.

Chạy theo ngày:

```bash
make drop-month MONTH=2019-10          # gỡ tháng đã nạp nguyên tháng; từ chối nếu nguồn có ít dòng hơn Bronze
make dag-on DAG=dag_daily              # chạy bù từng ngày của 2019-10, sau đó mỗi đêm 01:00 UTC
make dag-trigger DAG=dag_daily CONF='{"day": "2019-10-08"}'                  # chạy lại một ngày
make dag-trigger DAG=dag_daily CONF='{"day": "2019-10-31", "lookback": 5}'   # buộc nạp lại 5 ngày gần nhất dù nguồn không đổi
make dag-trigger DAG=dag_daily CONF='{"from_day": "2019-10-01", "day": "2019-10-31"}'     # 31 ngày trong một lần chạy
make test-daily                        # cả kịch bản 8 tình huống (~75 phút), sinh docs/daily_test.md
make test-daily PART=restore           # trả lại dữ liệu nguồn nếu kịch bản bị ngắt đột ngột
make test-volume                       # 6 ngày 10k → 500k giao dịch (~14 phút), sinh docs/volume_test.md; cần đã chạy test-daily
make test-volume PART=clean            # gỡ các ngày đó khỏi lakehouse và nguồn
make verify-queries DATA_DIR=data/raw_volume   # đối chiếu Q1–Q10 khi các ngày đó đang có trong hệ thống
```

Spark theo nhu cầu và lưu trữ:

```bash
make night DAY=2019-11-01        # bật Spark, chạy dag_daily cho ngày đó, tắt Spark; nguồn phải có giao dịch của ngày đó
make spark-off                   # tắt 4 container Spark; từ chối nếu còn DAG đang chạy
make spark-on
make seed-status                 # hệ thống đã seed từ trước: thêm updated_at, trigger, index vào nguồn
make recompress                  # ghi lại mọi file bằng ZSTD, chỉ cần một lần (khoảng 3 phút ở ×1)
```

Đặt `CHART_CACHE_SECONDS` cho Superset để đổi thời hạn cache. Trên dashboard, "Force refresh" bỏ qua cache.

Đưa 2019-10 về cách nạp nguyên tháng: `make drop-month MONTH=2019-10`, rồi `make dag-trigger DAG=dag_monthly CONF='{"month": "2019-10"}'`.

Benchmark đọc bằng Trino user `engineer` và cần stack đang chạy, Gold có đủ dữ liệu. Phần `engine` gọi Spark trong `airflow-scheduler` và đọc Spark UI ở cổng 4040 để đếm executor. Mỗi phần lưu kết quả vào `docs/benchmark/<quy mô>/<phần>.json`, `report` ghép các file này thành báo cáo của quy mô đó. Vì vậy chạy lại một phần chỉ thay đúng mục đó trong báo cáo. `SCALE` chỉ chọn nơi lưu kết quả; benchmark luôn đo dữ liệu đang có trong lakehouse.

## Cách hoạt động

**Cấu hình.** `setup` tạo C2–C5 trong `ops.bench` bằng Trino, đều là bản sao của fact. Nhờ vậy 4 cấu hình chỉ khác nhau ở bố cục: cùng codec (ZSTD), cùng writer. Fact thật do Spark ghi, lúc đo dùng GZIP.

| Cấu hình | Bảng | File ×1 | Dung lượng ×1 | File ×5 | Dung lượng ×5 |
|---|---|---:|---:|---:|---:|
| C1 Bronze, mọi cột là chuỗi, partition theo `_batch_id` | `bronze.card.transactions_raw` | 118 | 190 MiB | 118 | 799 MiB |
| C2 fact không partition | `ops.bench.fact_nopart` | 3 | 198 MiB | 15 | 1,1 GiB |
| C3 fact partition theo tháng | `ops.bench.fact_month` | 118 | 201 MiB | 118 | 1,0 GiB |
| C4 fact partition theo năm | `ops.bench.fact_year` | 10 | 200 MiB | 20 | 1,0 GiB |
| C5 như C3, `sorted_by transaction_ts`, rồi `optimize` | `ops.bench.fact_month_sorted` | 118 | 171 MiB | 118 | 873 MiB |
| C6 6 mart (partition theo năm) | `gold.card.mart_*` | 60 | 5 MiB | 60 | 22 MiB |

Giới hạn bộ nhớ 500 MB mỗi node của Trino quyết định cách tạo bảng:
- Trino không ghi được cả 118 partition trong một câu, vì mỗi partition giữ một writer mở. C3, C4, C5 được tạo rỗng rồi nạp từng năm.
- Ghi 13,3 triệu dòng vào bảng không partition trong một câu thì được. Ở ×5, ghi 66,5 triệu dòng trong một câu cũng vượt giới hạn (bộ đệm writer 265 MB). Vì vậy C2 được nạp thành các câu khoảng 13 triệu dòng, chia theo `customer_key` chứ không theo thời gian, nên file nào cũng trải đủ 2010–2019. Ở ×1 là một câu (3 file), ở ×5 là 5 câu (15 file).
- Ở ×5, mỗi năm của C4 được ghi thành 2 file.

**6 truy vấn** (`sql/bench/b*.sql`):

| # | Câu hỏi | Kiểu truy vấn |
|---|---|---|
| B1 | Q1, tháng 2019-03 | Lọc 1 tháng |
| B2 | Q1, Q2, từng tháng 2018 theo kênh | Tổng hợp 1 năm |
| B3 | Năm 2019 theo quý × loại thẻ × giới tính × MCC, điều kiện năm đặt trên `dim_date` | Star join 4 dimension |
| B4 | Q4 | Top 10 MCC |
| B5 | Q7, chi tiêu mỗi khách-tháng theo nhóm tuổi | Phân khúc khách hàng |
| B6 | Q3, giờ × thứ | Quét toàn bảng |

Bản Bronze tự làm sạch bằng SQL: bỏ `$` và ép kiểu `amount`, cắt chuỗi `date`, chuẩn hóa `Debit (Prepaid)`, join `customers_raw`, `cards_raw`, `mcc_codes_raw`.

**Cách đo:**
- Mỗi truy vấn chạy 1 lần làm nóng trên mọi cấu hình, rồi 5 lượt. Trong mỗi lượt, thứ tự cấu hình xoay vòng, để trạng thái máy lúc đo không thiên vị cấu hình nào.
- Thời gian là `elapsedTime` do Trino báo, gồm cả lập kế hoạch.
- Số file và kích thước file lấy từ connector metrics của Iceberg (`dataFiles`, `dataFileSizeBytes`) qua `/v1/query/{id}`. Đây cũng là số liệu `EXPLAIN ANALYZE VERBOSE` in ra.
- Số byte thật sự đọc là `physicalInputBytes`.
- Kết quả của mọi cấu hình được chuẩn hóa (decimal theo giá trị, số thực làm tròn) rồi so với C3.

**Thời gian** (ms, trung vị; số file, byte của từng ô ở hai báo cáo):

| Truy vấn | C1 | C2 | C3 | C4 | C5 | C6 |
|---|---:|---:|---:|---:|---:|---:|
| B1 lọc 1 tháng, ×1 | 107 | 273 | 81 | 126 | 91 | 55 |
| B1 lọc 1 tháng, ×5 | 203 | 1.088 | 179 | 276 | 126 | 63 |
| B2 tổng hợp 1 năm, ×1 | 129 | 367 | 176 | 319 | 168 | 57 |
| B2 tổng hợp 1 năm, ×5 | 965 | 2.200 | 717 | 1.081 | 615 | 107 |
| B3 star join 4 dimension, ×1 | 344 | 494 | 353 | 628 | 334 | 113 |
| B3 star join 4 dimension, ×5 | 2.342 | 3.941 | 1.628 | 2.673 | 1.894 | 487 |
| B4 top 10 MCC, ×1 | 895 | 1.102 | 824 | 798 | 1.039 | 80 |
| B4 top 10 MCC, ×5 | 5.821 | 4.267 | 5.284 | 5.046 | 5.572 | 171 |
| B5 phân khúc khách hàng, ×1 | 1.936 | 782 | 586 | 464 | 775 | 123 |
| B5 phân khúc khách hàng, ×5 | 12.124 | 7.194 | 3.931 | 6.087 | 8.296 | 178 |
| B6 quét toàn bảng, ×1 | 2.623 | 838 | 1.136 | 563 | 714 | 137 |
| B6 quét toàn bảng, ×5 | 42.138 | 5.214 | 4.528 | 4.032 | 5.306 | 623 |

Nhận xét:
- **Mart (C6)** có trung vị thấp nhất ở mọi truy vấn: 55–137 ms ở ×1 và 63–623 ms ở ×5, vì chỉ đọc vài trăm KB tới khoảng 1 MiB; riêng B3 và B6 ở ×5 mất 487 và 623 ms. Một số mart lớn theo số khách hàng: `mart_card_monthly` từ 0,38 lên 1,9 triệu dòng. Mart theo ngành, theo bang không lớn thêm. Đổi lại, mart chỉ trả lời được câu hỏi đã tổng hợp sẵn.
- **Partition theo tháng (C3) hợp với truy vấn lọc theo thời gian, và lợi thế tăng theo quy mô.**
  - B1: Iceberg chọn đúng 1 file của tháng.
  - C2 không loại được file nào, vì file nào cũng trải từ 2010 tới 2019, nên phải đọc toàn bộ fact. Ở ×1, C2 chậm hơn C3 3,4 lần; ở ×5 là 6,1 lần (1.088 so với 179 ms, 504 MiB so với 2,3 MiB).
  - C4 đọc cả năm 2019 để lấy một tháng: chậm hơn C3 1,6 lần ở ×1, 1,5 lần ở ×5.
  - Ở B2, B3, C4 chậm hơn C3 dù đọc ít byte hơn. Lý do có thể là một năm chỉ là 1–2 file, nên Trino quét bằng ít luồng, còn 12 file tháng của C3 được quét song song.
- **Quét toàn bảng (B4–B6): không cấu hình fact nào nhanh hơn ở mọi truy vấn.**
  - Ở ×1, mỗi file tháng chỉ 1,7 MB, dưới `parquet.small-file-threshold` 3 MB của Trino, nên Trino đọc nguyên file chứ không chỉ các cột cần. B6 trên C3 đọc 201 MiB, trên C2 chỉ 28,6 MiB.
  - Ở ×5, file tháng 8,9 MB, vượt ngưỡng: B6 trên C3 đọc 208 MiB, trên C2 172 MiB.
  - Ở ×1, C4 nhanh nhất (10 file). C3 nhanh hơn C2 1,3 lần ở B4, B5 nhưng chậm hơn 1,4 lần ở B6; chênh lệch lớn nhất là B6, C3 chậm gấp đôi C4.
  - Ở ×5, C3 nhanh nhất ở B5 (C2 chậm hơn 1,8 lần, C4 1,5 lần), và chậm hơn cấu hình nhanh nhất 1,2 lần ở B4, 1,1 lần ở B6.
  - Vậy so với không partition, partition theo tháng không làm chậm đáng kể truy vấn quét toàn bảng (nhiều nhất 1,4 lần, trong mức nhiễu), và nhanh hơn hẳn với truy vấn có điều kiện thời gian. Mục 11.2 Design Doc yêu cầu đo điều này chứ không giả định.
- **Sắp xếp và compaction (C5).**
  - Compaction không có gì để gộp: pipeline ghi mỗi tháng một lần thành một file, và `dag_maintenance` đã gộp các lần ghi lại.
  - Sắp xếp theo `transaction_ts` làm file nhỏ đi 15–17%, vì cột thời gian và các cột đi theo nó nén tốt hơn. Cột `txn_hour` của một file tháng giảm từ 181 KB xuống 2,6 KB.
  - C5 không nhanh hơn C3 một cách ổn định: ở ×1 chậm hơn 1,3 lần ở B4, B5 và nhanh hơn 1,6 lần ở B6; ở ×5 chậm hơn 2,1 lần ở B5, các truy vấn khác lệch nhau dưới 1,5 lần. Khi Trino thiếu bộ nhớ, C5 còn chậm rõ hơn vì dọn rác của JVM (Lưu ý). Bố cục này không được dùng cho fact thật.
- **Bronze (C1).**
  - Truy vấn lọc gần bằng C3 (B1 107 so với 81 ms ở ×1, 203 so với 179 ở ×5). Chuỗi `date` dạng ISO xếp theo thứ tự chữ trùng thứ tự thời gian, nên min/max của cột `date` trong metadata Iceberg vẫn loại được file.
  - Khi quét toàn bảng, C1 chậm hơn C3 2,3 lần ở ×1 và 9,3 lần ở ×5 (B6 42,1 so với 4,5 giây), vì mỗi dòng phải cắt chuỗi và ép kiểu.

**Bố cục mart.**
- Trước tuần 11, mỗi mart partition theo tháng: 118 file 3–50 KB, mỗi truy vấn dashboard mở cả 118 file trên MinIO.
- Lệnh `marts` tạo bản sao 6 mart với 3 bố cục. Nó chạy 13 truy vấn của các dataset dựng trên mart, cả tuần tự lẫn 6 truy vấn song song, 10 lượt xoay vòng (bảng ở mục Demo).
- Partition theo năm nhanh hơn theo tháng 1,6 lần khi chạy tuần tự ở ×1, 1,7 lần ở ×5. Không partition gần ngang theo năm, nhưng không ghi theo batch được (Quyết định thiết kế 1).

**Mart partition theo năm** (`marts.py`):
- `ensure_mart` thấy mart còn `PARTITIONED BY (month)` thì đổi spec tại chỗ: `ALTER TABLE … REPLACE PARTITION FIELD month WITH years(month)` (partition evolution).
- `run` mở rộng các tháng được yêu cầu ra trọn năm (`helpers.whole_years`). Job chỉ tính từ fact các tháng được yêu cầu, chép nguyên các tháng còn lại của năm từ chính mart, rồi `overwrite` với điều kiện `month` trong các năm đó. Phạm vi từ 12 tháng trở xuống thì dựng 3 mart cùng lúc.
- File cũ theo spec tháng nằm trọn trong điều kiện, nên bị thay ở lần ghi đầu. Sau lần dựng lại cả 118 tháng, mỗi mart còn 10 file, tất cả theo spec mới.
- `dag_rebuild` với `clean` vẫn `DELETE` mart theo tháng: Iceberg ghi lại file của năm (copy-on-write), rồi `refresh_marts` tính lại các tháng đó.

**Spark và Trino cho một batch tháng** (`engine`):
- Cả hai làm cùng một việc: giao dịch Silver của tháng 2019-03 → tra khóa 7 dimension → ghi đè tháng đó vào bảng riêng trong `ops.bench`, không đụng fact thật.
  - Bên Spark: `spark/bench/fact_month.py` dùng chính `gold_transforms.fact`.
  - Bên Trino: một câu `INSERT … SELECT` viết lại cùng logic, trước đó là `DELETE` tháng.
- Hai engine chạy xen kẽ 5 lượt sau 1 lần làm nóng.
- Trước mỗi lần chạy Spark, script đếm executor đang có qua Spark UI (`/api/v1/applications/…/executors`). Lần nào có executor sẵn thì tính vào "Spark, executor sẵn".
- Khi cụm được cấu hình trả executor lúc rảnh (`minExecutors` 0), script đo thêm 3 lần "lạnh": chờ tới khi không còn executor nào rồi mới chạy. Cụm giữ sẵn executor thì không có phép đo này.

| | ×1 | ×5 | Chi tiết ở ×5 (trung vị) |
|---|---:|---:|---|
| Trino | 1,7 s | 4,8 s | DELETE 0,3 s, INSERT … SELECT 4,4 s |
| Spark, executor sẵn | 4,2 s | 7,0 s | session Spark Connect 0,7 s, biến đổi và ghi 5,3 s |
| Spark, phải xin executor | 11,6 s | 14,1 s | biến đổi và ghi 12,5 s |

- Ở ×1, Trino nhanh gấp 2,4 lần Spark khi Spark đã có executor. Ở ×5, khoảng cách chỉ còn 1,5 lần.
- Dữ liệu gấp 5 thì Trino chậm đi 2,8 lần, còn Spark chỉ 1,7 lần. Nội suy tuyến tính từ hai điểm đo: Spark có khoảng 3,4 giây chi phí cố định mỗi lần chạy (lập kế hoạch, phân phối task, commit), Trino khoảng 1 giây; phần tăng theo dữ liệu gần bằng nhau, khoảng 1 giây cho mỗi 160 nghìn dòng.
- Session Spark Connect rẻ (khoảng 0,7 s) vì driver chạy thường trực; chi phí khởi động thật nằm ở executor, khoảng 7–10 giây. Vì vậy cụm luôn giữ sẵn 2 executor (`spark.dynamicAllocation.minExecutors` 2): job đầu tiên sau lúc rảnh chỉ mất khoảng 5–6 giây thay vì 15–16 giây. Đổi lại mỗi worker giữ khoảng 1 GB bộ nhớ cả khi không có job; `make spark-off` để trả lại.

**Bộ dữ liệu ×5** (`generators/scale_dataset.py`):
- Mỗi khách hàng gốc thành 5 khách hàng. Bản sao k (k = 1..4) có id khách hàng + 10.000·k, id thẻ + 10.000·k, id giao dịch + 30.000.000·k. Bản k = 0 là dữ liệu gốc, trùng file cũ từng dòng.
- Số thẻ của bản sao giữ 6 chữ số đầu (BIN, quyết định hãng thẻ), phần còn lại cộng thêm 7.919·k. Script kiểm tra không có số thẻ trùng.
- Giao dịch của bản sao lệch k giây. Dữ liệu gốc luôn ở giây 00, nên bản sao vẫn cùng phút, cùng giờ, cùng tháng: vẫn 118 tháng, mỗi tháng dày gấp 5.
- Số tiền nhân (1 + 0,03·k), giữ dấu, để bản sao không trùng hệt bản gốc. Merchant, MCC, lỗi, thuộc tính khách hàng và thẻ giữ nguyên.
- File ra cùng tên, cùng định dạng với `data/raw`, nên `seed_source.py` và tính toán độc lập bằng DuckDB (`make verify-queries`) đọc được nguyên văn. DuckDB sinh 66,5 triệu dòng (6 GB) trong 85 giây.

**Chạy theo ngày** (`dag_daily`):
- Lần chạy 01:00 ngày D+1 xử lý ngày D, qua đúng các bước của `dag_monthly`. Bước đầu là sensor chờ nguồn có giao dịch của ngày D, hỏi lại mỗi 5 phút, tối đa 20 giờ.
- Bronze, Silver và kiểm tra chất lượng làm theo ngày: `_batch_id` là `2019-10-15` thay cho `2019-10`. Fact vẫn partition theo tháng nhưng mỗi ngày là file riêng, nên chỉ file của ngày đó bị thay. Mart tổng hợp theo tháng nên tính lại tháng chứa ngày đó.
- Ngoài ngày D, mỗi đêm nạp lại những ngày cũ có thay đổi ở nguồn, dù muộn bao lâu. Bảng `transactions` ở nguồn có cột `updated_at` do trigger cập nhật; mỗi lần nạp ghi mốc lớn nhất đã thấy vào `ingestion_log.source_watermark`. Đêm sau chỉ hỏi nguồn các dòng mới hơn mốc đó (lùi 10 phút để không sót giao dịch commit chậm). Nhờ index BRIN, câu hỏi này mất vài mili giây.
- Chạy tay với `from_day` thì một lần chạy xử lý mọi ngày từ `from_day` đến `day`. Mỗi ngày vẫn có batch, đối soát và kết quả rule riêng, ngày lỗi thì chỉ ngày đó BLOCK. Các ngày liền nhau được ghi theo nhóm, nên 31 ngày chỉ mất gần bằng vài ngày.
- Các bước sau Bronze xử lý ngày D và mọi ngày còn dang dở, tức ngày có lần nạp Bronze mới hơn lần công bố cuối trong `ops.pipeline.batch_publishes`. Vì vậy đêm trước dừng giữa chừng thì đêm sau tự làm nốt.
- Sau khi `dag_maintenance` gộp các ngày thành một file, Iceberg không thay riêng một ngày được nữa. `gold_fact.py` đọc min, max của từng file, thấy file chứa cả ngày khác thì dựng lại cả tháng.
- `silver.card.merchants` được cộng từ `silver.card.merchant_locations`, bảng đếm giao dịch của từng vị trí theo kỳ. Mỗi đêm chỉ đếm lại ngày vừa nạp. Tổng số đếm phải bằng số dòng của Silver, lệch thì tự đếm lại toàn bộ.
- Ngày cuối tháng có thêm bước chốt tháng: so từng ngày giữa nguồn và Bronze. Ngày nào lệch thì BLOCK và được liệt kê. Đây là chốt duy nhất bắt được giao dịch bị xóa hẳn ở nguồn, vì dòng đã xóa không còn `updated_at`. Cách xử lý: chạy lại các ngày đó, rồi chạy lại ngày cuối tháng.
- Một tháng chỉ nạp theo một cách. `dag_daily` bị chặn nếu tháng đã nạp nguyên tháng, vì nạp thêm sẽ nhân đôi giao dịch.

**Kịch bản `make test-daily`:**
- Lấy số dòng và checksum của 2019-10 nạp nguyên tháng làm mốc, gỡ tháng đó, rồi cho `dag_daily` chạy bù 31 đêm.
- Sự cố được tạo trên chính dữ liệu thật ở PostgreSQL: giữ tạm vài giao dịch rồi trả lại, sửa hỏng `amount`, `use_chip` rồi khôi phục. Bản gốc nằm trong bảng `daily_test_hold`. Cuối kịch bản, checksum của nguồn phải trùng lúc đầu.
- `merchant_key` là khóa sinh ra lúc nạp, nên fact được so theo `merchant_id`.

Thời gian từng bước mỗi đêm (trung vị): dựng Silver 21,5 giây, dimension và fact 20,5 giây, mart 12,6 giây, kiểm tra chất lượng 7,4 giây, báo cáo 6,9 giây, các bước còn lại dưới 5 giây mỗi bước.

**Kịch bản `make test-volume`:**
- Các ngày là 01–06/11/2019, ngay sau dữ liệu gốc, nên không phải xóa hay nạp lại gì. 1.010.000 giao dịch lấy từ giao dịch thật năm 2019, mỗi giao dịch dùng một lần, chỉ đổi ngày và id (từ 1.000.000.000). Bỏ thẻ hết hạn trước tháng 11/2019.
- Mỗi đêm, giao dịch của ngày D được COPY vào PostgreSQL, rồi `dag_daily` chạy cho D.
- Muốn thử thêm một ngày thì thêm số giao dịch vào cuối `VOLUMES` trong script rồi chạy lại: ngày đã nạp được bỏ qua, chỉ ngày mới chạy. Bộ gốc còn khoảng 139.000 giao dịch năm 2019 chưa dùng.
- Ba lần chạy trước khi tối ưu cho thấy cùng một đêm có thể lệch 5–34 giây, tùy tải máy và việc có phải khởi động executor Spark hay không (đêm 01: 85, 62, 51 giây). Mốc so sánh là lần thứ ba, nhanh nhất và chạy liền mạch.
- Thời gian tăng thêm theo số giao dịch từ đêm 01 tới đêm 06: trước là 62 giây, sau là 26 giây. Bước hưởng lợi rõ nhất là `silver_transform` ở đêm 500.000: 44,3 → 31,0 giây.
- Các bước gần như chỉ có chi phí cố định lại chậm hơn: `publish_run_report` 2–3 → 5–7 giây, `reconcile_src_bronze` 1,8–3,5 → 2,5–3,7 giây. Nguyên nhân gồm việc đọc thêm bảng trạng thái, và máy thiếu RAM: `check_source_day`, bước không dùng Spark và không đổi code, cũng chậm hơn 0,1–0,3 giây (khoảng 30%).
- Bản tối ưu đầu tiên mất 136 giây ở đêm 01. Phần lớn là lần đếm merchant đầu tiên cho cả 10 năm (một lần duy nhất). Phần còn lại là hai truy vấn đọc trạng thái mà bước nào cũng chạy, mỗi truy vấn 1,5–2 giây dù chỉ đọc vài trăm dòng. Cách sửa: đọc hai bảng bằng một lượt quét, tính ở driver, và gộp hai bảng này khi quá 10 file.

## Quyết định thiết kế

1. **Mart partition theo năm, không bỏ hẳn partition.** Không partition nhanh nhất khi đọc song song (1,21 s so với 2,42 s ở ×5), nhưng không ghi theo batch được. Ghi đè một tháng trong bảng không partition buộc Iceberg ghi lại file chứa nhiều tháng. Sau compaction, mọi tháng nằm chung một file, nên lệnh ghi đè theo điều kiện bị Iceberg từ chối: lệnh này chỉ xóa được file mà mọi dòng đều khớp điều kiện. Partition theo năm giữ được ghi đè trọn partition, idempotent như trước, và vẫn lấy được phần lớn lợi ích (10 file thay vì 118).
2. **Ghi lại trọn năm nhưng chỉ tính lại tháng thay đổi.** Ghi đè trọn partition năm là cách ghi đơn giản và idempotent, không cần MERGE theo khóa của từng mart. Ban đầu cả năm được tính lại từ fact. Giờ các tháng không đổi được chép từ chính mart, nên khối lượng đọc fact không tăng dần từ tháng 1 tới tháng 12.
3. **C2–C5 là bản sao do Trino tạo, không dùng fact thật làm C3.** Fact thật do Spark ghi với codec GZIP. So nó với bản sao ZSTD thì không tách được ảnh hưởng của partition khỏi ảnh hưởng của codec.
4. **Xoay vòng thứ tự, đo bằng thời gian của Trino, kèm số file và byte.**
   - Máy đo là laptop đang chạy cả stack và các ứng dụng khác. Thời gian có thể dao động 2–4 lần theo tải của máy. Xoay vòng giúp nhiễu rơi đều vào các cấu hình trong cùng một lượt đo.
   - Số file và số byte đọc không phụ thuộc trạng thái máy, nên kết luận về bố cục dựa vào chúng trước, thời gian sau.
   - Chênh lệch dưới khoảng 1,5 lần được coi là nằm trong nhiễu.
5. **Kiểm tra kết quả trong lúc đo.** Một cấu hình nhanh vì đọc sai dữ liệu thì không có giá trị so sánh. Vì vậy mọi phép đo đều so kết quả, với C3 (truy vấn) hoặc với fact thật (Spark/Trino, checksum mọi cột). Nhờ vậy, khi viết lại phép join của Trino cho nhanh (Lưu ý) và khi đổi cách tạo C2 ở ×5, kết quả trùng khớp xác nhận ngay rằng dữ liệu không đổi. Riêng Bronze, kết quả trùng C3 còn cho thấy cách làm sạch trong Silver không làm mất hay đổi giao dịch nào.
6. **Viết lại Q3 và top thành phố, không thêm mart thành phố.** Hai truy vấn này quét fact, là chart chậm nhất của D1, D2. Gộp fact theo khóa số nguyên (`location_key`; `date_key`, `txn_hour`) trước, rồi mới join dimension, thì phép join chỉ còn khoảng 25 nghìn dòng (số vị trí) và tối đa 86 nghìn dòng (số ngày × 24 giờ). Kết quả trùng từng dòng (`make verify-queries`). Thêm mart theo thành phố sẽ nhanh hơn nữa, nhưng phải thêm một bảng ngoài 6 mart của Design Doc, nên chưa làm.
7. **Không hạ `parquet.small-file-threshold`.** Đặt ngưỡng 0 cho C3 ở ×1 thì Trino chỉ đọc các cột cần: B6 giảm từ 201 xuống 50,5 MiB, B4 từ 201 xuống 101 MiB. Thời gian lại không tốt lên rõ: B6 1.936 → 1.468 ms, B4 3.474 → 4.057 ms, vì đọc từng cột là nhiều request nhỏ hơn tới MinIO. Đo ở ×5 cho thấy vấn đề tự hết khi file tháng vượt 3 MB, nên giữ mặc định.
8. **Đo dashboard trong tiến trình Superset thay vì trên trình duyệt.**
   - `dashboards.py load` chạy truy vấn của mọi chart qua đúng `ChartDataCommand` mà dashboard dùng, không cache, 6 luồng song song như giới hạn kết nối của Chrome, lấy trung vị nhiều lượt.
   - Mở dashboard trên Chrome phải đăng nhập bằng tài khoản thật và chỉ đo được vài lần bằng tay.
   - Số đo không gồm thời gian tải trang và vẽ biểu đồ, thường dưới 1 giây.
9. **Quy mô ×5 bằng cách nhân bản khách hàng, không nạp lại cùng dữ liệu.** Nạp lại cùng file thì pipeline coi là chạy lại (idempotent), fact vẫn 13,3 triệu dòng. Nhân bản khách hàng với id mới cho dữ liệu hợp lệ, cùng phân phối, cùng 118 tháng, và vẫn kiểm chứng được độc lập bằng DuckDB. Bản sao có số tiền lệch vài phần trăm, để Parquet không nén các dòng gần như trùng nhau tốt hơn thực tế. Bộ ×5 nằm trong `data/raw_x5` và chỉ được dùng khi chỉ định `DATA_DIR`, nên README và mọi lệnh mặc định vẫn dùng dữ liệu gốc.
10. **Kết quả mỗi quy mô lưu riêng.** `make bench SCALE=x5` ghi vào `docs/benchmark/x5/` và `docs/benchmark_x5.md`. Như vậy đo một quy mô không ghi đè số liệu của quy mô kia, và hai báo cáo đặt cạnh nhau được.
11. **Thêm `dag_daily`, giữ `dag_monthly`.** Chạy cuối ngày sát thực tế hơn: số liệu chỉ trễ một ngày, và lỗi của một ngày được phát hiện ngay đêm đó. `dag_monthly` và `dag_rebuild` vẫn hợp để nạp lịch sử: cả tháng trong 51 giây, so với 31 lần chạy khoảng 96 giây.
12. **Dùng `updated_at` để biết nguồn đổi ở đâu, cộng chốt tháng.** Bản đầu nạp lại 3 ngày mỗi đêm: tốn công khi nguồn không đổi, mà vẫn bỏ lỡ giao dịch muộn hơn 2 ngày cho tới cuối tháng. Hệ thống thật thường dùng CDC (VD Debezium đọc WAL của PostgreSQL), bắt được cả dòng bị xóa, nhưng cần thêm Kafka và Kafka Connect. Với một bảng và một lần chạy mỗi đêm, `updated_at` cho gần hết lợi ích đó; phần thiếu là dòng bị xóa thì chốt tháng bắt.
13. **Ngưỡng chặn 1% giữ nguyên khi xét theo ngày.** Tính trên 3.591 ngày của dữ liệu gốc, không ngày nào vượt ngưỡng ở R04–R08, R14. R12 so với cùng thứ của 8 tuần trước, vì số giao dịch thay đổi theo thứ; tháng 10/2019 có một ngày bị cảnh báo (23/10).
14. **Giữ fact partition theo tháng, không chuyển sang theo ngày.** Iceberg thay được từng file trong partition, nên vẫn ghi riêng được một ngày mà lịch sử không bị chia thành 3.600 partition nhỏ.
15. **ZSTD cấp 9.** Trên 690.010 dòng của từng bảng, cấp 9 nhỏ hơn GZIP 4–10%; cấp 15 không nhỏ hơn cấp 9.
16. **Không để Airflow tự bật tắt Spark.** Muốn vậy phải đưa Docker socket vào scheduler, tức là cho nó toàn quyền trên máy. `make night` chạy từ máy host. Trên cloud, cụm Spark theo job (VD EMR Serverless, Dataproc) làm việc này.

## Lưu ý

- **Số đo phụ thuộc trạng thái máy.** Các bảng benchmark trong tài liệu dùng số đo ngày 28/12, khi tải trung bình của máy là 2,5–6,7. Cùng phép đo ở ×1 lúc tải 9–11 và swap hơn 3 GB (29/12) cho thời gian dài hơn 1,1–2,8 lần ở hầu hết truy vấn, dù số file đọc như nhau. Thứ hạng cũng có thể đổi: B6 ở ×1 trên C3 so với C2 có lần nhanh hơn 1,4 lần, có lần chậm hơn 1,4 lần. Vì vậy chênh lệch dưới 1,5 lần được coi là nhiễu. Thời gian nạp lại từ đầu (37 và 87 phút) đo ngày 15–16/12, khi các job xử lý lần lượt từng tháng. Muốn có số ổn định thì nên đo khi đã tắt các ứng dụng khác.
- **Trino cần hơn 2 GB ở ×5.** Container của Trino được cấp 2,5 GB. Với 2 GB (heap khoảng 1,6 GB), sau khoảng 2,5 giờ chạy ở ×5, JVM đã dọn rác tổng cộng 1.420 giây, gồm 106 lần full GC. Truy vấn nào cấp phát nhiều thì chậm vì GC chứ không vì CPU hay I/O.
  - Ví dụ rõ nhất là C5. Cùng truy vấn `sum(amount)`, C3 mất 6–7 giây với 9–11 lần GC nhỏ. C5 mất 12–17 giây với 24–33 lần GC nhỏ và 1 lần full GC; riêng thời gian GC là 9–13 giây.
  - pyarrow giải mã hai file như nhau, nên đây là hành vi của trình đọc Parquet trong Trino với file đã sắp xếp. Nguyên nhân sâu hơn chưa xác định.
  - Nếu chạy ở quy mô lớn hơn thật, bước đầu tiên là tăng bộ nhớ cho Trino.
- **D4 chậm khi bảng vận hành có nhiều file nhỏ.** Ở ×1, `dq_results` có 142 file thì D4 mất 9,2 giây; `make maintenance` gộp còn 1 file, D4 về 2,5–4,7 giây khi máy vẫn đang bận. Mỗi batch ghi vài lần vào `ops.pipeline.dq_results`, nên sau khi nạp 118 tháng bảng có 1.192 file nhỏ, và D4 mất 21 giây. `dag_maintenance` gộp còn 2 file, D4 về 3,6 giây. README đã bật DAG này ngay sau `dag_monthly`, và việc bật DAG kích hoạt một lần chạy, nên làm đúng thứ tự README là đủ.
- **Join null-safe trên Trino.** Bản đầu của `engine_fact_month.sql` viết `IS NOT DISTINCT FROM` như `eqNullSafe` của Spark và mất 93 giây cho một tháng. Trino không dùng hash join cho điều kiện này mà so từng cặp dòng: 118 nghìn giao dịch × 25 nghìn vị trí. Đổi sang `coalesce(cột, '<NULL>') = coalesce(cột, '<NULL>')` thì còn 1,5 giây, kết quả trùng checksum. Nếu chuyển một job sang Trino (phương án dự phòng ở mục 14 Design Doc) thì phải viết theo cách này.
- **`ops.bench` chiếm khoảng 800 MB ở ×1, 4 GB ở ×5** trên bucket `ops`: 4 bản sao fact, 18 bản sao mart, 2 bảng của phép đo engine. `pan_scan` (R13) quét cả các bảng này nên chạy lâu hơn. `make bench-drop` xóa sau khi đo; `make bench` tạo lại khi cần.
- **Dung lượng ở ×5:** PostgreSQL nguồn 12 GB, MinIO 7,7 GB (gồm `ops.bench`), ổ đĩa ảo của Docker 34 GB, `data/raw_x5` 6 GB. Máy còn 34 GB trống. `Docker.raw` không tự co lại khi xóa dữ liệu.
- **Tối ưu không làm mỗi đêm ngắn đi ở quy mô ×1**, và các đêm nhỏ chậm hơn mốc 20–30 giây. Lợi ích đo được là lượng dữ liệu phải xử lý, bộ nhớ, dashboard và độ đúng với dữ liệu đến muộn. Xử lý ít dữ liệu hơn chỉ đổi thành thời gian khi mỗi đêm có lượng giao dịch lớn hơn nhiều; điều này chưa được đo ở ×5.
- **Máy thiếu RAM trong lần đo sau.** Máy có 16 GB, riêng máy ảo Docker được cấp 13,6 GB. Lúc đo, swap đã dùng 5,3 trên 6 GB và macOS phải nén, giải nén bộ nhớ liên tục. Vì vậy hai lần đo không cùng điều kiện, và không tách được chính xác phần chậm do máy với phần chậm do code. Muốn số sạch thì khởi động lại máy, đóng ứng dụng khác rồi chạy `make test-volume`.
- **Dung lượng vật lý tạm thời tăng gấp đôi**, từ 1,1 lên 2,1 GiB, vì file GZIP cũ và dữ liệu của các lần thử vẫn thuộc các snapshot chưa hết hạn. `dag_maintenance` xóa chúng khi snapshot quá 7 ngày, tức từ khoảng 24/12/2026, nếu hệ thống đang bật. Không ép xóa sớm để còn time travel.
- **Chưa làm phần tầng lưu trữ lạnh.** Trên cloud, quy tắc vòng đời của S3 chuyển Bronze cũ sang lớp rẻ hơn. MinIO ở đây chỉ có một ổ đĩa nên không có lớp nào rẻ hơn để chuyển.
- **Dashboard có thể hiện số cũ tới 1 giờ** sau khi pipeline chạy xong, do cache. Bấm "Force refresh" để lấy số mới ngay.
- **Đổi dữ liệu của tháng nạp nguyên tháng ở nguồn** thì `dag_daily` chỉ in `[warn]` kèm lệnh cần chạy, không tự nạp lại cả tháng.
- **Hệ thống hiện ở quy mô ×1, dữ liệu tới 2019-10, đều nạp nguyên tháng; `dag_daily` đang tắt.** 6 ngày thử 11/2019 đã được gỡ khỏi lakehouse và nguồn; chạy `make test-volume` để có lại. Khi các ngày đó đang có mặt, dùng `make verify-queries DATA_DIR=data/raw_volume`: kết quả khớp 14/16, vì Q10a và Q10b lệch đúng phần R12 của tháng 11 (pipeline chỉ xét R12 của tháng khi tháng đã đủ ngày, còn phép tính độc lập xét luôn). Trạng thái của tuần 10 đã mất khi dựng lại: khách hàng 1510 (bị xóa ở kịch bản 8) đã quay lại, `ops.privacy.erasure_log` trống, lịch sử Airflow và Superset bắt đầu lại. Nếu cần, chạy `make demo S=8 CUSTOMER_ID=1510`. Bộ ×5 vẫn còn ở `data/raw_x5`.
- **Dữ liệu 6 ngày thử không giống thực tế ở mật độ theo thẻ.** Vẫn khoảng 3.400 thẻ, nên ngày 06 trung bình mỗi thẻ có gần 150 giao dịch. Kết quả dùng để đánh giá khối lượng xử lý, không dùng cho phân tích hành vi; các chart có tháng 11/2019 sẽ tăng vọt.
- **Bộ nhớ ở đêm 500.000 giao dịch từng sát giới hạn** (MinIO 100%, Spark worker 98%, Trino 96%, Spark Connect 92%), dù không container nào hết bộ nhớ. Giới hạn đã được nới: worker và Trino 2 → 2,5 GB, Spark Connect 1,5 → 2 GB, MinIO 512 → 768 MB. Đo lại: tiến trình của worker cao nhất 2,1 GB, Spark Connect 1,9 GB (còn dư ít), MinIO 0,4 GB. Đây là mức trần, không phải phần giữ sẵn; trên máy 16 GB, cách giảm áp lực hiệu quả hơn là tắt Spark khi không dùng.
- **Lỗi tìm thấy khi gỡ các ngày thử:** Q10b vẫn đếm R11 của tháng đã gỡ. Đã sửa: tháng không còn batch nào thì không tính.
- **Chạy theo ngày chưa thử ở ×5**, và chưa chạy quyền xóa dữ liệu (`make demo S=8`) trên hệ thống có tháng nạp theo ngày; phần này mới có code, chưa kiểm chứng.
- **File nhỏ khi chạy theo ngày.** Bronze partition theo `_batch_id` nên luôn có 31 file mỗi tháng, `dag_maintenance` không gộp qua partition được. Ở quy mô này truy vấn chậm đi không đáng kể (Silver 133 ms trước khi gộp, 94 ms sau). `ops.pipeline.dq_results` tăng nhanh nhất, nên pipeline tự gộp khi bảng quá 200 file. `dag_maintenance` chạy hằng tuần là cần thiết.
- **1 hay 2 worker.** Trên một máy, worker thứ hai chỉ giúp khi dựng lại mart của cả 118 tháng ở ×5 (nhanh hơn 1,5 lần); nạp dữ liệu thì không nhanh hơn. Số đo ở [benchmark_spark_workers.md](benchmark_spark_workers.md).
- **Xử lý theo nhóm batch.** Mọi job xử lý chung các tháng của một năm, hoặc các ngày của một tháng (`helpers.batch_groups`), hai nhóm cùng lúc ở Silver và fact. Nhóm của Silver còn bị giới hạn 2,5 triệu dòng (`MAX_ROWS`), vì khi tìm id trùng với tháng khác, mọi id của nhóm được gửi tới từng executor 1 GB; ở ×1 một năm vẫn là một nhóm, ở ×5 một năm thành 3 nhóm. Nhóm có `transaction_id` nằm ở hai batch thì Silver tự xét lần lượt từng batch, vì bản được giữ là bản nạp trước; khi đó chậm hơn nhưng kết quả không đổi.
- **Mart cũ trên máy khác** (chưa chạy tuần 11) tự chuyển sang partition theo năm ở lần `marts.py` đầu tiên. Nên chạy `make marts FROM=2010-01 TO=2019-10` một lần, để mọi năm được ghi lại theo spec mới ngay.
