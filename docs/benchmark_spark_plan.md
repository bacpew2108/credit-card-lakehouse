# Kế hoạch đo Spark: 1 worker so với 2 worker

Phép đo trả lời câu hỏi: khi thêm một Spark worker, pipeline nạp theo tháng và theo ngày nhanh hơn bao nhiêu, ở quy mô ×1 và ×5?

Kế hoạch có ba phần:

| Phần | Nội dung | Bắt buộc |
|---|---|---|
| 1. Pipeline | Nạp tháng và nạp ngày, 1 và 2 worker, ×1 và ×5 | Có |
| 2. Mart 118 tháng | Dựng lại 6 mart từ toàn bộ fact, 1 và 2 worker, ×1 và ×5 | Nên có |
| 3. `make bench` | Đo lại C1–C6, bố cục mart, Spark/Trino, dashboard trên cấu hình hiện hành | Nên có |

## 1. Cấu hình so sánh

| | A: 1 worker | B: 2 worker |
|---|---|---|
| Container worker | `spark-worker-1` | `spark-worker-1`, `spark-worker-2` |
| Nhân mỗi worker | 2 | 2 |
| Executor | 1 × (2 nhân, 1 GB) | 2 × (2 nhân, 1 GB) |
| Tổng nhân xử lý | 2 | 4 |
| Giới hạn bộ nhớ mỗi container worker | 2,5 GB | 2,5 GB |

B là cấu hình trong `docker-compose.yml`. A có được bằng cách dừng `spark-worker-2`, không phải sửa file nào: `spark.dynamicAllocation.maxExecutors` vẫn là 2 nhưng cụm chỉ đủ chỗ cho một executor.

Giữ nguyên ở cả hai cấu hình: `spark.sql.shuffle.partitions` 8, driver 1 GB, phiên bản image, mã nguồn, dữ liệu.

Thêm worker là thêm cả nhân lẫn bộ nhớ. Vì vậy kết quả nói về "thêm một worker", không tách riêng được ảnh hưởng của số nhân.

## 2. Khối lượng công việc

| Mã | Công việc | Phạm vi | ×1 (giao dịch) | ×5 (giao dịch) |
|---|---|---|---:|---:|
| Y | Nạp 12 tháng trong một lần chạy | 2018-01 → 2018-12 | 1.394.792 | 6.973.960 |
| M | Nạp nguyên tháng | 2019-10 | 117.374 | 586.870 |
| W | Nạp 5 ngày trong một lần chạy | 2019-10-01 → 2019-10-05 | 18.658 | 93.290 |
| D | Nạp từng ngày | 2019-10-01 → 2019-10-05 | 3.363–3.995 mỗi ngày | 16.815–19.975 mỗi ngày |
| G | Dựng lại 6 mart | 2010-01 → 2019-10 | 13.305.915 | 66.529.575 |

Y, M, W và D chạy đủ các bước của `dag_monthly` và `dag_daily`, theo đúng thứ tự. Phạm vi là `--from 2018-01 --to 2018-12` với Y, `--month 2019-10` với M, `--from-day 2019-10-01 --day 2019-10-05` với W, `--day <ngày> --lookback 1` với D. Trước mỗi lần Y, 12 tháng được xóa khỏi Silver, fact, mart và Bronze được nạp lại từ nguồn (`--force`):

| # | Bước | Job |
|---:|---|---|
| 1 | `check_source` | Câu `SELECT EXISTS` trên PostgreSQL, không dùng Spark |
| 2 | `extract_to_bronze` | `extract/extract_jdbc.py transactions` |
| 3 | `reconcile_src_bronze` | `quality/reconcile.py src-bronze` |
| 4 | `silver_transform` | `transform/silver_transactions.py` |
| 5 | `dq_silver` | `quality/rules.py transactions` |
| 6 | `gold_build` | `transform/gold_fact.py` |
| 7 | `refresh_marts` | `transform/marts.py` |
| 8 | `reconcile_silver_gold` | `quality/reconcile.py silver-gold` |
| 9 | `publish_run_report` | `quality/run_report.py` |

G chỉ gồm một job: `transform/marts.py --from 2010-01 --to 2019-10`.

Các job được gọi trực tiếp trong container `airflow-scheduler`, không qua bộ lập lịch. Số đo không gồm thời gian Airflow xếp hàng và khởi tạo tác vụ, nên không so trực tiếp với thời gian chạy của DAG.

## 3. Quy trình đo

### 3.1. Thứ tự

Mặc định mỗi quy mô gồm 4 lượt theo thứ tự **A → B → B → A**. Nếu máy chậm dần theo thời gian, cả hai cấu hình cùng chịu ảnh hưởng. Chọn thứ tự khác bằng `--order`; thứ tự đã dùng được ghi ở mục Điều kiện đo của báo cáo. Chỉ đo mỗi cấu hình một lượt thì các chênh lệch dưới khoảng 20% chưa chắc chắn.

Trong mỗi lượt:

1. Chờ các job xong, đổi số worker, rồi kiểm tra số worker còn sống ở Spark master.
2. Y, M, W: mỗi công việc lặp 3 lần, gỡ dữ liệu trước mỗi lần. Bỏ lần 1 vì là lần làm nóng.
3. D: `drop-month` một lần, rồi nạp lần lượt ngày 01 → 05. Bỏ ngày 01 vì là lần làm nóng.
4. G: `drop-month`, nạp lại nguyên tháng 10 (không tính giờ), rồi dựng mart 3 lần. Bỏ lần 1.

Để so với một bản code khác, đặt bản đó trong container `airflow-scheduler` rồi chạy với `--baseline <thư mục>` và `--order`, trong đó C, D là bản đó với 1 và 2 worker. Bản so sánh nạp 5 ngày bằng 5 lần chạy một ngày, không đo G.

Mọi giao dịch của bộ dữ liệu có cùng một `updated_at` (nạp bằng một lần COPY), nên bước tìm thay đổi sẽ quét cả bảng nguồn, điều không xảy ra ở hệ thống có dòng mới mỗi ngày. Trước khi đo, sửa một dòng của 2019-09-30 thành chính giá trị cũ để trigger cập nhật `updated_at`, rồi nạp lại 2019-09 (`--force`).

| Số lần đo được tính | Mỗi lượt | Mỗi cấu hình, khi đo 2 lượt |
|---|---:|---:|
| Y, M, W | 2 | 4 |
| D | 4 ngày | 8 (mỗi ngày 02–05 đo 2 lần) |
| G | 2 | 4 |

Phải gỡ tháng 10 trước mỗi lần nạp. Nếu không, bước trích xuất bỏ qua tháng đã nạp và Silver không ghi gì. Một tháng cũng chỉ được nạp theo tháng hoặc theo ngày, nên phải gỡ khi đổi từ M sang D. Thời gian gỡ không tính vào kết quả.

### 3.2. Số liệu ghi lại

| Số liệu | Nguồn |
|---|---|
| Thời gian từng bước và tổng | Đồng hồ trên máy host, quanh lệnh `docker compose exec` |
| Số executor thật sự có trong lúc chạy | Spark UI, cổng 4040 |
| Tải máy và swap trước, sau mỗi lần nạp | `uptime`, `sysctl vm.swapusage` |
| Container bị dừng vì hết bộ nhớ | `docker inspect` (`OOMKilled`) |
| Số dòng, tổng tiền, mã kiểm tra | Bronze, Silver, fact, `mart_monthly_kpi` sau mỗi lần nạp |

### 3.3. Tính kết quả

Báo cáo trung vị, kèm giá trị nhỏ nhất và lớn nhất. Với D, so từng ngày giữa A và B trước, rồi mới lấy trung vị chung, vì mỗi ngày có số giao dịch khác nhau.

$$S = \frac{T_A}{T_B}$$

$$E = \frac{S}{2}$$

$S$ là mức tăng tốc, tối đa về lý thuyết là 2. $E$ là hiệu suất khi gấp đôi số worker.

Quy tắc kết luận, đặt ra trước khi đo:

- Chỉ viết "B nhanh hơn A" khi khoảng nhỏ nhất – lớn nhất của A và B không chồng nhau.
- Khoảng chồng nhau thì viết "không thấy khác biệt rõ", kèm số đo.
- Không bỏ lần đo nào vì "trông bất thường". Chỉ bỏ khi có nguyên nhân ghi được, chẳng hạn máy ngủ giữa chừng, và phải nêu trong báo cáo.

### 3.4. Điều kiện hợp lệ

Một lần đo chỉ được tính khi:

- Mọi bước thoát với mã 0.
- Số executor không vượt quá 1 ở cấu hình A. Ở B, ghi lại số executor thật: nếu Spark chỉ xin một executor thì đó là kết quả cần báo cáo, không phải lỗi.
- Số dòng, tổng tiền, mã kiểm tra trùng giữa A và B trên cùng phạm vi.

Nếu cấu hình A hết bộ nhớ ở ×5 thì ghi nhận là một kết quả, không nới bộ nhớ riêng cho A.

## 4. Dự đoán

| Công việc | Dự đoán | Lý do |
|---|---|---|
| D ×1, D ×5 | Gần như không khác | Một ngày ở ×1 mất khoảng 90 giây, phần lớn là chi phí cố định của nhiều truy vấn nhỏ |
| M ×1 | Khác ít | Dữ liệu nhỏ, một tháng của fact chỉ có một file |
| M ×5 | Khác rõ hơn M ×1 | Phần tính toán lớn hơn so với chi phí cố định |
| G ×1, G ×5 | Khác rõ nhất | Đọc file của 118 tháng nên chia được cho nhiều tác vụ |

`extract_to_bronze` đọc PostgreSQL qua một kết nối cho mỗi tháng, các tháng của một nhóm được đọc cùng lúc, nên thêm worker chỉ giúp được Y. Nạp theo ngày chỉ dùng một kết nối vì mỗi ngày vài nghìn dòng.

Nếu kết quả trái dự đoán, giữ nguyên số đo và tìm nguyên nhân ở thời gian từng bước.

## 5. Tách dữ liệu ×1 và ×5

Mỗi quy mô nằm trong một project Docker Compose, có volume riêng:

| Quy mô | Project | Volume |
|---|---|---|
| ×1 | `lakehouse` (mặc định) | `lakehouse_minio_data`, `lakehouse_source-db-volume`, `lakehouse_meta-db-volume` |
| ×5 | `lakehouse-x5` | `lakehouse-x5_minio_data`, `lakehouse-x5_source-db-volume`, `lakehouse-x5_meta-db-volume` |

Chọn project bằng biến môi trường `COMPOSE_PROJECT_NAME`; `make` và các script trong `sql/` đều nhận biến này. Hai project dùng chung tên container và cổng, nên phải `make down` project này trước khi `make up` project kia. `make down` giữ nguyên volume.

> **Không chạy `make clean`** ở bất kỳ bước nào của kế hoạch: lệnh này xóa volume của project đang chọn.

Script đo từ chối chạy nếu số giao dịch ở nguồn không khớp quy mô được khai báo (13.305.915 hoặc 66.529.575).

## 6. Các bước thực hiện

### Bước 0. Chuẩn bị

- [ ] Khởi động lại máy, cắm sạc, đóng ứng dụng khác. Chặn máy ngủ bằng `caffeinate -dims` trong một cửa sổ riêng.
- [ ] Còn ít nhất 30 GB đĩa trống (`df -h .`). Bộ ×5 cần khoảng 20 GB: PostgreSQL 12 GB, MinIO 7,7 GB kể cả `ops.bench`.
- [ ] Sao lưu kết quả benchmark đang có. Các file này chưa nằm trong git và `make bench` sẽ ghi đè:

```bash
mkdir -p docs/benchmark_cu
cp -R docs/benchmark docs/benchmark.md docs/benchmark_x5.md docs/benchmark_cu/
```

### Bước 1. Viết script

- [ ] Tạo `sql/spark_scaling.py`:

| Lệnh | Tác dụng |
|---|---|
| `trial --scale x1` | Mỗi công việc một lần (D: một ngày) trên cấu hình A rồi B |
| `run --scale x1` | Đủ 4 lượt A → B → B → A, hoặc theo `--order` |
| `report` | Sinh báo cáo từ các file JSON |

- [ ] Ghi kết quả sau từng lần đo, để bị ngắt giữa chừng thì chạy tiếp được từ lượt dở.
- [ ] Khi kết thúc hoặc gặp lỗi, luôn bật lại `spark-worker-2`.
- [ ] Viết test cho phần tính trung vị, mức tăng tốc và quy tắc kết luận.

### Bước 2. Đo ×1

```bash
make up-core                 # không bật Superset
make seed-status             # phải là 13.305.915 giao dịch
make dag-off DAG=dag_monthly
make dag-off DAG=dag_daily
make dag-off DAG=dag_maintenance
uv run --no-project --with-requirements requirements-dev.txt python sql/spark_scaling.py trial --scale x1
```

- [ ] Xem kết quả chạy thử: đủ các bước, số executor đúng, mã kiểm tra khớp. Lấy thời gian này để tính lại ước lượng ở mục 7.
- [ ] Chạy thật: cùng lệnh trên, thay `trial` bằng `run`.
- [ ] Trả tháng 10 về cách nạp nguyên tháng rồi kiểm tra:

```bash
make drop-month MONTH=2019-10
make dag-trigger DAG=dag_monthly CONF='{"month": "2019-10"}'
make dag-runs DAG=dag_monthly      # chờ thành công
make dag-off DAG=dag_monthly
make verify-queries                # phải khớp 16/16
```

### Bước 3. `make bench` ở ×1

```bash
make up                      # bật thêm Superset
make dashboards
make bench PART=setup FORCE=1
make bench
make bench-drop
make down
```

### Bước 4. Nạp ×5

```bash
export COMPOSE_PROJECT_NAME=lakehouse-x5
make up
make smoke
make seed DATA_DIR=data/raw_x5
make seed-status             # phải là 66.529.575 giao dịch
make dag-trigger DAG=dag_reference
make dag-runs DAG=dag_reference                       # chờ thành công
make rebuild FROM=2010-01 TO=2018-12 EXTRACT=1
make dag-runs DAG=dag_rebuild                         # chờ thành công
make dag-on DAG=dag_monthly                           # chờ đủ 10 tháng 2019
make dag-on DAG=dag_maintenance                       # chờ chạy xong một lần
make dag-off DAG=dag_monthly
make dag-off DAG=dag_maintenance
make verify-queries DATA_DIR=data/raw_x5              # phải khớp 16/16
```

### Bước 5. Đo ×5

- [ ] Dừng Superset: `docker compose --profile bi stop superset`.
- [ ] `trial --scale x5`, xem kết quả, rồi `run --scale x5`.
- [ ] Trả tháng 10 về cách nạp nguyên tháng như ở bước 2, kiểm tra bằng `make verify-queries DATA_DIR=data/raw_x5`.

### Bước 6. `make bench` ở ×5

```bash
make up
make dashboards
make bench SCALE=x5
make bench-drop
make down
unset COMPOSE_PROJECT_NAME
```

### Bước 7. Trả hệ thống về ×1

- [ ] Mở cửa sổ dòng lệnh mới, chạy `echo "$COMPOSE_PROJECT_NAME"`. Kết quả phải rỗng.
- [ ] `make up`, rồi `make seed-status`: phải là 13.305.915 giao dịch.
- [ ] `make maintenance` để dọn phiên bản cũ sinh ra khi gỡ và nạp lại nhiều lần.
- [ ] Giữ project `lakehouse-x5` cho tới khi báo cáo chốt số. Việc xóa để người phụ trách tự quyết định, vì không hoàn tác được.

## 7. Thời gian

| Bước | Ước tính | Căn cứ |
|---|---:|---|
| 2. Đo M và D ở ×1 | 1–1,5 giờ | Tháng 84 giây, ngày 90 giây, gỡ tháng 9 giây ([week11.md](week11.md)) |
| 3. `make bench` ×1 | 35 phút | Lần đo trước |
| 4. Nạp ×5 | 1,5 giờ | Lần nạp trước 87 phút |
| 5. Đo M và D ở ×5 | 1,5–2 giờ | Tháng 156–197 giây; ngày ở ×5 chưa từng đo |
| 6. `make bench` ×5 | 55 phút | Lần đo trước |
| **Tổng, chưa gồm G và chạy thử** | **khoảng 5,5–6,5 giờ** | |

Phần G chưa có số đo để ước tính, lấy từ lần chạy thử. Cấu hình A có thể chậm hơn các số trên, vì chúng đều đo với 2 worker.

Nên chia làm hai buổi: bước 0–3 (×1) và bước 4–7 (×5). Trong mỗi quy mô, bốn lượt A → B → B → A phải chạy liền một buổi.

## 8. Rủi ro

| Rủi ro | Cách xử lý |
|---|---|
| Máy thiếu RAM, phải dùng swap | Khởi động lại máy, tắt Superset khi đo Spark, ghi swap theo từng lần đo |
| Hết đĩa khi nạp ×5 | Dừng nếu máy còn dưới 10 GB trống. `Docker.raw` không tự co lại sau khi xóa dữ liệu |
| Nhầm project, thao tác lên dữ liệu ×1 | Script kiểm tra số giao dịch ở nguồn; không dùng `make clean` |
| Bị ngắt giữa chừng, tháng 10 đang bị gỡ | Nguồn vẫn đủ dữ liệu, nạp lại bằng `dag_monthly` |
| Khác biệt quá nhỏ so với nhiễu | Áp dụng quy tắc ở mục 3.3, báo cáo "không thấy khác biệt rõ" |

## 9. Kết quả đầu ra

| File | Nội dung |
|---|---|
| `docs/benchmark/x1/spark_workers.json`, `docs/benchmark/x5/spark_workers.json` | Mọi lần đo, kể cả lần làm nóng |
| `docs/benchmark_spark_workers.md` | Báo cáo so sánh |
| `docs/benchmark.md`, `docs/benchmark_x5.md` | Kết quả mới của `make bench` |

Bảng tổng hợp, thời gian là trung vị (nhỏ nhất – lớn nhất), đơn vị giây:

| Công việc | Quy mô | A: 1 worker | B: 2 worker | Tăng tốc | Kết luận |
|---|---|---:|---:|---:|---|
| Nạp tháng | ×1 | | | | |
| | ×5 | | | | |
| Nạp ngày | ×1 | | | | |
| | ×5 | | | | |
| 6 mart, 118 tháng | ×1 | | | | |
| | ×5 | | | | |

Kèm một bảng thời gian từng bước, để chỉ ra bước nào hưởng lợi từ worker thứ hai.

### Phần báo cáo đồ án cần cập nhật

| Vị trí | Nội dung |
|---|---|
| Mục 4.8 | Thêm bảng so sánh 1 và 2 worker; sửa đoạn nói về giới hạn bộ nhớ và kiểu nén khi đo |
| Bảng 4.12–4.15 | Số mới từ `make bench` |
| Bảng 4.16, mục 1.3, 3.7.1, 6.1 | Các tỷ lệ và thời gian dẫn lại từ mục 4.8 |
| Mục 4.5 | Hạn chế "chưa nạp theo ngày ở ×5": nay đã đo 5 ngày, vẫn chưa chạy đủ kịch bản 31 ngày có sự cố |
| Bảng 4.10 | Giữ nguyên, vì ×1 không được nạp lại từ đầu trong kế hoạch này |

## 10. Tiêu chí hoàn thành

- [ ] Đủ số lần đo ở mục 3.1 cho cả hai cấu hình và hai quy mô.
- [ ] Mã kiểm tra của A và B trùng nhau ở mọi công việc.
- [ ] `make verify-queries` khớp 16/16 ở cả hai quy mô sau khi đo.
- [ ] Hệ thống ×1 trở về trạng thái ban đầu: tháng 10 nạp nguyên tháng, 2 worker, các DAG tắt.
- [ ] Báo cáo nêu rõ điều kiện đo và các lần đo bị bỏ, nếu có.
