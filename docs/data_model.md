# Mô hình dữ liệu

Đặc tả cột của các tầng Bronze, Silver, Gold và tầng vận hành `ops`, chi tiết hóa mục 5 và Hình 3–4 của Design Doc. Tuần 4–7 code theo tài liệu này; khi có thay đổi thì sửa ở đây trước.

- Mỗi tầng một catalog `bronze`, `silver`, `gold`, `ops`, tương ứng một warehouse Lakekeeper và một bucket MinIO cùng tên. Bảng nghiệp vụ nằm trong namespace `card`, bảng vận hành trong `ops.pipeline`. Iceberg format v2.
- Kiểu dữ liệu ghi theo Spark SQL: `int`, `bigint`, `smallint`, `decimal(p,s)`, `string`, `date`, `timestamp`, `boolean`, `array<string>`.
- `timestamp` là timestamp không múi giờ (dữ liệu gốc không có múi giờ). Spark dùng `timestamp_ntz`, Trino thấy là `timestamp(6)`.
- Mapping từng cột từ nguồn lên Gold nằm trong [source_to_target_mapping.md](source_to_target_mapping.md). Mức dữ liệu cá nhân của từng cột nằm trong [data_catalog.csv](data_catalog.csv).

## 0. Nguồn `core_card` (PostgreSQL)

Schema ở [01_core_card.sql](../infra/postgres-source/init/01_core_card.sql) và [02_core_card_constraints.sql](../infra/postgres-source/init/02_core_card_constraints.sql). `make seed` (`generators/seed_source.py`) nạp toàn bộ dữ liệu trong một lần.

| Bảng | Khóa | Ghi chú |
|---|---|---|
| customers | id (PK) | 2.000 dòng; tiền là chuỗi `'$59696'` |
| cards | id (PK), client_id → customers | 6.146 dòng; có `card_number` (PAN), `cvv` |
| transactions | id (PK), client_id → customers, card_id → cards; index trên `date` | 13.305.915 dòng, 01/2010–10/2019 |

So với Hình 1 của Design Doc, chỉ bỏ cột `cards.card_on_dark_web`, vì cột này chỉ có một giá trị "No".

## 1. Bronze – bản sao thô kèm metadata

Mọi cột nghiệp vụ đều là `string`, giữ nguyên giá trị nguồn (kể cả giá trị sai định dạng), để Silver là nơi duy nhất diễn giải dữ liệu. Ba cột kỹ thuật có ở mọi bảng:

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `_ingested_at` | timestamp | Thời điểm job Bronze ghi |
| `_source` | string | `core_card.transactions`, `core_card.cards`, `s3://landing/reference/mcc_codes/…` |
| `_batch_id` | string | Với giao dịch: tháng `2019-03` (`dag_monthly`, `dag_rebuild`) hoặc ngày `2019-10-15` (`dag_daily`). Với dữ liệu tham chiếu: `ref_YYYYMMDD` |

| Bảng | Cột nghiệp vụ | Partition | Cách ghi |
|---|---|---|---|
| `bronze.card.transactions_raw` | id, date, client_id, card_id, amount, use_chip, merchant_id, merchant_city, merchant_state, zip, mcc, errors | `identity(_batch_id)` | `overwritePartitions()` theo `_batch_id`, nên chạy lại không nhân đôi |
| `bronze.card.customers_raw` | 14 cột của `core_card.customers` | – | Ghi đè toàn bảng; snapshot cũ vẫn truy vết được |
| `bronze.card.cards_raw` | Như `core_card.cards` nhưng **`card_number` → `card_token`, `card_bin`, `card_last4`; không có `cvv`** | – | Ghi đè toàn bảng |
| `bronze.card.mcc_codes_raw` | mcc, description | – | Ghi đè toàn bảng |

- `card_token = hex(HMAC-SHA256(HMAC_SECRET, card_number))`, 64 ký tự. `card_bin` là 6 số đầu, `card_last4` là 4 số cuối. Việc token hóa làm ngay trong job extract, trước khi ghi, nên PAN không bao giờ chạm vào bucket warehouse.
- Mọi cột được ép `::text` ngay trong câu truy vấn nguồn, nên Bronze giữ đúng giá trị Postgres trả về: `date` dạng `2019-03-01 00:01:00`, `latitude` dạng `38.2200` (NUMERIC(9,4) ở nguồn).
- `checksum` trong ingestion_log = `sum(xxhash64(các cột nghiệp vụ))`, không phụ thuộc thứ tự dòng; hai lần nạp cùng dữ liệu cho cùng checksum.
- Extract giao dịch tháng M lọc theo `date >= đầu tháng M AND date < đầu tháng M+1` (dùng index `transactions_date_idx`). `_batch_id` = `M`. Số dòng đếm ở nguồn với cùng điều kiện này là vế trái của R10. `dag_daily` làm tương tự với khoảng của một ngày. Nạp nhiều batch trong một lần chạy thì các batch liền nhau được đọc và ghi theo nhóm (các tháng của một năm, các ngày của một tháng), mỗi batch vẫn có partition `_batch_id`, dòng `ingestion_log` và kết quả rule riêng.
- `core_card.transactions` có cột kỹ thuật `updated_at` (mặc định `now()`, trigger cập nhật khi dòng bị sửa, index BRIN). Cột này không vào Bronze. Mỗi lần nạp ghi `max(updated_at)` của batch vào `ingestion_log.source_watermark`. Mỗi đêm `dag_daily` hỏi nguồn các dòng mới hơn mốc lớn nhất (lùi 10 phút để không sót giao dịch commit chậm) và nạp lại các ngày có thay đổi. Dòng bị xóa hẳn ở nguồn không để lại `updated_at`, nên chỉ bước chốt tháng (R10.1) phát hiện được.
- Một tháng chỉ được nạp theo tháng hoặc theo ngày; có cả hai thì Bronze chứa mỗi giao dịch hai lần. Cách nạp suy từ `ingestion_log`: `--day` bị chặn (`[BLOCK]`) khi tháng đã nạp nguyên tháng, `--month` bỏ qua tháng đang nạp theo ngày. Đổi cách nạp thì gỡ tháng trước bằng `make drop-month MONTH=…`. Job nhận tham số tháng (`dag_rebuild`, `make silver`…) tự xử lý từng batch ngày của tháng nạp theo ngày.

## 2. Silver – đã ép kiểu, làm sạch

Mọi bảng Silver có thêm `_batch_id string` (batch nạp gần nhất) và `_updated_at timestamp`.

Cách ghi: job tính phần chênh lệch giữa dữ liệu mới và bảng hiện có (full outer join theo khóa), rồi `MERGE INTO` chỉ các dòng thêm/sửa/xóa. Vì vậy `_updated_at` chỉ đổi khi dòng thực sự đổi, và chạy lại khi Bronze không đổi thì không tạo snapshot mới. Silver chỉ đọc batch Bronze có lần nạp gần nhất là SUCCESS trong `ops.pipeline.ingestion_log`. Mọi phép parse dùng `try_cast` sau khi kiểm tra định dạng bằng regex, vì Spark 4 bật ANSI mode (ép kiểu sai làm dừng cả job). Iceberg không có kiểu `smallint`: các cột ghi `smallint` dưới đây được lưu thành `int`.

### silver.card.customers (khóa `customer_id`)

| Cột | Kiểu | Từ nguồn |
|---|---|---|
| customer_id | int | id |
| current_age, retirement_age | smallint | |
| birth_year, birth_month | smallint | |
| gender | string | Chuẩn hóa thành `Male` / `Female` |
| address | string | **Chỉ ở Silver**, không đưa lên Gold |
| latitude, longitude | double | |
| per_capita_income, yearly_income, total_debt | decimal(12,2) | Bỏ `$` |
| debt_to_income | decimal(6,3) | total_debt / yearly_income, NULL nếu thu nhập bằng 0 |
| credit_score, num_credit_cards | smallint | |

### silver.card.cards (khóa `card_id`)

| Cột | Kiểu | Từ nguồn |
|---|---|---|
| card_id | int | id |
| customer_id | int | client_id |
| card_brand | string | Visa, Mastercard, Amex, Discover |
| card_type | string | `Credit` / `Debit` / `Prepaid` (`Debit (Prepaid)` → `Prepaid`) |
| card_token, card_bin, card_last4 | string | Từ Bronze |
| expires_date | date | `MM/YYYY` → ngày cuối tháng |
| acct_open_date | date | `MM/YYYY` → ngày đầu tháng |
| has_chip | boolean | YES / NO |
| num_cards_issued, year_pin_last_changed | smallint | |
| credit_limit | decimal(12,2) | Bỏ `$`; 31 thẻ có giá trị 0 |

### silver.card.mcc_codes (khóa `mcc_code`)

| Cột | Kiểu | Ghi chú |
|---|---|---|
| mcc_code | int | |
| description | string | |
| mcc_group | string | 10 nhóm, bảng ánh xạ tự xây [mcc_groups.csv](../spark/transform/ref/mcc_groups.csv); mã chưa có trong bảng → `Chưa phân nhóm` |

### silver.card.transactions (khóa `transaction_id`, partition `months(transaction_ts)`, ghi bằng MERGE INTO theo từng tháng)

| Cột | Kiểu | Biến đổi |
|---|---|---|
| transaction_id | bigint | id |
| transaction_ts | timestamp_ntz | date. Iceberg `timestamp` không múi giờ: giờ giao dịch là giờ địa phương |
| customer_id, card_id | int | client_id, card_id |
| amount | decimal(12,2) | `'$-77.00'` → -77.00 |
| channel | string | `Swipe Transaction` → `Swipe`, tương tự `Chip`, `Online` |
| merchant_id | int | |
| merchant_city, merchant_state | string | Giữ nguyên |
| zip | string | `'2840.0'` → `'02840'`; NULL khi online hoặc ở nước ngoài |
| mcc_code | int | mcc |
| error_list | array<string> | Tách `errors` theo dấu phẩy, giữ thứ tự; mảng rỗng nếu không có lỗi (22 tổ hợp lỗi + mảng rỗng) |
| has_error | boolean | size(error_list) > 0 |
| is_refund | boolean | amount < 0 |
| is_online | boolean | channel = Online |
| is_foreign | boolean | merchant_state không NULL và không phải mã bang 2 ký tự |

Bản ghi vi phạm rule BLOCK (R01–R03) không vào bảng này mà vào `ops.pipeline.quarantine_transactions`. Thứ tự xét: R01 (id rỗng hoặc không phải số) → R02 (amount, date không parse được) → R03 (ngoài tháng của batch) → R01 (id đã có trong Silver ở tháng khác: bản nạp trước được giữ) → R01 (trùng id trong tháng: giữ bản có `transaction_ts` sớm nhất). Sau mỗi tháng job ghi số bản ghi bị cách ly theo R01–R03 và đối soát R10.2 (bronze = silver + quarantine) vào `ops.pipeline.dq_results`.

### silver.card.merchants (khóa `merchant_id`, suy ra từ silver.card.transactions)

| Cột | Kiểu | Ghi chú |
|---|---|---|
| merchant_id | int | |
| merchant_city, merchant_state, zip | string | Vị trí xuất hiện nhiều nhất của merchant; hòa thì lấy vị trí có giao dịch gần nhất, rồi theo thứ tự chữ cái |
| is_online, is_foreign | boolean | Theo vị trí đã chọn |
| location_count | int | Số vị trí khác nhau. Lớn hơn 1 ở 21,6% merchant, ghi vào `ops.pipeline.dq_results` với rule I01 (chỉ ghi nhận) |
| txn_count | bigint | |

MCC không giữ ở đây (456 merchant có 2 MCC) mà giữ ở fact.

### silver.card.merchant_locations (khóa `period`, `merchant_id`, vị trí)

Bảng trung gian để tính `silver.card.merchants` mà không phải quét lại toàn bộ giao dịch: số giao dịch (`n`) và lần gặp gần nhất (`last_seen`) của từng vị trí, trong từng kỳ (`period`, cũng là partition). Kỳ là năm với tháng nạp nguyên tháng, là ngày với tháng đang nạp theo ngày, là tháng với các tháng nạp theo ngày trước đó. Mỗi lần chạy chỉ đếm lại kỳ có batch thay đổi, rồi cộng các kỳ cho những merchant có mặt trong đó. Mỗi lần chạy, tổng `n` phải bằng số dòng của `silver.card.transactions`; lệch thì tự đếm lại toàn bộ.

## 3. Gold – star schema (Hình 4)

Quy ước chung cho mọi dimension:
- Khóa thay thế (`*_key`) kiểu `int`. Khóa tự nhiên (NK) đã có giữ nguyên khóa cũ; NK mới nhận khóa tiếp theo sau khóa lớn nhất, theo thứ tự NK trong lượt nạp đó. Vì vậy thêm dữ liệu không làm đổi khóa của dòng cũ. Khóa phụ thuộc thứ tự nạp: dựng cả khoảng tháng trong một lần thì khóa theo thứ tự NK, còn nạp từng tháng thì NK xuất hiện ở tháng sớm hơn nhận khóa nhỏ hơn. Do đó chỉ dựng lại một dimension từ đầu khi dựng lại cả fact. `dim_date` dùng chính `date_key` (yyyymmdd).
- Dòng **−1 Unknown** dùng cho khóa không khớp (R04, R06). Dòng **−2 Đã xóa** dùng khi thực hiện quyền xóa dữ liệu. Các cột chuỗi của hai dòng này lần lượt là `'Unknown'` và `'Deleted'`, các cột số và boolean là NULL.
- `dim_customer`, `dim_card`, `dim_mcc`, `dim_merchant` là SCD loại 1: dim trùng với Silver, ghi đè khi nguồn thay đổi. Khi chạy theo ngày, `dim_merchant` chỉ ghi các merchant mới hoặc có thay đổi; merchant không còn giao dịch nào được gỡ ở lần dựng theo tháng kế tiếp. `dim_location`, `dim_txn_profile` chỉ thêm các vị trí, tổ hợp mới xuất hiện trong các tháng được dựng.
- Dimension ghi bằng MERGE INTO theo khóa, chỉ các dòng thay đổi (như Silver), nên có thêm `_batch_id` và `_updated_at`. Chạy lại khi Silver không đổi thì không ghi gì.
- Fact và mart tra dimension bằng join broadcast; mọi dimension đều nhỏ (lớn nhất là dim_merchant, 74.833 dòng).

### dim_customer (nguồn silver.card.customers)
customer_key int PK · customer_id int NK · gender string · birth_year smallint · yearly_income decimal(12,2) · income_band string · total_debt decimal(12,2) · debt_to_income decimal(6,3) · credit_score smallint · credit_score_band string · num_credit_cards smallint · latitude double · longitude double

Không có address, birth_month, current_age.

### dim_card (nguồn silver.card.cards)
card_key int PK · card_id int NK · customer_id int · card_brand string · card_type string · card_token string · card_last4 string · has_chip boolean · credit_limit decimal(12,2) · expires_date date · acct_open_date date · num_cards_issued smallint · year_pin_last_changed smallint

Không có PAN, CVV, card_bin.

### dim_merchant (nguồn silver.card.merchants)
merchant_key int PK · merchant_id int NK · merchant_city string · merchant_state string · zip string · is_online boolean · is_foreign boolean

`merchant_id` là một chuỗi cửa hàng, không phải một điểm bán: 21,6% merchant có nhiều vị trí, có merchant ở 4.403 vị trí. Các cột vị trí ở đây là **vị trí chính** (xuất hiện nhiều nhất), chỉ để tham khảo. 61% giao dịch không diễn ra ở vị trí chính và 58% khác cả bang, nên vị trí của từng giao dịch nằm ở `dim_location`.

### dim_location (vị trí giao dịch, suy ra từ silver.card.transactions)
location_key int PK · merchant_city string · merchant_state string · zip string (NK là bộ ba city, state, zip; so khớp null-safe) · is_online boolean (city = `ONLINE`) · is_foreign boolean (state không phải mã bang 2 chữ cái)

25.425 vị trí. Giao dịch online có state, zip NULL; giao dịch nước ngoài có zip NULL.

### dim_mcc (nguồn silver.card.mcc_codes)
mcc_key int PK · mcc_code int NK · description string · mcc_group string

### dim_date (sinh theo lịch, 2010-01-01 → 2019-12-31)
date_key int PK (yyyymmdd) · full_date date · day_of_week smallint (1 = thứ Hai) · day_name string (`Thứ Hai` … `Chủ Nhật`) · week_of_year smallint · month smallint · quarter smallint · year smallint · is_weekend boolean

### dim_txn_profile (junk dimension)
txn_profile_key int PK · channel string · error_combo string · has_error boolean · is_refund boolean

NK là bộ ba (channel, error_combo, is_refund). `error_combo` là các lỗi đã sắp xếp, ghép bằng `', '`, hoặc `'None'` khi không có lỗi. Số dòng tối đa là 3 kênh × 23 tổ hợp (22 tổ hợp + None) × 2 = 138. Thực tế chỉ dựng các tổ hợp có xuất hiện, cộng dòng −1, −2.

### fact_transaction (grain: 1 giao dịch, partition `months(transaction_ts)`, ghi đè partition của tháng M bằng `overwritePartitions`)

| Cột | Kiểu | Ghi chú |
|---|---|---|
| transaction_id | bigint | PK |
| date_key | int | FK dim_date |
| customer_key | int | FK dim_customer; −1 nếu client_id không tồn tại; −2 nếu khách hàng đã bị xóa theo yêu cầu |
| card_key | int | FK dim_card; −2 nếu khách hàng sở hữu thẻ đã bị xóa |
| merchant_key | int | FK dim_merchant (chuỗi cửa hàng) |
| location_key | int | FK dim_location (nơi giao dịch diễn ra) |
| mcc_key | int | FK dim_mcc; −1 nếu mcc không tồn tại |
| txn_profile_key | int | FK dim_txn_profile |
| transaction_ts | timestamp | Phục vụ hidden partitioning và Q3 |
| txn_hour | smallint | |
| customer_age_at_txn | smallint | Năm giao dịch − birth_year; NULL khi khách hàng đã bị xóa |
| amount | decimal(12,2) | |
| batch_id | string | Truy vết batch, phục vụ đối soát R11 |

Khóa không khớp nhận −1. Trên dữ liệu thật không có khóa −1 nào (R04, R06 bằng 0). Gold chỉ dựng tháng M khi không có rule nào từ nguồn đến Silver đang BLOCK trong `ops.pipeline.dq_results`.

Giao dịch của khách hàng đã bị xóa theo yêu cầu (`make erase`, mục 5) có `customer_id`, `card_id` = −2 ở Silver (`client_id`, `card_id` = `'-2'` ở Bronze và `quarantine_transactions`). Fact gán khóa −2 Deleted cho giao dịch có khóa tự nhiên −2, không gán −1, và R04 không coi −2 là lỗi tham chiếu. Nhờ vậy số dòng và tổng tiền ở mọi tầng không đổi sau khi xóa.

### Nhóm phân khúc

| Nhóm | Ngưỡng | Phân bố |
|---|---|---|
| age_band | `< 18`, `18–24`, `25–34`, `35–44`, `45–54`, `55–64`, `65+` (tuổi tại thời điểm giao dịch) | Có giao dịch ở tuổi 17 (profiling) |
| income_band | `< 30k`, `30–40k`, `40–50k`, `50–75k`, `≥ 75k` (yearly_income, USD) | 340 / 617 / 448 / 454 / 141 khách; trung vị 40.745 USD |
| credit_score_band | `Poor (< 580)`, `Fair (580–669)`, `Good (670–739)`, `Very Good (740–799)`, `Exceptional (≥ 800)` (thang FICO) | 81 / 348 / 931 / 474 / 166 khách |

Giá trị thiếu (dòng −1) có nhóm `Unknown`.

### Mart (tổng hợp sẵn cho dashboard)

`month` là ngày đầu tháng (`date`). Mart tổng hợp từ fact join dimension (star join), partition theo năm của `month` (`years(month)`, từ tuần 11; trước đó partition theo `month`). Mỗi lần dựng, job tính lại trọn các năm chứa các tháng được yêu cầu từ fact hiện có rồi ghi đè bằng điều kiện trên `month`, khớp trọn partition năm, nên năm không còn dòng nào của một mart cũng được xóa. Mỗi mart vì vậy có 10 file thay vì 118 file vài KB (lý do ở [week11.md](week11.md)).

| Mart | Grain | Cột chính | Câu hỏi |
|---|---|---|---|
| mart_monthly_kpi | month | txn_count, total_amount, avg_amount, active_customers, active_cards, refund_count, refund_amount, error_txn_count, swipe_count, chip_count, online_count | Q1, Q2 |
| mart_mcc_monthly | month × mcc_code | mcc_group, description, txn_count, total_amount, refund_count, refund_amount | Q4, Q6 |
| mart_geo_monthly | month × merchant_state × is_online × is_foreign, theo **dim_location** | txn_count, total_amount | Q5 |
| mart_error_monthly | month × error_type × channel | error_count, channel_txn_count (mẫu số để tính tỷ lệ) | Q6 |
| mart_customer_segment_monthly | month × age_band × income_band × credit_score_band | customer_count, txn_count, total_amount, avg_spend_per_customer | Q7 |
| mart_card_monthly | month × card_key | card_brand, card_type, credit_limit, txn_count, total_amount, purchase_amount (tổng giao dịch có amount > 0), utilization = purchase_amount / credit_limit (chỉ thẻ Credit có credit_limit > 0, còn lại NULL) | Q8, Q9 |

`active_customers`, `active_cards`, `customer_count` chỉ đếm khóa thật (bỏ −1, −2). R11 đối soát mỗi tháng: số dòng và tổng amount của Silver = fact = `mart_monthly_kpi`.

Giao dịch của khách hàng đã xóa nằm ở ô Deleted: `mart_card_monthly` có dòng `card_key` = −2 (`card_brand`, `card_type` = `'Deleted'`, `utilization` NULL), `mart_customer_segment_monthly` có ô `age_band` = `'Unknown'`, `income_band`, `credit_score_band` = `'Deleted'` với `customer_count` = 0. Q7 bỏ các ô này, Q8 giữ nhóm Deleted trong tổng nhưng không đếm là thẻ có giao dịch.

## 4. Ops (`ops.pipeline`, `ops.privacy`, `ops.demo`) – vận hành, chất lượng, danh mục

| Bảng | Cột | Ghi bởi |
|---|---|---|
| ops.pipeline.ingestion_log | run_id, source, batch_id, source_count, row_count, checksum, status (SUCCESS / FAILED / REMOVED), message, started_at, finished_at, source_watermark | Job Bronze (một dòng mỗi lần nạp; batch tháng có lần nạp gần nhất SUCCESS thì bỏ qua); `rebuild.py drop` ghi REMOVED khi gỡ một tháng |
| ops.pipeline.batch_publishes | run_id, batch_id, bronze_loaded_at, published_at | Task `publish_run_report`: batch nào đã đi hết tới mart, từ lần nạp Bronze nào. Ngày có lần nạp mới hơn lần công bố là ngày còn dở, đêm sau được xử lý tiếp |
| ops.pipeline.dq_results | run_id, batch_id, rule_id, severity (BLOCK / WARN / INFO), checked_count, failed_count, failed_ratio (double), status (PASS / WARN / BLOCK / INFO), details, created_at | `reconcile.py` (R10, R11), job Silver (R01–R03, I01), `rules.py` (R04–R09, R12, R14), R13. Chỉ ghi thêm: một dòng cho mỗi (lần chạy, batch, rule) |
| ops.pipeline.quarantine_transactions | Các cột của bronze.card.transactions_raw + rule_id, reason, run_id, quarantined_at; partition `_batch_id`, ghi đè phần của batch mỗi lần chạy | Job Silver |
| ops.pipeline.pipeline_runs | run_id, dag_id, batch_id, month_count, status (SUCCESS / BLOCKED / FAILED), failed_task, message, source_rows, bronze_rows, silver_rows, quarantine_rows, fact_rows, dq_pass, dq_warn, dq_block, dq_issues, started_at, finished_at, duration_seconds | Task `publish_run_report` (SUCCESS) và `on_failure_callback` (BLOCKED, FAILED) của các DAG, qua `run_report.py`. Chỉ ghi thêm |
| ops.pipeline.table_stats | run_id, measured_at, table_name, row_count, data_bytes, data_files, snapshots | `storage_report.py --record` (task `table_stats` của `dag_maintenance`): mỗi bảng một dòng mỗi lần đo |
| ops.pipeline.data_catalog | layer, table_name, column_name, pii_level (direct / indirect / none), treatment (keep / mask / tokenize / drop), note | `make catalog` (`sql/data_catalog.py`): đối chiếu [data_catalog.csv](data_catalog.csv) với cột thật của mọi bảng Silver, Gold (mọi cột phải có mặt; cột drop, tokenize không được còn trong bảng) rồi nạp qua Trino bằng user engineer, thay cả bảng trong một commit |

Ngoài `ops.pipeline` còn hai namespace:

| Bảng | Cột | Ghi bởi |
|---|---|---|
| ops.privacy.erasure_log | request_id, customer_id, card_ids (array), status (STARTED / DONE / FAILED), details (JSON: số dòng đã sửa ở từng bảng, kết quả kiểm tra), requested_at, finished_at | `erase_customer.py` (`make erase`). Chỉ vai trò engineer đọc được. `extract_jdbc.py` đọc bảng này ở mỗi lần trích xuất |
| ops.demo.* | Bản sao để demo schema evolution, partition evolution, bảo trì (`mcc_codes`, `fact_partition`, `fact_small_files`) | `make demo` (kịch bản 3, 4, 6), xóa và tạo lại mỗi lần chạy |

### Quy ước của ops.pipeline.dq_results

- `batch_id` là tháng (`2019-03`) hoặc ngày (`2019-10-15`, tháng nạp bằng `dag_daily`) với rule giao dịch, `ref_YYYYMMDD` với R09, `scan_YYYYMMDD` với R13. `rule_id` theo mục 6 Design Doc; R10 tách thành **R10.1** (số dòng nguồn = bronze) và **R10.2** (bronze = silver + quarantine). **I01** là chỉ số thông tin: merchant có nhiều vị trí.
- `severity` là mức của rule: BLOCK (R01–R03, R10, R11, R13), WARN (R04–R09, R12, R14), INFO (I01).
- `status` là kết quả của batch:
  - PASS: không có vi phạm.
  - WARN: có vi phạm nhưng batch đi tiếp. Với R01–R03, các bản ghi vi phạm đã nằm trong quarantine.
  - BLOCK: dừng DAG. Đối soát R10, R11 lệch dù chỉ một dòng; hoặc rule xét từng bản ghi (R01–R09, R14) có `failed_ratio` vượt ngưỡng (mặc định 1%, tham số `--block-ratio` hoặc biến `DQ_BLOCK_RATIO`).
  - INFO: chỉ ghi nhận, không chặn.
- R12 xét theo tháng: `checked_count` = 1, `failed_count` = 1 khi số giao dịch hoặc tổng tiền lệch quá ±3σ so với 12 tháng liền trước; chưa đủ 12 tháng thì `checked_count` = 0. R12 chỉ cảnh báo, không nâng thành BLOCK. Với batch ngày, R12 so với cùng thứ của 8 tuần liền trước.
- Tháng nạp theo ngày có thêm ba kết quả ở mức tháng: R11 (như mọi tháng); R12 của tháng, chỉ ghi khi ngày cuối tháng được xử lý; R10.1 chốt tháng, so từng ngày giữa nguồn và Bronze, `details` liệt kê ngày lệch. Q10 gộp các batch ngày theo tháng, lấy R12 ở mức tháng.
- R11 so 4 cặp mỗi tháng (số dòng, tổng amount của Silver với fact; của fact với `mart_monthly_kpi`): `checked_count` = 4, `failed_count` = số cặp lệch.
- R13 xét theo object: `checked_count` là số object đã quét trong bốn bucket, `failed_count` là số object chứa số thẻ đầy đủ, có cột `card_number` hoặc `cvv`, hoặc không đọc được. `details` chỉ ghi số thẻ đã che (6 số đầu, 4 số cuối). Kết quả có hiệu lực của R13 là lần quét gần nhất, không theo batch: khi nó là BLOCK, job Gold không dựng fact cho tới khi một lần quét sau PASS.
- `details` ghi số vi phạm theo từng điều kiện khi rule có nhiều điều kiện (VD R14: `trước tháng mở thẻ: 1; sau tháng hết hạn: 0`), lý do cách ly với R01–R03, số dòng hai vế với R10, số dòng và tổng tiền ba bảng với R11, z-score với R12.
- Kết quả có hiệu lực của một rule trong một batch là dòng mới nhất (`max_by(status, created_at)`). Task `dq_silver` của `dag_monthly` và job Gold dừng khi kết quả có hiệu lực của một rule từ nguồn đến Silver trong tháng là BLOCK (`SILVER_RULES`: mọi rule trừ R11 và I01). Vì không xét R11, một lần R11 BLOCK cũ không chặn việc chạy lại `dag_monthly` để dựng lại Gold.

### Quy ước của ops.pipeline.pipeline_runs

- Một dòng cho mỗi kết quả của một lần chạy DAG. `batch_id` là tháng (`2019-03`) với `dag_monthly`, ngày (`2019-10-15`) hoặc khoảng ngày (`2019-10-01..2019-10-31`, khi có `from_day`) với `dag_daily`, khoảng tháng (`2010-01..2018-12`) với `dag_rebuild`, NULL với DAG không xử lý giao dịch; `month_count` là số tháng, NULL với `dag_daily`. Số dòng của `dag_daily` chỉ tính các ngày đó, không gồm các ngày nạp lại.
- `status`: SUCCESS do task cuối `publish_run_report` ghi. BLOCKED khi lần chạy dừng vì chính nó ghi một rule BLOCK vào `dq_results` (`message` liệt kê rule và `details`), hoặc khi job dừng vì kết quả của dữ liệu mà không tự ghi rule, VD Gold bị chặn bởi R13 của lần quét trước, dựng lại không trùng khớp (`message` là dòng `[BLOCK] …` của job). FAILED cho mọi lỗi khác; `message` là thông báo lỗi của task. `failed_task` là task thất bại.
- Dòng SUCCESS có số dòng của các tháng ở từng tầng lúc ghi (`source_rows` lấy từ `ingestion_log`, các cột còn lại đếm trên bảng) và số rule theo kết quả mới nhất của từng (tháng, rule): `dq_pass`, `dq_warn`, `dq_block`. `dq_issues` tóm tắt các rule không PASS kèm tổng số vi phạm, VD `R07 WARN 80; R14 WARN 1`. Dòng BLOCKED, FAILED để NULL các cột này.
- `duration_seconds` = `finished_at` − `started_at`, tính từ lúc lần chạy bắt đầu đến lúc ghi dòng.
- Một `run_id` có thể có nhiều dòng (thất bại rồi chạy lại thành công); dòng mới nhất có hiệu lực.

## 5. Quyền xóa dữ liệu (`make erase CUSTOMER_ID=…`)

| Tầng | Bảng | Thao tác |
|---|---|---|
| Bronze | customers_raw, cards_raw | Xóa dòng của khách hàng và các thẻ của khách |
| Bronze, Ops | transactions_raw, quarantine_transactions | `client_id`, `card_id` → `'-2'` |
| Silver | customers, cards | Xóa dòng |
| Silver | transactions | `customer_id`, `card_id` → −2 |
| Gold | dim_customer, dim_card | Xóa dòng |
| Gold | fact_transaction | `customer_key`, `card_key` → −2, `customer_age_at_txn` → NULL |
| Gold | 6 mart | Dựng lại các năm có giao dịch của khách, rồi R11 |

Bị ngắt giữa chừng thì chạy lại cùng lệnh: `erasure_log` lưu trạng thái của yêu cầu (thẻ, khóa, tháng, bảng đã sửa, snapshot trước lúc xóa, file cũ), lần chạy sau làm tiếp cho tới DONE. Sau đó `expire_snapshots` chỉ giữ snapshot hiện tại của mọi bảng đã sửa (file dữ liệu cũ bị xóa khỏi MinIO), và `remove_orphan_files` dọn file mồ côi cũ hơn 1 ngày. Khách hàng nằm trong `ops.privacy.erasure_log` từ lúc bắt đầu xóa. Các lần trích xuất sau sẽ bỏ customers, cards của khách ngay trong câu truy vấn nguồn, và ghi giao dịch với `client_id`, `card_id` = `'-2'`.
