"""Phần dùng Spark chung: session, DDL, đọc JDBC, checksum, bảng vận hành trong ops.pipeline, MERGE cho Silver."""

import os
import time
import traceback
import uuid
from datetime import datetime, timezone
from functools import reduce
from operator import and_

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import helpers as h

# Mỗi tầng là một catalog (warehouse Lakekeeper và bucket MinIO riêng), bên trong là namespace
NAMESPACES = ("bronze.card", "silver.card", "gold.card", "ops.pipeline")
LOG_TABLE = "ops.pipeline.ingestion_log"
LOG_COLS = """
    run_id STRING, source STRING, batch_id STRING,
    source_count BIGINT, row_count BIGINT, checksum STRING,
    status STRING, message STRING,
    started_at TIMESTAMP, finished_at TIMESTAMP, source_watermark STRING"""
# Các batch ngày đã đi hết pipeline tới Gold, ứng với lần nạp Bronze nào (ghi bởi publish_run_report). Ngày có lần
# nạp Bronze mới hơn lần công bố cuối là ngày còn dang dở: mọi bước sau Bronze phải xử lý nó (helpers.pending_days)
PUBLISH_TABLE = "ops.pipeline.batch_publishes"
PUBLISH_COLS = """
    run_id STRING, batch_id STRING, bronze_loaded_at TIMESTAMP, published_at TIMESTAMP"""
# Kết quả rule chất lượng dữ liệu, một dòng cho mỗi (lần chạy, batch, rule); ghi bởi spark/quality
DQ_TABLE = "ops.pipeline.dq_results"
DQ_COLS = """
    run_id STRING, batch_id STRING, rule_id STRING, severity STRING,
    checked_count BIGINT, failed_count BIGINT, failed_ratio DOUBLE, status STRING,
    details STRING, created_at TIMESTAMP"""
# Một dòng cho mỗi lần chạy DAG: publish_run_report ghi khi thành công, on_failure_callback ghi khi
# một task thất bại (spark/quality/run_report.py)
RUNS_TABLE = "ops.pipeline.pipeline_runs"
RUNS_COLS = """
    run_id STRING, dag_id STRING, batch_id STRING, month_count INT, status STRING,
    failed_task STRING, message STRING,
    source_rows BIGINT, bronze_rows BIGINT, silver_rows BIGINT, quarantine_rows BIGINT, fact_rows BIGINT,
    dq_pass INT, dq_warn INT, dq_block INT, dq_issues STRING,
    started_at TIMESTAMP, finished_at TIMESTAMP, duration_seconds DOUBLE"""
# Danh sách khách hàng đã xóa theo yêu cầu (spark/maintenance/erase_customer.py). Namespace riêng
# ops.privacy, chỉ vai trò engineer đọc được (infra/trino/rules.json). extract_jdbc đọc bảng này ở mỗi
# lần trích xuất, nên nạp lại từ nguồn không đưa khách hàng đã xóa trở lại lakehouse.
ERASURE_TABLE = "ops.privacy.erasure_log"
ERASURE_COLS = """
    request_id STRING, customer_id INT, card_ids ARRAY<INT>, status STRING, details STRING,
    requested_at TIMESTAMP, finished_at TIMESTAMP"""
# Khóa tự nhiên (customer_id, card_id) của giao dịch thuộc khách hàng đã xóa; fact dùng khóa −2 Deleted
ERASED_ID = -2
# Kích thước từng bảng sau mỗi lần bảo trì (spark/maintenance/storage_report.py --record)
STATS_TABLE = "ops.pipeline.table_stats"
STATS_COLS = """
    run_id STRING, measured_at TIMESTAMP, table_name STRING, row_count BIGINT, data_bytes BIGINT,
    data_files INT, snapshots INT"""


# Thuộc tính lưu trữ của mọi bảng. ZSTD mức 9 nhỏ hơn GZIP 4–10% và đọc nhanh hơn, ghi không chậm hơn đáng kể
# (docs/week11.md); không khai báo thì bảng tạo qua REST catalog dùng GZIP. Mỗi commit sinh một metadata.json: chỉ
# giữ 20 bản gần nhất.
STORAGE_PROPS = {
    "write.parquet.compression-codec": "zstd",
    "write.parquet.compression-level": "9",
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "20",
}
TABLE_PROPS = "TBLPROPERTIES (" + ", ".join(
    f"'{k}' = '{v}'" for k, v in {"format-version": "2", **STORAGE_PROPS}.items()) + ")"


def ensure_ops_table(spark, table, cols):
    """Tạo bảng nếu chưa có; bảng cũ thiếu cột mới ở cuối thì thêm cột (schema evolution, không ghi lại dữ liệu)."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({cols}) USING iceberg {TABLE_PROPS}")
    have = set(spark.table(table).columns)
    missing = [c.strip() for c in cols.split(",") if c.split()[0] not in have]
    if missing:
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({', '.join(missing)})")


def get_spark(app):
    spark = SparkSession.builder.appName(app).getOrCreate()
    for ns in NAMESPACES:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
    for table, cols in ((LOG_TABLE, LOG_COLS), (DQ_TABLE, DQ_COLS), (PUBLISH_TABLE, PUBLISH_COLS)):
        ensure_ops_table(spark, table, cols)
    return spark


def erased_customers(spark):
    """(customer_id, card_id) của mọi khách hàng đã có yêu cầu xóa (kể cả yêu cầu đang chạy dở);
    bảng chưa có thì là hai tập rỗng."""
    if not spark.catalog.tableExists(ERASURE_TABLE):
        return set(), set()
    rows = spark.table(ERASURE_TABLE).select("customer_id", "card_ids").collect()
    return {r.customer_id for r in rows}, {c for r in rows for c in (r.card_ids or [])}


def anonymize(df, customer_col, card_col, customer_ids, card_ids, value):
    """Giao dịch của khách hàng đã xóa: customer_col, card_col → value (−2 hoặc '-2' ở Bronze) khi
    khách hàng hoặc thẻ nằm trong danh sách xóa. Số dòng giữ nguyên."""
    if not customer_ids and not card_ids:
        return df
    cast = df.schema[customer_col].dataType.simpleString()
    hit = (F.col(customer_col).isin([str(i) if cast == "string" else i for i in customer_ids])
           | F.col(card_col).isin([str(i) if cast == "string" else i for i in card_ids]))
    return (df.withColumn(customer_col, F.when(hit, F.lit(value)).otherwise(F.col(customer_col)))
              .withColumn(card_col, F.when(hit, F.lit(value)).otherwise(F.col(card_col))))


def not_in_sql(col, ids):
    """Điều kiện SQL nguồn loại các id (số nguyên) đã xóa; danh sách rỗng → ''."""
    return f"{col} NOT IN ({', '.join(str(int(i)) for i in sorted(ids))})" if ids else ""


CATALOGS = ("bronze", "silver", "gold", "ops")


def all_tables(spark):
    """Tên đầy đủ của mọi bảng Iceberg trong bốn tầng, theo thứ tự tầng, ở mọi namespace đang có (gồm cả
    ops.privacy, ops.demo, không chỉ NAMESPACES): bảo trì và thống kê dung lượng phải phủ mọi bảng có
    file trong bucket. Bỏ view tạm của session (SHOW TABLES liệt kê cả chúng)."""
    out = []
    for catalog in CATALOGS:
        for ns in sorted(r[0] for r in spark.sql(f"SHOW NAMESPACES IN {catalog}").collect()):
            out += [f"{catalog}.{ns}.{r.tableName}"
                    for r in spark.sql(f"SHOW TABLES IN {catalog}.{ns}").collect() if not r.isTemporary]
    return out


def ensure_bronze_table(spark, table, cols, partition=None, extra_ddl=None):
    """Bảng Bronze: mọi cột nghiệp vụ là STRING, thêm 3 cột metadata (và extra_ddl nếu có,
    VD bảng cách ly giữ nguyên dòng Bronze kèm lý do).

    Chỉ CREATE IF NOT EXISTS: không dùng REPLACE chỉ có DDL vì với Lakekeeper
    nó không xóa dữ liệu cũ (docs/week2.md).
    """
    body = ",\n            ".join(f"`{c}` STRING" for c in cols)
    extra = f",\n            {extra_ddl}" if extra_ddl else ""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            {body},
            _ingested_at TIMESTAMP, _source STRING, _batch_id STRING{extra}
        ) USING iceberg
        {f"PARTITIONED BY ({partition})" if partition else ""}
        {TABLE_PROPS}
    """)


def ensure_silver_table(spark, table, cols_ddl, partition=None):
    """Bảng Silver: các cột nghiệp vụ đã ép kiểu, thêm _batch_id và _updated_at (data_model.md mục 2)."""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            {cols_ddl},
            _batch_id STRING, _updated_at TIMESTAMP
        ) USING iceberg
        {f"PARTITIONED BY ({partition})" if partition else ""}
        {TABLE_PROPS}
    """)


def with_metadata(df, source, batch_id):
    return (df.withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_source", F.lit(source))
              .withColumn("_batch_id", F.lit(batch_id)))


def read_jdbc(spark, sql):
    """Đọc core_card qua JDBC; thông tin kết nối lấy từ biến môi trường của container. sql là một câu truy vấn, hoặc
    danh sách câu truy vấn cùng cột: mỗi câu là một task có kết nối riêng, Spark chạy cùng lúc theo số nhân có."""
    if not isinstance(sql, str):
        return reduce(DataFrame.unionAll, [read_jdbc(spark, q) for q in sql])
    return (spark.read.format("jdbc")
            .option("url", os.environ["SOURCE_JDBC_URL"])
            .option("user", os.environ["SOURCE_DB_USER"])
            .option("password", os.environ["SOURCE_DB_PASSWORD"])
            .option("driver", "org.postgresql.Driver")
            .option("query", sql)
            .option("fetchsize", 10000)
            .load())


def count_jdbc(spark, table, where=""):
    sql = f"SELECT count(*) AS n FROM {table}" + (f" WHERE {where}" if where else "")
    return int(read_jdbc(spark, sql).first()["n"])


def _checksum_aggs(cols):
    return F.count(F.lit(1)).alias("n"), F.sum(F.xxhash64(*cols).cast("decimal(38,0)")).alias("s")


def checksum(df, cols):
    """Tổng xxhash64 các cột nghiệp vụ: không phụ thuộc thứ tự dòng, dùng để so hai lần nạp."""
    row = df.agg(*_checksum_aggs(cols)).first()
    return int(row["n"]), str(row["s"] or 0)


def checksum_by(df, key, cols):
    """{giá trị của key: (số dòng, checksum)} trong một lượt quét (xem checksum)."""
    return {r[key]: (int(r["n"]), str(r["s"] or 0)) for r in df.groupBy(key).agg(*_checksum_aggs(cols)).collect()}


def overwrite_table(spark, df, table, cols):
    """Ghi đè toàn bảng (bảng tham chiếu), trả về (row_count, checksum) đọc lại sau khi ghi."""
    df.writeTo(table).overwrite(F.lit(True))
    return checksum(spark.table(table), cols)


def run_id():
    # BashOperator của Airflow đặt sẵn biến này; chạy tay thì sinh theo thời gian
    return os.environ.get("AIRFLOW_CTX_DAG_RUN_ID") or f"manual__{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"


def _states(spark, source):
    """(helpers.latest_states của nguồn, {batch_id: lần nạp Bronze đã công bố}). Đọc hết dòng của hai bảng nhỏ bằng
    một lượt quét rồi tính ở driver: mỗi job đều cần, mà GROUP BY trên cụm tốn 1–2 giây một truy vấn. Thời điểm là số
    micro giây để không lệch múi giờ khi ghi lại."""
    rows = spark.sql(f"""
        SELECT true AS is_log, batch_id, status, source_watermark, unix_micros(finished_at) AS at
        FROM {LOG_TABLE} WHERE source = '{source}'
        UNION ALL SELECT false, batch_id, NULL, NULL, unix_micros(bronze_loaded_at) FROM {PUBLISH_TABLE}
    """).collect()
    published = {}
    for r in rows:
        if not r.is_log:
            published[r.batch_id] = max(r.at, published.get(r.batch_id, 0))
    return h.latest_states((r.batch_id, r.status, r.source_watermark, r.at) for r in rows if r.is_log), published


def latest_status(spark, source):
    """{batch_id: trạng thái lần nạp gần nhất} của một nguồn trong ops.pipeline.ingestion_log."""
    return {b: status for b, (status, _, _) in _states(spark, source)[0].items()}


def batch_states(spark, source):
    """{batch_id: (trạng thái, watermark)} của lần nạp gần nhất (xem helpers.changed_batches)."""
    return {b: (status, mark) for b, (status, mark, _) in _states(spark, source)[0].items()}


def mark_published(spark, rid):
    """Ghi nhận mọi ngày còn dang dở là đã đi hết pipeline, ứng với đúng lần nạp Bronze hiện tại của chúng. Gọi ở cuối
    dag_daily: các bước trước đã xử lý đúng tập ngày này (targets), và DAG chỉ chạy một lần tại một thời điểm."""
    pending = h.pending_days(*_states(spark, h.SRC_TXN))
    rows = [f"('{rid}', '{b}', timestamp_micros({at}), current_timestamp())" for b, at in sorted(pending.items())]
    if rows:
        spark.sql(f"INSERT INTO {PUBLISH_TABLE} VALUES {', '.join(rows)}")


def targets(spark, args):
    """(batch giao dịch thật mà job phải xử lý, latest_status) từ tham số dòng lệnh (helpers.add_batch_args): --day D →
    cửa sổ ngày (helpers.day_window) cùng mọi ngày còn dang dở (helpers.pending_days); --month, --from/--to → tháng,
    hoặc các ngày của tháng nếu tháng được nạp theo ngày."""
    states, published = _states(spark, h.SRC_TXN)
    statuses = {b: status for b, (status, _, _) in states.items()}
    if args.day:
        batches = sorted({*h.day_window(args.day, args.lookback, statuses, args.from_day), *h.pending_days(states, published)})
    else:
        batches = h.expand_months(h.resolve_months(args), statuses)
    return batches, statuses


def target_batches(spark, args):
    return targets(spark, args)[0]


def loaded_batches(spark, source):
    """Các batch của nguồn có lần nạp gần nhất thành công."""
    return {b for b, st in latest_status(spark, source).items() if st == "SUCCESS"}


def require_bronze(spark, source, batch_id=None, statuses=None):
    """Silver chỉ đọc Bronze đã nạp thành công. Không truyền batch_id thì xét lần nạp gần
    nhất của nguồn (bảng tham chiếu ghi đè toàn bảng). statuses là kết quả latest_status đã
    đọc sẵn (khi kiểm tra nhiều tháng). Trả về batch_id đã kiểm tra."""
    if batch_id is None:
        row = spark.sql(f"""
            SELECT max_by(batch_id, finished_at) AS batch_id, max_by(status, finished_at) AS status
            FROM {LOG_TABLE} WHERE source = '{source}'
        """).first()
        batch_id, status = row.batch_id, row.status
    else:
        status = (latest_status(spark, source) if statuses is None else statuses).get(batch_id)
    if status != "SUCCESS":
        raise RuntimeError(f"Bronze {source} {batch_id or ''}: lần nạp gần nhất là {status or 'chưa nạp'}, "
                           "không dựng Silver")
    return batch_id


def merge_changes(spark, src, table, key, cols, scope=None, keys=None, unique=False):
    """Đồng bộ bảng Silver với src bằng MERGE INTO, chỉ ghi các dòng thực sự thay đổi.

    src có cột key, cols và _batch_id. scope là điều kiện SQL trên bảng đích, viết với tiền tố
    {t} trước tên cột (VD "{t}transaction_ts >= …"), để giới hạn phạm vi đồng bộ và để Iceberg
    chỉ quét các partition liên quan; None là cả bảng. keys (DataFrame một cột key, không trùng) giới hạn phạm vi theo
    khóa: src chỉ gồm các khóa này, dòng có khóa khác được giữ nguyên. Trong phạm vi đó, sau khi chạy bảng đích
    trùng src: dòng mới → INSERT, dòng khác → UPDATE, dòng không còn trong src → DELETE.

    unique: nơi gọi đã bảo đảm key không NULL, không trùng (Silver giao dịch: rule R01), nên không kiểm tra lại.

    Phần chênh lệch được tính trước (full outer join src với dữ liệu hiện có), nên chạy lại khi
    không có gì thay đổi thì không ghi gì, không tạo snapshot. Phạm vi đích còn trống (nạp lần đầu) thì ghi thêm
    thẳng. Trả về {"I": n, "U": n, "D": n}.
    """
    if unique:
        n = None
    else:
        src = src.persist()   # src thường là phép tính nặng (VD merchants): chỉ tính một lần
        n, n_key, n_distinct = src.agg(F.count(F.lit(1)), F.count(key), F.countDistinct(key)).first()
        if not n == n_key == n_distinct:
            src.unpersist()
            raise ValueError(f"{table}: src có {n - n_key} dòng {key} NULL, {n_key - n_distinct} dòng trùng {key}")
    cur = spark.table(table)
    if scope:
        cur = cur.where(scope.format(t=""))
    if keys is not None:
        cur = cur.join(F.broadcast(keys), key, "left_semi")
    all_cols = [key, *cols, "_batch_id", "_updated_at"]
    if not cur.limit(1).count():
        n = src.count() if n is None else n
        if n:
            src.withColumn("_updated_at", F.current_timestamp()).select(*all_cols).writeTo(table).append()
        src.unpersist()
        return {"I": n, "U": 0, "D": 0}
    s, c = src.alias("s"), cur.select(key, *cols).alias("c")
    same = reduce(and_, [F.col(f"s.{x}").eqNullSafe(F.col(f"c.{x}")) for x in cols])
    op = (F.when(F.col(f"c.{key}").isNull(), "I")
           .when(F.col(f"s.{key}").isNull(), "D")
           .when(~same, "U"))
    diff = (s.join(c, F.col(f"s.{key}") == F.col(f"c.{key}"), "full_outer")
             .select(F.coalesce(F.col(f"s.{key}"), F.col(f"c.{key}")).alias(key),
                     *[F.col(f"s.{x}").alias(x) for x in cols + ["_batch_id"]],
                     op.alias("_op"))
             .where(F.col("_op").isNotNull())
             .withColumn("_updated_at", F.current_timestamp())
             .persist())
    counts = {"I": 0, "U": 0, "D": 0}
    counts.update({r["_op"]: r["count"] for r in diff.groupBy("_op").count().collect()})
    if counts["I"] and not counts["U"] and not counts["D"]:
        # Chỉ có dòng mới (trường hợp của mọi đêm bình thường): ghi thêm, không phải join với bảng đích lần nữa
        diff.select(*all_cols).writeTo(table).append()
    elif any(counts.values()):
        view = f"_changes_{uuid.uuid4().hex}"       # tên riêng: vài MERGE có thể chạy cùng lúc trong một session
        diff.createOrReplaceTempView(view)
        on = f"t.{key} = s.{key}" + (f" AND {scope.format(t='t.')}" if scope else "")
        spark.sql(f"""
            MERGE INTO {table} t USING {view} s
            ON {on}
            WHEN MATCHED AND s._op = 'D' THEN DELETE
            WHEN MATCHED AND s._op = 'U' THEN
                UPDATE SET {", ".join(f"{x} = s.{x}" for x in all_cols[1:])}
            WHEN NOT MATCHED AND s._op = 'I' THEN
                INSERT ({", ".join(all_cols)}) VALUES ({", ".join(f"s.{x}" for x in all_cols)})
        """)
        spark.catalog.dropTempView(view)
    diff.unpersist()
    src.unpersist()
    return counts


def log_removed(spark, rid, batch_ids, message):
    """Ghi REMOVED vào ingestion_log cho các batch giao dịch đã bị gỡ khỏi lakehouse (rebuild.py drop), để
    lần nạp sau không coi chúng là đã nạp."""
    now = datetime.now(timezone.utc)
    rows = [(rid, h.SRC_TXN, b, None, None, None, h.REMOVED, message, now, now, None) for b in batch_ids]
    spark.createDataFrame(rows, LOG_COLS).writeTo(LOG_TABLE).append()


def run_batches(spark, rid, source, batch_ids, load, done=frozenset(), force=False):
    """Nạp một nhóm batch trong một lượt, ghi ops.pipeline.ingestion_log một dòng cho mỗi batch.

    load(các batch phải nạp) ghi dữ liệu và trả về {batch: (source_count, row_count, checksum[, watermark])}; batch
    không có trong kết quả là batch nguồn không có dòng nào. Batch đã SUCCESS thì bỏ qua, trừ khi force. Batch lệch
    số dòng nguồn/Bronze (R10) hoặc không có dữ liệu thì chỉ batch đó là FAILED, các batch khác của nhóm vẫn
    SUCCESS, rồi báo lỗi. load() lỗi thì cả nhóm FAILED. Trả về số batch đã nạp.
    """
    todo = [b for b in batch_ids if force or b not in done]
    for b in batch_ids:
        if b not in todo:
            print(f"[skip] {source} {b}: đã nạp thành công (dùng --force để nạp lại)")
    if not todo:
        return 0
    started, t0 = datetime.now(timezone.utc), time.time()
    found, blocked, empty = {}, [], []
    # Giá trị khi bị ngắt giữa chừng (Ctrl+C: KeyboardInterrupt không phải Exception), để finally vẫn ghi log
    error = "bị ngắt trước khi nạp xong"
    try:
        found = load(todo)
        error = None
    except Exception as e:
        error = "".join(traceback.format_exception_only(e)).strip()[:1000]
        raise
    finally:
        finished, rows = datetime.now(timezone.utc), []
        for b in todo:
            src_n, row_n, cks, *rest = found.get(b, (None, None, None))
            msg = error
            if error is None and b not in found:
                msg = f"nguồn không có dữ liệu của {source} {b}"
                empty.append(msg)
            elif error is None and src_n != row_n:
                msg = f"R10 {source} {b}: nguồn {src_n} dòng, Bronze {row_n} dòng"
                blocked.append(msg)
            status = "FAILED" if msg else "SUCCESS"
            rows.append((rid, source, b, src_n, row_n, cks, status, msg, started, finished, rest[0] if rest else None))
            print(f"[{status.lower()}] {source} {b}: nguồn {src_n}, bronze {row_n}, checksum {cks}")
        spark.createDataFrame(rows, LOG_COLS).coalesce(1).writeTo(LOG_TABLE).append()
        print(f"[bronze] {source} {h.batch_label(todo)}: {len(todo)} batch, {time.time() - t0:.1f}s")
    if blocked:
        raise h.Blocked(f"[BLOCK] {'; '.join(blocked)}")
    if empty:
        raise RuntimeError("; ".join(empty))
    return len(todo)


def run_batch(spark, rid, source, batch_id, load, done=frozenset(), force=False):
    """run_batches cho một batch: load() trả về (source_count, row_count, checksum[, watermark]).
    Trả về True nếu đã nạp, False nếu bỏ qua."""
    return bool(run_batches(spark, rid, source, [batch_id], lambda _: {batch_id: load()}, done, force))
