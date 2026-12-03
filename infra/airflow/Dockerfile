# Airflow + pyspark-client: task chạy `python job.py`, gửi kế hoạch xử lý tới spark-connect
# qua SPARK_REMOTE (infra/spark, mục 8). PYTHON_VERSION, PYSPARK_VERSION lấy từ
# x-spark-build-args trong docker-compose.yml, cùng giá trị với image Spark.
ARG PYTHON_VERSION
FROM apache/airflow:3.3.1-python${PYTHON_VERSION}

# Cài theo file constraints chính thức của Airflow, để dependency chung (pandas, pyarrow, grpcio…) giữ
# đúng bản mà image gốc đã cài, build lại lúc nào cũng ra cùng image. Bỏ dòng pyspark-client của
# constraints: phiên bản pyspark-client phải khớp cụm Spark (PYSPARK_VERSION), không theo Airflow.
ARG PYTHON_VERSION
ARG PYSPARK_VERSION
RUN curl -fsSL -o /tmp/airflow-constraints.txt \
      "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
 && grep -v -i '^pyspark' /tmp/airflow-constraints.txt > /tmp/constraints.txt \
 && pip install --no-cache-dir -c /tmp/constraints.txt \
      "apache-airflow==${AIRFLOW_VERSION}" "pyspark-client==${PYSPARK_VERSION}" \
 && rm /tmp/airflow-constraints.txt /tmp/constraints.txt
