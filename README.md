# Real-time CDC Data Lakehouse Pipeline: PostgreSQL & MongoDB -> Kafka -> Delta Lake -> ClickHouse

Dự án này xây dựng một hệ thống tích hợp dữ liệu quy mô lớn kết hợp giữa xử lý thời gian thực (**Streaming CDC**) và theo lô (**Batch Ingestion**) theo kiến trúc **Data Lakehouse (Medallion)** hiện đại. 

Hệ thống sử dụng các công nghệ tiên tiến như **Avro Serialization**, **Confluent Schema Registry** để quản lý cấu trúc dữ liệu, **Delta Lake** cho tầng lưu trữ bất biến hỗ trợ ACID, và **ClickHouse** làm tầng phục vụ phân tích (Serving Layer) tối ưu thông qua động cơ `DeltaLake` engine.

---

## 🏗️ Kiến trúc Hệ thống (Data Pipeline Architecture)

```text
                               ┌───────────────────┐
                               │  Live Simulator   │
                               └─────────┬─────────┘
                                         │ (Ghi Real-time)
                                         ▼
    ┌───────────────────────┐          ┌───────────────────────┐
    │ PostgreSQL (Relational)│          │    MongoDB (NoSQL)    │
    └───────────┬───────────┘          └───────────┬───────────┘
                │ (Logical Replication)            │ (Replica Set Oplog)
                ▼                                  ▼
       ┌─────────────────┐                ┌─────────────────┐
       │ Debezium Source │                │ Debezium Source │
       └────────┬────────┘                └────────┬────────┘
                │                                  │
                └───────────────┬──────────────────┘
                                │ (Avro + Schema Registry)
                                ▼
       ┌─────────────────────────────────────────────────────┐
       │             Apache Kafka Message Broker             │
       └────────────────────────┬────────────────────────────┘
         (Streaming Path)       │
         ┌──────────────────────┴──────────────────────┐
         ▼ (spark.readStream)                          ▼ (S3 Sink Connector)
  ┌──────────────┐                              ┌──────────────┐
  │ Spark Stream │                              │ S3 Cold Sink │
  └──────┬───────┘                              └──────┬───────┘
         │                                             │ (Ghi Parquet)
         │ (Ghi Delta)                                 ▼
         │                              ┌──────────────────────────────┐
         │                              │ MinIO Bronze (Raw Archive)   │
         │                              │ - topics/ (CDC Parquet)      │
         │                              │ - batch/ (load_date Parquet) │

         │                              └──────────────────────────────┘
         ▼
  ┌────────────────────────────────────────────────────────────┐
  │              MinIO Silver Delta Tables (ACID)              │
  │  - silver/delta/ (Dữ liệu đã chuẩn hóa, khử trùng, Upsert) │
  └─────────────────────────────┬──────────────────────────────┘
                                │
                 ┌──────────────┴──────────────┐
                 │ (External DeltaLake Engine) │ (Đọc đầu vào)
                 ▼                             ▼
  ┌──────────────────────────────┐      ┌──────────────┐
  │   ClickHouse Silver Tables   │      │ Spark Batch  │
  │ (Query trực tiếp từ MinIO)   │      │ (Gold Job)   │
  └──────────────────────────────┘      └──────┬───────┘
                                               │ (Ghi JDBC)
                                               ▼
  ┌────────────────────────────────────────────────────────────┐
  │                 ClickHouse Serving Database                │
  │   - analytics.gold_fraud_analysis (MergeTree)              │
  │   - analytics.gold_user_behavior_summary (MergeTree)       │
  └────────────────────────────────────────────────────────────┘
```

---

## 📁 Cấu trúc Thư mục Dự án

```text
├── data/                           # Thư mục chứa các tệp CSV gốc (Không đẩy lên Git)
├── dags/                           # Airflow DAGs điều phối hệ thống
│   ├── generate_data_dag.py        # DAG giả lập sinh dữ liệu live (chạy mỗi 5 phút)
│   ├── batch_ingestion_dag.py      # DAG chạy Batch Ingestion PostgreSQL/MongoDB -> MinIO
│   ├── spark_orchestration_dag.py  # DAG submit các PySpark Jobs (chạy mỗi 30 phút)
│   └── delta_maintenance_dag.py    # DAG bảo trì Delta Lake (chạy 00:00 hàng ngày)
├── spark_apps/                     # Scripts xử lý dữ liệu PySpark
│   ├── batch_ingest_postgres.py    # Batch Ingest Postgres -> MinIO Bronze (partition theo load_date)
│   ├── batch_ingest_mongodb.py     # Batch Ingest MongoDB -> MinIO Bronze (partition theo load_date)
│   ├── transform_silver.py         # Batch Transform: Bronze (MinIO) -> Delta Lake (Silver)
│   ├── stream_transform_silver.py  # Stream Transform: Kafka (CDC Avro) -> Delta Lake (Silver)
│   ├── transform_gold.py           # Gold Transform: Delta Lake (Silver) -> ClickHouse Gold (JDBC)
│   └── delta_maintenance.py        # Script chạy OPTIMIZE & VACUUM cho 8 bảng Delta
├── scripts/                        # Các helper scripts phục vụ vận hành
│   ├── init_clickhouse.py          # Khởi tạo DB analytics với DeltaLake Engine cho Silver tables
│   ├── generate_live_data.py       # Script chạy tay giả lập giao dịch từ host
│   ├── register_connectors.py      # Tự động đăng ký Debezium và S3 Sink với Kafka Connect
│   ├── import_users.py             # Nạp khách hàng ban đầu từ CSV vào database
│   ├── import_cards.py             # Nạp thẻ ngân hàng ban đầu
│   └── import_transactions.py      # Nạp giao dịch lịch sử ban đầu
├── infrastructure/                 # Hạ tầng Docker stack
│   ├── docker-compose.yml          # Định nghĩa toàn bộ 10 dịch vụ trong stack
│   ├── connect/                    # Dockerfile cho Kafka Connect (tải plugins)
│   └── connectors/                 # Cấu hình JSON đăng ký Kafka Connectors (Avro + S3 Parquet)
├── init_db.py                      # Khởi tạo Postgres tables và Mongo collections trống
├── requirements.txt                # Thư viện Python chạy tại máy Host
└── README.md                       # Tài liệu hướng dẫn sử dụng
```

---

## 🛠️ Chi tiết các Dịch vụ Hạ tầng (Docker Services)

Hệ thống chạy trên Docker với 11 dịch vụ liên kết chặt chẽ:
1. **`postgres` (cổng 5434):** Cơ sở dữ liệu nghiệp vụ chính (`banking_core`), bật logical replication.
2. **`mongo` (cổng 27017):** Kho lưu trữ phi cấu trúc (`banking_events`), bật Replica Set (`rs0`) để phục vụ CDC.
3. **`kafka` (cổng 9092):** Message queue trung chuyển dữ liệu dạng sự kiện (Event Streaming).
4. **`schema-registry` (cổng 8081):** Quản lý Schema Evolution và mã hóa/giải mã Avro.
5. **`connect` (cổng 8083):** Kafka Connect tích hợp Debezium Postgres/Mongo Source và S3 Sink.
6. **`minio` (cổng 9005 API / 9001 Web UI):** Hồ lưu trữ đối tượng chứa dữ liệu Bronze thô và Silver Delta Tables.
7. **`clickhouse` (cổng 8123 HTTP / 9000 TCP):** Data Warehouse phục vụ truy vấn phân tích tốc độ cao.
8. **`spark` (Local Mode):** Động cơ tính toán phân tán chạy các biến đổi PySpark.
9. **`spark-streaming`:** Container chạy Spark Structured Streaming consume liên tục từ Kafka Broker.
10. **`airflow-webserver` & `airflow-scheduler` (cổng 8080):** Bộ điều phối và giám sát toàn bộ pipeline.

---

## ⚡ Thiết kế Bảng ClickHouse (DeltaLake Engine & MergeTree)

*   **Tầng Silver (External Delta Tables):** Được cấu hình trỏ trực tiếp đến đường dẫn Delta Table trên MinIO bằng động cơ **`DeltaLake` Engine**, ClickHouse đóng vai trò là View Engine phục vụ truy vấn trực tiếp không cần lưu dữ liệu vật lý trùng lặp và loại bỏ hoàn toàn bottleneck ghi JDBC của Spark:
    *   `silver_postgres_customers`
    *   `silver_postgres_cards`
    *   `silver_postgres_transactions`
    *   `silver_mongo_login_events` / `silver_mongo_device_events`
    *   `silver_mongo_fraud_events`
    *   `silver_mongo_notification_logs`
*   **Tầng Gold (Serving Layer):** Cấu hình vật lý tối ưu bằng **`MergeTree` Engine** kèm theo các khóa chỉ mục sắp xếp (`ORDER BY`) và tính năng nullable key để đạt tốc độ truy vấn phân tích tối đa:
    *   `gold_fraud_analysis`: `ORDER BY (customer_id, transaction_date)`
    *   `gold_user_behavior_summary`: `ORDER BY customer_id`

---

## ⚡ Giải pháp Tối ưu hóa Delta Lake (Small Files Mitigation)

Để khắc phục hiện tượng **"Small Files Problem"** (phát sinh từ cơ chế micro-batch của Spark Streaming ghi file parquet nhỏ liên tục gây quá tải Metadata log và nghẽn I/O khi đọc), hệ thống áp dụng:
1. **Trigger Time (5 phút):** Cấu hình `processingTime='5 minutes'` trong `stream_transform_silver.py` để tích lũy dữ liệu trên RAM trước khi ghi xuống Delta.
2. **Auto-Compaction & Optimize Write:** Bật các cấu hình tự động tối ưu hóa trong Spark Session của luồng Streaming.
3. **Bảo trì Định kỳ (Daily Optimize & Vacuum):** Lập lịch qua Airflow DAG `delta_lake_maintenance` gọi Spark Job chạy `OPTIMIZE` (gộp file thành 1GB) và `VACUUM RETAIN 168 HOURS` (xóa file rác cũ quá 7 ngày).

---

