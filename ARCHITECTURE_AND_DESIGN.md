# TÀI LIỆU PHÂN TÍCH KIẾN TRÚC & LỰA CHỌN CÔNG NGHỆ DỰ ÁN
## Real-Time & Batch Hybrid Data Lakehouse Pipeline

Tài liệu này phân tích chi tiết về kiến trúc hệ thống, lý do cần thiết, các luồng dữ liệu và lý do lựa chọn các công nghệ cụ thể trong dự án tích hợp dữ liệu từ **PostgreSQL + MongoDB** qua **Debezium, Kafka, MinIO, Spark** đến **ClickHouse**.

---

## 1. Sơ đồ Luồng Dữ liệu Chi tiết (Detailed Data Flow Diagram)

Hệ thống được thiết kế tích hợp chặt chẽ giữa hai luồng xử lý dữ liệu: **Real-time (Streaming)** qua CDC và **Batch (Theo lô)** qua JDBC/Mongo Connector, tổ chức dữ liệu theo kiến trúc **Medallion (Bronze -> Silver -> Gold)**.

### 1.1. Sơ đồ kiến trúc Mermaid

```mermaid
flowchart TD
    subgraph Sources ["1. TẦNG NGUỒN (OPERATIONAL DATABASES)"]
        PG[(PostgreSQL\n- banking_core\n- WAL: logical)]
        MG[(MongoDB\n- banking_events\n- replica set: rs0)]
    end

    subgraph Streaming_Ingest ["2. NẠP DỮ LIỆU CDC & COLD STORAGE"]
        DebeziumPG[Debezium Postgres Connector\n- SMT: ExtractNewRecordState]
        DebeziumMG[Debezium MongoDB Connector\n- SMT: ExtractNewDocumentState]
        SR[Confluent Schema Registry\n- Port 8081]
        Kafka{Apache Kafka Broker\n- Port 9092\n- Avro Serialized}
        S3Sink[Confluent S3 Sink Connector]
        
        PG -->|Logical WAL Log| DebeziumPG
        MG -->|Replica Oplog Change| DebeziumMG
        DebeziumPG <-->|Đăng ký/Xác thực Schema| SR
        DebeziumMG <-->|Đăng ký/Xác thực Schema| SR
        DebeziumPG -->|Đẩy Avro Messages| Kafka
        DebeziumMG -->|Đẩy Avro Messages| Kafka
        
        %% Nhánh Cold Storage độc lập để lưu trữ Raw Archive
        Kafka -->|Lưu trữ thô/Backup| S3Sink
    end

    subgraph Batch_Ingest ["3. NẠP BATCH (BATCH INGESTION)"]
        Airflow[Apache Airflow Scheduler\n- Port 8080]
        SparkBatch[PySpark Ingestion Jobs\n- batch_ingest_postgres.py\n- batch_ingest_mongodb.py]
        
        Airflow -->|Trigger hàng ngày| SparkBatch
        PG -->|Đọc JDBC Driver\n- port 5432| SparkBatch
        MG -->|Đọc Mongo Spark Connector\n- port 27017| SparkBatch
    end

    subgraph Storage_Bronze_Silver ["4. TẦNG LƯU TRỮ VÀ XỬ LÝ (MINIO DATA LAKEHOUSE)"]
        MinIO[(MinIO Object Storage\n- Bucket: banking-lakehouse\n- Port 9005)]
        
        %% Bronze Layer
        subgraph Bronze_Layer ["Bronze Layer (Raw Archive)"]
            SparkBatch -->|Ghi đè file Parquet\n- batch/| MinIO
        end
        
        %% Silver Delta Tables
        subgraph Silver_Delta ["Silver Layer (Delta Tables)"]
            Delta[(MinIO Silver Delta Tables\n- silver/delta/)]
        end
    end

    subgraph Processing_Layer ["5. TẦNG TÍNH TOÁN SPARK (PROCESSING ENGINE)"]
        SparkStream[Spark Structured Streaming\n- stream_transform_silver.py\n- Chạy liên tục]
        SparkBatchTrans[Spark Batch Transformations\n- transform_silver.py\n- transform_gold.py]
        
        %% Spark Streaming consume TRỰC TIẾP từ Kafka
        Kafka -->|Đọc Stream trực tiếp\n- spark.readStream.format kafka| SparkStream
        
        %% Spark Batch đọc từ Bronze thô
        MinIO -->|Đọc Batch Parquet| SparkBatchTrans
        
        %% Spark Stream & Batch chỉ ghi xuống Silver Delta (Không ghi ClickHouse JDBC để tránh bottleneck)
        SparkStream -->|Ghi Delta format| Delta
        SparkBatchTrans -->|Ghi Delta format| Delta
        
        %% Tầng Gold (transform_gold.py) đọc dữ liệu nguồn từ Silver Delta
        Delta -->|Đọc Silver Delta làm đầu vào| SparkBatchTrans
    end

    subgraph Serving_Layer ["6. TẦNG PHỤC VỤ TRUY VẤN (SERVING - CLICKHOUSE)"]
        CH[(ClickHouse Server\n- Port 8123/9000)]
        
        %% ClickHouse trỏ trực tiếp Delta Lake qua DeltaLake Table Engine
        Delta -.->|Đọc trực tiếp qua\nDeltaLake Table Engine| CH
        
        %% Spark chỉ ghi JDBC cho tầng Gold kết quả phục vụ BI
        SparkBatchTrans -->|Ghi qua ClickHouse JDBC\n- Gold Tables| CH
    end

    classDef pgStyle fill:#336791,stroke:#fff,stroke-width:2px,color:#fff;
    classDef mgStyle fill:#4db33d,stroke:#fff,stroke-width:2px,color:#fff;
    classDef kafkaStyle fill:#000,stroke:#fff,stroke-width:2px,color:#fff;
    classDef sparkStyle fill:#e25a2a,stroke:#fff,stroke-width:2px,color:#fff;
    classDef chStyle fill:#fc0,stroke:#111,stroke-width:2px,color:#111;
    classDef minioStyle fill:#c7254e,stroke:#fff,stroke-width:2px,color:#fff;
    
    class PG pgStyle;
    class MG mgStyle;
    class Kafka kafkaStyle;
    class SparkBatch,SparkStream,SparkBatchTrans sparkStyle;
    class CH chStyle;
    class MinIO Delta minioStyle;
```

---

### 1.2. Đặc tả chi tiết từng bước chuyển dịch dữ liệu

#### **A. Luồng Streaming CDC (Đường dẫn Real-time)**
1.  **Sự kiện nguồn:** Người dùng thực hiện một hành động (ví dụ: thực hiện giao dịch ghi vào PostgreSQL, hoặc một thiết bị gửi log đăng nhập ghi vào MongoDB).
2.  **Bắt sự kiện (CDC):**
    *   **PostgreSQL:** Debezium Postgres Source Connector đọc tập tin ghi chép WAL (`wal_level=logical`) qua plugin `pgoutput`. Sử dụng Single Message Transform (SMT) `ExtractNewRecordState` để bóc tách trạng thái dòng mới chèn/cập nhật.
    *   **MongoDB:** Debezium MongoDB Source Connector bắt stream thay đổi từ Oplog của replica set `rs0` qua SMT `ExtractNewDocumentState`.
3.  **Đăng ký Schema:** Cả hai Connectors gửi cấu hình Schema của dòng dữ liệu đến **Confluent Schema Registry** (port `8081`) để lấy mã Schema ID.
4.  **Truyền tải (Kafka):** Dữ liệu được mã hóa ở dạng **Avro nhị phân** siêu nén và gửi vào các topic tương ứng trong Kafka (ví dụ: `postgres.public.transactions`).
5.  **Ghi lưu trữ thô (Cold Storage):** **Confluent S3 Sink Connector** liên tục tiêu thụ dữ liệu từ các topics của Kafka, giải mã cấu trúc dữ liệu qua Schema Registry, sau đó lưu trữ xuống **MinIO Object Storage** dưới dạng các tệp **Parquet** nén theo cột tại đường dẫn `s3a://banking-lakehouse/topics/`. Đây đóng vai trò là kho **Raw Archive (Backup/Cold Storage)** để phục vụ kiểm toán hoặc replay khi cần thiết.
6.  **Xử lý thời gian thực (Spark Streaming):** Container `banking-spark-streaming` chạy ứng dụng Spark Structured Streaming (`stream_transform_silver.py`) **consume trực tiếp từ Kafka Broker** thông qua giao thức Kafka (`spark.readStream.format("kafka")`):
    *   Đọc luồng dữ liệu thời gian thực từ các topic trực tiếp.
    *   Giải mã dữ liệu Avro nhị phân sử dụng Spark-Avro (`from_avro` function) kết hợp cắt bỏ 5-byte header của Confluent.
    *   Ép kiểu dữ liệu, chuẩn hóa thời gian và bóc tách các trường JSON.
    *   **Ghi một nơi (Single-Sink):** Để tối ưu hóa tài nguyên mạng và tránh hiện tượng nghẽn (backpressure) của JDBC ClickHouse, Spark Streaming chỉ thực hiện ghi dữ liệu sạch trực tiếp xuống các bảng **Delta Lake** trong phân vùng Silver trên MinIO (`s3a://banking-lakehouse/silver/delta/<table_name>/`).
    *   **Truy vấn (ClickHouse Serving):** ClickHouse tận dụng thế mạnh của mình bằng cách tạo ra các **External Tables** sử dụng `DeltaLake` engine trỏ trực tiếp đến thư mục Delta của MinIO để phục vụ phân tích thời gian thực với hiệu năng tối đa mà không gây tải thêm cho Spark.

#### **B. Luồng Ingestion Batch (Đường dẫn Batch)**
1.  **Lập lịch (Airflow):** Apache Airflow định kỳ kích hoạt DAG `lakehouse_batch_ingestion`.
2.  **Trích xuất (PySpark Batch Ingest):**
    *   Job `batch_ingest_postgres.py` kết nối trực tiếp đến Postgres bằng JDBC để lấy toàn bộ dữ liệu hoặc dữ liệu gia tăng.
    *   Job `batch_ingest_mongodb.py` kết nối trực tiếp đến Mongo bằng `Mongo Spark Connector`.
3.  **Lưu trữ thô (MinIO Bronze Batch):** Spark ghi đè (mode `overwrite`) dữ liệu dưới dạng Parquet thô vào MinIO tại đường dẫn: `s3a://banking-lakehouse/batch/<database_type>/<table_name>/`.
4.  **Xử lý tổng hợp (Spark Batch Transform):** Airflow trigger DAG `lakehouse_spark_orchestration`:
    *   `transform_silver.py` đọc từ thư mục batch trong MinIO, chuẩn hóa dữ liệu và chỉ ghi vào Delta Lake Silver trên MinIO (ClickHouse Silver tự động tham chiếu dữ liệu mới này thông qua `DeltaLake` engine).
    *   **Tạo Tầng Gold:** Job `transform_gold.py` đọc dữ liệu đầu vào trực tiếp từ **Tầng Delta Lake Silver trên MinIO** (thành phần duy nhất làm Source of Truth). Sau khi thực hiện các phép Join và tổng hợp chỉ số nghiệp vụ, kết quả Gold được ghi vào các bảng Gold vật lý của ClickHouse (qua JDBC) phục vụ trực tiếp cho BI Dashboard và người dùng cuối.


---

## 2. Tại sao lại cần hệ thống này? (Business & Technical Drivers)

Trong kỷ nguyên số, dữ liệu của một doanh nghiệp (đặc biệt là ngành tài chính/ngân hàng) không nằm ở một nơi duy nhất và có các nhu cầu khai thác khác nhau:

1.  **Sự phân mảnh dữ liệu (SQL vs. NoSQL):**
    *   **PostgreSQL (SQL):** Lưu trữ dữ liệu cấu trúc có tính nhất quán cao (ACID) như thông tin khách hàng, tài khoản thẻ, và các giao dịch tài chính chính thức.
    *   **MongoDB (NoSQL):** Lưu trữ dữ liệu bán cấu trúc, tần suất ghi cao và có cấu trúc linh hoạt như nhật ký thiết bị (device events), log đăng nhập (login events), SMS thông báo, và log cảnh báo gian lận.
    *   *Vấn đề:* Để có bức tranh toàn cảnh (ví dụ: phát hiện một giao dịch có phải gian lận hay không dựa trên thiết bị đăng nhập và vị trí), ta bắt buộc phải liên kết (Join) hai nguồn dữ liệu này lại với nhau.
2.  **Yêu cầu xử lý Thời gian thực (Real-time) kết hợp Lô (Batch):**
    *   **Thời gian thực:** Cần phát hiện gian lận (Fraud Detection) ngay khi giao dịch vừa xảy ra để ngăn chặn tổn thất.
    *   **Batch (Theo lô):** Cần tổng hợp báo cáo tài chính cuối ngày/tháng, phân tích hành vi người dùng dài hạn.
3.  **Tránh ảnh hưởng hệ thống vận hành (OLTP):**
    *   Nếu trực tiếp chạy các câu lệnh query phân tích phức tạp (như Join bảng hàng triệu dòng) trực tiếp trên PostgreSQL và MongoDB đang phục vụ khách hàng, hệ thống app của người dùng sẽ bị treo hoặc chậm nghiêm trọng. Hệ thống này giúp tách biệt hoàn toàn môi trường vận hành (OLTP) và môi trường phân tích (OLAP).

---

