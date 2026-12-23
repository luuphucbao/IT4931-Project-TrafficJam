# Hợp Đồng Kỹ Thuật Bàn Giao Dữ Liệu & Hạ Tầng — Trụ Cột 1

> **Học phần:** IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (TS. Vũ Tuyết Trinh — HUST)  
> **Đề tài:** Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực  
> **Người bàn giao (Trụ cột 1):** **Lưu Phúc Bảo** (Lead | MSSV: `202416131`)  
> **Bên tiếp nhận:**  
> - **Bùi Anh Minh (Trụ cột 2 - MSSV: 202400059):** Thiết kế NoSQL MongoDB, ETL pipeline đồng bộ Elasticsearch & Truy vấn không gian - thời gian đa chiều  
> - **Nguyễn Hùng Anh (Trụ cột 3 - MSSV: 202416113):** Động cơ Xử lý Lô Apache Spark, Xu hướng Giờ cao điểm, Tương quan Đa nguồn & Thuật toán Thống kê IQR Phát hiện Kẹt xe  
> - **Đặng Trung Hiếu (Trụ cột 4 - MSSV: 202416201):** Xử lý luồng Spark Structured Streaming với Watermarking 10 phút & Bảng điều khiển giám sát trực quan Streamlit  

---

## 1. Bảng Thông Số Kết Nối & Điểm Cuối Dịch Vụ Cụm (Service Endpoints)

| Tên dịch vụ | Địa chỉ nội bộ Docker | Địa chỉ từ máy Host | Cổng giao tiếp | Mục đích sử dụng |
| :--- | :--- | :--- | :---: | :--- |
| **HDFS NameNode (RPC)** | `hdfs://namenode:9000` | `hdfs://localhost:9000` | `9000` | Đọc/ghi tệp phân tán từ PySpark / MapReduce |
| **HDFS Web UI / WebHDFS** | `http://namenode:9870` | `http://localhost:9870` | `9870` | Duyệt cây thư mục HDFS, theo dõi DataNodes |
| **YARN ResourceManager** | `http://resourcemanager:8088` | `http://localhost:8088` | `8088` | Quản trị tài nguyên cụm & theo dõi Jobs |
| **Apache Spark Master UI** | `http://spark-master:8080` | `http://localhost:8080` | `8080` | Theo dõi Spark Executors, Tasks, Stages |
| **Spark Master RPC** | `spark://spark-master:7077` | `spark://localhost:7077` | `7077` | Điểm kết nối `spark-submit` hoặc SparkContext |
| **Apache Kafka Broker** | `kafka:9092` | `localhost:29092` | `9092 / 29092` | Bắn / Đọc luồng thông điệp sự kiện giao thông |
| **Kafka UI Dashboard** | `http://kafka-ui:8080` | `http://localhost:8085` | `8085` | Giám sát Topics, Partitions, Consumer Groups |
| **Elasticsearch REST API** | `http://elasticsearch:9200` | `http://localhost:9200` | `9200` | Chỉ mục không gian - thời gian, Aggregations |
| **MongoDB Replica/Standalone**| `mongodb://mongodb:27017` | `mongodb://localhost:27017` | `27017` | Lưu trữ hồ sơ chuyến đi bán cấu trúc BSON |
| **PostgreSQL Serving DB** | `postgresql://postgres:postgres@postgres:5432/traffic_db` | `localhost:5432` | `5432` | Lưu bảng tổng hợp KPI & bảng ngưỡng động `p03_congestion_iqr_matrix` |

---

## 2. Hợp Đồng Hồ Dữ Liệu HDFS (Batch Data Lake Contract)

### 2.1 Cây thư mục chuẩn trên HDFS (53 Logical Blocks / 106 Physical Blocks với Replication = 2)
```text
/bigdata/traffic/raw/
├── taxi/
│   └── year=2024/
│       ├── month=01/yellow_tripdata_2024-01.parquet  (1 block)
│       ├── month=02/yellow_tripdata_2024-02.parquet  (1 block)
│       ├── ...
│       └── month=12/yellow_tripdata_2024-12.parquet  (1 block)
├── benchmark_csv/
│   └── year=2024/
│       ├── month=01/yellow_tripdata_2024-01.csv      (3 blocks)
│       ├── ...
│       └── month=12/yellow_tripdata_2024-12.csv      (3-4 blocks)
├── nypd_crashes/
│   └── NYPD_Crash_Data.parquet                      (1 block)
├── dimensions/
│   └── taxi_zone_lookup.csv                         (1 block)
├── geojson/
│   └── taxi_zones.geojson                           (1 block)
└── weather/
    └── nyc_weather_2024_full.json                   (1 block)
```

### 2.2 Đặc tả URI nạp dữ liệu cho Trụ cột 2 & Trụ cột 3
* **Dữ liệu Chuyến đi Taxi Parquet (12 tháng 2024 — 41,169,720 bản ghi, 660.90 MB, 12 blocks):**
  ```python
  # PySpark đọc trọn vẹn 12 tháng tự động nhận diện phân vùng (Partition Discovery):
  df_taxi = spark.read.parquet("hdfs://namenode:9000/bigdata/traffic/raw/taxi/year=2024/month=*/*.parquet")

  # Hoặc đọc một tháng cụ thể (ví dụ Tháng 1):
  df_jan = spark.read.parquet("hdfs://namenode:9000/bigdata/traffic/raw/taxi/year=2024/month=01/*.parquet")
  ```
* **Dữ liệu Đối chứng Benchmark Raw CSV (12 tháng — 4,237.11 MB / 4.14 GB, 37 blocks):**
  ```python
  df_csv = spark.read.option("header", "true").option("inferSchema", "true") \
                     .csv("hdfs://namenode:9000/bigdata/traffic/raw/benchmark_csv/year=2024/month=*/*.csv")
  ```
* **Dữ liệu Tai nạn Giao thông NYPD (2,161,034 bản ghi):**
  ```python
  df_crash = spark.read.parquet("hdfs://namenode:9000/bigdata/traffic/raw/nypd_crashes/NYPD_Crash_Data.parquet")
  ```
* **Bảng tra cứu Vùng Taxi (265 dòng):**
  ```python
  df_lookup = spark.read.option("header", "true").option("inferSchema", "true") \
                        .csv("hdfs://namenode:9000/bigdata/traffic/raw/dimensions/taxi_zone_lookup.csv")
  ```
* **Dữ liệu Thời tiết New York 2024 (8,784 mốc giờ):**
  ```python
  df_weather = spark.read.json("hdfs://namenode:9000/bigdata/traffic/raw/weather/nyc_weather_2024_full.json")
  ```

### 2.3 Lược đồ 19 Cột chuẩn của TLC Yellow Taxi 2024
| Cột dữ liệu | Kiểu dữ liệu PySpark | Ý nghĩa nghiệp vụ |
| :--- | :--- | :--- |
| `VendorID` | `IntegerType` | Mã nhà cung cấp thiết bị TPEP (1: Creative Mobile, 2: VeriFone) |
| `tpep_pickup_datetime` | `TimestampType` | Thời điểm đón khách (Gốc từ thiết bị tính tiền) |
| `tpep_dropoff_datetime` | `TimestampType` | Thời điểm trả khách (Gốc từ thiết bị tính tiền) |
| `passenger_count` | `LongType` | Số lượng hành khách trên xe |
| `trip_distance` | `DoubleType` | Quãng đường chuyến đi tính theo dặm (miles) |
| `RatecodeID` | `LongType` | Mã biểu giá cước (1: Tiêu chuẩn, 2: JFK, 3: Newark...) |
| `store_and_fwd_flag` | `StringType` | Cờ lưu đệm thiết bị khi mất sóng ('Y' / 'N') |
| `PULocationID` | `LongType` | Mã vùng đón khách (Khớp `LocationID` trong lookup) |
| `DOLocationID` | `LongType` | Mã vùng trả khách (Khớp `LocationID` trong lookup) |
| `payment_type` | `LongType` | Phương thức thanh toán (1: Thẻ, 2: Tiền mặt...) |
| `fare_amount` | `DoubleType` | Cước phí cơ sở theo đồng hồ tính tiền |
| `extra` | `DoubleType` | Phụ phí giờ cao điểm ($0.50, $1.00...) |
| `mta_tax` | `DoubleType` | Thuế vận tải công cộng MTA ($0.50) |
| `tip_amount` | `DoubleType` | Tiền boa tài xế (chỉ ghi nhận khi trả qua thẻ) |
| `tolls_amount` | `DoubleType` | Phí qua cầu đường / hầm thu phí |
| `improvement_surcharge` | `DoubleType` | Phụ phí cải thiện hạ tầng taxi ($0.30 - $1.00) |
| `total_amount` | `DoubleType` | Tổng chi phí hành khách phải thanh toán ($) |
| `congestion_surcharge` | `DoubleType` | Phụ phí ùn tắc khu vực Manhattan ($2.50) |
| `Airport_fee` | `DoubleType` | Phụ phí đón/trả tại sân bay LaGuardia / JFK ($1.25) |

---

## 3. Hợp Đồng Luồng Kafka Thời Gian Thực (Streaming Ingestion Contract)

### 3.1 Cấu hình Topic
* **Tên Topic thống nhất:** `traffic-trip-events`
* **Số lượng Partition:** `3` (Được băm phân tán theo `key = str(PULocationID)`)
* **Hệ số nhân bản:** `1`
* **Bootstrap Servers:**
  * Bên trong mạng Docker (Spark Streaming Container): `kafka:9092`
  * Từ máy Host (Local Python Script / Dashboard): `localhost:29092`

### 3.2 Cấu trúc Payload Sự kiện JSON (Message Schema)
Mỗi thông điệp được Kafka Producer phát luồng ở định dạng JSON UTF-8:
```json
{
  "VendorID": 2,
  "tpep_pickup_datetime": "2024-01-01 00:57:55",
  "tpep_dropoff_datetime": "2024-01-01 01:17:43",
  "orig_trip_duration_sec": 1188.0,
  "passenger_count": 1,
  "trip_distance": 1.72,
  "RatecodeID": 1,
  "store_and_fwd_flag": "N",
  "PULocationID": 186,
  "DOLocationID": 79,
  "payment_type": 2,
  "fare_amount": 17.7,
  "extra": 1.0,
  "mta_tax": 0.5,
  "tip_amount": 0.0,
  "tolls_amount": 0.0,
  "improvement_surcharge": 1.0,
  "total_amount": 22.7,
  "congestion_surcharge": 2.5,
  "Airport_fee": 0.0,
  "event_time": "2026-10-31 20:15:30",
  "is_simulated_late": true,
  "simulated_delay_seconds": 343.8
}
```

### 3.3 Quy Tắc Xử Lý Dữ Liệu Thời Gian Thực Giữa Trụ Cột 1 $\leftrightarrow$ Trụ Cột 3 $\leftrightarrow$ Trụ Cột 4

1. **Chuẩn hóa công thức tính Vận tốc di chuyển tức thời ($v$ theo đơn vị $\text{km/h}$):**
   * Sử dụng trường thời lượng gốc `orig_trip_duration_sec` do Producer bảo toàn:
     $$\Delta t = \text{orig\_trip\_duration\_sec} \quad (\text{giây})$$
   * Quy đổi từ dặm (miles) sang kilômét ($\text{km}$) bằng hệ số $1.60934$:
     $$\text{avg\_speed\_kmh} = \frac{\text{trip\_distance} \times 1.60934}{\Delta t / 3600.0} \quad (\text{km/h})$$
   * Loại bỏ ngoại lai không hợp lệ: $60 \le \Delta t \le 18000$ giây ($1$ phút đến $5$ giờ) và $0.5 \le \text{avg\_speed\_kmh} \le 150.0\text{ km/h}$.

2. **Quy tắc Đối chiếu Khung giờ Lịch sử với Ngưỡng Động IQR (`p03_congestion_iqr_matrix`):**
   * Dữ liệu luồng tái hiện từ đêm Giao thừa (23:39 - 02:03). Khi Producer phát luồng, trường `event_time` mang thời gian hiện tại, nhưng thời điểm đón gốc `tpep_pickup_datetime` vẫn phản ánh khung giờ thực tế lúc nửa đêm.
   * Trụ cột 4 trích xuất khung giờ đón gốc:
     $$\text{hour\_of\_day} = \text{hour}(\text{tpep\_pickup\_datetime}) \in [0..23]$$
   * Thực hiện **Broadcast Join** giữa luồng sự kiện với bảng ngưỡng động do Trụ cột 3 đã tính sẵn và kết xuất sang PostgreSQL:
     ```sql
     -- Bảng do Trụ cột 3 (Nguyễn Hùng Anh) lưu tại PostgreSQL (traffic_db):
     p03_congestion_iqr_matrix (
         location_id INT,
         hour_of_day INT,
         q1_speed_kmh DOUBLE PRECISION,
         median_speed_kmh DOUBLE PRECISION,
         iqr_speed_kmh DOUBLE PRECISION,
         warning_threshold_kmh DOUBLE PRECISION,    -- max(5.0, Q1 - 0.5 * IQR)
         congestion_threshold_kmh DOUBLE PRECISION, -- max(3.0, Q1 - 1.5 * IQR)
         PRIMARY KEY (location_id, hour_of_day)
     );
     ```
   * Cảnh báo tắc đường tức thời: Nếu $\text{avg\_speed\_kmh} < \text{congestion\_threshold\_kmh}$, đánh dấu sự kiện là điểm nóng kẹt xe theo phương pháp thống kê phân vị chuẩn xác (hoàn toàn không dùng mô hình Machine Learning).

3. **Quy tắc Trích xuất Tọa độ Không gian Địa lý (Centroid Lookup):**
   * Trụ cột 2 (nạp `geo_point` Elasticsearch) và Trụ cột 4 (hiển thị PyDeck GIS Streamlit) trích xuất trực tiếp tọa độ tâm hình học `(centroid_lat, centroid_lon)` từ đa giác ranh giới của 263 vùng trong tệp `data/01_raw/taxi_zones.geojson`.
   * **Tuyệt đối không sinh tọa độ giả ngẫu nhiên** trong đa giác nhằm bảo toàn tính xác thực khoa học của đề tài.

4. **Cơ chế Watermark chống dữ liệu đến trễ (Late Data Handling):**
   * Kafka Producer chủ động tiêm **8% bản ghi bị trễ ngẫu nhiên từ 2 đến 12 phút** vào trường `event_time`.
   * Trụ cột 4 cài đặt Spark Streaming Watermark:
     ```python
     streaming_df = spark.readStream \
         .format("kafka") \
         .option("kafka.bootstrap.servers", "kafka:9092") \
         .option("subscribe", "traffic-trip-events") \
         .load() \
         .selectExpr("CAST(value AS STRING) as json_str") \
         .select(from_json(col("json_str"), trip_schema).alias("data")) \
         .select("data.*") \
         .withColumn("timestamp", to_timestamp(col("event_time"))) \
         .withWatermark("timestamp", "10 minutes")
     ```
   * Các sự kiện trễ $\le 10$ phút được tiếp nhận cập nhật cửa sổ, trong khi các sự kiện trễ $> 10$ phút bị loại bỏ chính xác.

---

## 4. Lệnh Kiểm Chứng Đầu Ra Bàn Giao Nhanh (Cheatsheet)

```bash
# 1. Kiểm tra tính toàn vẹn 29 tệp dữ liệu máy cục bộ (4.88 GB, 84.5 triệu dòng):
python src/01_ingestion_hdfs/verify_local_dataset.py --fast-csv-check

# 2. Kiểm tra kế hoạch phân vùng và khối HDFS (53 logical / 106 physical blocks):
python src/01_ingestion_hdfs/hdfs_batch_ingestor.py --mode dry-run

# 3. Đo kiểm I/O benchmark thực nghiệm và sinh 6 biểu đồ vector PDF + PNG:
python src/01_ingestion_hdfs/benchmark_hdfs_io.py
python src/01_ingestion_hdfs/plot_pillar1_charts.py --dpi 300

# 4. Kiểm thử chịu lỗi cụm DataNode NameNode JMX:
python src/01_ingestion_hdfs/cluster_health_and_fault_test.py --simulate

# 5. Chạy toàn bộ bộ kiểm thử nghiệm thu bàn giao tự động:
python src/01_ingestion_hdfs/test_pillar1_handoff.py
```
