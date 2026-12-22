# Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực

> **Học phần:** IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn  
> **Giảng viên hướng dẫn:** TS. Vũ Tuyết Trinh — Đại học Bách khoa Hà Nội (HUST)  
> **Nhóm thực hiện:** Nhóm 5  
> **Trưởng nhóm / Phụ trách Trụ cột 1:** Lưu Phúc Bảo (MSSV: `202416131`)  

---

## 📌 Tổng Quan Kiến Trúc Dự Án (4 Trụ Cột Chuyên Môn)

Dự án xây dựng một kiến trúc Lambda/Kappa kết hợp trên nền tảng Docker phân tán xử lý **84,519,786 bản ghi qua 29 tệp dữ liệu (quy mô 4.88 GB / 4,981.28 MB)** từ hệ thống Taxi New York (TLC), va chạm giao thông (NYPD) và khí tượng Open-Meteo năm 2024:

```text
[ ĐA NGUỒN DỮ LIỆU ]
  ├── 12 Tệp TLC Yellow Taxi Parquet 2024 (41.17M dòng) ──────┐
  ├── 12 Tệp TLC Yellow Taxi Raw CSV Đối chứng (41.17M dòng) ──┼───> [ TRỤ CỘT 1: HẠ TẦNG & HỒ DỮ LIỆU HDFS ]
  ├── NYPD Crash Data Parquet (2.16M dòng) ────────────────────┤       ├── Hadoop HDFS (NameNode + 2 DataNodes, Block 128MB)
  ├── Taxi Zones GeoJSON (263 vùng) & Lookup CSV (265 dòng) ───┤       └── Apache Kafka Broker (Topic: traffic-trip-events)
  └── Thời tiết 8,784 giờ 2024 & Stream Sample 10,000 JSON ────┘                   │
                                                                                  │
                 ┌────────────────────────────────────────────────────────────────┴──────────────────────────────────┐
                 ▼                                                                                                   ▼
 [ TRỤ CỘT 2: NOSQL & SEARCH ]                                                                       [ TRỤ CỘT 3: BATCH ANALYTICS ]
  ├── MongoDB BSON Store (Trips & Drivers)                                                            ├── Spark Batch Engine (12 tháng Taxi)
  └── Elasticsearch 8.12 (Geo-point & Spatial Aggs)                                                   └── Thống kê Phân vị IQR & Tương quan Khí tượng
                 │                                                                                                   │
                 └────────────────────────────────────────────────┬──────────────────────────────────────────────────┘
                                                                  ▼
                                                   [ TRỤ CỘT 4: STREAMING & DASHBOARD ]
                                                    ├── Spark Structured Streaming (Watermark 10m)
                                                    ├── Đối chiếu Ngưỡng Động IQR phát hiện kẹt xe
                                                    └── Bảng điều khiển Streamlit & PyDeck GIS Map
```

* **Trụ cột 1 (Lưu Phúc Bảo - Lead | MSSV: 202416131):** Thiết kế hạ tầng Docker phân tán, Thu thập đa nguồn, Hồ dữ liệu HDFS (chống *Small Files Problem*: 53 blocks logic / 106 blocks vật lý) & Kafka Producer phát luồng giả lập trễ mạng 4G.
* **Trụ cột 2 (Nguyễn Hùng Anh | MSSV: 20235282):** Thiết kế cơ sở dữ liệu NoSQL MongoDB, ETL pipeline đồng bộ Elasticsearch với tọa độ tâm đa giác `(centroid_lat, centroid_lon)` và truy vấn không gian - thời gian đa chiều.
* **Trụ cột 3 (Đặng Trung Hiếu | MSSV: 20235332):** Động cơ xử lý lô Apache Spark, phân tích quy luật giờ cao điểm, kiểm định tương quan thời tiết (Pearson/Spearman) và thuật toán thống kê phân vị IQR ($Q_1 - 1.5 \times \text{IQR}$) phát hiện điểm nóng kẹt xe kết xuất sang PostgreSQL.
* **Trụ cột 4 (Bùi Anh Minh | MSSV: 20235339):** Xử lý luồng thời gian thực Spark Structured Streaming với cơ chế Watermarking 10 phút, Broadcast Join với bảng ngưỡng động IQR và trực quan hóa bản đồ GIS PyDeck trên Streamlit.

---

## 🚀 Hướng Dẫn Vận Hành Nhanh (Quickstart Guide)

### 1. Yêu cầu Tiên quyết (Prerequisites)
* Hệ điều hành: Windows 10/11, macOS, hoặc Linux (Ubuntu 22.04+).
* Đã cài đặt **Docker Desktop** (hoặc Docker Engine + Docker Compose v2).
* Đã cài đặt **Python 3.10+** (khuyên dùng môi trường ảo `venv`).
* Khuyến nghị phần cứng: $\ge 16\text{ GB}$ RAM (mức tối thiểu khuyến nghị cấp cho Docker: $8\text{ GB}$ RAM).

### 2. Thiết lập Môi trường & Thư viện
```bash
# Tạo và kích hoạt môi trường ảo
python -m venv .venv
# Trên Windows PowerShell:
.venv\Scripts\Activate.ps1
# Trên Linux/macOS:
source .venv/bin/activate

# Cài đặt toàn bộ thư viện dependencies
pip install -r requirements.txt
```

### 3. Thẩm định 29 Tệp Dữ Liệu Đầu Vào (4.88 GB)
Trước khi nạp dữ liệu, chạy script kiểm định toàn vẹn lược đồ và đối chiếu dữ liệu cục bộ:
```bash
python src/01_ingestion_hdfs/verify_local_dataset.py --fast-csv-check
```
> Kết quả yêu cầu: `[PASS] 29/29 files verified (84,519,786 total records across 29 files, 4981.28 MB / ~4.86 GB)`.

### 4. Khởi Động Cụm Dịch Vụ Big Data Theo Phân Tầng An Toàn RAM
* **Trên Windows PowerShell:**
  ```powershell
  # Chế độ toàn bộ 12 containers phân tầng chống sốc RAM:
  .\scripts\run_cluster.ps1 -Profile full

  # Hoặc chỉ bật HDFS phục vụ nạp dữ liệu & đo kiểm I/O (~2.5 GB RAM):
  .\scripts\run_cluster.ps1 -Profile storage
  ```
* **Trên Linux / macOS / WSL:**
  ```bash
  # Chế độ toàn bộ:
  bash scripts/run_cluster.sh --profile full

  # Hoặc chỉ bật tầng storage:
  bash scripts/run_cluster.sh --profile storage
  ```

---

## 🌐 Bảng Điều Khiển Cổng Giao Tiếp (Service Port Mapping)

| Dịch vụ phân tán | Cổng máy Host | Điểm truy cập Web UI / RPC | Ghi chú vận hành |
| :--- | :---: | :--- | :--- |
| **HDFS NameNode UI** | `9870` | `http://localhost:9870` | Giám sát trạng thái cụm, 2 DataNodes, dung lượng |
| **HDFS RPC Port** | `9000` | `hdfs://localhost:9000` | Cổng đọc ghi dữ liệu phân tán cho PySpark |
| **YARN ResourceManager** | `8088` | `http://localhost:8088` | Quản lý tiến trình tính toán phân tán |
| **Spark Master UI** | `8080` | `http://localhost:8080` | Giám sát Spark Master và 2 Workers |
| **Spark Master RPC** | `7077` | `spark://localhost:7077` | Điểm kết nối nộp job (`spark-submit`) |
| **Kafka Broker Host** | `29092` | `localhost:29092` | Cổng kết nối ngoài máy host (Nội bộ Docker: `kafka:9092`) |
| **Kafka Broker 2 / 3 (cụm HA)** | `29093` / `29094` | `localhost:29093`, `localhost:29094` | Chỉ có khi chạy overlay `docker-compose.kafka-ha.yml` |
| **Kafka UI Dashboard** | `8085` | `http://localhost:8085` | Theo dõi Topic `traffic-trip-events`, Consumer groups |
| **Elasticsearch REST** | `9200` | `http://localhost:9200` | Tìm kiếm, lập chỉ mục và phân tích không gian |
| **MongoDB Database** | `27017` | `mongodb://localhost:27017` | CSDL tài liệu bán cấu trúc hồ sơ chuyến đi |
| **PostgreSQL Database** | `5432` | `localhost:5432` | CSDL quan hệ lưu bảng tổng hợp chỉ số KPI & `zone_baseline_iqr` |

---

## 📥 Quy Trình Nạp Dữ Liệu Lô Lên HDFS (Batch Ingestion)

Pipeline tự động tạo cấu trúc phân vùng theo tháng (`year=2024/month=MM`) trên HDFS, giải quyết triệt để **HDFS Small Files Problem**:
* **Trên Windows PowerShell:**
  ```powershell
  .\scripts\ingest_to_hdfs.ps1
  ```
* **Trên Linux / macOS:**
  ```bash
  bash scripts/ingest_to_hdfs.sh
  ```
* **Chạy trực tiếp bằng Python:**
  ```bash
  # Tự động nạp qua Docker NameNode mount volume:
  python src/01_ingestion_hdfs/hdfs_batch_ingestor.py --mode auto

  # Xem kế hoạch phân vùng và khối block mà không cần bật Docker:
  python src/01_ingestion_hdfs/hdfs_batch_ingestor.py --mode dry-run
  ```

---

## ⚡ Phát Luồng Dữ Liệu Thời Gian Thực & Giả Lập Trễ Mạng (Kafka Stream)

Kafka Producer đọc tuần tự 10,000 sự kiện từ `stream_sample_10k.json`, bảo toàn thời lượng chuyến xe gốc để tính vận tốc ($\text{km/h}$) và chủ động tạo **8% gói tin trễ 2 – 12 phút** kiểm chứng Watermark:
* **Trên Windows PowerShell:**
  ```powershell
  .\scripts\start_kafka_stream.ps1 -Rate 100 -Limit 500
  ```
* **Trên Linux / macOS:**
  ```bash
  bash scripts/start_kafka_stream.sh 100 500 0.08
  ```
* **Chạy mô phỏng cục bộ (Dry-run preview):**
  ```bash
  python src/01_ingestion_hdfs/kafka_trip_producer.py --dry-run --rate 50 --limit 20
  ```

---

## 🧵 Xương Sống Apache Kafka Thời Gian Thực (Module Bổ Sung `05_kafka_streaming_backbone`)

Nâng Kafka từ 1 broker thành **cụm 3 broker chịu lỗi** (RF = 3, `min.insync.replicas = 2`), kèm theo:
* Producer thông lượng cao (librdkafka, lz4, idempotent, đa tiến trình, đọc được 41M dòng Parquet).
* **Spark Structured Streaming đọc trực tiếp Kafka**: watermark 10', cửa sổ trượt 5'/1', Broadcast Join ngưỡng IQR, ghi kết quả về các topic `traffic-zone-metrics` / `traffic-congestion-alerts`, bản ghi lỗi chuyển sang DLQ.
* Consumer group đồng bộ cảnh báo sang Elasticsearch, cùng công cụ đo lag và benchmark.

```powershell
.\scripts\run_kafka_cluster.ps1 -WithSpark          # cụm Kafka 3 broker + HDFS + Spark + ES
.\scripts\submit_kafka_streaming_job.ps1            # nộp job Spark streaming
python src/05_kafka_streaming_backbone/high_throughput_producer.py --source sample --rate 2000 --loop `
       --bootstrap localhost:29092,localhost:29093,localhost:29094
```
> Cơ chế hoạt động chi tiết và hướng dẫn đầy đủ: [src/05_kafka_streaming_backbone/README.md](src/05_kafka_streaming_backbone/README.md).

---

## 📊 Bộ Đo Kiểm Hiệu Năng Benchmark & Giám Sát Chịu Lỗi

### 1. Chạy Suite Benchmark CSV vs Parquet Snappy & Sinh Biểu Đồ Vector
```bash
# Đo đạc 4 bài test I/O HDFS (Storage, Full Scan, Projection, Sequential Write):
python src/01_ingestion_hdfs/benchmark_hdfs_io.py

# Sinh bộ 3 biểu đồ chuẩn học thuật xuất đồng thời .pdf vector và .png 300 DPI:
python src/01_ingestion_hdfs/plot_pillar1_charts.py --dpi 300
```

### 2. Kiểm Thử Khả Năng Chịu Lỗi Cụm (Fault Tolerance Test)
```bash
# Kiểm tra chỉ số sức khỏe JMX NameNode và mô phỏng sự cố sập DataNode:
python src/01_ingestion_hdfs/cluster_health_and_fault_test.py --simulate
```

### 3. Bộ Kiểm Thử Nghiệm Thu Đầu Ra Bàn Giao Tự Động (Handoff Tests)
```bash
python src/01_ingestion_hdfs/test_pillar1_handoff.py
```
> Chi tiết đặc tả URI và Schema bàn giao xem tại: [src/01_ingestion_hdfs/HANDOFF_CONTRACT.md](src/01_ingestion_hdfs/HANDOFF_CONTRACT.md).
