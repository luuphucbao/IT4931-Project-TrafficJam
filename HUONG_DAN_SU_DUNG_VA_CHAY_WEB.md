# HƯỚNG DẪN CÀI ĐẶT, VẬN HÀNH HỆ THỐNG & CHẠY BẢNG ĐIỀU KHIỂN WEB (FASTAPI + REACT)

> **Học phần:** IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (GVHD: TS. Vũ Tuyết Trinh - HUST)  
> **Đề tài:** Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực  
> **Kiến trúc:** Lambda Architecture (Hadoop HDFS, Apache Kafka, Apache Spark, Elasticsearch 8.12, PostgreSQL 15, Spark ML, FastAPI + React)  
> **Nhóm thực hiện:** 4 thành viên (Lưu Phúc Bảo, Nguyễn Hùng Anh, Đặng Trung Hiếu, Bùi Anh Minh)  
> **Kho lưu trữ:** `IT4931-Project-TrafficJam` (Nhánh chính: `main`)

---

## 1. PHÂN CÔNG TRÁCH NHIỆM 4 TRỤ CỘT KỸ THUẬT (100% ĐỒNG ĐỀU)

Mỗi thành viên trong nhóm phụ trách độc lập một phân hệ chuyên môn khép kín và tự tin bảo vệ phần việc của mình trước Hội đồng:

| Trụ cột | Kỹ sư phụ trách | MSSV | Vai trò & Phân hệ kỹ thuật |
| :---: | :--- | :---: | :--- |
| **Trụ cột 1** | **Lưu Phúc Bảo** *(Nhóm trưởng)* | `202416131` | Cấu hình Cụm Docker (HDFS, Kafka, Zookeeper, Spark); Quản trị Hồ dữ liệu HDFS (53 blocks, Replication=2); Lập trình Kafka Producer phát luồng GPS đêm Giao thừa (tiêm 8% bản ghi trễ mạng 4G). |
| **Trụ cột 2** | **Nguyễn Hùng Anh** | `202416113` | Thiết kế CSDL NoSQL MongoDB & Elasticsearch Serving Layer; Pipeline Spark Batch ETL làm sạch 41.17M chuyến xe (retention 94.82%); Khôi phục không gian 456,990 vụ va chạm NYPD bằng STRtree Spatial Join. |
| **Trụ cột 3** | **Đặng Trung Hiếu** | `202416201` | Động cơ Phân tích Phân tán Spark Batch; Phân tích xu hướng Moving Average 366 ngày; Thuật toán phân vị luồng Greenwald-Khanna tính ma trận 6,312 ngưỡng động IQR (độ phủ 100%, 0 NULL); Phân tích tương quan Đa nguồn (Variety Join). |
| **Trụ cột 4** | **Bùi Anh Minh** | `202400059` | Pipeline Spark Structured Streaming với Event-Time Watermarking 10 phút; Cửa sổ trượt 5 phút phát hiện kẹt xe Times Square; Tầng phục vụ Lambda Serving Layer (< 100ms); Đẩy cảnh báo sang Kafka, luồng SSE tới Web Dashboard FastAPI + React & Điều phối Demo trực tiếp. |

---

## 2. LIÊN KẾT TẢI DỮ LIỆU ĐẦU VÀO TỪ GOOGLE DRIVE & CẤU TRÚC THƯ MỤC DATA/ (BẮT BUỘC)

> [!IMPORTANT]
> **TẠI SAO BẮT BUỘC PHẢI TẢI DỮ LIỆU KHI MỚI CLONE REPOSITORY?**  
> 1. **Tuân thủ quy chuẩn kỹ thuật Big Data:** Kho mã nguồn Git chỉ lưu trữ code, kịch bản hạ tầng và các tệp báo cáo kỹ thuật. Tuyệt đối **không commit trực tiếp 4.88 GB dữ liệu thô (84.52 triệu dòng qua 29 tệp)** lên GitHub (đã được cấu hình trong `.gitignore`). Khi clone repo mới về máy cá nhân, thư mục `data/` chỉ có các tệp giữ chỗ `.gitkeep`.  
> 2. **Đối với việc chạy Web Dashboard (FastAPI + React):** Giao diện Web hiển thị các bảng phục vụ Serving Layer (263 khu vực TLC, ma trận IQR, chuỗi thời gian 366 ngày, 974 ô lưới Geohash tai nạn). Các bảng kết quả phân tích này bắt nguồn từ việc xử lý các tệp dữ liệu thô. Nếu không có dữ liệu để hệ thống nạp/sinh kết quả, giao diện Web sẽ không có dữ liệu để hiển thị.  
> 3. **Đối với việc chạy Cụm Hạ tầng & Pipeline phân tán (Trụ cột 1, 2, 3, 4):** Cụm HDFS, Spark ETL, Spark Batch và Kafka Producer **100% bắt buộc** phải đọc từ `data/01_raw/` và `data/02_sample_stream/`. Không có dữ liệu thì các script sẽ báo lỗi không tìm thấy tệp đầu vào.

### 2.1. Liên kết Tải Trọn Bộ Dữ Liệu Dự Án (Google Drive)
👉 **Liên kết chính thức:** [Google Drive Kho Dữ Liệu IT4931 - Traffic Jam Big Data](https://drive.google.com/drive/folders/17aPu__LnQoC0l1fyubQtreO9PZVMqJaL)  
*(Dung lượng nén: ~4.88 GB gồm toàn bộ 29 tệp dữ liệu thô, dữ liệu phát luồng và các tệp phụ trợ).*

### 2.2. Hướng Dẫn Tải Về & Giải Nén Đúng Cấu Trúc
Sau khi tải thư mục từ Google Drive về máy tính cá nhân, bạn hãy giải nén và đặt toàn bộ tệp vào thư mục `IT4931-Project-TrafficJam/data/` theo đúng cây thư mục chuẩn hóa dưới đây:

```text
IT4931-Project-TrafficJam/
`-- data/
    |-- 01_raw/
    |   |-- yellow_tripdata_2024-01.parquet ... yellow_tripdata_2024-12.parquet   (12 tệp Parquet TLC nén Snappy: 660.92 MB)
    |   |-- yellow_tripdata_2024-01.csv ... yellow_tripdata_2024-12.csv         (12 tệp Raw CSV đối chứng Benchmark HDFS: 4.14 GB)
    |   |-- NYPD_Crash_Data.parquet                 (2.16 triệu vụ va chạm giao thông NYPD: 74.84 MB)
    |   |-- taxi_zones.geojson                      (263 đa giác ranh giới GIS phân vùng TLC: 3.71 MB)
    |   |-- taxi_zone_lookup.csv                    (Bảng tra cứu 265 mã định danh khu vực: 12.04 KB)
    |   `-- nyc_weather_2024_full.json              (8,784 mốc giờ khí tượng New York trọn năm 2024: 749.38 KB)
    `-- 02_sample_stream/
        `-- stream_sample_10k.json                  (10,000 sự kiện NDJSON đêm Giao thừa cho Kafka Producer: 3.97 MB)
```

### 2.3. Lệnh Tự Động Kiểm Tra Tính Toàn Vẹn Của Dữ Liệu (Automated Dataset Verification)
Sau khi giải nén xong, mở Terminal/PowerShell tại thư mục `IT4931-Project-TrafficJam` và chạy ngay lệnh thẩm định:
```bash
python src/01_ingestion_hdfs/verify_local_dataset.py --fast-csv-check
```
*Kết quả kỳ vọng (Phải đạt đủ 29/29 tệp PASS 100%):*
```text
[PHẦN 1/5] Kiểm tra 12 tệp Taxi Parquet: PASS (41,169,720 dòng | 660.90 MB)
[PHẦN 2/5] Kiểm tra 12 tệp Taxi Raw CSV: PASS (41,169,720 dòng | 4237.11 MB)
[PHẦN 3/5] Kiểm tra Dữ liệu Tai nạn NYPD: PASS (2,161,034 dòng | 74.84 MB)
[PHẦN 4/5] Kiểm tra Dữ liệu Luồng Mẫu: PASS (10,000 dòng | 3.97 MB)
[PHẦN 5/5] Kiểm tra Không gian & Khí tượng: PASS (263 vùng, 265 lookup, 8,784 giờ)
--------------------------------------------------------------------------------------------------------
TỔNG CỘNG 29 TỆP DỮ LIỆU: PASS (84,519,786 bản ghi | 4981.28 MB / ~4.86 GB)
```
Sau khi đạt bước này, các bạn có thể chuyển tiếp sang Mục 3 để khởi chạy Web Dashboard hoặc Mục 5 để vận hành toàn bộ cụm hạ tầng phân tán.

---

## 3. HƯỚNG DẪN KHỞI CHẠY WEB DASHBOARD NHANH NHẤT (QUICKSTART TRONG 30 GIÂY)

Hệ thống được thiết kế theo cơ chế **Kép (Dual-mode Architecture)**: Có thể kết nối trực tiếp với cụm phân tán Docker (Online) hoặc chạy trực tiếp bằng kho dữ liệu phục vụ chuẩn hóa đã sinh sẵn trong thư mục `reports/` (Offline/Standalone). Bạn **không bắt buộc phải bật toàn bộ Docker nặng nề** khi muốn xem giao diện hoặc duyệt số liệu!

### Bước 3.1: Kích hoạt môi trường Python
Mở Terminal / PowerShell tại thư mục dự án `IT4931-Project-TrafficJam`:
```bash
# Di chuyển vào thư mục dự án
cd D:\Hust\Junior_year\First_semester\IT4931\IT4931-Project-TrafficJam

# Kích hoạt môi trường ảo nếu có (hoặc dùng trực tiếp Python của máy)
# Windows:
.venv\Scripts\activate
# Linux/macOS:
source .venv/bin/activate
```

### Bước 3.2: Cài đặt các thư viện phụ thuộc (Nếu máy mới chưa cài)
```bash
pip install -r requirements.txt          # backend: fastapi, uvicorn, duckdb, pandas, pyarrow, shapely, kafka-python-ng ...
cd frontend && npm install && cd ..      # giao diện: React, deck.gl, maplibre-gl, Recharts (cần Node.js 20+)
```

### Bước 3.3: Chạy bảng điều khiển
```bash
# Build giao diện một lần (chạy lại khi có người sửa frontend/)
cd frontend && npm run build && cd ..

# Chạy backend, FastAPI phục vụ luôn bản build React
uvicorn backend.app.main:app --port 8000
```

Mở trình duyệt tại 👉 **`http://localhost:8000`**

Khi sửa giao diện, chạy thêm `cd frontend && npm run dev` rồi mở `http://localhost:5173`: trang tự tải lại mỗi khi lưu tệp,
các lời gọi `/api` được chuyển sang backend ở cổng 8000.

Góc phải đầu trang cho biết nguồn cảnh báo đang dùng:
- **Trực tiếp từ Kafka**: backend đọc topic `traffic-congestion-alerts` do Spark Structured Streaming ghi ra.
- **Phát lại bản lưu**: Kafka không chạy, backend phát lại 64 cửa sổ 5 phút đã lưu trong `reports/p04_realtime_congestion_alerts.parquet` và cứ 30 giây thử kết nối lại Kafka.

---

## 4. CẨM NANG SỬ DỤNG 5 TAB TRÊN GIAO DIỆN WEB

```text
┌──────────────────────────────────────────────────────────────────────────────────────────┐
│  Chỉ số đầu trang: khu vực có cảnh báo · vận tốc hụt · sự kiện luồng hợp lệ · độ trễ phục vụ │
├──────────────┬────────────────┬─────────────────┬──────────────────┬────────────────────┤
│ Bản đồ điểm  │ Luồng thời     │ Ngưỡng và       │ Dự báo bằng      │ Hệ thống           │
│ nghẽn  #map  │ gian thực #live│ lịch sử #history│ SparkML  #ml     │ #system            │
└──────────────┴────────────────┴─────────────────┴──────────────────┴────────────────────┘
```

### 4.1. Chỉ số đầu trang
- **Khu vực có cảnh báo:** số khu vực (trên 263) từng thấp hơn ngưỡng IQR trong giờ phát lại.
- **Vận tốc hụt so với trung vị:** trung vị mức hụt trên các khu vực đang kẹt.
- **Sự kiện luồng hợp lệ:** số sự kiện qua bộ lọc, kèm số gói trễ được Watermark 10 phút giữ lại và số bị loại.
- **Truy vấn bảng phục vụ:** độ trễ đo trên bảng phục vụ Lambda, mục tiêu dưới 100 ms.

### 4.2. Tab "Bản đồ điểm nghẽn"
- Bản đồ deck.gl 263 khu vực, tô màu theo **mức chậm hơn trung vị lịch sử cùng khung giờ** (6 mức, từ xanh nhạt "nhanh hơn thường lệ" đến đỏ sẫm "chậm hơn trên 60%"); viền đậm là khu vực **thấp hơn ngưỡng IQR** của chính nó.
- "Bám theo luồng" bật: bản đồ đổi theo từng cửa sổ mới nhận qua SSE. Tắt đi để kéo thanh trượt xem lại các cửa sổ đã lưu.
- Bộ lọc quận, chỉ hiện khu vực đang kẹt, lớp mật độ tai nạn NYPD (lưới Geohash 974 ô).
- Bên phải: phân bố mức lệch và bảng khu vực kẹt của cửa sổ đang xem. Bên dưới: 10 tuyến O-D đông nhất.

### 4.3. Tab "Luồng thời gian thực"
- Nút **Phát sự kiện vào Kafka** chạy `kafka_trip_producer.py` (chỉ bật được khi Kafka đang chạy).
- Thanh Watermark: đúng giờ / trễ nhưng vẫn được tính / trễ quá 10 phút bị loại.
- Dòng thời gian số khu vực theo mức lệch ở từng cửa sổ, và bảng cảnh báo mới nhất (dòng mới được tô sáng).

### 4.4. Tab "Ngưỡng và lịch sử"
- Tra ngưỡng IQR của một khu vực theo 24 giờ (dải P10–P90, Q1–Q3, trung vị, đường ngưỡng `max(5; Q1 − 0,5·IQR)`).
- Bản đồ nhiệt SRI theo quận và giờ; xu hướng vận tốc 366 ngày với các ngày bất thường (lệch quá 3σ bền); tác động của mưa lên vận tốc và tai nạn.

### 4.5. Tab "Dự báo bằng SparkML"
- So sánh 3 mô hình dự báo vận tốc (trung vị lịch sử, hồi quy tuyến tính, Gradient-Boosted Trees) trên dữ liệu tháng 10–12 mà mô hình chưa thấy; sai số theo giờ, độ quan trọng đặc trưng, biểu đồ thực tế–dự báo.
- Dự báo 24 giờ cho một khu vực và một thứ trong tuần, lúc trời quang và lúc mưa to.
- Phân cụm KMeans 263 khu vực theo nhịp vận tốc trong ngày, chiếu PCA 2 chiều.

### 4.6. Tab "Hệ thống"
- Bảng các tầng của kiến trúc Lambda, quy mô dữ liệu, trạng thái từng container (kiểm tra song song, giữ kết quả 10 giây), các tệp kết quả đang dùng và số đo thông lượng luồng.

---

## 5. HƯỚNG DẪN VẬN HÀNH TRỌN VẸN CỤM HẠ TẦNG PHÂN TÁN & PHÂN CÔNG CHỈNH SỬA WEB

Phần này hướng dẫn chi tiết quy trình thực thi End-to-End từ khâu nạp dữ liệu thô, ETL làm sạch, phân tích Spark Batch đến phát luồng Kafka, đồng thời **chỉ định rõ ràng từng thành viên phụ trách Tab nào trên giao diện Web, cần mở file nào trong `backend/` và `frontend/` để sửa đổi hoặc cá nhân hóa**.

### Bảng Tra Cứu Phân Công Chỉnh Sửa Giao Diện Web Giữa 4 Thành Viên:

Dữ liệu cho mỗi tab đi qua 2 lớp: hàm Python trong `backend/app/data.py` (đọc report, trả JSON qua `backend/app/main.py`)
và component React trong `frontend/src/tabs/`. Sửa số liệu thì sửa phía backend, sửa cách hiển thị thì sửa phía frontend.

| Thành viên | Trụ cột đảm nhiệm | Phần giao diện phụ trách | Tệp cần mở |
| :--- | :--- | :--- | :--- |
| **Lưu Phúc Bảo** *(Lead)* | Trụ cột 1: HDFS & Kafka | Tab **Hệ thống** (kiến trúc, quy mô, container) | `frontend/src/tabs/SystemTab.tsx`, `backend/app/cluster.py` |
| **Nguyễn Hùng Anh** | Trụ cột 2: NoSQL & Spark ETL | Lớp tai nạn NYPD trên **Bản đồ**, thời tiết ở tab **Ngưỡng và lịch sử** | `frontend/src/components/ZoneMap.tsx`, `backend/app/data.py` (`crash_grid`, `weather`) |
| **Đặng Trung Hiếu** | Trụ cột 3: Spark Batch & IQR | Tab **Ngưỡng và lịch sử**, tab **Dự báo bằng SparkML** | `frontend/src/tabs/HistoryTab.tsx`, `frontend/src/tabs/MlTab.tsx`, `src/06_spark_ml/` |
| **Bùi Anh Minh** | Trụ cột 4: Streaming & Serving | Chỉ số đầu trang, tab **Bản đồ điểm nghẽn**, tab **Luồng thời gian thực**, luồng SSE | `frontend/src/App.tsx`, `frontend/src/tabs/MapTab.tsx`, `frontend/src/tabs/LiveTab.tsx`, `frontend/src/useAlertStream.ts`, `backend/app/alert_stream.py` |

---

### Bước 5.1: Khởi động Cụm Docker Phân Tán (Cả nhóm dùng chung)
```bash
cd D:\Hust\Junior_year\First_semester\IT4931\IT4931-Project-TrafficJam

# Khởi động toàn bộ 15 dịch vụ Docker (14 container nền + kafka-init)
docker compose -f docker/docker-compose.yml up -d

# Kiểm tra trạng thái các container (Đảm bảo tất cả đều Up)
docker compose -f docker/docker-compose.yml ps
```

Các địa chỉ dịch vụ quản trị cụm:
- **HDFS NameNode UI:** `http://localhost:9870`
- **Spark Master UI:** `http://localhost:8080`
- **Kafka UI Dashboard:** `http://localhost:8085`
- **Elasticsearch API:** `http://localhost:9200`

---

### Bước 5.2: Công việc Cụ thể của Trụ Cột 1 (Lưu Phúc Bảo)

#### 1. Lệnh thực thi Pipeline Backend:
```bash
# 1. Thẩm định tính toàn vẹn 29 tệp dữ liệu thô (84.52 triệu dòng, 4.88 GB đĩa)
python src/01_ingestion_hdfs/verify_local_dataset.py --fast-csv-check

# 2. Đo kiểm hiệu năng I/O HDFS (Đọc/ghi tuần tự) và sinh biểu đồ
python src/01_ingestion_hdfs/benchmark_hdfs_io.py
python src/01_ingestion_hdfs/plot_pillar1_charts.py --dpi 300

# 3. Kích hoạt Kafka Producer phát luồng sự kiện đêm Giao thừa (tiêm 8% bản ghi trễ mạng 4G)
python src/01_ingestion_hdfs/kafka_trip_producer.py --rate 100 --late-prob 0.08
```
*Sản phẩm đầu ra sinh ra:* `reports/benchmark_hdfs_results.json`, `reports/p01_benchmark_results.json`, các biểu đồ `p01_*.pdf` và luồng sự kiện topic `traffic-trip-events`.

#### 2. Phân hệ Web phụ trách & Phần cần chỉnh sửa (Lưu Phúc Bảo cần làm gì trên Web?):
- **Tab Web phụ trách:** **Hệ thống** (các tầng Lambda, quy mô dữ liệu, trạng thái container).
- **Tệp mã nguồn cần mở:** `frontend/src/tabs/SystemTab.tsx`; danh sách container và cổng cần kiểm tra ở `CLUSTER_SERVICES` trong `backend/app/cluster.py`.
- **Nội dung cần rà soát & chỉnh sửa:**
  1. *Bảng dịch vụ cụm Docker:* sửa `CLUSTER_SERVICES` nếu nhóm đổi cổng trong `docker-compose.yml`.
  2. *Quy mô dữ liệu:* số liệu HDFS (tỷ lệ nén Parquet so với CSV, 53 khối logic / 106 khối vật lý) lấy từ report của Trụ cột 1 qua hàm `overview()` trong `backend/app/data.py`.
  3. *Trình diễn trong buổi bảo vệ:* Bảo mở tab Hệ thống để thuyết minh kiến trúc phân tán HDFS và cơ chế chịu lỗi DataNode.

---

### Bước 5.3: Công việc Cụ thể của Trụ Cột 2 (Nguyễn Hùng Anh)

#### 1. Lệnh thực thi Pipeline Backend:
```bash
# 1. Chạy Spark ETL làm sạch 41.17M chuyến xe Yellow Taxi (chuẩn hóa vận tốc km/h, lọc nhiễu)
python src/02_nosql_elasticsearch_etl/spark_taxi_etl.py

# 2. Thực thi Spatial Join STRtree khôi phục 456,990 vụ tai nạn NYPD khuyết Quận
python src/02_nosql_elasticsearch_etl/spark_nypd_spatial_etl.py

# 3. Đo kiểm chỉ mục địa lý Geohash Grid trên Elasticsearch và sinh biểu đồ
python src/02_nosql_elasticsearch_etl/plot_pillar2_charts.py --dpi 300
```
*Sản phẩm đầu ra sinh ra:* `data/03_cleaned/nypd_crashes_cleaned.parquet`, `reports/p02_taxi_cleaning_report.json`, `reports/p02_nypd_spatial_recovery_report.json`, `reports/p02_taxi_zone_centroids.json`, và các biểu đồ `p02_*.pdf`.

#### 2. Phân hệ Web phụ trách & Phần cần chỉnh sửa (Nguyễn Hùng Anh cần làm gì trên Web?):
- **Tab Web phụ trách:** lớp **mật độ tai nạn NYPD** trên tab Bản đồ điểm nghẽn và phần **thời tiết** ở tab Ngưỡng và lịch sử.
- **Tệp mã nguồn cần mở:**
  - `frontend/src/components/ZoneMap.tsx` $\to$ `ScatterplotLayer` vẽ 974 ô lưới Geohash (bán kính, màu, độ trong suốt).
  - `backend/app/data.py` $\to$ hàm `crash_grid()` và `weather()`; ranh giới 263 khu vực được rút gọn ở `zone_geojson()`.
- **Nội dung cần rà soát & chỉnh sửa:**
  1. *Lớp lưới Geohash:* chỉnh kích thước chấm và màu của 974 ô tai nạn NYPD.
  2. *Ranh giới khu vực:* kiểm tra 263 đa giác hiển thị đúng vị trí trên bản đồ New York.
  3. *Trình diễn trong buổi bảo vệ:* Hùng Anh thuyết minh việc dùng Geohash Grid Aggregation rút gọn $1,915,979$ điểm GPS tai nạn thành $974$ ô lưới để phục vụ trong $11.05\text{ ms}$ (cache).

---

### Bước 5.4: Công việc Cụ thể của Trụ Cột 3 (Đặng Trung Hiếu)

#### 1. Lệnh thực thi Pipeline Backend:
```bash
# 1. Phân tích thống kê đa chiều 6 Quận x 24 Giờ và tính chỉ số SRI
python src/03_spark_batch_analytics/spark_multidim_analytics.py

# 2. Phân tích chuỗi thời gian Moving Average 366 ngày và ma trận lưu lượng O-D
python src/03_spark_batch_analytics/spark_trend_and_od_matrix.py

# 3. Chạy giải thuật Greenwald-Khanna tính ma trận 6,312 ngưỡng động IQR
python src/03_spark_batch_analytics/spark_iqr_congestion_detector.py

# 4. Phân tích tương quan Đa nguồn (Taxi x Weather x NYPD Crashes)
python src/03_spark_batch_analytics/spark_variety_correlation.py

# 5. Benchmark hiệu năng Caching bộ nhớ đệm và sinh biểu đồ
python src/03_spark_batch_analytics/spark_performance_and_serving_sync.py
python src/03_spark_batch_analytics/plot_pillar3_charts.py --dpi 300
```
*Sản phẩm đầu ra sinh ra:* `reports/p03_congestion_iqr_matrix.parquet` (6,312 dòng), `reports/p03_hourly_borough_profile.parquet`, `reports/p03_timeseries_moving_average.parquet`, `reports/p03_od_corridor_matrix.parquet`, và các biểu đồ `p03_*.pdf`.

#### 2. Phân hệ Web phụ trách & Phần cần chỉnh sửa (Đặng Trung Hiếu cần làm gì trên Web?):
- **Tab Web phụ trách:** **Ngưỡng và lịch sử**, **Dự báo bằng SparkML**, và biểu đồ 10 tuyến O-D ở tab Bản đồ.
- **Tệp mã nguồn cần mở:**
  - `frontend/src/tabs/HistoryTab.tsx` $\to$ tra ngưỡng IQR, bản đồ nhiệt SRI, xu hướng 366 ngày, thời tiết.
  - `frontend/src/tabs/MlTab.tsx` và `src/06_spark_ml/` $\to$ kết quả và mã nguồn Spark ML.
  - `backend/app/data.py` $\to$ `thresholds()`, `sri_heatmap()`, `daily_trend()`, `od_top()`, `ml_summary()`.
- **Nội dung cần rà soát & chỉnh sửa:**
  1. *Tra ngưỡng IQR:* cách hiển thị $P_{10}, Q_1, Q_2, Q_3, \text{IQR}$ và ngưỡng $T_{\text{congestion}} = \max(5;\ Q_1 - 0.5\times\text{IQR})$.
  2. *Chỉ số suy giảm vận tốc SRI:* đồ thị theo quận và giờ (Manhattan chậm nhất lúc 15h).
  3. *Tương quan đa nguồn:* mưa lớn $> 5\text{ mm/h}$ làm giảm $5.92\%$ vận tốc và tăng $21.2\%$ số vụ va chạm.
  4. *Spark ML:* GBT dự báo vận tốc tốt hơn trung vị lịch sử khoảng $10\%$ trên tháng 10–12; KMeans chia 263 khu vực thành 3 nhóm (silhouette 0,59).
  5. *Trình diễn trong buổi bảo vệ:* Hiếu chọn thử 1 vùng (ví dụ Midtown Center lúc 18h) để giải thích ngưỡng IQR, rồi cho thấy mô hình Spark ML dự báo "mức bình thường" cùng khu vực đó.

---

### Bước 5.5: Công việc Cụ thể của Trụ Cột 4 (Bùi Anh Minh)

#### 1. Lệnh thực thi Pipeline Backend:
```bash
# 1. Chạy Pipeline Spark Streaming xử lý Watermarking 10 phút và Sliding Window
python src/04_streaming_dashboard/spark_streaming_pipeline.py

# 2. Thực thi Broadcast Join phát hiện kẹt xe và đồng bộ sang Elasticsearch
python src/04_streaming_dashboard/realtime_alert_detector_and_es_sink.py

# 3. Hợp nhất Lambda Serving Layer và tạo lưới Geohash Clusters (< 100ms)
python src/04_streaming_dashboard/lambda_serving_layer.py

# 4. Sinh 8 tệp biểu đồ học thuật cho Chương 5 & 6
python src/04_streaming_dashboard/plot_pillar4_charts.py --dpi 300

# 5. Khởi động Web Dashboard (FastAPI phục vụ bản build React)
cd frontend && npm run build && cd ..
uvicorn backend.app.main:app --port 8000
```
*Sản phẩm đầu ra sinh ra:* `reports/p04_watermark_late_data_stats.json`, `reports/p04_realtime_congestion_alerts.parquet`, `reports/p04_unified_zone_serving_view.parquet`, `reports/p04_lambda_serving_benchmark.json`, và toàn bộ ứng dụng Web.

#### 2. Phân hệ Web phụ trách & Phần cần chỉnh sửa (Bùi Anh Minh cần làm gì trên Web?):
- **Phân hệ Web phụ trách:** khung trang và chỉ số đầu trang, tab **Bản đồ điểm nghẽn**, tab **Luồng thời gian thực** và đường đi của cảnh báo từ Spark tới trình duyệt.
- **Tệp mã nguồn cần mở:**
  - `src/04_streaming_dashboard/spark_streaming_pipeline.py` $\to$ `_publish_alerts_to_kafka`: ghi cảnh báo của mỗi micro-batch vào topic `traffic-congestion-alerts`.
  - `backend/app/alert_stream.py` $\to$ consumer group `traffic-dashboard-sse`, bộ đệm vòng và phát SSE (nối lại bằng `Last-Event-ID`).
  - `frontend/src/useAlertStream.ts` $\to$ `EventSource` phía trình duyệt, gộp cảnh báo theo cửa sổ.
  - `frontend/src/App.tsx`, `frontend/src/tabs/MapTab.tsx`, `frontend/src/tabs/LiveTab.tsx`.
- **Nội dung cần rà soát & chỉnh sửa:**
  1. *Chỉ số đầu trang:* hàm `overview()` trong `backend/app/data.py`.
  2. *Bản đồ:* 6 mức lệch màu khai báo một lần ở `DEVIATION_CLASSES` (`backend/app/data.py`), frontend nhận qua `/api/meta`.
  3. *Luồng thời gian thực:* nút phát sự kiện, thanh Watermark (On-time 9,031, Accepted 575, Evicted 163), bảng cảnh báo mới nhất.
  4. *Điều phối Live Demo:* Minh cầm chuột, chuyển tab theo lời của Bảo $\to$ Anh $\to$ Hiếu $\to$ Minh.

---

### Bước 5.6: Quy trình Kiểm tra Lại Web Sau Khi Bất Kỳ Thành Viên Nào Sửa Code

```bash
# 1. Backend: hàm dữ liệu của REST API và ngữ nghĩa nối lại SSE
python -m unittest discover -s backend/tests -t . -v

# 2. Frontend: kiểm tra kiểu TypeScript và build
cd frontend && npm run build && cd ..

# 3. Mở http://localhost:8000 xem trực quan
uvicorn backend.app.main:app --port 8000
```

---

## 6. HƯỚNG DẪN CHẠY BỘ KIỂM THỬ TỰ ĐỘNG (AUTOMATED TEST SUITE)

Để kiểm chứng toàn bộ hệ thống trước buổi bảo vệ xem có bất kỳ lỗi nào không, nhóm có thể chạy lệnh kiểm thử tự động 1 bước:

### Lệnh 1: Chạy kiểm thử tự động toàn bộ 4 Trụ Cột (24/24 Test Cases)
```bash
python -m unittest discover -s src -p "test_*.py"
```
*Kết quả kỳ vọng:*
```text
Ran 24 tests in 1.836s
OK
```

### Lệnh 2: Kiểm thử backend của Web Dashboard (không cần mở trình duyệt)
```bash
python -m unittest discover -s backend/tests -t . -v
```
*Kết quả kỳ vọng:* `Ran 11 tests ... OK` (6 bài cho hàm dữ liệu, 5 bài cho việc nối lại luồng SSE: client mới,
nối lại trong bộ đệm, đã cập nhật đủ, lỡ quá bộ đệm, máy chủ vừa khởi động lại).

---

## 7. XỬ LÝ CÁC VẤN ĐỀ THƯỜNG GẶP (TROUBLESHOOTING FAQS)

### Vấn đề 1: Lỗi font chữ tiếng Việt trên Windows PowerShell (`UnicodeEncodeError`)
- **Hiện tượng:** Terminal báo lỗi `charmap codec can't encode character...`
- **Cách khắc phục:** Thiết lập mã hóa UTF-8 cho console Windows trước khi chạy:
  ```powershell
  [Console]::OutputEncoding = [System.Text.Encoding]::UTF8
  $env:PYTHONIOENCODING = "utf-8"
  chcp 65001
  ```

### Vấn đề 2: Cụm Docker bị tràn RAM hoặc Elasticsearch bị tắt đột ngột (OOMKilled)
- **Hiện tượng:** Container `elasticsearch` tự động dừng sau vài phút.
- **Cách khắc phục:**
  - Đảm bảo cấp ít nhất **6GB - 8GB RAM** cho Docker Desktop trong mục `Settings -> Resources -> Advanced`.
  - Trong tệp `docker/docker-compose.yml`, biến môi trường của Elasticsearch đã được giới hạn cố định:
    `ES_JAVA_OPTS=-Xms1g -Xmx1g` (tránh để JVM tự động ăn hết RAM máy).

### Vấn đề 3: Cổng kết nối bị trùng lặp (`Port already in use`)
- **Hiện tượng:** Báo lỗi xung đột cổng `8000`, `9200`, `9000` hoặc `5432`.
- **Cách khắc phục:**
  - Nếu cổng `8000` bị chiếm bởi phiên backend cũ, chạy ở cổng khác (khi dùng `npm run dev` thì sửa cổng proxy trong `frontend/vite.config.ts`):
    ```bash
    uvicorn backend.app.main:app --port 8001
    ```
  - Nếu các cổng khác bị chiếm, kiểm tra tiến trình đang chiếm cổng bằng `netstat -ano | findstr :<PORT>` và tắt tiến trình đó.

---

## 8. KỊCH BẢN THUYẾT TRÌNH & CHIẾN THUẬT GHI ĐIỂM TỐI ĐA TRƯỚC HỘI ĐỒNG

Khi đứng trước Hội đồng của **TS. Vũ Tuyết Trinh**, nhóm cần tuân thủ 3 nguyên tắc vàng:

1. **Khẳng định tính chất chuyên môn ngay từ đầu:**
   > *"Kính thưa Cô và Hội đồng, nhóm em tuân thủ nghiêm ngặt định hướng của Cô: Tập trung đào sâu vào bản chất kiến trúc lưu trữ và xử lý phân tán dữ liệu lớn (HDFS, Kafka, Spark, Elasticsearch, Lambda Serving), phát hiện kẹt xe bằng ngưỡng thống kê IQR minh bạch; Spark ML chỉ dùng ở nơi nó thực sự giúp: dự báo vận tốc 'bình thường' và phân cụm khu vực, đánh giá trung thực trên dữ liệu tháng 10–12 mô hình chưa thấy."*

2. **Khi từng thành viên trình bày (3 phút/người):**
   - **Nói thẳng vào số liệu định lượng và bản chất công nghệ:**
     - **Bảo (TV 1):** Nêu rõ tại sao chọn HDFS Block 128MB, hệ số nhân bản `Replication = 2`, hệ số nén Snappy Parquet $6.41\times$, và cơ chế băm partition Kafka theo `PULocationID`.
     - **Anh (TV 2):** Nêu rõ tại sao chọn MongoDB (hỗ trợ GeoJSON, CP trong định lý CAP), phễu làm sạch Spark ETL giữ lại $94.82\%$, và dùng thuật toán STRtree Spatial Join khôi phục $456,990$ vụ tai nạn NYPD.
     - **Hiếu (TV 3):** Trình bày sự ưu việt của giải thuật tóm tắt luồng Greenwald-Khanna `percentile_approx` (tính phân vị trong 1 lượt quét mà không bị OOM), chỉ số suy giảm vận tốc SRI Manhattan đạt $53.21\%$, và tương quan mưa lớn làm tăng $21.2\%$ tai nạn.
     - **Minh (TV 4):** Trình bày cơ chế Watermarking 10 phút cứu sống $77.91\%$ gói tin trễ ($575$ gói), hợp nhất Lambda Serving Layer không trùng lặp, và luồng cảnh báo Spark $\to$ Kafka $\to$ FastAPI $\to$ trình duyệt qua Server-Sent Events, và kỹ thuật Geohash Grid giúp phục vụ bản đồ từ $1,915,979$ điểm GPS hợp lệ trong $11.05\text{ ms}$ (cache).

3. **Khi thực hiện Demo trực tiếp (Live Demo):**
   - Minh (TV 4) mở giao diện Web tại `http://localhost:8000`.
   - Lần lượt chuyển qua các Tab theo đúng nhịp thuyết minh của từng thành viên, chỉ tay vào các biểu đồ và số liệu thực tế để chứng minh hệ thống hoạt động thật 100%.

---

*Chúc toàn thể 4 thành viên nhóm BTL IT4931 tự tin, đồng lòng và đạt điểm số tối đa (A+) trong buổi bảo vệ!*
