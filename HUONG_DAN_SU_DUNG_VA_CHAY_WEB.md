# HƯỚNG DẪN CÀI ĐẶT, VẬN HÀNH HỆ THỐNG & CHẠY BẢNG ĐIỀU KHIỂN WEB (STREAMLIT DASHBOARD)

> **Học phần:** IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (GVHD: TS. Vũ Tuyết Trinh - HUST)  
> **Đề tài:** Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực  
> **Kiến trúc:** Lambda Architecture (Hadoop HDFS, Apache Kafka, Apache Spark, Elasticsearch 8.12, PostgreSQL 15 & Streamlit)  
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
| **Trụ cột 4** | **Bùi Anh Minh** | `202400059` | Pipeline Spark Structured Streaming với Event-Time Watermarking 10 phút; Cửa sổ trượt 5 phút phát hiện kẹt xe Times Square; Tầng phục vụ Lambda Serving Layer (< 100ms); Phát triển Web Dashboard Streamlit 4 Tab & Điều phối Demo trực tiếp. |

---

## 2. LIÊN KẾT TẢI DỮ LIỆU ĐẦU VÀO TỪ GOOGLE DRIVE & CẤU TRÚC THƯ MỤC DATA/ (BẮT BUỘC)

> [!IMPORTANT]
> **TẠI SAO BẮT BUỘC PHẢI TẢI DỮ LIỆU KHI MỚI CLONE REPOSITORY?**  
> 1. **Tuân thủ quy chuẩn kỹ thuật Big Data:** Kho mã nguồn Git chỉ lưu trữ code, kịch bản hạ tầng và các tệp báo cáo kỹ thuật. Tuyệt đối **không commit trực tiếp 4.88 GB dữ liệu thô (84.52 triệu dòng qua 29 tệp)** lên GitHub (đã được cấu hình trong `.gitignore`). Khi clone repo mới về máy cá nhân, thư mục `data/` chỉ có các tệp giữ chỗ `.gitkeep`.  
> 2. **Đối với việc chạy Web Dashboard (`app.py`):** Giao diện Web hiển thị các bảng phục vụ Serving Layer (263 khu vực TLC, ma trận IQR, chuỗi thời gian 366 ngày, 974 ô lưới Geohash tai nạn). Các bảng kết quả phân tích này bắt nguồn từ việc xử lý các tệp dữ liệu thô. Nếu không có dữ liệu để hệ thống nạp/sinh kết quả, giao diện Web sẽ không có dữ liệu để hiển thị.  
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
pip install -r requirements.txt
```
*(Các thư viện chính gồm: `streamlit>=1.32.0`, `duckdb>=1.0.0`, `pydeck>=0.8.0`, `pandas>=2.2.0`, `matplotlib>=3.8.0`, `seaborn>=0.13.0`, `shapely>=2.0.0`, `requests>=2.31.0`)*

### Bước 3.3: Chạy ứng dụng Web Streamlit
Chỉ cần thực thi duy nhất 1 câu lệnh sau:
```bash
streamlit run src/04_streaming_dashboard/app.py
```

Trình duyệt web sẽ tự động mở tại địa chỉ:
👉 **`http://localhost:8501`**

---

## 4. CẨM NANG SỬ DỤNG 4 TAB CHỨC NĂNG TRÊN GIAO DIỆN WEB

Bảng điều khiển được tổ chức khoa học theo quy chuẩn công nghiệp, gồm **Thanh Banner KPI Đầu Trang** và **4 Tab chức năng độc lập**:

```text
┌──────────────────────────────────────────────────────────────────────────────────┐
│  BANNER KPI ĐẦU TRANG: Volume 84.52M | Nén HDFS 6.41x | Kafka Stream | Kẹt xe 67/263 │
├─────────────────┬──────────────────┬───────────────────┬─────────────────────────┤
│ Tab 1: Hạ Tầng  │ Tab 2: Bản Đồ    │ Tab 3: Điểm Nóng  │ Tab 4: Luồng Trực Tiếp  │
│ 3V & Lambda     │ Nhiệt 2D Tinh Gọn│ IQR & Tương Quan  │ & Watermarking 10 Phút  │
└─────────────────┴──────────────────┴───────────────────┴─────────────────────────┘
```

### 4.1. Thanh Banner KPI Đầu Trang (Top Visual Hierarchy)
- **Quy mô Dữ liệu (Volume):** `84.52M` bản ghi / `4.88 GB` đĩa (`41.17M` chuyến taxi + `2.16M` va chạm NYPD + `8,784` mốc giờ thời tiết).
- **Hệ số Nén Hồ HDFS:** `6.41x` (Dữ liệu taxi thô CSV `4.14 GB` được nén Snappy Parquet còn `660.9 MB`, tiết kiệm $84.4\%$ dung lượng đĩa).
- **Luồng Kafka (Velocity):** Đã thu nạp và xử lý `9,500` sự kiện qua cơ chế Watermarking 10 phút.
- **Điểm nóng Kẹt xe:** `67/263` khu vực TLC đang có cảnh báo vượt ngưỡng IQR (`CRITICAL`).
- **Độ trễ Phục vụ (Serving Latency):** `11.05 ms` (cached serving layer, Đạt chuẩn SLA $< 100\text{ ms}$ nhờ Server-side Geohash Grid và Cache; nhanh hơn $9.4\times$ so với quét GPS thô $103.68\text{ ms}$).
- **Tác động Mưa lớn:** Giảm vận tốc toàn đô thị `-5.92%` và làm gia tăng tai nạn giao thông `+21.2%`.

---

### 4.2. Tab 1: Bức Tranh Hạ Tầng 3V & Kiến Trúc Lambda
* **Mục tiêu:** Chứng minh nền tảng Big Data phân tán vững chắc của Trụ cột 1 và Trụ cột 2.
* **Các thành phần chính:**
  1. **Sơ đồ luồng dữ liệu Lambda 3 tầng:** Mô tả rõ dòng chảy dữ liệu từ Data Ingestion $\to$ Batch Layer (HDFS/Spark SQL) & Speed Layer (Kafka/Spark Streaming) $\to$ Serving Layer (Elasticsearch/PostgreSQL).
  2. **Bảng trạng thái 10 dịch vụ Docker:** Kiểm soát tình trạng hoạt động của NameNode, 2 DataNodes, Spark Master, 2 Workers, Kafka, Zookeeper, Elasticsearch và Postgres.
  3. **Lưu trữ HDFS & Chịu lỗi:** Minh họa 53 Logical Blocks (106 Physical Blocks với `Replication = 2`) và cơ chế đọc liên tục (Zero-Downtime Read) khi một DataNode bị sập.
  4. **Biểu đồ Chuỗi thời gian 366 ngày (Năm nhuận 2024):** Hiển thị đường trung bình trượt 7 ngày (`MA_7`) và 28 ngày (`MA_28`) tính bằng Spark SQL Window Functions, chỉ ra quy luật vận tốc giảm sâu vào mùa lễ hội cuối năm (tháng 11–12).

---

### 4.3. Tab 2: Bản Đồ Nhiệt 2D Đa Tầng Tinh Gọn (Geospatial Serving Heatmap)
* **Mục tiêu:** Trực quan hóa không gian địa lý 2D phẳng (`pitch=0`), phản hồi siêu tốc dưới $0.1$ giây theo đúng cam kết với cô Trinh (không sa đà vào hiệu ứng 3D rườm rà).
* **Các thành phần chính:**
  1. **Bộ lọc tương tác:** Lọc theo Quận (`Borough`), bật/tắt lớp tai nạn NYPD, hoặc chỉ hiển thị các vùng đang kẹt xe.
  2. **Lớp 1 — 263 Vùng Đón khách TLC (Choropleth Centroids):**
     - 🟢 **Xanh lá ($\ge 25\text{ km/h}$):** Giao thông thông thoáng, lưu thông tự do.
     - 🟠 **Vàng cam ($15 \div 25\text{ km/h}$):** Mật độ trung bình, lưu thông chậm.
     - 🔴 **Đỏ rực ($< 15\text{ km/h}$ hoặc vượt ngưỡng IQR):** Tắc nghẽn nghiêm trọng (Garment District, Times Square, Upper East Side...).
  3. **Lớp 2 — Lưới Geohash Grid Tai Nạn NYPD:** Rút gọn $1,915,979$ điểm GPS hợp lệ (từ $2.16\text{M}$ vụ va chạm) thành **974 ô lưới đại diện** ($\sim 1.1\text{ km}$), giúp tầng phục vụ cache phản hồi chỉ trong **$11.05\text{ ms}$**.
  4. **Bảng Danh sách Điểm nóng & Top 10 Hành lang O-D:** Tra cứu nhanh các tuyến đường đông đúc nhất thành phố (ví dụ: Tuyến nội vùng Upper East Side `237 -> 236` và tuyến liên vùng Sân bay JFK `132 -> 161`).

---

### 4.4. Tab 3: Giám Sát Điểm Nóng Ùn Tắc IQR & Tương Quan Đa Nguồn (Variety)
* **Mục tiêu:** Minh chứng thuật toán thống kê phân vị minh bạch và phân tích đa biến của Trụ cột 3.
* **Các thành phần chính:**
  1. **Bộ tra cứu Ma trận 6,312 Ngưỡng Động IQR:**
     - Cho phép chọn bất kỳ Quận nào, Khung giờ nào ($0..23\text{h}$) và Mã vùng nào ($1..263$).
     - Hiển thị ngay tức thì 6 chỉ số phân vị chuẩn xác: $P_{10}$, $Q_1$, Trung vị $Q_2$, $Q_3$, Khoảng $\text{IQR} = Q_3 - Q_1$, và Ngưỡng kích hoạt kẹt xe $T_{\text{congestion}} = Q_1 - 0.5\times\text{IQR}$.
  2. **Chỉ số Suy giảm Vận tốc SRI (Speed Reduction Index):**
     - Đồ thị đối sánh 24 giờ của Manhattan: Vận tốc ban đêm đạt $28.64\text{ km/h}$, đến giờ cao điểm chiều ($17\text{h}–19\text{h}$) tụt xuống $13.26\text{ km/h}$, tương ứng mức suy giảm **$\mathbf{53.21\%}$**.
  3. **Phân tích Tương quan Đa nguồn (Variety Join):**
     - Chứng minh mưa lớn ($> 5\text{ mm/h}$) làm giảm vận tốc trung bình tại Manhattan từ $18.59\text{ km/h}$ xuống $17.49\text{ km/h}$ ($-5.92\%$) và tăng tần suất tai nạn từ $1.65 \to 2.00\text{ vụ/giờ}$ ($p < 0.05$).
     - Tần suất va chạm giao thông tăng từ $1.65$ lên $2.00$ vụ/giờ ($+21.2\%$).

---

### 4.5. Tab 4: Giám Sát Luồng Thời Gian Thực & Watermarking 10 Phút
* **Mục tiêu:** Trình diễn năng lực xử lý luồng tốc độ cao và khả năng chịu lỗi của Trụ cột 4.
* **Các thành phần chính:**
  1. **Bảng điều khiển Mô phỏng Kafka:** Nút bấm phát luồng sự kiện đêm Giao thừa và bật tự động cập nhật dữ liệu.
  2. **Hiệu năng Event-Time Watermarking 10 Phút:**
     - Hiển thị tỷ lệ cứu sống dữ liệu trễ mạng 4G đạt **$77.91\%$** ($575$ gói tin trễ $\le 10$ phút được giữ lại đưa vào State Store).
     - Loại bỏ chính xác $163$ gói tin trễ quá hạn ($> 10$ phút) để giải phóng RAM Executor, triệt tiêu nguy cơ OOM.
  3. **Dòng Cảnh Báo Tức Thời từ Elasticsearch (`traffic_realtime_alerts` Live Feed):** Cập nhật danh sách các vùng vừa bị gắn cờ `CRITICAL` và `WARNING` theo từng cửa sổ trượt 5 phút.

---

## 5. HƯỚNG DẪN VẬN HÀNH TRỌN VẸN CỤM HẠ TẦNG PHÂN TÁN & PHÂN CÔNG CHỈNH SỬA WEB

Phần này hướng dẫn chi tiết quy trình thực thi End-to-End từ khâu nạp dữ liệu thô, ETL làm sạch, phân tích Spark Batch đến phát luồng Kafka, đồng thời **chỉ định rõ ràng từng thành viên phụ trách Tab nào trên giao diện Web, cần mở file nào trong `src/04_streaming_dashboard/` để sửa đổi hoặc cá nhân hóa**.

### Bảng Tra Cứu Phân Công Chỉnh Sửa Giao Diện Web Giữa 4 Thành Viên:

| Thành viên | Trụ cột đảm nhiệm | Tab Web phụ trách | Tệp mã nguồn Web cần mở để chỉnh sửa |
| :--- | :--- | :--- | :--- |
| **Lưu Phúc Bảo** *(Lead)* | Trụ cột 1: HDFS & Kafka | **Tab 1:** Hạ tầng 3V & Kiến trúc Lambda | `src/04_streaming_dashboard/dashboard_tabs_1_2.py` (hàm `render_tab1_infrastructure_3v`) |
| **Nguyễn Hùng Anh** | Trụ cột 2: NoSQL & Spark ETL | **Tab 1** (Phễu ETL) & **Tab 2** (Lưới Geohash tai nạn) | `src/04_streaming_dashboard/dashboard_tabs_1_2.py` (hàm `render_tab2_geospatial_heatmap`) |
| **Đặng Trung Hiếu** | Trụ cột 3: Spark Batch & IQR | **Tab 3:** Điểm nóng IQR & Tương quan Đa nguồn | `src/04_streaming_dashboard/dashboard_tabs_3_4.py` (hàm `render_tab3_congestion_monitor`) & Tab 1 (MA 366 ngày) |
| **Bùi Anh Minh** | Trụ cột 4: Streaming & Serving | **Banner KPI**, **Tab 2** (Bản đồ 2D) & **Tab 4** (Live Stream) | `src/04_streaming_dashboard/app.py`, `ui_components.py` & `dashboard_tabs_3_4.py` (`render_tab4_live_stream`) |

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
- **Tab Web phụ trách:** **Tab 1: Bức tranh Hạ tầng 3V & Kiến trúc Lambda**.
- **Tệp mã nguồn cần mở:** [`src/04_streaming_dashboard/dashboard_tabs_1_2.py`](file:///D:/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam/src/04_streaming_dashboard/dashboard_tabs_1_2.py) $\to$ Hàm `render_tab1_infrastructure_3v(data)`.
- **Nội dung cần rà soát & chỉnh sửa:**
  1. *Bảng 15 Dịch vụ Cụm Docker:* Rà soát danh sách cấu hình `check_live_cluster_services()` trong `ui_components.py` nếu nhóm có thay đổi cổng mạng (Port) trong `docker-compose.yml`.
  2. *Thẻ KPI Hạ tầng HDFS:* Kiểm tra các số liệu thông lượng đọc/ghi HDFS (MB/s), tỷ lệ nén Parquet vs CSV ($6.41\times$), số khối logic (53 blocks) và vật lý (106 blocks trên DataNode 1 & 2).
  3. *Trình diễn trong buổi bảo vệ:* Bảo chịu trách nhiệm trực tiếp mở Tab 1 để thuyết minh về kiến trúc phân tán HDFS và cơ chế chịu lỗi DataNode cho hội đồng.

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
- **Tab Web phụ trách:** **Tab 1 (Phần ETL làm sạch)** & **Tab 2 (Lớp Lưới Địa Lý Geohash Grid Tai Nạn NYPD)**.
- **Tệp mã nguồn cần mở:** [`src/04_streaming_dashboard/dashboard_tabs_1_2.py`](file:///D:/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam/src/04_streaming_dashboard/dashboard_tabs_1_2.py) $\to$ Hàm `render_tab2_geospatial_heatmap(data)`.
- **Nội dung cần rà soát & chỉnh sửa:**
  1. *Lớp Lưới Geohash Grid:* Tại dòng 163–177 của `dashboard_tabs_1_2.py`, Hùng Anh có thể tùy chỉnh bán kính chấm hiển thị (`get_radius=120`), màu sắc ô lưới hoặc độ trong suốt của 974 ô tai nạn NYPD.
  2. *Tọa độ tâm thực tế:* Rà soát tệp `reports/p02_taxi_zone_centroids.json` để chắc chắn 263 tọa độ tâm `(centroid_lat, centroid_lon)` hiển thị chuẩn xác trên bản đồ New York, không bị lệch ra ngoài biển hay sang bang khác.
  3. *Trình diễn trong buổi bảo vệ:* Hùng Anh chịu trách nhiệm thuyết minh về việc dùng Geohash Grid Aggregation rút gọn $1,915,979$ điểm GPS tai nạn hợp lệ thành $974$ ô lưới để Web phục vụ trong $11.05\text{ ms}$ (cache) mà không bị treo trình duyệt.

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
- **Tab Web phụ trách:** **Tab 3: Giám Sát Điểm Nóng Ùn Tắc IQR & Tương Quan Đa Nguồn** và **Biểu đồ Chuỗi thời gian 366 ngày ở Tab 1**.
- **Tệp mã nguồn cần mở:**
  - [`src/04_streaming_dashboard/dashboard_tabs_3_4.py`](file:///D:/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam/src/04_streaming_dashboard/dashboard_tabs_3_4.py) $\to$ Hàm `render_tab3_congestion_monitor(data)`.
  - [`src/04_streaming_dashboard/dashboard_tabs_1_2.py`](file:///D:/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam/src/04_streaming_dashboard/dashboard_tabs_1_2.py) $\to$ Đoạn vẽ `ts_df` (dòng 80–97) và Bảng Top 10 Hành lang O-D (dòng 224–239).
- **Nội dung cần rà soát & chỉnh sửa:**
  1. *Bộ tra cứu Ma trận 6,312 Ngưỡng IQR (Tab 3):* Rà soát cách hiển thị các chỉ số phân vị $P_{10}, Q_1, Q_2, Q_3, \text{IQR}$ và công thức ngưỡng kẹt xe $T_{\text{congestion}} = Q_1 - 0.5\times\text{IQR}$ để giải thích tường minh cho hội đồng.
  2. *Chỉ số suy giảm vận tốc SRI:* Kiểm tra đồ thị sụt giảm vận tốc 24 giờ của Manhattan (sụt giảm $53.21\%$ lúc 18h).
  3. *Tương quan Đa nguồn (Variety Join):* Rà soát số liệu mưa lớn $> 5\text{ mm/h}$ làm giảm $5.92\%$ vận tốc và làm tăng $21.2\%$ số vụ va chạm giao thông.
  4. *Trình diễn trong buổi bảo vệ:* Hiếu trực tiếp thuyết minh Tab 3, thao tác chọn thử 1 vùng (ví dụ Zone 100 Garment District lúc 18h) để chứng minh tính ưu việt của thuật toán IQR so với Machine Learning hộp đen.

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

# 5. Khởi động Web Dashboard Streamlit
streamlit run src/04_streaming_dashboard/app.py
```
*Sản phẩm đầu ra sinh ra:* `reports/p04_watermark_late_data_stats.json`, `reports/p04_realtime_congestion_alerts.parquet`, `reports/p04_unified_zone_serving_view.parquet`, `reports/p04_lambda_serving_benchmark.json`, và toàn bộ ứng dụng Web.

#### 2. Phân hệ Web phụ trách & Phần cần chỉnh sửa (Bùi Anh Minh cần làm gì trên Web?):
- **Phân hệ Web phụ trách:** **Tổng thể Khung điều hướng Web (`app.py`)**, **Thanh Banner KPI đầu trang**, **Bản đồ 2D PyDeck (Tab 2)** và **Tab 4: Luồng Thời Gian Thực & Watermarking 10 Phút**.
- **Tệp mã nguồn cần mở:**
  - [`src/04_streaming_dashboard/app.py`](file:///D:/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam/src/04_streaming_dashboard/app.py) $\to$ Cấu hình trang, bố cục wide, thanh Sidebar.
  - [`src/04_streaming_dashboard/ui_components.py`](file:///D:/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam/src/04_streaming_dashboard/ui_components.py) $\to$ Hàm `render_kpi_banner(...)`.
  - [`src/04_streaming_dashboard/dashboard_tabs_3_4.py`](file:///D:/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam/src/04_streaming_dashboard/dashboard_tabs_3_4.py) $\to$ Hàm `render_tab4_live_stream(data)`.
- **Nội dung cần rà soát & chỉnh sửa:**
  1. *Thanh Banner KPI:* Chỉnh sửa các thẻ Metric card đầu trang nếu cần nhấn mạnh thêm các số liệu ấn tượng khác của nhóm.
  2. *Bản đồ nhiệt 2D (Tab 2):* Kiểm tra màu sắc phân tầng vận tốc: Xanh ($\ge 25\text{ km/h}$), Vàng ($15 \div 25\text{ km/h}$), Đỏ ($< 15\text{ km/h}$ hoặc vượt ngưỡng IQR), tooltip hiển thị khi rê chuột vào từng vùng.
  3. *Tab 4 Luồng trực tiếp:* Kiểm tra hoạt động của nút bấm kích hoạt mô phỏng, bảng theo dõi Watermarking (On-time 9,031, Accepted 575, Evicted 163) và danh sách cảnh báo kẹt xe tức thời từ Elasticsearch.
  4. *Điều phối kịch bản Live Demo:* Minh là người trực tiếp cầm chuột điều khiển màn hình máy chiếu, chuyển lần lượt qua các Tab khớp với lời nói của Bảo $\to$ Anh $\to$ Hiếu $\to$ Minh trong 4 phút bảo vệ trước hội đồng.

---

### Bước 5.6: Quy trình Kiểm tra Lại Web Sau Khi Bất Kỳ Thành Viên Nào Sửa Code
Mỗi khi một thành viên sửa code giao diện trong thư mục `src/04_streaming_dashboard/`, hãy chạy 2 lệnh sau để đảm bảo không làm gãy hệ thống:

```bash
# 1. Kiểm tra không có lỗi cú pháp hoặc KeyError bằng chế độ Headless:
python src/04_streaming_dashboard/app.py --verify-headless

# 2. Chạy lại Web để xem trực quan kết quả trên trình duyệt:
streamlit run src/04_streaming_dashboard/app.py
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

### Lệnh 2: Kiểm tra tính sẵn sàng của Web Dashboard ở chế độ Headless (Không cần mở trình duyệt)
```bash
python src/04_streaming_dashboard/app.py --verify-headless
```
*Kết quả kỳ vọng:*
```text
[*] 1. Bảng hợp nhất Serving View (263 khu vực TLC): 263 dòng (NULL: 0)
[*] 2. Lưới Geohash Grid NYPD Crashes: 974 ô lưới
[*] 3. Bảng cảnh báo thời gian thực: 4540 dòng
[*] 4. Thống kê Watermarking: On-Time=9031, Accepted=575, Evicted=163
[*] 5. Chuỗi thời gian 366 ngày: 366 ngày | Ma trận O-D: 49069 hành lang
[*] 6. Ma trận 6,312 Ngưỡng IQR: 6312 phân nhóm
[+] TẤT CẢ 6 HẠNG MỤC DỮ LIỆU CỦA 4 TAB DASHBOARD ĐỀU HỢP LỆ 100%!
```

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
- **Hiện tượng:** Báo lỗi xung đột cổng `8501`, `9200`, `9000` hoặc `5432`.
- **Cách khắc phục:**
  - Nếu cổng `8501` bị chiếm bởi phiên Streamlit cũ:
    ```bash
    streamlit run src/04_streaming_dashboard/app.py --server.port 8502
    ```
  - Nếu các cổng khác bị chiếm, kiểm tra tiến trình đang chiếm cổng bằng `netstat -ano | findstr :<PORT>` và tắt tiến trình đó.

---

## 8. KỊCH BẢN THUYẾT TRÌNH & CHIẾN THUẬT GHI ĐIỂM TỐI ĐA TRƯỚC HỘI ĐỒNG

Khi đứng trước Hội đồng của **TS. Vũ Tuyết Trinh**, nhóm cần tuân thủ 3 nguyên tắc vàng:

1. **Khẳng định tính chất chuyên môn ngay từ đầu:**
   > *"Kính thưa Cô và Hội đồng, nhóm em tuân thủ nghiêm ngặt định hướng của Cô: Tập trung đào sâu vào bản chất kiến trúc lưu trữ và xử lý phân tán dữ liệu lớn (HDFS, Kafka, Spark, Elasticsearch, Lambda Serving), giải quyết bài toán bằng thống kê phân tán và IQR, hoàn toàn không sa đà vào Machine Learning hay Deep Learning hình thức."*

2. **Khi từng thành viên trình bày (3 phút/người):**
   - **Nói thẳng vào số liệu định lượng và bản chất công nghệ:**
     - **Bảo (TV 1):** Nêu rõ tại sao chọn HDFS Block 128MB, hệ số nhân bản `Replication = 2`, hệ số nén Snappy Parquet $6.41\times$, và cơ chế băm partition Kafka theo `PULocationID`.
     - **Anh (TV 2):** Nêu rõ tại sao chọn MongoDB (hỗ trợ GeoJSON, CP trong định lý CAP), phễu làm sạch Spark ETL giữ lại $94.82\%$, và dùng thuật toán STRtree Spatial Join khôi phục $456,990$ vụ tai nạn NYPD.
     - **Hiếu (TV 3):** Trình bày sự ưu việt của giải thuật tóm tắt luồng Greenwald-Khanna `percentile_approx` (tính phân vị trong 1 lượt quét mà không bị OOM), chỉ số suy giảm vận tốc SRI Manhattan đạt $53.21\%$, và tương quan mưa lớn làm tăng $21.2\%$ tai nạn.
     - **Minh (TV 4):** Trình bày cơ chế Watermarking 10 phút cứu sống $77.91\%$ gói tin trễ ($575$ gói), hợp nhất Lambda Serving Layer không trùng lặp, và kỹ thuật Geohash Grid giúp Streamlit phục vụ bản đồ từ $1,915,979$ điểm GPS hợp lệ trong $11.05\text{ ms}$ (cache).

3. **Khi thực hiện Demo trực tiếp (Live Demo):**
   - Minh (TV 4) mở giao diện Web tại `http://localhost:8501`.
   - Lần lượt chuyển qua các Tab theo đúng nhịp thuyết minh của từng thành viên, chỉ tay vào các biểu đồ và số liệu thực tế để chứng minh hệ thống hoạt động thật 100%.

---

*Chúc toàn thể 4 thành viên nhóm BTL IT4931 tự tin, đồng lòng và đạt điểm số tối đa (A+) trong buổi bảo vệ!*
