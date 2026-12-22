# KỊCH BẢN DEMO BẢO VỆ BÀI TẬP LỚN (LIVE DEMO & DEFENSE SCRIPT)
## HỌC PHẦN: LƯU TRỮ VÀ XỬ LÝ DỮ LIỆU LỚN (IT4931)

> **Giảng viên hướng dẫn:** TS. Vũ Tuyết Trinh  
> **Đơn vị:** Trường Công nghệ Thông tin và Truyền thông (SOICT) — Đại học Bách khoa Hà Nội  
> **Đề tài:** Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực  
> **Kiến trúc:** Lambda Architecture (Hadoop HDFS, Apache Kafka, Apache Spark, Elasticsearch 8.12, PostgreSQL 15, Spark ML, FastAPI + React)  
> **Tổng thời lượng thuyết trình & Demo:** **12 — 15 Phút** (Trung bình 3 phút/thành viên + 2 phút mở đầu/kết luận + Q&A)  
> **Nhóm thực hiện (4 thành viên):**  
> 1. **Lưu Phúc Bảo** *(Nhóm trưởng)* — MSSV: `202416131` (Trụ cột 1: Hạ tầng Cụm Docker, Hồ dữ liệu HDFS, Kafka Ingestion)  
> 2. **Nguyễn Hùng Anh** — MSSV: `202416113` (Trụ cột 2: CSDL NoSQL MongoDB, Spark ETL & STRtree Spatial Join khôi phục NYPD)  
> 3. **Đặng Trung Hiếu** — MSSV: `202416201` (Trụ cột 3: Động cơ Spark Batch, Thuật toán Greenwald-Khanna 6,312 Ngưỡng IQR)  
> 4. **Bùi Anh Minh** — MSSV: `202400059` (Trụ cột 4: Spark Structured Streaming, Watermarking 10m, Dashboard Web & Điều phối)  

---

## MỤC LỤC KỊCH BẢN DEMO
1. [CHECKLIST CHUẨN BỊ KỸ THUẬT TRƯỚC GIỜ BẢO VỆ (PRE-DEMO CHECKLIST)](#1-checklist-chuẩn-bị-kỹ-thuật-trước-giờ-bảo-vệ)
2. [SƠ ĐỒ PHÂN BỔ THỜI GIAN & ĐIỀU PHỐI MÀN HÌNH (TIMELINE MATRIX)](#2-sơ-đồ-phân-bổ-thời-gian--điều-phối-màn-hình)
3. [KỊCH BẢN THUYẾT MINH CHI TIẾT THEO TỪNG THÀNH VIÊN](#3-kịch-bản-thuyết-minh-chi-tiết-theo-từng-thành-viên)
   - [3.1. Mở đầu: Tuyên ngôn Định vị Đề tài (1.5 phút — Lưu Phúc Bảo)](#31-mở-đầu-tuyên-ngôn-định-vị-đề-tài-15-phút--lưu-phúc-bảo)
   - [3.2. Demo Trụ Cột 1: Hạ Tầng Cụm Docker, HDFS Data Lake & Kafka Ingestion (3 phút — Lưu Phúc Bảo)](#32-demo-trụ-cột-1-hạ-tầng-cụm-docker-hdfs-data-lake--kafka-ingestion-3-phút--lưu-phúc-bảo)
   - [3.3. Demo Trụ Cột 2: NoSQL MongoDB, Spark ETL & Khôi Phục Không Gian NYPD (3 phút — Nguyễn Hùng Anh)](#33-demo-trụ-cột-2-nosql-mongodb-spark-etl--khôi-phục-không-gian-nypd-3-phút--nguyễn-hùng-anh)
   - [3.4. Demo Trụ Cột 3: Động Cơ Spark Batch, Thuật Toán Phân Vị IQR & Đa Nguồn Variety (3 phút — Đặng Trung Hiếu)](#34-demo-trụ-cột-3-động-cơ-spark-batch-thuật-toán-phân-vị-iqr--đa-nguồn-variety-3-phút--đặng-trung-hiếu)
   - [3.5. Demo Trụ Cột 4: Spark Streaming Watermarking 10m & Bản Đồ Phục Vụ 2D (3 phút — Bùi Anh Minh)](#35-demo-trụ-cột-4-spark-streaming-watermarking-10m--bản-đồ-phục-vụ-2d-3-phút--bùi-anh-minh)
   - [3.6. Kết luận & Chuyển giao phần Vấn đáp (1.5 phút — Lưu Phúc Bảo & Cả nhóm)](#36-kết-luận--chuyển-giao-phần-vấn-đáp-15-phút--lưu-phúc-bảo--cả-nhóm)
4. [BỘ CÂU HỎI VẤN ĐÁP DỰ ĐOÁN & CHIẾN THUẬT PHÒNG THỦ (FAQ DEFENSE STRATEGY)](#4-bộ-câu-hỏi-vấn-đáp-dự-đoán--chiến-thuật-phòng-thủ)
5. [CÁC QUY TẮC "SỐNG CÒN" ĐỂ ĐẠT ĐIỂM TỐI ĐA (A+)](#5-các-quy-tắc-sống-còn-để-đạt-điểm-tối-đa-a)

---

## 1. CHECKLIST CHUẨN BỊ KỸ THUẬT TRƯỚC GIỜ BẢO VỆ

Để buổi Demo không xảy ra bất kỳ sự cố ngoài ý muốn nào (Lag mạng, đơ máy, lỗi cổng, sập container), nhóm trưởng và người điều khiển màn hình (Minh) cần kiểm tra kỹ checklist sau trước khi bước vào phòng bảo vệ:

- [ ] **Môi trường máy tính:** Dùng laptop của **Bùi Anh Minh** (đã test mượt Web Dashboard và kết nối Docker). Cắm sạc pin, mang chuột rời và đầu chuyển HDMI.
- [ ] **Chạy lệnh tự kiểm thử trước khi lên bục (Pre-flight Validation):**
  ```powershell
  cd D:\Hust\Junior_year\First_semester\IT4931\IT4931-Project-TrafficJam
  
  # 1. Kiểm tra toàn bộ 24/24 Test Cases tự động (Đảm bảo tất cả đều OK):
  python -m unittest discover -s src -p "test_*.py"
  
  # 2. Kiểm thử backend Web Dashboard (REST API + nối lại luồng SSE):
  python -m unittest discover -s backend/tests -t .
  ```
  *(Khi cả hai lệnh đều in `OK`, mã nguồn sẵn sàng.)*
- [ ] **Mở sẵn 5 Tab trình duyệt theo thứ tự từ trái sang phải:**
  1. **Tab 1 (Trung tâm Demo):** Web Dashboard $\to$ `http://localhost:8000`
  2. **Tab 2 (Chứng minh HDFS):** Hadoop NameNode UI $\to$ `http://localhost:9870`
  3. **Tab 3 (Chứng minh Spark):** Spark Master UI $\to$ `http://localhost:8080`
  4. **Tab 4 (Chứng minh Kafka):** Kafka UI Dashboard $\to$ `http://localhost:8085`
  5. **Tab 5 (Chứng minh Elasticsearch):** Elasticsearch Cluster Health $\to$ `http://localhost:9200/_cluster/health?pretty`
- [ ] **Khởi động sẵn Web Dashboard trên Terminal:**
  ```powershell
  cd frontend; npm run build; cd ..
  uvicorn backend.app.main:app --port 8000
  ```
  Góc phải đầu trang phải hiện **"Trực tiếp từ Kafka"** nếu demo luồng thật (Kafka + Spark Streaming đang chạy);
  nếu hiện **"Phát lại bản lưu"** thì dashboard đang phát lại 64 cửa sổ đã lưu, vẫn demo được đầy đủ.

---

## 2. SƠ ĐỒ PHÂN BỔ THỜI GIAN & ĐIỀU PHỐI MÀN HÌNH

| Mốc thời gian | Người trình bày | Nội dung trọng tâm | Màn hình trình chiếu (Minh điều khiển chuột) |
| :---: | :---: | :--- | :--- |
| **00:00 — 01:30**<br>*(1.5 phút)* | **Lưu Phúc Bảo** *(Lead)* | Mở đầu, tuyên ngôn kiến trúc Big Data, giới thiệu quy mô đề tài & 4 trụ cột. | **Slide tiêu đề** $\to$ Chuyển sang Web Dashboard (`localhost:8000`), chỉ vào **4 chỉ số đầu trang**. |
| **01:30 — 04:30**<br>*(3.0 phút)* | **Lưu Phúc Bảo** *(TV 1)* | **Trụ cột 1:** Hồ dữ liệu HDFS, băm khối 128MB, chịu lỗi sập Node, Benchmark I/O, Kafka Producer. | **Tab Hệ thống:** bảng trạng thái container, quy mô lưu trữ HDFS $\to$ Chuyển nhanh sang **NameNode UI** (`localhost:9870`). |
| **04:30 — 07:30**<br>*(3.0 phút)* | **Nguyễn Hùng Anh** *(TV 2)* | **Trụ cột 2:** NoSQL MongoDB, Spark ETL làm sạch 41.17M chuyến xe, Spatial Join STRtree cứu 456K vụ tai nạn NYPD, Geohash Grid. | **Tab Hệ thống:** quy mô dữ liệu sau làm sạch $\to$ **Tab Bản đồ điểm nghẽn:** lớp mật độ tai nạn NYPD trên 263 khu vực TLC. |
| **07:30 — 10:30**<br>*(3.0 phút)* | **Đặng Trung Hiếu** *(TV 3)* | **Trụ cột 3:** Động cơ Spark Batch, Chuỗi thời gian 366 ngày, Ma trận 6,312 ngưỡng IQR không thiên vị, Tương quan Đa nguồn mưa lớn. | **Tab Ngưỡng và lịch sử:** tra phân vị $Q_1, Q_3, \text{IQR}$, bản đồ nhiệt SRI, xu hướng 366 ngày $\to$ **Tab Dự báo bằng SparkML**. |
| **10:30 — 13:30**<br>*(3.0 phút)* | **Bùi Anh Minh** *(TV 4)* | **Trụ cột 4:** Spark Structured Streaming, Watermarking 10m cứu tin trễ, Sliding Window 5m, Web Dashboard 2D phẳng siêu tốc. | **Tab Luồng thời gian thực:** bấm phát sự kiện vào Kafka, chỉ vào thanh Watermark, dòng cảnh báo SSE $\to$ **Tab Bản đồ điểm nghẽn** (bật "Bám theo luồng"). |
| **13:30 — 15:00**<br>*(1.5 phút)* | **Cả nhóm** | Khẳng định tính hoàn thiện thực nghiệm, cảm ơn Cô và Hội đồng, sẵn sàng trả lời vấn đáp. | Trả màn hình về **chỉ số đầu trang** và sẵn sàng mở terminal/code theo yêu cầu của Cô. |

---

## 3. KỊCH BẢN THUYẾT MINH CHI TIẾT THEO TỪNG THÀNH VIÊN

### 3.1. Mở đầu: Tuyên ngôn Định vị Đề tài (1.5 phút — Lưu Phúc Bảo)

* **Người nói:** **Lưu Phúc Bảo** (Đứng thẳng, giọng nói tự tin, đĩnh đạc).
* **Người hỗ trợ màn hình (Minh):** Chiếu Web Dashboard `http://localhost:8000`, để con trỏ chuột ở khu vực **chỉ số đầu trang**.

> **Lời thoại của Bảo:**
> 
> *"Kính thưa Cô giáo hướng dẫn — Tiến sĩ Vũ Tuyết Trinh, cùng toàn thể quý Thầy Cô trong Hội đồng chấm Bài tập lớn môn Lưu Trữ Và Xử Lý Dữ Liệu Lớn IT4931!*
> 
> *Em là **Lưu Phúc Bảo**, đại diện nhóm sinh viên thực hiện đề tài: **'Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực'**.*
> 
> *Ngay từ ngày đầu bắt tay vào nghiên cứu, nhóm em đã quán triệt sâu sắc định hướng chuyên môn cốt lõi của Cô: **Học phần IT4931 là môn học về Kiến Trúc Lưu Trữ và Xử Lý Phân Tán Dữ Liệu Lớn. Do đó, toàn bộ hệ thống của nhóm em tập trung tuyệt đối vào việc giải quyết bài toán Big Data thực chiến bằng: Cụm phân tán Hadoop HDFS, Kafka Ingestion, Động cơ tính toán phân tán Apache Spark, CSDL NoSQL MongoDB, Elasticsearch và Tầng phục vụ Lambda Serving Layer.** Nhóm em hoàn toàn không sa đà vào các thuật toán Machine Learning hay Deep Learning hình thức.*
> 
> *(Minh rê chuột lướt qua các thẻ Banner KPI)*
> 
> *Bức tranh tổng thể hệ thống của nhóm em được thu nhỏ ngay trên thanh Banner KPI này:*
> - *Quy mô dữ liệu xử lý thực tế đạt **84.52 triệu bản ghi**, chiếm **4.86 GiB** (4,981.28 MB) dung lượng đĩa.*
> - *Hồ dữ liệu HDFS đạt hệ số nén cột Snappy Parquet vượt trội **6.41 lần**.*
> - *Hệ thống đang giám sát đồng thời **263 khu vực giao thông** của New York, phát hiện chính xác **67/263 điểm nóng CRITICAL** vượt ngưỡng động.*
> - *Độ trễ phục vụ truy vấn tầng cache của Web Dashboard chỉ tốn **11.05 mili-giây** (nhanh hơn $9.4\times$ quét GPS thô), đáp ứng chuẩn SLA công nghiệp dưới 100 mili-giây.*
> 
> *Sau đây, em xin phép bắt đầu phần trình bày về Trụ cột 1 của dự án do em trực tiếp phụ trách."*

---

### 3.2. Demo Trụ Cột 1: Hạ Tầng Cụm Docker, HDFS Data Lake & Kafka Ingestion (3 phút — Lưu Phúc Bảo)

* **Người nói:** **Lưu Phúc Bảo**.
* **Thao tác màn hình (Minh):** 
  1. Nhấp chọn tab **Hệ thống**.
  2. Chỉ vào bảng **Dịch vụ của cụm** (trạng thái từng container, kiểm tra trực tiếp).
  3. Chuyển sang Tab trình duyệt **Hadoop NameNode UI** (`http://localhost:9870`).

> **Lời thoại của Bảo:**
> 
> *"Thưa Cô, để đảm bảo tính phân tán thực thụ, em đã thiết kế và đóng gói toàn bộ hạ tầng cụm vào một tệp `docker-compose.yml` gồm **15 dịch vụ khai báo (14 container chạy nền + 1 tác vụ khởi tạo `kafka-init`)**:*
> - *Phân hệ Lưu trữ & Điều phối phân tán: 1 NameNode, 2 DataNodes, 1 ResourceManager và 1 NodeManager.*
> - *Phân hệ Tính toán phân tán: 1 Spark Master và 2 Spark Workers.*
> - *Phân hệ Thu nạp, NoSQL và Phục vụ: 1 Zookeeper, 1 Kafka Broker (`kafka-init`), 1 Kafka UI, 1 MongoDB 6, 1 Elasticsearch 8.12 (`1536m` JVM Heap) và 1 PostgreSQL 15.*
> 
> *(Minh chuyển sang Tab Hadoop NameNode UI `http://localhost:9870`)*
> 
> *Đây là giao diện sống của Hadoop NameNode. Em xin chứng minh tính phân tán và tối ưu lưu trữ qua 3 chỉ số then chốt:*
> 1. *Thứ nhất, về **Cấu trúc Khối (HDFS Blocks):** Với kích thước khối tiêu chuẩn $128\text{ MB}$, toàn bộ $41.17$ triệu chuyến taxi được băm thành **53 khối logic**. Với chính sách nhân bản `Replication = 2`, cụm sinh ra **106 khối vật lý** được phân bổ đều tuyệt đối sang `datanode1` và `datanode2` ($53$ khối mỗi máy).*
> 2. *Thứ hai, về **Hệ số Nén Hồ Dữ liệu (Compression Ratio):** Khi so sánh trực tiếp giữa tập dữ liệu thô Raw CSV ($4.14\text{ GB}$) và tập Parquet nén Snappy ($660.9\text{ MB}$), HDFS đã giúp nhóm tiết kiệm **$84.4\%$** dung lượng lưu trữ đĩa, đạt hệ số nén **$6.41\times$**.*
> 3. *Thứ ba, về **Cơ chế Chịu lỗi (Fault-Tolerance):** Nhóm em đã kiểm thử kịch bản giả lập sự cố phần cứng bằng lệnh `docker stop datanode2`. Khi một DataNode bị sập, NameNode tự động kích hoạt cơ chế Failover Redirection, chuyển toàn bộ các luồng đọc sang bản sao trên DataNode còn lại. Động cơ Spark vẫn đọc dữ liệu liên tục đạt tiêu chuẩn **Zero-Downtime Read** mà không hề vấp phải ngoại lệ BlockMissingException.*
> 
> *Cuối cùng, ở khâu thu nạp luồng (Velocity Ingestion), em đã lập trình bộ phát luồng **Kafka Producer** đọc 10,000 sự kiện GPS đêm Giao thừa. Dữ liệu được băm Partition theo khoá `PULocationID`, đảm bảo tính tuần tự thời gian cho từng khu vực đón khách, đồng thời chủ động tiêm $8\%$ bản ghi trễ mạng 4G để thử thách năng lực xử lý của Trụ cột 4.*
> 
> *Tiếp theo, em xin trân trọng kính mời bạn **Nguyễn Hùng Anh** trình bày về Trụ cột 2: CSDL NoSQL và Pipeline Spark ETL."*

---

### 3.3. Demo Trụ Cột 2: NoSQL MongoDB, Spark ETL & Khôi Phục Không Gian NYPD (3 phút — Nguyễn Hùng Anh)

* **Người nói:** **Nguyễn Hùng Anh**.
* **Thao tác màn hình (Minh):**
  1. Quay lại Web Dashboard, tab **Hệ thống**, chỉ vào bảng **Quy mô dữ liệu** (chuyến taxi sau làm sạch).
  2. Sau đó chuyển sang tab **Bản đồ điểm nghẽn**.
  3. Bật/Tắt ô *"Phủ mật độ tai nạn NYPD"*.

> **Lời thoại của Hùng Anh:**
> 
> *"Kính thưa Cô và Hội đồng, em là **Nguyễn Hùng Anh**, phụ trách Trụ cột 2: Thiết kế CSDL NoSQL, Pipeline Spark ETL và Xử lý dữ liệu không gian địa lý.*
> 
> *Về mặt kiến trúc NoSQL, nhóm em chọn **MongoDB** làm cơ sở dữ liệu phi quan hệ chính. Lý do là MongoDB hỗ trợ native chuẩn dữ liệu không gian GeoJSON (`Point`, `Polygon`), cung cấp chỉ mục `2dsphere` cực mạnh, và thỏa mãn tính nhất quán vững chắc (CP theo định lý CAP) cho hồ sơ siêu dữ liệu 263 khu vực giao thông TLC.*
> 
> *(Minh chỉ vào bảng Quy mô dữ liệu ở tab Hệ thống)*
> 
> *Đối với dữ liệu lớn Taxi ($41.17$ triệu bản ghi), em đã xây dựng **Pipeline Spark Batch ETL** với bộ lọc chặt chẽ 5 bước:*
> - *Loại bỏ các bản ghi lỗi GPS, chuyến đi có quãng đường âm hoặc bằng 0, thời gian trả khách trước thời gian đón khách.*
> - *Đặc biệt, em chuẩn hóa toàn bộ vận tốc sang đơn vị $\text{km/h}$ và lọc bỏ các bản ghi nhiễu phi vật lý ($v \notin [0.5, 150.0]\text{ km/h}$, $\Delta t \notin [60, 18000]\text{s}$, $\text{total\_amount} \le 0$).*
> - *Kết quả: Phễu ETL giữ lại chính xác **$39,038,857$ chuyến đi hợp lệ**, đạt tỷ lệ giữ lại dữ liệu sạch là **$94.82\%$**.*
> 
> *(Minh chuyển sang tab Bản đồ điểm nghẽn và bật/tắt lớp mật độ tai nạn NYPD)*
> 
> *Điểm nhấn kỹ thuật phức tạp nhất trong phần việc của em là bài toán **Khôi phục Không gian (Spatial Recovery) cho 2.16 triệu vụ tai nạn NYPD**:*
> - *Trong tập dữ liệu lịch sử NYPD, có tới **$668,540$ vụ va chạm** bị khuyết tên Quận (`BOROUGH = NULL`), trong đó đa số vẫn lưu tọa độ GPS hợp lệ ($1,915,979$ điểm trên toàn tập).*
> - *Do đó, em áp dụng cấu trúc dữ liệu cây không gian **STRtree Spatial Join (R-Tree tối ưu)** kết hợp thư viện `shapely`, đối soát từng tọa độ điểm với $263$ đa giác WGS-84 của New York TLC. Kết quả khôi phục thành công **$456,990 / 668,540$ bản ghi khuyết Quận (đạt $68.36\%$)** về đúng địa bàn quận quản lý.*
> - *Đồng thời, để Web Dashboard hiển thị bản đồ mượt mà, em áp dụng thuật toán **Geohash Grid Aggregation**: Rút gọn $1,915,979$ điểm GPS hợp lệ thành **đúng 974 ô lưới đại diện** ($\sim 1.1\text{ km}$). Nhờ đó, lượng dữ liệu đẩy lên trình duyệt giảm $99.9\%$, giúp tầng cache phục vụ bản đồ tức thì trong **$11.05\text{ ms}$** ($< 100\text{ ms}$ SLA) mà không bao giờ bị đơ trình duyệt.*
> 
> *Sau đây, em xin kính mời bạn **Đặng Trung Hiếu** trình bày về Trụ cột 3: Động cơ Spark Batch Analytics và Giải thuật thống kê IQR."*

---

### 3.4. Demo Trụ Cột 3: Động Cơ Spark Batch, Thuật Toán Phân Vị IQR & Đa Nguồn Variety (3 phút — Đặng Trung Hiếu)

* **Người nói:** **Đặng Trung Hiếu**.
* **Thao tác màn hình (Minh):**
  1. Nhấp chọn tab **Ngưỡng và lịch sử**.
  2. Chọn Quận `Manhattan`, khu vực `Garment District`, kéo thanh khung giờ tới `18`.
  3. Cuộn xuống **bản đồ nhiệt SRI** và phần **tác động của mưa**.
  4. Chuyển sang tab **Dự báo bằng SparkML**: bảng so sánh 3 mô hình, dự báo 24 giờ của cùng khu vực, phân cụm KMeans.

> **Lời thoại của Hiếu:**
> 
> *"Kính thưa Cô và Hội đồng, em là **Đặng Trung Hiếu**, chịu trách nhiệm thiết kế Động cơ Phân tích Phân tán Spark Batch và Thuật toán phát hiện kẹt xe.*
> 
> *Tuân thủ chỉ đạo của Cô về việc **không sử dụng Machine Learning hộp đen**, nhóm em tiếp cận bài toán phát hiện ùn tắc bằng **Thống kê Vững (Robust Non-parametric Statistics)** thông qua Khoảng Tứ phân vị (Interquartile Range - IQR).*
> 
> *(Minh chọn thử Garment District lúc 18h trên tab Ngưỡng và lịch sử)*
> 
> *Thưa Cô, tại sao IQR lại vượt trội so với Trung bình cộng ($\mu$) và Độ lệch chuẩn ($\sigma$)?*
> - *Vận tốc giao thông đô thị có phân phối lệch phải (skewed) và chứa rất nhiều giá trị ngoại lai dị biệt. Nếu dùng độ lệch chuẩn, các giá trị ngoại lai sẽ kéo lệch ngưỡng.*
> - *Để tính toán tứ phân vị trên $39.04$ triệu chuyến sạch ($41.17$ triệu dòng thô) mà không làm sập RAM các Worker, em ứng dụng thuật toán tóm tắt luồng danh tiếng **Greenwald-Khanna** thông qua hàm `percentile_approx(..., 10000)` của Spark SQL. Thuật toán này tính phân vị $Q_1, Q_2, Q_3$ chỉ qua **1 lượt quét dữ liệu** với độ chính xác cực cao $\epsilon \approx 10^{-4}$.*
> - *Kết quả em đã xuất bản ra **Ma trận 6,312 Ngưỡng Động IQR** ($263\text{ zones} \times 24\text{ hours}$), đạt độ phủ **100% không khuyết thiếu (0 giá trị NULL)** với 2 cấp ngưỡng: WARNING $\max(5.0, Q_1 - 0.5\times\text{IQR})$ và CRITICAL $\max(3.0, Q_1 - 1.5\times\text{IQR})$.*
> 
> *(Minh chỉ vào đồ thị SRI và bảng tương quan thời tiết)*
> 
> *Bên cạnh đó, em xin chỉ ra 2 phát hiện phân tích rất giá trị:*
> 1. *Thứ nhất là **Chỉ số Suy Giảm Vận Tốc Đô Thị (Speed Reduction Index - SRI):** Tại trung tâm Manhattan, vận tốc ban đêm thông thoáng đạt $28.64\text{ km/h}$. Nhưng vào giờ cao điểm chiều, vận tốc chạm đáy $13.26\text{ km/h}$ lúc 15h ($\text{SRI} = \mathbf{53.70\%}$) và cao điểm tối giảm **$\mathbf{53.21\%}$**.*
> 2. *Thứ hai là **Phân Tích Tương Quan Đa Nguồn (Variety Join):** Bằng việc kết hợp 3 nguồn dữ liệu Taxi $\times$ Thời tiết 8,784 giờ $\times$ Tai nạn giao thông, Spark chứng minh định lượng: Khi có mưa lớn ($> 5\text{ mm/h}$) tại Manhattan, vận tốc trung bình giảm **$5.92\%$** ($18.59 \to 17.49\text{ km/h}$) và tần suất va chạm giao thông tăng **$+21.2\%$** ($1.65 \to 2.00\text{ vụ/giờ}$, $p < 0.05$).*
> 
> *Tiếp theo, em xin nhường lời cho bạn **Bùi Anh Minh** trình bày về Trụ cột 4: Xử lý luồng Spark Streaming và Web Dashboard."*

---

### 3.5. Demo Trụ Cột 4: Spark Streaming Watermarking 10m & Bản Đồ Phục Vụ 2D (3 phút — Bùi Anh Minh)

* **Người nói:** **Bùi Anh Minh**.
* **Thao tác màn hình (Minh tự nói tự điều khiển chuột):**
  1. Nhấp chọn tab **Luồng thời gian thực**.
  2. Bấm nút **"Phát sự kiện vào Kafka"** (khi cụm Kafka đang chạy).
  3. Chỉ vào thanh Watermark (đúng giờ, trễ được tính, trễ bị loại) và bảng cảnh báo mới nhất nhận qua SSE.
  4. Chuyển sang tab **Bản đồ điểm nghẽn**, bật "Bám theo luồng" để bản đồ đổi màu theo từng cửa sổ mới.

> **Lời thoại của Minh:**
> 
> *"Kính thưa Cô và Hội đồng, em là **Bùi Anh Minh**, phụ trách Trụ cột 4: Xử lý luồng Spark Structured Streaming và Xây dựng Giao diện Web Dashboard phục vụ.*
> 
> *Trong môi trường giao thông thời gian thực, sự cố nghẽn mạng 4G/GPS khiến dữ liệu chuyến đi thường xuyên bị gửi trễ (Late-arriving data). Nếu không kiểm soát, bộ nhớ RAM của các Spark Executor sẽ nhanh chóng bị tràn bộ nhớ (Out-Of-Memory) vì phải lưu trữ vô hạn trạng thái cũ.*
> 
> *(Minh bấm nút phát sự kiện trên tab Luồng thời gian thực và chỉ vào thanh Watermark)*
> 
> *Để giải quyết triệt để thách thức này, em đã thiết kế pipeline **Spark Structured Streaming** áp dụng cơ chế **Event-Time Watermarking với ngưỡng trễ 10 phút** và **Cửa sổ trượt 5 phút (Sliding Window):**
> - *Kết quả đo kiểm thực nghiệm trên $10,000$ sự kiện đêm Giao thừa cho thấy:*
>   - *Có **$9,031$ sự kiện** gửi đúng hạn ($94.0\%$ trong $9,606$ bản ghi hợp lệ sau lọc ETL).*
>   - *Đối với dữ liệu trễ: Cơ chế Watermark $10$ phút đã **cứu sống thành công $77.91\%$** ($575$ gói tin trễ $\le 10$ phút) để đưa vào cửa sổ tính toán tổng hợp.*
>   - *Đồng thời, hệ thống dứt khoát giải phóng và loại bỏ **$163$ gói tin trễ quá hạn** ($> 10$ phút) ra khỏi State Store, giải phóng tài nguyên RAM ngay lập tức.*
> 
> *(Minh chỉ vào bảng cảnh báo mới nhất: Spark ghi vào Kafka, backend FastAPI đẩy xuống trình duyệt bằng Server-Sent Events)*
> 
> *Tại mỗi cửa sổ 5 phút, Spark Streaming thực hiện phép nối **Broadcast Join** vận tốc trung bình tức thời với ma trận 6,312 ngưỡng IQR do bạn Hiếu cung cấp. Khi vận tốc tại Garment District ($3.71\text{ km/h}$) hay Upper East Side South ($4.65\text{ km/h}$) tụt xuống dưới ngưỡng CRITICAL, hệ thống phát cảnh báo `CRITICAL` ($589$ cửa sổ CRITICAL và $1$ WARNING trong tổng $4,569$ cửa sổ) sang Elasticsearch Index `traffic_realtime_alerts`.*
> 
> *(Minh chuyển nhanh sang tab Bản đồ điểm nghẽn)*
> 
> *Cuối cùng, về mặt hiển thị: Tuân thủ đúng lời dặn của Cô là **'làm bản đồ trực quan, rõ ràng, tốc độ phản hồi nhanh, không sa đà vào hiệu ứng 3D rườm rà'**, em đã xây dựng Dashboard bằng **React và deck.gl, bản đồ 2D phẳng** (`pitch=0`), dữ liệu cảnh báo đến qua **Server-Sent Events** nên không cần tải lại trang:*
> - *263 khu vực TLC tô màu theo mức chậm hơn trung vị lịch sử cùng khung giờ (6 mức), viền đậm là khu vực đang thấp hơn ngưỡng IQR của chính nó.*
> - *Tích hợp bảng tra cứu Top 10 Hành lang O-D đông đúc nhất thành phố.*
> - *Tốc độ phản hồi tầng cache đạt **$11.05\text{ ms}$** ($< 100\text{ ms}$ SLA), sẵn sàng chuyển giao phục vụ trung tâm điều hành giao thông đô thị thông minh.*
> 
> *Sau đây, em xin mời bạn nhóm trưởng Lưu Phúc Bảo kết luận buổi thuyết minh."*

---

### 3.6. Kết luận & Chuyển giao phần Vấn đáp (1.5 phút — Lưu Phúc Bảo & Cả nhóm)

* **Người nói:** **Lưu Phúc Bảo** (Cả 4 thành viên cùng đứng nghiêm túc, phong thái đĩnh đạc hướng về Hội đồng).
* **Màn hình (Minh):** Trả về màn hình chính Web Dashboard, mở sẵn terminal chạy kiểm thử nếu thầy cô yêu cầu xem mã nguồn.

> **Lời thoại của Bảo:**
> 
> *"Kính thưa Cô giáo hướng dẫn — TS. Vũ Tuyết Trinh cùng toàn thể quý Thầy Cô trong Hội đồng!*
> 
> *Qua 12 phút thuyết minh và trình diễn Demo trực tiếp, nhóm chúng em xin được khẳng định 4 giá trị kỹ thuật thực chất mà dự án đã đạt được:*
> 1. *Nhóm đã cài đặt thành công một **Hệ sinh thái Big Data phân tán hoàn chỉnh** (HDFS, Kafka, Spark, MongoDB, Elasticsearch) chạy thực tế trên môi trường Docker.*
> 2. *Xử lý trọn vẹn khối lượng dữ liệu lớn **84.52 triệu bản ghi**, làm sạch đạt tỷ lệ $94.82\%$ và khôi phục không gian $456,990$ vụ tai nạn NYPD.*
> 3. *Ứng dụng giải thuật thống kê luồng Greenwald-Khanna tính toán **6,312 ngưỡng động IQR** hoàn toàn minh bạch, chứng minh tương quan đa nguồn giữa thời tiết và tai nạn giao thông.*
> 4. *Xử lý luồng thời gian thực với **Watermarking 10 phút**, cứu sống $77.91\%$ bản ghi trễ ($575$ gói) và phục vụ bản đồ cache trong **$11.05\text{ ms}$** ($< 100\text{ ms}$ SLA).*
> 
> *Toàn bộ mã nguồn, dữ liệu đối chứng và báo cáo kỹ thuật đã được nhóm đóng gói hoàn chỉnh. Cả 4 thành viên chúng em đã nắm vững bản chất kiến trúc và sẵn sàng trả lời các câu hỏi vấn đáp chuyên sâu từ Cô và Hội đồng!*
> 
> *Nhóm em xin trân trọng cảm ơn Cô và quý Thầy Cô đã lắng nghe!"*

---

## 4. BỘ CÂU HỎI VẤN ĐÁP DỰ ĐOÁN & CHIẾN THUẬT PHÒNG THỦ (FAQ DEFENSE STRATEGY)

Dưới đây là 5 câu hỏi "kinh điển" mà các giảng viên bộ môn Big Data thường hỏi để phân loại sinh viên hiểu bản chất so với sinh viên học vẹt, kèm theo câu trả lời chuẩn chỉ đã được chuẩn bị sẵn:

---

### Câu hỏi 1: *"Tại sao nhóm không dùng Machine Learning (như XGBoost, Random Forest, LSTM, Graph Neural Network) để dự đoán kẹt xe mà lại dùng Thuật toán Thống kê IQR?"*

* **Người trả lời chỉ định:** **Đặng Trung Hiếu** (TV 3).
* **Chiến thuật trả lời (Thuyết phục 100% bằng chuyên môn Data Engineering):**
  > *"Thưa Cô, nhóm em đã cân nhắc rất kỹ và quyết định chọn IQR dựa trên 4 nguyên tắc kỹ thuật cốt lõi:*
  > 1. * **Tính Giải thích được (Explainability):** Trong điều hành giao thông đô thị, các quyết định điều tiết đèn tín hiệu hoặc phân luồng cảnh sát đòi hỏi tính minh bạch toán học tuyệt đối. Nếu dùng Deep Learning, mô hình là một 'hộp đen' (Black-box), không thể giải thích cho cơ quan chức năng vì sao lại cảnh báo kẹt xe. Ngược lại, IQR đưa ra công thức phân vị rõ ràng: WARNING tại $\max(5.0, Q_1 - 0.5\times\text{IQR})$ và CRITICAL tại $\max(3.0, Q_1 - 1.5\times\text{IQR})$ cho chính vùng đó trong khung giờ đó.*
  > 2. * **Hiện tượng Trôi Khái Niệm (Concept Drift):** Giao thông đô thị biến động liên tục theo thời tiết, công trường xây dựng, lễ hội. Mô hình Machine Learning tĩnh sẽ nhanh chóng bị suy thoái (degrade) và phải định kỳ re-train rất tốn kém tài nguyên GPU. Trong khi đó, ma trận IQR của nhóm em được tính toán cập nhật tự động theo lô hàng tuần từ Data Lake.*
  > 3. * **Hiệu năng Phân tán O(N):** Nhóm em áp dụng giải thuật Greenwald-Khanna `percentile_approx` trong Spark SQL, tính toán phân vị trên $41.17$ triệu bản ghi chỉ mất **duy nhất 1 lượt quét** với độ phức tạp $O(N)$, không bị nghẽn Shuffle bộ nhớ như việc huấn luyện mạng nơ-ron.*
  > 4. * **Thống kê Vững (Robustness):** IQR hoàn toàn miễn nhiễm với các giá trị ngoại lai (outliers) như xe chạy quá tốc độ hay lỗi đồng hồ đo, điều mà các thuật toán dựa trên hàm lỗi Mean Squared Error của ML rất dễ bị sai lệch."*
  >
  > *Nói thêm (nếu Cô hỏi tiếp về tab Dự báo bằng SparkML):* "Spark ML trong dự án không thay IQR để quyết định kẹt xe.
  > Nhóm em dùng nó để trả lời một câu hỏi khác: vận tốc *bình thường* của một khu vực vào một giờ, một thứ, một kiểu thời tiết cụ thể là bao nhiêu.
  > Mô hình Gradient-Boosted Trees huấn luyện phân tán trên cụm Spark (Pipeline StringIndexer → OneHotEncoder → VectorAssembler → GBTRegressor,
  > chọn siêu tham số bằng TrainValidationSplit), kiểm tra trung thực trên tháng 10–12 mà mô hình chưa thấy: sai số giảm khoảng 10% so với chỉ dùng
  > trung vị lịch sử, và đặc trưng quan trọng nhất vẫn là chính trung vị lịch sử đó. Nghĩa là IQR đã nắm phần lớn quy luật, ML chỉ tinh chỉnh thêm
  > theo thời tiết và ngày trong tuần. KMeans thì gom 263 khu vực thành 3 nhóm theo nhịp vận tốc, để khu vực mới chưa đủ lịch sử có thể mượn ngưỡng của nhóm."

---

### Câu hỏi 2: *"Tại sao trong hồ dữ liệu của nhóm lại lưu trữ cả 12 tệp Parquet lẫn 12 tệp Raw CSV? Sao không xóa hết CSV đi cho nhẹ đĩa?"*

* **Người trả lời chỉ định:** **Lưu Phúc Bảo** (Nhóm trưởng / TV 1).
* **Chiến thuật trả lời:**
  > *"Thưa Cô, đây là ý đồ thiết kế thí nghiệm có chủ đích của nhóm em, nhằm phục vụ 2 mục tiêu học thuật quan trọng:*
  > 1. * **Định dạng chuẩn Production:** Nhóm em sử dụng **Parquet Snappy ($660.9\text{ MB}$)** làm Master Storage chính cho toàn bộ pipeline ETL, vì nó tối ưu chi phí lưu trữ và hỗ trợ Projection Pushdown (chỉ đọc các cột cần thiết).*
  > 2. * **Bộ dữ liệu đối chứng Benchmark (Control Dataset):** Nhóm duy trì **$4.14\text{ GiB}$ Raw CSV** để đóng vai trò là tập đối chứng thực nghiệm. Nếu chỉ lưu tệp Parquet $660.9\text{ MB}$, trên HDFS chỉ có $12$ khối logic ($1$ block/tệp tháng). Khi dùng $4.14\text{ GiB}$ CSV, HDFS băm thành **37 khối logic Raw CSV** (tổng Data Lake **53 khối logic / 106 khối vật lý** với Replication = 2), phân bổ đều trên 2 DataNodes.*
  > *Nhờ có tập CSV này, nhóm em đã thực hiện thành công bài đo đạc Benchmark I/O, chứng minh thực nghiệm rằng đọc cột Parquet giảm thời gian truy vấn $6.41$ lần so với quét toàn dòng trên CSV."*

---

### Câu hỏi 3: *"Cơ chế Watermarking 10 phút trong Spark Streaming hoạt động như thế nào? Tại sao lại chọn 10 phút mà không phải 1 phút hay 60 phút?"*

* **Người trả lời chỉ định:** **Bùi Anh Minh** (TV 4).
* **Chiến thuật trả lời:**
  > *"Thưa Cô, Event-Time Watermarking là ranh giới thời gian trễ tối đa mà hệ thống chấp nhận chờ đợi dữ liệu muộn:*
  > $$\text{Watermark} = \max(\text{Event Time}) - \text{Threshold (10 phút)}$$
  > *Mọi sự kiện có nhãn thời gian đến sau mốc Watermark này sẽ bị coi là 'quá hạn' (Evicted) và bị loại bỏ ngay để giải phóng RAM.*
  > 
  > *Nhóm em chọn ngưỡng **10 phút** dựa trên bài toán **Đánh đổi Tài nguyên (Resource Trade-off)**:*
  > - *Nếu chọn **1 phút:** Ngưỡng quá hẹp, hệ thống sẽ loại bỏ nhầm rất nhiều gói tin do độ trễ truyền gói của mạng 4G khi xe taxi đi vào các hầm chui Manhattan (làm mất mát thông tin quan trọng).*
  > - *Nếu chọn **60 phút:** Ngưỡng quá rộng, Spark Executor phải duy trì bộ nhớ đệm State Store trong suốt 1 tiếng đồng hồ, dẫn đến dung lượng RAM bị phình to theo thời gian và nguy cơ sập OOM khi lưu lượng tăng đột biến.*
  > - *Thực nghiệm trên $10,000$ sự kiện đêm Giao thừa đã chứng minh: Ngưỡng 10 phút là **'điểm ngọt' (sweet spot)**, giúp nhóm cứu sống được **$77.91\%$** bản ghi trễ ($575$ sự kiện) và loại bỏ $163$ sự kiện quá hạn, giữ State Store an toàn tuyệt đối."*

---

### Câu hỏi 4: *"Làm thế nào mà Web Dashboard của nhóm có thể vẽ hàng triệu vụ va chạm NYPD trên bản đồ New York mà phản hồi chỉ mất vài mili-giây?"*

* **Người trả lời chỉ định:** **Nguyễn Hùng Anh** (TV 2).
* **Chiến thuật trả lời:**
  > *"Thưa Cô, bí quyết nằm ở kỹ thuật **Tổng hợp Lưới Không Gian (Geohash Grid Aggregation) tại Tầng Phục Vụ (Serving Layer)**:*
  > - *Nếu chuyển toàn bộ $1,915,979$ toạ độ GPS hợp lệ (từ $2.16$ triệu vụ tai nạn NYPD) về trình duyệt Web, payload JSON sẽ nặng hàng trăm MB, gây đơ hoặc tràn RAM trình duyệt.*
  > - *Thay vì vẽ từng điểm đơn lẻ, nhóm dùng tổng hợp ô lưới không gian ($\sim 1.1\text{ km}$, Geohash precision 6/7 trên Elasticsearch live đạt $< 25\text{ ms}$). Toàn bộ gần $1.92$ triệu điểm GPS hợp lệ được gom cụm thành **đúng 974 ô lưới đại diện** chứa số lượng vụ tai nạn tương ứng.*
  > - *Dung lượng truyền tải giảm trên $99.9\%$. Kết hợp với tầng phục vụ cache cục bộ, độ trễ truy vấn chỉ còn **$11.05\text{ ms}$** (nhanh hơn $9.4\times$ so với quét GPS thô $103.68\text{ ms}$, đạt chuẩn SLA $< 100\text{ ms}$)."*

---

### Câu hỏi 5: *"Nếu một máy chủ DataNode trong cụm HDFS bị mất mạng hoặc sập nguồn đột ngột thì hệ thống có bị gián đoạn hay mất mát dữ liệu không?"*

* **Người trả lời chỉ định:** **Lưu Phúc Bảo** (TV 1).
* **Chiến thuật trả lời:**
  > *"Thưa Cô, hệ thống **hoàn toàn KHÔNG bị mất dữ liệu và vẫn duy trì truy vấn liên tục không gián đoạn (Zero-Downtime Read)** nhờ 2 cơ chế phân tán của Hadoop HDFS:*
  > 1. * **Hệ số nhân bản `dfs.replication = 2`:** Toàn bộ 53 khối dữ liệu của nhóm em luôn có 2 bản sao vật lý nằm độc lập trên 2 DataNode (`datanode1` và `datanode2`). Không có khối nào chỉ nằm trên 1 máy.*
  > 2. * **Cơ chế Heartbeat và Failover Redirection:** Các DataNode định kỳ gửi nhịp tim (Heartbeat 3 giây/lần) về NameNode. Khi `datanode2` bị tắt đột ngột, sau khoảng thời gian timeout, NameNode đánh dấu Node này là Dead.*
  > 3. *Khi ứng dụng Spark yêu cầu đọc dữ liệu, NameNode tra cứu bảng Metadata và nhận thấy bản sao trên Node 2 không thể truy cập, nên sẽ **tự động chuyển hướng luồng đọc sang bản sao trên Node 1**.*
  > *Nhóm em đã viết sẵn kịch bản kiểm thử cụm & chịu lỗi `src/01_ingestion_hdfs/cluster_health_and_fault_test.py` giả lập dừng `datanode2` và chứng minh Spark vẫn đọc trọn vẹn 100% dữ liệu qua NameNode failover."*

---

## 5. CÁC QUY TẮC "SỐNG CÒN" ĐỂ ĐẠT ĐIỂM TỐI ĐA (A+)

1. **Quy tắc "Không đọc tài liệu / Không nhìn slide quá 5 giây":**
   - Đứng thẳng, nhìn trực diện vào mắt Cô và Hội đồng, nói dõng dạc, dứt khoát.
   - Nói bằng sự thấu hiểu bản chất kỹ thuật của chính mình sau quá trình lập trình thực tế.
2. **Quy tắc "Nhịp nhàng giữa Lời nói và Chuột máy tính":**
   - Bùi Anh Minh là người giữ chuột: Khi Bảo, Anh, Hiếu chuẩn bị nói đến phần nào, Minh phải di chuyển chuột và nhấp tab sẵn sàng trước 2 giây. Tránh tình trạng người nói một đằng, màn hình chiếu một nẻo.
3. **Quy tắc "Số liệu định lượng là chân lý":**
   - Tuyệt đối không nói chung chung: *"Dữ liệu rất lớn"*, *"Nén rất tốt"*, *"Chạy khá nhanh"*.
   - Phải nói bằng số liệu định lượng cụ thể: *"Dữ liệu 84.52 triệu dòng"*, *"Hệ số nén 6.41 lần"*, *"974 ô lưới Geohash"*, *"6,312 ngưỡng IQR"*, *"Độ trễ cache 11.05 mili-giây (< 100ms SLA)"*.
4. **Quy tắc "Đồng đội hỗ trợ (No Blame Culture)":**
   - Khi một thành viên bị Cô "hỏi dồn", các thành viên khác bình tĩnh lắng nghe. Nhóm trưởng Bảo có thể xin phép: *"Thưa Cô, em xin phép bổ sung thêm một góc nhìn kiến trúc cho phần trả lời của bạn..."* để tạo ấn tượng về tinh thần làm việc nhóm gắn kết.

---

*Toàn đội hãy tự tin, giữ vững phong độ và mang về điểm số A+ xuất sắc nhất học kỳ!*
