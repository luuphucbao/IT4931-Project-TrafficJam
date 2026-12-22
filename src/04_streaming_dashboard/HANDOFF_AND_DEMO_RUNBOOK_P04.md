# HỢP ĐỒNG KỸ THUẬT BÀN GIAO & KỊCH BẢN ĐIỀU PHỐI DEMO TRỰC TIẾP (TRỤ CỘT 4)

**Học phần:** IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (GVHD: TS. Vũ Tuyết Trinh - HUST)  
**Đề tài:** Hệ Thống Dữ Liệu Lớn Giám Sát, Phân Tích Lưu Lượng Chuyến Đi & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực  
**Kỹ sư phụ trách Trụ cột 4:** **Bùi Anh Minh** (MSSV: `202400059` — Thành viên kỹ thuật)  
**Nhánh Git:** `feature/p04-spark-streaming-dashboard`  
**Tài liệu tham chiếu:** `KeHoach_BTL_IT4931_Nhom (1).tex` (Mục 3.1.4, dòng 512–559; Mục 5, dòng 693–707)

---

## 1. MỤC TIÊU VÀ TRÁCH NHIỆM KỸ THUẬT CỦA TRỤ CỘT 4

Trụ cột 4 là mắt xích hội tụ hoàn thiện cuối cùng của toàn bộ hệ thống phân tán theo **Kiến trúc Lambda**:
1. **Tiếp nhận đầu vào hoàn chỉnh từ 3 trụ cột:**
   - **Trụ cột 1 (Lưu Phúc Bảo):** Kafka topic `traffic-trip-events` (3 partitions, tiêm 8% bản ghi trễ mạng 4G từ 2 đến 12 phút vào `event_time`).
   - **Trụ cột 2 (Nguyễn Hùng Anh):** Cấu hình Elasticsearch 8.12 (`traffic_realtime_alerts`), tọa độ tâm thực tế 263 vùng TLC (`p02_taxi_zone_centroids.json`) và `1,915,979` tọa độ NYPD hợp lệ (từ `2,161,034` vụ gốc).
   - **Trụ cột 3 (Đặng Trung Hiếu):** Ma trận `6,312` ngưỡng động IQR (`p03_congestion_iqr_matrix.parquet`) đạt độ phủ 100% không khuyết thiếu (0 `NULL`).
2. **Xây dựng Pipeline Spark Structured Streaming:**
   - Ép kiểu Schema, chuẩn hóa công thức vận tốc vật lý $v = (\text{trip\_distance} \times 1.60934) / (\Delta t / 3600)$ (km/h) từ thời lượng chuyến đi gốc.
   - Áp dụng kỹ thuật **Event-Time Watermarking 10 phút** (`.withWatermark("event_time", "10 minutes")`) phân loại chính xác các gói tin trễ $\le 10$ phút (cứu sống vào State Store) và trễ $> 10$ phút (loại bỏ dọn dẹp RAM).
   - Gom nhóm **Cửa sổ trượt gối đầu** (Sliding Window 5 phút, trượt 1 phút) theo `PULocationID`.
3. **Thực thi Broadcast Join với Ngưỡng động IQR & Ghi Elasticsearch Sink:**
   - Kết nối luồng tức thời với ma trận `6,312` ngưỡng IQR theo khóa `(PULocationID, pickup_hour)`.
   - Phân loại mức độ ùn tắc (`CRITICAL`, `WARNING`, `NORMAL`) và ghi lũy đẳng (Idempotent Bulk Upsert) sang Elasticsearch index `traffic_realtime_alerts`.
4. **Phát triển Tầng Phục Vụ Lambda & Web Dashboard (FastAPI + React + SSE):**
   - Hợp nhất Batch Views ($t \le T_0$) và Real-time Views ($t > T_0$) theo cơ chế *Zero-Duplication Temporal Cut-off*.
   - Động cơ Server-side Geohash Grid rút gọn `1,915,979` điểm GPS tai nạn NYPD hợp lệ thành `974` ô lưới đại diện, đạt độ trễ phục vụ cache `$11.05\text{ ms}$` (**$< 0.1\text{ giây}$** / SLA $< 100\text{ ms}$).
   - Mỗi micro-batch ghi cảnh báo vào Kafka topic `traffic-congestion-alerts` (`_publish_alerts_to_kafka` trong `spark_streaming_pipeline.py`).
   - Backend FastAPI (`backend/app/`) đọc topic bằng consumer group `traffic-dashboard-sse`, đẩy xuống trình duyệt qua Server-Sent Events (nối lại không mất sự kiện nhờ `Last-Event-ID`); giao diện React (`frontend/`) gồm 5 tab, điều phối kịch bản Demo trực tiếp cho nhóm.

---

## 2. KỊCH BẢN ĐIỀU PHỐI DEMO TRỰC TIẾP END-TO-END (4 BƯỚC BẢO VỆ)

Kịch bản Demo trực tiếp kéo dài **4 đến 5 phút** trước Hội đồng TS. Vũ Tuyết Trinh, phối hợp nhịp nhàng giữa 4 thành viên:

```text
[BƯỚC 1: TV 1 - BẢO] ──► [BƯỚC 2: TV 2 - ANH & TV 3 - HIẾU] ──► [BƯỚC 3: TV 4 - MINH] ──► [BƯỚC 4: TV 4 - MINH]
 Kích hoạt Luồng Kafka     Show Dữ liệu sạch & Ma trận IQR       Xử lý Watermark & Alert     Trình diễn Web Dashboard
```

### Bước 1: Kích hoạt Luồng Sự Kiện Kafka (Lưu Phúc Bảo - 60 giây)
- **Mục tiêu:** Chứng minh nguồn phát luồng sự kiện phân tán hoạt động thực tế với dữ liệu lớn.
- **Thực thi lệnh:**
  ```bash
  python src/01_ingestion_hdfs/kafka_trip_producer.py --rate 100 --late-prob 0.08
  ```
- **Thuyết minh:** *"Em đã cấu hình cụm Kafka Broker với topic `traffic-trip-events` gồm 3 partitions băm theo `PULocationID`. Producer đang phát 10,000 sự kiện chuyến đi đêm Giao thừa, đồng thời tiêm 8% bản ghi bị trễ mạng 4G từ 2 đến 12 phút để kiểm định cơ chế Watermarking của Trụ cột 4."*

### Bước 2: Thẩm Định Kho Dữ Liệu Sạch & Ma Trận Ngưỡng IQR (Nguyễn Hùng Anh & Đặng Trung Hiếu - 60 giây)
- **Mục tiêu:** Chứng minh dữ liệu đã qua sàng lọc chất lượng cao và sẵn sàng phục vụ phân tích.
- **Thực thi lệnh:**
  ```bash
  python src/02_nosql_elasticsearch_etl/test_pillar2_handoff.py
  python src/03_spark_batch_analytics/test_pillar3_handoff.py
  ```
- **Thuyết minh:**
  - **TV 2:** *"Em đã làm sạch 41.17M chuyến đi đạt tỷ lệ giữ lại 94.82% và khôi phục không gian 456,990 vụ tai nạn NYPD khuyết Quận bằng STRtree Spatial Join."*
  - **TV 3:** *"Em đã dùng Spark SQL tính ma trận phân vị đơn lượt Greenwald-Khanna với đúng 6,312 ô lưới (263 vùng x 24 giờ), độ phủ 100% không NULL, bàn giao làm ngưỡng chuẩn cho Trụ cột 4."*

### Bước 3: Vận Hành Pipeline Spark Streaming & Phát Hiện Kẹt Xe Real-time (Bùi Anh Minh - 60 giây)
- **Mục tiêu:** Trình diễn động cơ tính toán luồng, xử lý dữ liệu trễ và ghi cảnh báo sang Elasticsearch.
- **Thực thi lệnh:**
  ```bash
  python src/04_streaming_dashboard/spark_streaming_pipeline.py
  python src/04_streaming_dashboard/realtime_alert_detector_and_es_sink.py
  ```
- **Thuyết minh:** *"Spark Structured Streaming của em áp dụng Event-Time Watermarking 10 phút. Hệ thống đã cứu sống 575 gói tin trễ mạng $\le 10$ phút (đạt tỷ lệ 77.91%) vào State Store, loại bỏ chính xác 163 gói tin trễ quá hạn để chống tràn RAM. Đồng thời, Broadcast Join với ma trận IQR đã phát hiện 590 cửa sổ cảnh báo kẹt xe (589 CRITICAL, 1 WARNING), bắt trọn các điểm nóng Garment District / Upper East Side South với vận tốc sụt giảm trên 77%."*

### Bước 4: Trình Diễn Web Dashboard Tương Tác (Bùi Anh Minh - 90 giây)
- **Mục tiêu:** Trực quan hóa thành quả của cả 4 trụ cột trên giao diện Web cập nhật theo luồng.
- **Thực thi lệnh:**
  ```bash
  cd frontend && npm run build && cd ..
  uvicorn backend.app.main:app --port 8000      # mở http://localhost:8000
  ```
- **Thuyết minh thao tác trên giao diện:**
  1. **Chỉ số đầu trang:** khu vực có cảnh báo trên 263, mức vận tốc hụt, số sự kiện luồng hợp lệ (gói trễ được giữ / bị loại), độ trễ phục vụ $< 100\text{ ms}$. Góc phải cho biết nguồn cảnh báo: "Trực tiếp từ Kafka" hoặc "Phát lại bản lưu".
  2. **Bản đồ điểm nghẽn:** 263 khu vực tô theo mức chậm hơn trung vị lịch sử cùng khung giờ, viền đậm là khu vực dưới ngưỡng IQR; bật "Bám theo luồng" để bản đồ đổi theo từng cửa sổ 5 phút nhận qua SSE; bật lớp mật độ tai nạn NYPD (974 ô Geohash).
  3. **Ngưỡng và lịch sử:** chọn Garment District lúc cao điểm để đối chiếu dải phân vị và ngưỡng IQR; bản đồ nhiệt SRI theo quận và giờ.
  4. **Luồng thời gian thực:** bấm "Phát sự kiện vào Kafka", chỉ vào thanh Watermark và bảng cảnh báo mới nhất (dòng mới tô sáng).
  5. **Dự báo bằng SparkML / Hệ thống:** kết quả GBT và KMeans huấn luyện trên cụm; trạng thái từng container.

---

## 3. BỘ CÂU HỎI VẤN ĐÁP TRỌNG TÂM CỦA TS. VŨ TUYẾT TRINH DÀNH CHO TRỤ CỘT 4

### Câu hỏi 1:
> *"Cơ chế Geohash Grid Aggregation trong Elasticsearch đã hỗ trợ tối ưu việc vẽ bản đồ nhiệt trên dashboard như thế nào?"*

**Câu trả lời chuẩn khoa học:**
*"Thưa Cô, nếu giao diện Web phải tải toàn bộ $1,915,979$ điểm tọa độ GPS hợp lệ (từ $2,161,034$ vụ va chạm NYPD) về trình duyệt, dung lượng dữ liệu JSON sẽ lên tới hàng trăm MB, gây nghẽn đường truyền mạng và làm tràn bộ nhớ RAM trình duyệt máy khách.  
Thay vào đó, nhóm em tận dụng cơ chế **Geohash Grid Aggregation** chạy trực tiếp tại tầng Server: toàn bộ gần 1.92 triệu tọa độ GPS hợp lệ được gom cụm không gian theo các ô lưới Geohash (diện tích $\sim 1.1\text{ km} \times 1.1\text{ km}$) và tính sẵn số vụ tai nạn cùng số người thương vong cho từng ô.  
Tầng phục vụ chỉ cần chuyển đúng **974 ô lưới đại diện** về dashboard. Nhờ đó, băng thông truyền tải giảm trên $99.9\%$ và tầng cache phục vụ đạt độ trễ **$11.05\text{ ms}$ (nhanh hơn $9.4\times$ so với quét GPS thô $103.68\text{ ms}$, vượt chuẩn SLA $< 100\text{ ms}$)**."*

### Câu hỏi 2:
> *"Cơ chế Watermarking trong Spark Streaming giải quyết bài toán dữ liệu đến trễ (Late Data) như thế nào và tại sao cần nó?"*

**Câu trả lời chuẩn khoa học:**
*"Thưa Cô, trong môi trường di động thực tế, thiết bị GPS của xe taxi có thể mất sóng 4G tạm thời trong hầm hoặc khu nhà cao tầng, dẫn đến thông điệp bị gửi chậm từ 2 đến 12 phút so với thời điểm xảy ra sự kiện (`event_time`).  
Nếu không có Watermarking, hệ thống có hai nguy cơ: hoặc bỏ sót các sự kiện trễ làm sai lệch lưu lượng giao thông, hoặc phải lưu trữ trạng thái của tất cả các cửa sổ trong quá khứ vô thời hạn, dẫn đến bộ nhớ trạng thái (**State Store**) phình to không giới hạn và gây lỗi tràn bộ nhớ **OutOfMemoryError (OOM)** làm sập cụm Spark Worker.  
Spark Structured Streaming giải quyết triệt để vấn đề này bằng kỹ thuật **Event-Time Watermarking 10 phút**:  
$$T_{\text{watermark}}(t) = \max(\text{EventTime}) - 10\text{ phút}$$
- Với các gói tin trễ $\le 10$ phút: Spark vẫn giữ trạng thái cửa sổ trong RAM để gom bổ sung và cập nhật lại kết quả tính toán (trong kịch bản thực nghiệm, hệ thống đã **cứu sống thành công 575 gói tin trễ**, đạt tỷ lệ cứu dữ liệu $77.91\%$).
- Với các sự kiện trễ quá 10 phút: Spark đánh dấu là quá hạn (đã loại bỏ chính xác $163$ gói tin) và tự động giải phóng vùng nhớ trạng thái của cửa sổ đó khỏi Executor RAM, đảm bảo hệ thống vận hành liên tục 24/7 với độ ổn định tuyệt đối."*

### Câu hỏi 3:
> *"Trong kiến trúc Lambda, làm thế nào để Serving Layer kết hợp dữ liệu giữa Batch View và Real-time View mà không bị trùng lặp?"*

**Câu trả lời chuẩn khoa học:**
*"Thưa Cô, đây là thách thức cốt lõi của tầng phục vụ (Serving Layer) trong kiến trúc Lambda. Nhóm em áp dụng nguyên lý **Zero-Duplication Temporal Cut-off Merger**:  
1. **Thiết lập mốc cắt thời gian chuẩn $T_0$ (`batch_cutoff_timestamp`):** Mọi dữ liệu có thời gian sự kiện $t \le T_0$ đều đã được Batch Layer xử lý trọn vẹn và lưu trong các bảng Batch Views (HDFS/PostgreSQL).
2. **Speed Layer chỉ lưu delta:** Luồng Spark Streaming chỉ tính toán và ghi các cảnh báo mới phát sinh với $t > T_0$ vào Real-time Index trên Elasticsearch (`traffic_realtime_alerts`).
3. **Phép hợp có điều kiện tại Serving Layer:** Khi dashboard truy vấn trạng thái 263 khu vực, tầng phục vụ thực hiện phép hợp:
   $$\mathcal{V}_{\text{unified}} = \mathcal{V}_{\text{batch}}(t \le T_0) \bowtie \mathcal{V}_{\text{realtime}}(t > T_0)$$
   Dữ liệu lịch sử cung cấp đường trung vị và ngưỡng IQR chuẩn mực ($Q_1, Q_2, Q_3$), trong khi dữ liệu thời gian thực ghi đè vận tốc tức thời và số lượng cảnh báo kẹt xe mới nhất. Do hai khoảng thời gian được phân tách rạch ròi qua mốc $T_0$, hệ thống cam kết **tuyệt đối không bị đếm trùng lặp bất kỳ chuyến xe nào**."*

---

*Hà Nội, Ngày 31 Tháng 10 Năm 2026*  
**Bùi Anh Minh (MSSV: 202400059)** — Kỹ sư Trụ cột 4
