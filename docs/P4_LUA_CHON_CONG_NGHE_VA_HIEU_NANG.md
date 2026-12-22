# Lý do chọn công nghệ và đề xuất hiệu năng (phần 4)

Tài liệu này trả lời hai câu hỏi thường gặp khi bảo vệ:
1. Vì sao mỗi tầng dùng công nghệ này mà không dùng phương án khác?
2. Hệ thống đang nhanh hay chậm ở đâu, và sẽ cải thiện thế nào?

Mọi con số dưới đây lấy từ `reports/` hoặc từ phép đo ghi rõ cách đo. Chỗ nào chưa đo được thì ghi là "chưa đo".

---

## 1. Ràng buộc quyết định mọi lựa chọn

| Ràng buộc | Hệ quả |
|---|---|
| Bài toán Lambda: vừa phân tích lịch sử 41,17 triệu chuyến, vừa phát hiện kẹt xe theo cửa sổ vài phút | Cần một tầng lô và một tầng luồng, gộp ở tầng phục vụ |
| Ngưỡng kẹt xe là **theo từng khu vực và từng giờ** (263 × 24 = 6.312 ngưỡng) | Tầng lô tính sẵn bảng ngưỡng; tầng luồng chỉ tra bảng nhỏ này |
| Dữ liệu đa dạng: Parquet (taxi, NYPD), JSON (thời tiết), GeoJSON (263 đa giác) | Cần kho hỗ trợ dữ liệu bán cấu trúc và truy vấn địa lý |
| Chạy trên máy cá nhân khoảng 8 GB RAM, nhóm 4 người viết Python | Ưu tiên công cụ chạy được từng phần (profile Docker), API Python |

---

## 2. Lựa chọn từng tầng

### 2.1 Thu thập luồng: Apache Kafka

| | |
|---|---|
| **Lý do chọn** | Kafka là **log bền, đọc lại được**: cùng một luồng có thể vừa đi vào tầng tốc độ, vừa được ghi về HDFS cho tầng lô, đúng yêu cầu của Lambda. Partition theo khóa `PULocationID` giữ thứ tự sự kiện của từng khu vực. Spark Structured Streaming có nguồn Kafka sẵn. |
| **Đã cân nhắc** | MQTT: thiết kế cho thiết bị IoT, mạng yếu; không lưu lại để đọc lại. NATS JetStream: nhẹ hơn, vận hành đơn giản hơn, nhưng hệ sinh thái tích hợp với Spark/HDFS yếu hơn. RabbitMQ: hàng đợi xóa tin sau khi tiêu thụ, không phù hợp nhu cầu đọc lại. |
| **Đánh đổi** | Kafka cần ZooKeeper (bản 7.5) và tốn RAM; nhóm chỉ dùng 1 broker nên chưa có nhân bản. |

### 2.2 Lưu trữ lô: HDFS + Parquet

| | |
|---|---|
| **Lý do chọn HDFS** | Hệ thống tệp phân tán có nhân bản: nhóm đã thử tắt một DataNode và đọc tệp vẫn đủ, mã md5 khớp. Spark đọc được theo block (cục bộ dữ liệu). |
| **Lý do chọn Parquet** | Lưu theo cột: chỉ đọc cột cần dùng và bỏ qua row group không thỏa điều kiện lọc. Đo trên dữ liệu của nhóm: giảm **84,4% dung lượng** so với CSV (4.237 MB còn 661 MB), quét toàn bảng nhanh hơn khoảng 16 lần, truy vấn có lọc nhanh hơn khoảng 18 lần. |
| **Đã cân nhắc** | CSV: không nén, không có kiểu dữ liệu. ORC: tương đương Parquet nhưng chủ yếu cho Hive. Avro: lưu theo hàng, hợp cho thông điệp Kafka hơn là phân tích. Delta Lake / Iceberg: thêm giao dịch ACID và time travel, nhưng dữ liệu 2024 chỉ ghi một lần nên chưa cần. |
| **Ghi chú** | Tệp TLC gốc nén bằng **ZSTD**, mỗi tháng khoảng 48–62 MB, tức 1 block 128 MB/tháng, không gặp vấn đề tệp nhỏ. |

### 2.3 Xử lý: Spark (cụm) và DuckDB (máy cá nhân)

| | |
|---|---|
| **Lý do chọn Spark** | Một API cho cả lô và luồng; Structured Streaming hỗ trợ **event-time watermark** và cửa sổ trượt, là hai cơ chế cốt lõi để xử lý gói tin đến trễ. Mở rộng ngang bằng thêm worker. |
| **Vì sao còn DuckDB** | Chế độ replay dùng DuckDB (vector hóa, không cần JVM) để chạy cùng logic trên máy cá nhân khi không bật được cụm. Chế độ cụm (`--mode cluster`) dùng PySpark Structured Streaming đọc Kafka. Hai chế độ dùng **chung một quy tắc phân loại** (`alert_rules.py`) nên kết quả so sánh được. |
| **Đã cân nhắc** | Flink: độ trễ luồng thấp hơn (xử lý từng sự kiện), nhưng phải duy trì thêm một hệ thống riêng cho lô. Pandas thuần: không chạy nổi 39 triệu dòng trong 8 GB RAM. |
| **Cần nói rõ khi bảo vệ** | Số liệu cảnh báo hiện có được tạo bằng chế độ replay. Chế độ cụm đã có code nhưng chưa có số đo trên cụm thật (xem `docs/P4_VIEC_CON_LAI_KHI_CO_CUM.md`). |

### 2.4 Tầng phục vụ: PostgreSQL + Elasticsearch, MongoDB cho dữ liệu tham chiếu

| Thành phần | Lý do chọn | Đã cân nhắc |
|---|---|---|
| **PostgreSQL** (batch view) | Bảng ngưỡng, thống kê theo giờ, top O-D là dữ liệu quan hệ, nhỏ (6.312 dòng), cần khóa chính `(location_id, hour_of_day)` để tra cứu chính xác. | Lưu trong ES: được, nhưng mất ràng buộc khóa và SQL. |
| **Elasticsearch** (real-time view) | Đánh chỉ mục gần thời gian thực (mặc định làm mới mỗi 1 giây), tìm kiếm và gom nhóm theo vị trí địa lý. Ghi bằng `alert_id` xác định nên ghi lại không tạo bản trùng. | PostgreSQL cho cả cảnh báo: được ở quy mô nhỏ, nhưng tìm kiếm toàn văn và gom nhóm địa lý kém linh hoạt hơn. |
| **MongoDB** | Lưu GeoJSON nguyên dạng, chỉ mục `2dsphere`, truy vấn `$geoIntersects` (điểm thuộc khu vực nào). | PostGIS: làm được cả việc của MongoDB và PostgreSQL trong một hệ. **Đây là điểm yếu dễ bị hỏi**: nếu làm lại, gộp MongoDB vào PostGIS sẽ bớt một hệ thống. |

### 2.5 Trực quan: FastAPI + React, cảnh báo đẩy bằng Server-Sent Events

| | |
|---|---|
| **Lý do chọn** | Cảnh báo phải tới trình duyệt ngay khi Spark ghi ra, không đợi người dùng bấm hay trang tự tải lại. Backend FastAPI đọc Kafka topic `traffic-congestion-alerts` bằng consumer group riêng `traffic-dashboard-sse` và đẩy xuống bằng SSE. SSE chạy trên HTTP thường, trình duyệt tự nối lại và gửi `Last-Event-ID`, backend giữ bộ đệm vòng 500 sự kiện nên phát bù đúng phần bị lỡ. Giao diện React vẽ bản đồ bằng deck.gl (WebGL) và biểu đồ bằng Recharts, chỉ cập nhật phần dữ liệu đổi. |
| **Đã cân nhắc** | Streamlit (bản trước): viết nhanh bằng Python nhưng mỗi tương tác chạy lại script ở server và không có cơ chế đẩy, chỉ thăm dò định kỳ. WebSocket: hai chiều, nhưng dashboard chỉ cần một chiều server tới client và phải tự viết phần nối lại. Grafana: mạnh cho chuỗi thời gian, yếu cho bản đồ đa giác và phần giải thích. |
| **Đánh đổi** | Thêm một dự án Node (`frontend/`) cần build; nhóm phải biết thêm TypeScript. Khi Kafka không chạy, backend tự chuyển sang phát lại cửa sổ đã lưu nên vẫn demo được. |

---

## 3. Hiệu năng: hiện trạng và đề xuất

Thứ tự ưu tiên: **(A)** ảnh hưởng độ đúng của cảnh báo, **(B)** cần để có số đo thật, **(C)** tối ưu thêm.

### 3.1 Tầng luồng (Spark Streaming)

| # | Hiện trạng (số đo) | Đề xuất | Ưu tiên |
|---|---|---|---|
| S1 | **Đã làm.** Trước: 584 cảnh báo ở 64 khu vực, 583 nghiêm trọng, 40% từ cửa sổ chỉ có 1 chuyến. Sau: **175 cảnh báo ở 21 khu vực** (62 nghiêm trọng, 113 cảnh báo) | Cửa sổ cần ≥ 3 chuyến; vận tốc cửa sổ là trung vị; kẹt xe khi trung vị dưới ngưỡng IQR (bỏ điều kiện "hụt ≥ 35% dù vẫn trên ngưỡng"); nghiêm trọng khi dưới hàng rào Tukey hoặc hụt ≥ 50%. Tác động từng bước: bỏ điều kiện 35% 584 → 225; thêm ≥ 3 chuyến → 114; đổi sang trung vị → 175 | A |
| S2 | **Đã đo trên cụm** (mục 3.1.1). Theo kịp 2.000 sự kiện/s, trigger p95 dưới 3,1 s trong chu kỳ 10 s, độ trễ đầu-cuối trung vị 7–17 s | Đo tiếp với `--max-offsets-per-trigger` lớn hơn và producer chạy trong cụm để tìm giới hạn thật | B |
| S3 | Watermark 10 phút giữ lại 575/738 sự kiện trễ (77,9%), loại 163 | Chọn watermark theo phân vị độ trễ quan sát được (ví dụ p99), không chọn cảm tính. Watermark dài hơn giữ được nhiều sự kiện trễ hơn nhưng tốn thêm bộ nhớ state | B |
| S4 | Bảng ngưỡng 6.312 dòng | Broadcast join bảng ngưỡng (rất nhỏ) để không phải shuffle dữ liệu luồng | C |
| S5 | **Đã kiểm chứng** (mục 3.1.2). Checkpoint mặc định `hdfs://namenode:9000/checkpoints/p04_realtime_alerts`; trigger cấu hình được (`--trigger-seconds`, mặc định 10 s) | Sink ES: index cửa sổ kẹt và delete cửa sổ hết kẹt theo cùng `alert_id`, nên chạy lại một micro-batch sau sự cố cho cùng kết quả | B |

#### 3.1.1 Thông lượng trên cụm (22/12/2026)

Cấu hình: Spark standalone 2 worker, mỗi executor 1 core và 1 GB; Kafka 1 broker, topic 3 partition; trigger 10 s,
`maxOffsetsPerTrigger` 20.000 (trần 2.000 sự kiện/s); checkpoint trên HDFS (2 DataNode); sink ghi cảnh báo vào
Kafka `traffic-congestion-alerts`, tắt sink Elasticsearch vì máy chỉ cấp được 7,4 GB RAM cho Docker. Producer chạy trên
máy host, mỗi mức phát 150 s; bỏ batch đầu của mỗi mức. Số liệu gốc: `reports/p04_streaming_cluster_load.json`,
bảng tổng hợp `reports/p04_streaming_cluster_load_summary.json` (sinh bằng `summarize_streaming_load.py`).

| Tốc độ phát (sự kiện/s) | Spark nhận (dòng/s, trung vị) | Tốc độ xử lý trong batch (dòng/s) | Thời gian trigger trung vị / p95 | Sink (trong đó ghi Kafka) | State tối đa (dòng) | Độ trễ đầu-cuối p50 |
|---|---|---|---|---|---|---|
| 100 | 100 | 462 | 2,2 s / 2,7 s | 1,5 s (0,5 s) | 2.077 | 6,7 s |
| 500 | 500 | 2.489 | 2,0 s / 3,1 s | 1,5 s (0,6 s) | 2.784 | 10,9 s |
| 1.000 | 1.000 | 4.426 | 2,3 s / 3,1 s | 1,8 s (0,6 s) | 3.081 | 13,1 s |
| 2.000 | 2.000 | 7.483 | 2,7 s / 2,9 s | 2,3 s (0,6 s) | 3.150 | 16,6 s cuối bậc (44 s lúc vừa tăng tải) |

- Ở mọi mức, Spark nhận đúng bằng tốc độ phát và mỗi trigger xong trong dưới 1/3 chu kỳ: cụm chưa bị quá tải.
  Mức 2.000 sự kiện/s chạm trần do cấu hình (`maxOffsetsPerTrigger`), không phải giới hạn của cụm.
- Thời gian trigger gần như không đổi khi tải tăng 20 lần: phần lớn là chi phí cố định của một micro-batch
  (lập kế hoạch, `toPandas`, ghi Kafka), nên chu kỳ 10 s là hợp lý; giảm trigger sẽ giảm độ trễ nhưng tăng tỉ lệ chi phí cố định.
- State dừng quanh 3.000 dòng (263 khu vực × số cửa sổ còn mở trong watermark 10 phút): watermark dọn state đúng.
- Độ trễ đầu-cuối = lúc sink ghi xong trừ event time mới nhất của cửa sổ. Giá trị tối đa khoảng 700 s là các sự kiện
  được cố ý giả lập trễ 2–12 phút.
- Khi sink Elasticsearch bật mà container ES tắt, mỗi batch mất thêm 3,9 s chờ kết nối; đã thêm ngắt mạch
  (bỏ qua ES 60 s sau một lần lỗi).

#### 3.1.2 Kiểm chứng checkpoint (22/12/2026)

Đang phát 100 sự kiện/s, dừng driver sau batch 71, chờ 60 s rồi chạy lại đúng lệnh (`reports/p04_streaming_checkpoint_restart.json`):
batch đầu sau khi chạy lại là batch 73, đọc **9.463** thông điệp (đúng phần tồn đọng ~95 s), không đọc lại 540.000
thông điệp đã có trong topic; khôi phục 3.219 dòng state. Batch này mất 22,9 s (khôi phục state, xử lý phần tồn),
sau 3 batch độ trễ về lại 3,6 s. Batch đang chạy dở lúc dừng được chạy lại, nên cảnh báo của nó có thể được ghi
hai lần vào Kafka (at-least-once); backend khử trùng theo (location_id, window_start).

### 3.2 Kafka

| # | Hiện trạng | Đề xuất | Ưu tiên |
|---|---|---|---|
| K1 | Khóa `PULocationID`, 3 partition: lần chạy kiểm chứng chia **3.025 / 2.809 / 4.166** sự kiện, partition 2 nhận 41,7% | Tăng lên 6 partition (bằng số core xử lý) để phân tải đều hơn khi Manhattan chiếm phần lớn chuyến | C |
| K2 | Producer `acks=all`, `linger.ms=10`, batch 16 KB, giá trị JSON | Bật `enable.idempotence` (chống ghi trùng khi thử lại), nén `lz4`/`zstd`, tăng `linger.ms` lên 20–50 ms khi cần thông lượng | C |
| K3 | Thông điệp JSON không có lược đồ | Avro + Schema Registry: thông điệp nhỏ hơn, kiểm tra lược đồ khi ghi, thêm trường không làm hỏng consumer | C |

### 3.3 Lưu trữ

| # | Đề xuất | Ưu tiên |
|---|---|---|
| H1 | Khi nối luồng về HDFS: ghi vào thư mục riêng phân vùng theo ngày (`/traffic/stream/date=…`), tách khỏi dữ liệu lịch sử | B |
| H2 | Mỗi micro-batch ghi một tệp nhỏ, nên cần gộp tệp (compaction) định kỳ, nhắm tệp vài trăm MB để tránh làm NameNode quá tải metadata | C |
| H3 | Giữ ZSTD cho dữ liệu lạnh (nén tốt); cân nhắc Snappy/LZ4 cho dữ liệu đọc thường xuyên nếu CPU là nút cổ chai | C |

### 3.4 Tầng phục vụ

| # | Hiện trạng | Đề xuất |
|---|---|---|
| V1 | Truy vấn bảng phục vụ đã cache: **5,09 ms** (đo trên máy cục bộ, `p04_lambda_serving_benchmark.json`) | Dashboard đang đọc tệp Parquet; khi chạy cụm thì đọc PostgreSQL/ES, giữ cache TTL ngắn ở dashboard |
| V2 | Gom nhóm geohash phía server: 83,9 ms, chậm hơn quét điểm thô (20,3 ms) ở quy mô 1,9 triệu điểm | Lưu sẵn lưới đã gom (chỉ 974 ô) thay vì gom lại mỗi lần truy vấn |
| V3 | Chưa có chỉ mục | PostgreSQL: khóa chính `(location_id, hour_of_day)`; ES: `refresh_interval` 1–5 s và ghi bằng bulk API |

### 3.5 Dashboard (đã làm, có số đo)

Đo trên máy phát triển bằng `curl` tới `127.0.0.1:8000`, trung vị của 5 lần sau lần gọi đầu, phản hồi nén gzip:

| Endpoint | Kích thước | Thời gian |
|---|---|---|
| `/api/map/geojson` (263 đa giác, giản lược Douglas-Peucker ~20 m, làm tròn 5 chữ số) | 243 KB, nén còn **60 KB** (bản gốc 14,2 MB) | **3,7 ms** |
| `/api/map/snapshot` (trạng thái 263 khu vực trong một cửa sổ) | 4,3 KB | 23 ms |
| `/api/overview` (chỉ số đầu trang) | 0,5 KB | 5,1 ms |
| `/api/history/thresholds/{id}` (24 giờ ngưỡng IQR của một khu vực) | 0,9 KB | 7,3 ms |

| Thay đổi | Trước | Sau |
|---|---|---|
| Geojson: serialize và nén một lần cho mỗi phiên bản tệp, kèm ETag (gọi lại khi không đổi nhận 304) | 122 ms mỗi lần gọi | 3,7 ms; 304 không gửi lại thân |
| Đọc report: giữ trong bộ nhớ theo mtime của tệp, pipeline ghi lại tệp thì tự đọc lại | Đọc Parquet mỗi lần | Đọc một lần |
| Bản đồ (deck.gl, MapLibre) tách thành chunk JS riêng (nạp khi mở tab) | Gói chính 2,7 MB | Gói chính 717 KB (208 KB nén) |
| Cảnh báo mới: SSE đẩy theo cửa sổ thay cho tải lại trang | Streamlit chạy lại cả trang: 614 ms | Chỉ cập nhật dữ liệu của cửa sổ mới |

---

## 4. Câu hỏi có thể bị hỏi

**Vì sao không chỉ dùng Spark cho cả phục vụ?** Spark tối ưu cho xử lý khối lớn, khởi động job mất vài giây; dashboard cần trả lời trong dưới 100 ms, nên cần kho phục vụ đã tính sẵn.

**Vì sao ngưỡng tính ở tầng lô mà không tính trong luồng?** Phân vị cần toàn bộ lịch sử cùng khu vực và cùng giờ (hàng chục nghìn chuyến mỗi ô); luồng chỉ thấy vài phút dữ liệu. Tầng lô tính một lần, tầng luồng chỉ tra bảng.

**Watermark 10 phút lấy từ đâu?** Độ trễ mô phỏng 2–12 phút; 10 phút giữ được 77,9% sự kiện trễ với state nhỏ. Khi có dữ liệu thật sẽ chọn lại theo phân vị độ trễ (đề xuất S3).

**Hệ thống chịu được bao nhiêu sự kiện mỗi giây?** Đã đo tới 2.000 sự kiện/s trên cụm 2 executor (mục 3.1.1): Spark theo kịp, mỗi micro-batch 10 s chỉ cần dưới 3 s xử lý, độ trễ đầu-cuối trung vị dưới 17 s. 2.000/s là trần do cấu hình, giới hạn thật cao hơn nhưng chưa đo.

**Vì sao dùng trung vị mà lại ra nhiều cảnh báo hơn trung bình?** Vận tốc chuyến taxi lệch phải: vài chuyến rất nhanh kéo trung bình lên, che mất kẹt xe. Ngưỡng được tính từ phân vị vận tốc của từng chuyến, nên so trung vị của cửa sổ với ngưỡng mới là so cùng loại đại lượng.
