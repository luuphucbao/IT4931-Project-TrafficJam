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
| **Vì sao còn DuckDB** | PySpark 3.5 cần Java 17, máy phát triển đang dùng Java 25. 39 triệu dòng Parquet vừa bộ nhớ một máy, nên DuckDB (vector hóa, không cần JVM) chạy cùng logic SQL nhanh để phát triển. Code có tham số `--engine` để chọn. |
| **Đã cân nhắc** | Flink: độ trễ luồng thấp hơn (xử lý từng sự kiện), nhưng phải duy trì thêm một hệ thống riêng cho lô. Pandas thuần: không chạy nổi 39 triệu dòng trong 8 GB RAM. |
| **Cần nói rõ khi bảo vệ** | Kết quả hiện có được tạo bằng DuckDB; Spark là đích triển khai trên cụm. |

### 2.4 Tầng phục vụ: PostgreSQL + Elasticsearch, MongoDB cho dữ liệu tham chiếu

| Thành phần | Lý do chọn | Đã cân nhắc |
|---|---|---|
| **PostgreSQL** (batch view) | Bảng ngưỡng, thống kê theo giờ, top O-D là dữ liệu quan hệ, nhỏ (6.312 dòng), cần khóa chính `(location_id, hour_of_day)` để tra cứu chính xác. | Lưu trong ES: được, nhưng mất ràng buộc khóa và SQL. |
| **Elasticsearch** (real-time view) | Đánh chỉ mục gần thời gian thực (mặc định làm mới mỗi 1 giây), tìm kiếm và gom nhóm theo vị trí địa lý. Ghi bằng `alert_id` xác định nên ghi lại không tạo bản trùng. | PostgreSQL cho cả cảnh báo: được ở quy mô nhỏ, nhưng tìm kiếm toàn văn và gom nhóm địa lý kém linh hoạt hơn. |
| **MongoDB** | Lưu GeoJSON nguyên dạng, chỉ mục `2dsphere`, truy vấn `$geoIntersects` (điểm thuộc khu vực nào). | PostGIS: làm được cả việc của MongoDB và PostgreSQL trong một hệ. **Đây là điểm yếu dễ bị hỏi**: nếu làm lại, gộp MongoDB vào PostGIS sẽ bớt một hệ thống. |

### 2.5 Trực quan: Streamlit

| | |
|---|---|
| **Lý do chọn** | Cả nhóm viết Python; Streamlit có cache dữ liệu, fragment chạy lại từng phần, tích hợp Altair (biểu đồ khai báo) và pydeck (bản đồ WebGL vẽ được 263 đa giác). |
| **Đã cân nhắc** | Dash: kiểm soát tốt hơn cho sản phẩm thật nhưng nhiều code hơn. Grafana: mạnh cho giám sát chuỗi thời gian, yếu cho bản đồ đa giác và phần giải thích phân tích. Panel: linh hoạt bố cục nhưng cộng đồng nhỏ hơn. |
| **Đánh đổi** | Mỗi tương tác chạy lại script Python ở server; đã giảm bằng `st.fragment` (mục 3.5). |

---

## 3. Hiệu năng: hiện trạng và đề xuất

Thứ tự ưu tiên: **(A)** ảnh hưởng độ đúng của cảnh báo, **(B)** cần để có số đo thật, **(C)** tối ưu thêm.

### 3.1 Tầng luồng (Spark Streaming)

| # | Hiện trạng (số đo) | Đề xuất | Ưu tiên |
|---|---|---|---|
| S1 | **40% cảnh báo** đến từ cửa sổ 5 phút chỉ có 1 chuyến; 583/584 cảnh báo ở mức nghiêm trọng | Đặt số chuyến tối thiểu mỗi cửa sổ (ví dụ ≥ 3) và dùng trung vị vận tốc trong cửa sổ thay cho trung bình, để một chuyến bất thường không gây cảnh báo | A |
| S2 | Luồng đang **phát lại từ tệp JSON**, chưa đọc Kafka | Dùng `readStream.format("kafka")`; khi đó mới đo được độ trễ đầu-cuối (event time → cảnh báo có trong ES) và thông lượng (`processedRowsPerSecond`) | B |
| S3 | Watermark 10 phút giữ lại 469/738 sự kiện trễ (63,5%), loại 269 | Chọn watermark theo phân vị độ trễ quan sát được (ví dụ p99), không chọn cảm tính. Watermark dài hơn giữ được nhiều sự kiện trễ hơn nhưng tốn thêm bộ nhớ state | B |
| S4 | Bảng ngưỡng 6.312 dòng | Broadcast join bảng ngưỡng (rất nhỏ) để không phải shuffle dữ liệu luồng | C |
| S5 | Chưa có checkpoint | Đặt `checkpointLocation` trên HDFS và trigger 1 phút (bằng bước trượt cửa sổ). Kết hợp ghi ES theo `alert_id` để chạy lại sau sự cố không sinh cảnh báo trùng | B |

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

Đo bằng `streamlit.testing.AppTest` trên máy phát triển, trung vị của 5 lần chạy sau khi đã có cache:

| Thay đổi | Trước | Sau |
|---|---|---|
| Giản lược đa giác (Douglas-Peucker ~20 m, làm tròn 5 chữ số) | JSON bản đồ **14,2 MB** mỗi lần vẽ | **1,48 MB** (giảm 9,6 lần) |
| `st.fragment` cho khối bản đồ | Đổi bộ lọc chạy lại cả trang: **614 ms** | Chỉ chạy lại khối bản đồ: **129 ms** |
| `st.fragment` cho khối tra cứu ngưỡng | **614 ms** | **227 ms** |
| `st.cache_data` thêm cho bước phát hiện ngày bất thường (dữ liệu đã được cache từ trước) | Tính lại mỗi lần chạy | Tính một lần |

---

## 4. Câu hỏi có thể bị hỏi

**Vì sao không chỉ dùng Spark cho cả phục vụ?** Spark tối ưu cho xử lý khối lớn, khởi động job mất vài giây; dashboard cần trả lời trong dưới 100 ms, nên cần kho phục vụ đã tính sẵn.

**Vì sao ngưỡng tính ở tầng lô mà không tính trong luồng?** Phân vị cần toàn bộ lịch sử cùng khu vực và cùng giờ (hàng chục nghìn chuyến mỗi ô); luồng chỉ thấy vài phút dữ liệu. Tầng lô tính một lần, tầng luồng chỉ tra bảng.

**Watermark 10 phút lấy từ đâu?** Độ trễ mô phỏng 2–12 phút; 10 phút giữ được 63,5% sự kiện trễ với state nhỏ. Khi có dữ liệu thật sẽ chọn lại theo phân vị độ trễ (đề xuất S3).

**Hệ thống chịu được bao nhiêu sự kiện mỗi giây?** Chưa đo được vì luồng đang phát lại từ tệp; đây là việc của đề xuất S2.
