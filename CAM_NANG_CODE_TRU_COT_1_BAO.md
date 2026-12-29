# Cẩm Nang Đọc Hiểu Code — Trụ Cột 1 (Lưu Phúc Bảo · `202416131`)

**Phạm vi của bạn:** Hạ tầng **Docker**, **Hồ dữ liệu HDFS**, **Benchmark I/O (CSV vs Parquet)**, và **Kafka Producer**.  
**Cách dùng:** Đọc từ trên xuống theo đúng **6 bước chạy thực tế** của Trụ cột 1. Cô hỏi chỗ nào, bấm thẳng link mở đúng dòng code đó.

---

## 1. Bức tranh toàn cảnh (Nhớ trong 30 giây)

Phần của bạn là **“nền móng & đường ống”** cho cả 3 trụ cột sau:

```text
[Bước 1] Hạ tầng Docker (docker/)         ──► Bật HDFS, Kafka, ZooKeeper, Spark, ES, PG, MongoDB
[Bước 2] Thu thập & kiểm định dữ liệu     ──► Tải 12 tháng Taxi + NYPD Crash + GeoJSON + Thời tiết + mẫu 10k, kiểm tra 29 tệp
[Bước 3] Nạp HDFS & kiểm thử chịu lỗi     ──► Đẩy lên HDFS (block 128 MB, R=2), thử tắt datanode2
[Bước 4] Benchmark I/O (CSV vs Parquet)   ──► Chứng minh Parquet nhỏ hơn 84,4%, đọc nhanh 16–18×
[Bước 5] Kafka Producer                   ──► Phát 10k chuyến mẫu + tiêm 8% trễ 2–12 phút (giả lập mất 4G)
[Bước 6] Script submit & Bộ kiểm thử P01  ──► Chạy job Spark an toàn + 6 bài test nghiệm thu
```

---

## 2. Chi tiết từng file code (theo đúng thứ tự chạy)

### Bước 1 — Hạ tầng Docker & cấu hình cụm

| Tệp | Vai trò (1 câu) | Điểm code quan trọng cô dễ hỏi (giải thích dễ hiểu) |
| :--- | :--- | :--- |
| [docker-compose.yml](docker/docker-compose.yml) | Khai báo toàn bộ **15 dịch vụ** (14 dịch vụ chạy nền + 1 công cụ tạo sẵn `kafka-init`) | • **Kho đĩa giữ nguyên dữ liệu (`dòng 17–23`):** khai báo 3 vùng đĩa riêng (`it4931_hadoop_namenode`, `datanode1`, `datanode2`). Hiểu đơn giản: giống như cắm **ổ cứng gắn ngoài** vào máy ảo — tắt container đi thì dữ liệu vẫn nằm nguyên trên ổ cứng của bạn, bật lại là dùng tiếp ngay (chỉ mất khi cố tình xóa bằng lệnh có cờ `-v`).<br>• **Hai địa chỉ kết nối Kafka (`dòng 174`):** các chương trình chạy *bên trong Docker* gọi nhau bằng tên nội bộ `kafka:9092`, còn code Python chạy *ngoài Windows* gọi vào bằng `localhost:29092`. Nếu dùng chung 1 địa chỉ thì một trong hai bên sẽ không tìm thấy Kafka.<br>• **`kafka-init` (`dòng 193–211`):** là công cụ "mở hàng" chạy đúng **1 lần lúc khởi động** — chờ Kafka sẵn sàng rồi tự tạo sẵn 2 kênh (topic) là **`traffic-trip-events`** và **`traffic-congestion-alerts`**, xong tự tắt (nên thấy nó dừng không phải bị lỗi, và nó không tốn RAM khi hệ thống chạy). Mỗi kênh chia **3 làn song song** để xử lý nhanh hơn, nhưng chỉ lưu **1 bản** (`RF = 1`) vì trên laptop mình chỉ chạy **1 máy chủ Kafka**.<br>• **Trần RAM cho Spark worker (`dòng 273`):** mỗi máy thợ Spark được phép dùng tối đa **`2 GB` RAM** — không phải lúc nào cũng ăn hết 2 GB, mà là mức trần để không làm treo cả laptop.<br>• **Bộ nhớ Elasticsearch (`dòng 325`):** khóa mức bộ nhớ Java ở `1 GB` (trần container `2 GB`) để ES đủ chạy mượt mà vẫn chừa RAM cho các dịch vụ khác. |
| [hadoop.env](docker/hadoop.env) | Chỉnh toàn bộ cấu hình cho kho dữ liệu **HDFS** và **Hadoop YARN** | • **Địa chỉ kho HDFS (`dòng 12`):** `hdfs://namenode:9000` — cho mọi công cụ (Spark, script) biết chỗ tìm máy quản lý kho dữ liệu.<br>• **Kích thước khối `128 MB` & nhân bản `2` (`dòng 33, 37` — `Câu 1`):** cắt file lớn thành từng khối `128 MB` để đỡ sinh quá nhiều mảnh vụn, và chép mỗi khối thành **`2` bản** trên 2 máy lưu (`datanode1`, `datanode2`).<br>• **Nhịp tim kiểm tra máy sống/chết (`dòng 52–53`):** cứ **3 giây** máy lưu báo *"em còn sống"* (`heartbeat_interval=3`), máy quản lý rà soát lại mỗi **30 giây** (`recheck_interval=30000`) → thực tế khoảng **~90 giây** mất tín hiệu mới bị coi là chết (đỡ báo nhầm khi mạng lag, nhanh hơn mức mặc định 10 phút của Hadoop gốc).<br>• **Tiện cho môi trường Docker/dev (`dòng 40–49`):** bật API web (`webhdfs`), cho dùng tên container nội bộ, và tắt kiểm tra quyền POSIX phức tạp để job Spark ghi/đọc dễ dàng không bị lỗi quyền.<br>• **Phần YARN & MapReduce (`dòng 61–84`):** cấu hình sẵn cho `resourcemanager`/`nodemanager` khi bật profile `full` (tuy nhiên các job Spark hiện tại chạy chế độ Standalone để gọn nhẹ). |
| [spark.env](docker/spark.env) | Chỉnh cách chia CPU và RAM cho Spark | • **Chừa RAM cho Python (`dòng 22`):** container Spark worker có trần 2 GB nhưng chỉ cấp **1,5 GB** cho phần chính của Spark (JVM). Khoảng **~512 MB còn lại** là để dành cho tiến trình Python và vùng đệm trao đổi dữ liệu khi chạy xử lý bản đồ/bảng. Nếu cấp đủ 2 GB cho Spark thì vừa gọi Python là quá trần và bị hệ thống **tự động tắt nóng (kill)** ngay.<br>• **Chia ít phần khi trộn dữ liệu (`dòng 37`):** mặc định Spark cắt dữ liệu thành **200 mảnh** mỗi khi gom nhóm — trên cụm lớn thì tốt, nhưng trên laptop nhỏ sẽ tốn công chia/gom quá mức. Nhóm hạ xuống **`4` mảnh** cho nhẹ và nhanh hơn.<br>• **Tự tối ưu khi chạy (`dòng 45`):** bật chế độ để Spark tự chọn cách đọc và gom dữ liệu hợp lý hơn, đồng thời chỉ đọc đúng những dòng thỏa điều kiện thay vì quét thừa cả bảng. |
| [docker/spark/Dockerfile](docker/spark/Dockerfile) | Công thức tự đóng gói ảnh Docker **`it4931/spark:3.5.0`** dùng cho Spark Master & Worker | • **Vì sao phải tự đóng gói ảnh riêng?** Ảnh gốc `bitnami/spark:3.5.0` bị gỡ khỏi Docker Hub năm 2025, nên nhóm kế thừa từ `bitnamilegacy/spark:3.5.0` và **cài sẵn luôn các thư viện Python cần dùng** (`numpy`, `pandas`, `pyarrow`, `requests`, `duckdb`, `shapely==2.1.2`). Nhờ vậy mỗi lần bật máy Spark lên là chạy ngay, không phải mất công tải lại thư viện. |
| [run_cluster.sh](scripts/run_cluster.sh) / [.ps1](scripts/run_cluster.ps1) | Bật cụm theo **4 chế độ RAM** để đỡ nặng máy 16 GB | • **Ý nghĩa:** thay vì bật hết 15 dịch vụ cùng lúc làm tràn RAM laptop, nhóm chia giống **bật đèn từng phòng**:<br>  – `storage` (~2,5 GB): chỉ bật kho **HDFS** để nạp file và thử tắt máy.<br>  – `batch` (~6,5 GB): bật kho HDFS + Spark + 3 CSDL để làm sạch và phân tích dữ liệu lớn.<br>  – `streaming` (~5,0 GB): bật Kafka + Spark + ES + PG để chạy cảnh báo thời gian thực.<br>  – `full` (~11,5 GB): bật cả 15 dịch vụ, nhưng chia thành **2 đợt cách nhau 8 giây** để máy không bị "sốc RAM" khi mọi thứ khởi động cùng lúc. |

---

### Bước 2 — Thu thập & kiểm định dữ liệu gốc

| Tệp | Vai trò (1 câu) | Điểm code quan trọng cô dễ hỏi (giải thích dễ hiểu) |
| :--- | :--- | :--- |
| [crawl_12_months.py](src/01_ingestion_hdfs/crawl_12_months.py) | Tải dữ liệu gốc năm 2024 từ các trang dữ liệu mở | • **Dữ liệu Taxi (`dòng 61–76`):** tự động tải 12 tệp theo từng tháng (tháng 1 đến tháng 12/2024) từ trang chính thức của cơ quan quản lý taxi New York (NYC TLC).<br>• **Bản đồ vùng & tên quận (`dòng 80–97`):** tải bảng tên `taxi_zone_lookup.csv` (mã số vùng ↔ tên quận/khu) và tệp ranh giới bản đồ `taxi_zones.geojson` (263 hình đa giác khu vực).<br>• **Dữ liệu thời tiết (`dòng 100–122` — `Câu 6`):** gọi API miễn phí Open-Meteo lấy đủ **`8.784` giờ** của năm nhuận 2024 (`366 ngày × 24 giờ`). **Lưu ý quan trọng:** giờ gốc trả về là **giờ quốc tế `GMT`**, nên sau này nhóm phải lùi về **giờ New York** để khỏi lệch 4–5 tiếng so với chuyến taxi.<br>• **Mẫu luồng 10.000 chuyến (`dòng 126–157`):** trích sẵn 10.000 dòng đầu tháng 1 lưu thành từng dòng độc lập (`NDJSON`) để sau này giả lập luồng xe chạy theo thời gian thực.<br>• **Dữ liệu tai nạn NYPD (`dòng 161–197`):** tự động tải **2 mảnh Parquet** từ kho dữ liệu mở Hugging Face (`oscur/NYC_vehicle_collisions`), ghép lại thành một tệp `NYPD_Crash_Data.parquet` (`2,16 triệu` vụ tai nạn) rồi xóa 2 tệp tạm cho gọn đĩa (nếu máy đã có sẵn tệp này thì tự bỏ qua). |
| [export_raw_csv.py](src/01_ingestion_hdfs/export_raw_csv.py) | Chuyển 12 tệp Parquet sang CSV **chỉ để làm bài so sánh tốc độ** | • **Ý nghĩa:** trên mạng NYC chỉ cho tải bản nén gọn (Parquet), nên nhóm tự xuất thêm 12 bản văn bản thô (CSV) để đặt cạnh nhau **so sánh dung lượng và tốc độ đọc**. Nhóm **không cộng dồn** số dòng CSV vào số liệu chính để tránh đếm gấp đôi. |
| [verify_local_dataset.py](src/01_ingestion_hdfs/verify_local_dataset.py) | Kiểm tra "điểm danh" đủ **29 tệp** trước khi đưa vào xử lý | • **Ý nghĩa:** giống bước **kiểm hàng trước khi nhập kho** — chắc chắn không tệp nào tải dở, thiếu cột hay sai số dòng:<br>  – 12 Parquet + 12 CSV Taxi: đúng **19 cột**, đúng `41.169.720` chuyến.<br>  – Tai nạn NYPD: `2.161.034` dòng, **29 cột đều đang ở dạng chữ** (cần ép kiểu lại ở Bước 2 của Hùng Anh).<br>  – Lookup `265` dòng (có thêm mã `264` không rõ và `265` ngoài NYC); GeoJSON `263` vùng; Thời tiết `8.784` giờ; Luồng mẫu `10.000` chuyến. |

---

### Bước 3 — Nạp HDFS Lake & Kiểm thử chịu lỗi

| Tệp | Vai trò (1 câu) | Điểm code quan trọng cô dễ hỏi (giải thích dễ hiểu) |
| :--- | :--- | :--- |
| [hdfs_batch_ingestor.py](src/01_ingestion_hdfs/hdfs_batch_ingestor.py) + [ingest_to_hdfs.sh](scripts/ingest_to_hdfs.sh) / [.ps1](scripts/ingest_to_hdfs.ps1) | Nạp 28 tệp tĩnh lên kho lưu trữ HDFS theo từng tháng (kèm script chạy nhanh cho Git Bash / PowerShell) | • **Kích thước khối `128 MB` & nhân bản `2` (`dòng 28–30` — `Câu 1`):**<br>  – **`128 MB`:** HDFS cắt tệp lớn thành từng "viên gạch" `128 MB`. Vì mỗi tệp Taxi Parquet chỉ ~48–61 MB nên mỗi tháng nằm gọn đúng **1 viên gạch** — rất gọn. Nếu chia nhỏ theo từng ngày sẽ sinh quá nhiều "mảnh vụn" (**732 khối**), làm máy quản lý (`NameNode`) tốn bộ nhớ nhớ vị trí từng mảnh.<br>  – **`Nhân bản = 2`:** mỗi viên gạch được chép thành **2 bản** trên 2 máy lưu (`datanode1` và `datanode2`). Không đặt `3` vì laptop chỉ có 2 máy lưu — nếu đặt `3` thì HDFS sẽ kêu "thiếu bản sao" suốt đời.<br>• **Chia thư mục theo tháng (`dòng 75–90`):** đặt theo dạng `/taxi/year=2024/month=01/`… giúp Spark sau này chỉ cần **mở đúng tháng cần tìm**, không phải lục cả 12 tháng.<br>• **2 tệp `ingest_to_hdfs.{sh,ps1}`:** chỉ là nút bấm gọi nhanh `hdfs_batch_ingestor.py` với đủ tham số mặc định cho đỡ gõ dài. |
| [cluster_health_and_fault_test.py](src/01_ingestion_hdfs/cluster_health_and_fault_test.py) | Xem sức khỏe kho HDFS & **thử tắt nóng 1 máy lưu** để chứng minh không mất dữ liệu | • **Thử nghiệm tắt `datanode2` (`dòng 136` — `Table 7`):** chạy qua 4 bước rất dễ hình dung:<br>  `[1/4]` Xem trạng thái khỏe mạnh ban đầu (2 máy đang sống, 0 khối hỏng).<br>  `[2/4]` **Chủ động tắt `datanode2`** để giả vờ 1 máy chủ bị mất điện/hỏng ổ. *(Ghi chú: HDFS mặc định chờ khoảng **10 phút** mới chính thức đánh dấu 1 máy là "chết" hẳn để tránh báo nhầm khi mạng lag nhẹ.)*<br>  `[3/4]` **Thử đọc ngay tệp thật** (`taxi_zone_lookup.csv`) → vẫn đọc ra bình thường vì HDFS tự lấy bản sao bên `datanode1`.<br>  `[4/4]` **Bật lại `datanode2`** cho cụm trở về trạng thái an toàn ban đầu (chỉ in "thành công" nếu bước `[3/4]` đọc được dữ liệu thật). |

---

### Bước 4 — Benchmark I/O (CSV vs Parquet) & Vẽ biểu đồ

| Tệp | Vai trò (1 câu) | Điểm code quan trọng cô dễ hỏi (giải thích dễ hiểu) |
| :--- | :--- | :--- |
| [benchmark_hdfs_io.py](src/01_ingestion_hdfs/benchmark_hdfs_io.py) | Đo thử xem định dạng **Parquet** nhanh và gọn hơn **CSV** bao nhiêu | • **Đọc nháp trước khi bấm giờ (`dòng 148–149`):** máy tính luôn tự giữ tạm file vừa đọc trong bộ nhớ cho lần sau nhanh hơn. Đọc nháp cả CSV lẫn Parquet 1 lần giúp **cuộc thi công bằng** (không để ai chịu thiệt vì đọc lần đầu).<br>• **Bài 1 — Đọc cả bảng (`dòng 152–164`):** Parquet nhanh gấp **`15,97` lần** (`0,018 s` so với `0,289 s`).<br>• **Bài 2 — Chỉ lấy 3 cột & lọc chuyến > 5 dặm (`dòng 173–187`):** Parquet nhanh gấp **`18,49` lần** (`0,022 s` so với `0,400 s`). Lý do dễ hiểu: CSV bắt đọc **từng chữ từ đầu đến cuối tất cả 19 cột**, còn Parquet xếp theo từng cột nên **nhảy thẳng tới đúng 3 cột cần dùng** và bỏ qua những nhóm dòng không thỏa điều kiện. |
| [plot_pillar1_charts.py](src/01_ingestion_hdfs/plot_pillar1_charts.py) | Biến số liệu đo được thành 3 biểu đồ rõ đẹp đưa vào báo cáo | • Vẽ so sánh dung lượng/số khối HDFS (`Figure 2`), biểu đồ tốc độ đọc CSV vs Parquet (`Figure 11`), và cách chia đều các khối dữ liệu giữa 2 máy lưu (`datanode1` và `datanode2`). |

---

### Bước 5 — Kafka Producer (Phát luồng sự kiện giả lập)

| Tệp | Vai trò (1 câu) | Điểm code quan trọng cô dễ hỏi (giải thích dễ hiểu) |
| :--- | :--- | :--- |
| [kafka_trip_producer.py](src/01_ingestion_hdfs/kafka_trip_producer.py) + [start_kafka_stream.sh](scripts/start_kafka_stream.sh) / [.ps1](scripts/start_kafka_stream.ps1) | Đọc 10.000 chuyến mẫu rồi bắn dần vào Kafka như thể xe đang chạy ngoài đời (kèm script bật nhanh) | • **Chốt đúng giờ New York (`dòng 20`):** ép toàn bộ mốc thời gian theo múi giờ New York (khắc phục lỗi trước đó bị lấy nhầm giờ Việt Nam `UTC+7` của laptop làm lệch cả hệ thống).<br>• **Cố tình làm trễ 8% chuyến (`dòng 94–130`):** ngoài đời xe taxi đi vào hầm hoặc mất sóng 4G thì vài phút sau mới gửi bù dữ liệu. Để thử xem hệ thống có xử lý được không, nhóm giữ **92%** chuyến tới đúng giờ, còn **8%** chuyến bị **lùi thời gian về quá khứ 2–12 phút** (nhưng vẫn giữ nguyên *thời lượng chuyến gốc* để tính đúng tốc độ xe chạy).<br>• **Gom cùng khu vực vào cùng 1 làn (`dòng 231`):** gắn mã vùng đón khách (`PULocationID`) làm nhãn chia làn. Nhờ vậy **mọi chuyến xuất phát từ cùng 1 nơi** (ví dụ đều từ Times Square) luôn đi vào đúng **1 làn cố định**, giữ đúng thứ tự trước–sau.<br>• **Bắn đều tay theo đồng hồ thật (`dòng 290+`):** thay vì "gửi 1 chuyến rồi nghỉ 10 ms" (làm trễ dần vì cộng cả thời gian gửi qua mạng), code hẹn thẳng giờ gửi từng chuyến theo mốc bắt đầu → giữ đúng tốc độ mục tiêu từ **`99,3` đến `1.989,3` chuyến/giây**.<br>• **Các công tắc tiện dụng (`dòng 427–433`):** `--rate` chọn số chuyến/giây (mặc định **`100`**), `--late-prob` chọn tỷ lệ trễ (mặc định `8%`), `--original-time` phát đúng thứ tự giờ đêm Giao thừa tua nhanh `12` lần. (`start_kafka_stream.{sh,ps1}` là lệnh gọi tắt để demo nhanh.) |

---

### Bước 6 — Script submit Spark an toàn & Kiểm thử nghiệm thu

| Tệp | Vai trò (1 câu) | Điểm code quan trọng cô dễ hỏi (giải thích dễ hiểu) |
| :--- | :--- | :--- |
| [submit_spark_batch.sh](scripts/submit_spark_batch.sh) / [.ps1](scripts/submit_spark_batch.ps1) | Gửi bài chạy Spark vào cụm Docker và **dọn sạch khi người dùng hủy giữa chừng** (bản Git Bash & PowerShell) | • **Dọn tiến trình "mồ côi" khi bấm `Ctrl+C` (`dòng 49–55`):** khi chạy lệnh qua Docker mà bạn bấm `Ctrl+C` để hủy, trên máy Windows tưởng đã tắt rồi nhưng chương trình Spark *bên trong Docker* **vẫn âm thầm chạy tiếp**, chiếm cứng CPU khiến bài sau phải xếp hàng chờ mãi. Nhóm gắn **một mã thẻ riêng** cho mỗi lần chạy; hễ bạn bấm hủy hay tắt cửa sổ, script tự tìm đúng mã thẻ đó để tắt sạch sẽ.<br>• Mặc định giữ cấu hình vừa sức laptop (`1 core / 1 GB` RAM mỗi worker) để không tranh RAM với Kafka/ES. |
| [test_pillar1_handoff.py](src/01_ingestion_hdfs/test_pillar1_handoff.py) | Chạy **6 bài kiểm tra tự động** để chắc chắn đầu ra Trụ cột 1 không sai sót trước khi giao cho bạn sau | • Giống **danh sách kiểm tra cuối ca**: xác nhận đủ `29` tệp sạch đẹp, tổng cộng đúng `53` khối logic / `106` khối vật lý trên HDFS, dữ liệu Kafka gửi đi đúng cấu trúc và có gói trễ thật, đủ file kết quả đo + `6` ảnh biểu đồ, và đủ tài liệu bàn giao. |

---

## 3. Top 8 câu cô hay hỏi xoáy vào phần của bạn (Đáp gọn 1–2 dòng)

1. **`Câu 1` — Sao dùng `replication factor = 2` thay vì `3`?**  
   → Cụm chạy trên **1 laptop** với 2 DataNode (không có nhiều rack vật lý độc lập); đặt `R = 3` sẽ bị `under-replicated` vĩnh viễn. `R = 2` đủ chứng minh cơ chế nhân bản & failover đọc.
2. **`Câu 6` — Nguồn thời tiết Open-Meteo thế nào?**  
   → **`8.784` giờ năm nhuận 2024**, gốc **`GMT`**, tại 1 điểm lưới ERA5 `(40.738136, -74.04254)` gần Lower Manhattan; phải đổi sang `America/New_York` trước khi join Taxi.
3. **Sao không dùng `sleep(1/rate)` trong Kafka Producer?**  
   → Vì độ trễ gửi mạng và sai số `sleep` cộng dồn khiến tốc độ thực tụt thấp hơn mức đặt; dùng lịch tuyệt đối `start + n/rate` giữ sát từ `99,3` đến `1.989,3 msg/s`.
4. **Sao `kafka-init` thoát (`Exited (0)`) và sao `RF = 1` ở Kafka?**  
   → `kafka-init` là init container tạo sẵn 2 topic rồi tự thoát (`0 MB` RAM khi chạy); còn Kafka chỉ có **1 broker** nên `RF` không thể lớn hơn `1`.
5. **Sao container Spark Worker là `2 GB` mà JVM chỉ cấp `1,5 GB`?**  
   → Chừa **`~512 MB`** cho tiến trình Python và bộ đệm Apache Arrow khi chạy `@pandas_udf`, tránh bị Linux OOM-killer giết worker.
6. **Tại sao phải có `SUBMIT_TOKEN` trong `submit_spark_batch.sh`?**  
   → `docker exec` không có TTY nên `Ctrl+C` chỉ dừng lệnh ở host, để lại driver "ma" bên trong container; token giúp `trap cleanup` giết đúng tiến trình đó.
7. **Tắt container Docker thì dữ liệu HDFS có mất không?**  
   → **Không**, vì gắn 3 named volume bền vững (`it4931_hadoop_namenode`, `datanode1`, `datanode2`). Chỉ mất nếu cố tình chạy `docker compose down -v`.
8. **Nếu `datanode2` tắt rồi sao bước `[2/4]` vẫn hiện `NumLiveDataNodes: 2`?**  
   → Vì NameNode mặc định chờ *heartbeat timeout* (~10 phút) mới đổi sang Dead; nhưng thực tế `datanode2` đã dừng hẳn và bước `[3/4]` vẫn đọc chuyển hướng thành công từ `datanode1`.

---

## 4. Lệnh chạy thử nhanh trên Git Bash (khi cô muốn xem trực tiếp)

```bash
cd /d/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam

# 1. Chạy 6 test kiểm thu Trụ cột 1 (không cần Docker)
python -m unittest src/01_ingestion_hdfs/test_pillar1_handoff.py -v

# 2. Bật cụm HDFS (~2,5 GB RAM) — nhớ mở Docker Desktop trước
bash scripts/run_cluster.sh --profile storage

# 3. Chạy kiểm thử chịu lỗi live (tắt datanode2 -> đọc failover -> bật lại)
python src/01_ingestion_hdfs/cluster_health_and_fault_test.py --test-fault

# 4. (Tùy chọn) Kiểm tra trên trình duyệt
#    NameNode UI: http://localhost:9870  (tab Datanodes)
#    Spark UI   : http://localhost:8080  (khi bật profile batch/streaming)
```

---

## 5. Các bước đã chạy từ số 0 để ra bài tập lớn hiện tại

Nếu cô hỏi *“Nhóm em đã chạy những bước gì theo thứ tự để tạo ra toàn bộ dữ liệu và kết quả trong báo cáo?”*, trả lời gọn theo **8 bước nối tiếp** (từ cài môi trường `Bước [0]` sau khi `git clone`, rồi Trụ cột 1 bàn giao sang 2, 3, 4):

```bash
cd /d/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam

# [0] Chuẩn bị môi trường (chạy 1 lần duy nhất sau khi git clone)
pip install -r requirements.txt
(cd frontend && npm install)          # Trên Windows Git Bash dùng `npm.cmd install` nếu cần
# Mở Docker Desktop trước (cấp tối thiểu 7-8 GB RAM trong Settings -> Resources), rồi build ảnh Spark custom it4931/spark:3.5.0
docker compose -f docker/docker-compose.yml build spark-master

# [1] Tải dữ liệu gốc 2024 (Taxi + NYPD + GeoJSON + Thời tiết + mẫu 10k), tạo 12 CSV & kiểm định 29 tệp (P01)
python src/01_ingestion_hdfs/crawl_12_months.py --data-dir data/01_raw
mkdir -p data/02_sample_stream && mv data/01_raw/stream_sample_10k.json data/02_sample_stream/
python src/01_ingestion_hdfs/export_raw_csv.py --months all
python src/01_ingestion_hdfs/verify_local_dataset.py --fast-csv-check

# [2] Bật cụm HDFS, nạp 28 tệp tĩnh lên Data Lake (53/106 blocks, R=2) & đo benchmark (P01)
bash scripts/run_cluster.sh --profile storage
bash scripts/ingest_to_hdfs.sh
python src/01_ingestion_hdfs/benchmark_hdfs_io.py
python src/01_ingestion_hdfs/plot_pillar1_charts.py
python src/01_ingestion_hdfs/cluster_health_and_fault_test.py --test-fault

# [3] Bật cụm Batch, nạp MongoDB (263 đa giác 2dsphere) & đổi múi giờ thời tiết (P02)
bash scripts/run_cluster.sh --profile batch
python src/02_nosql_elasticsearch_etl/mongodb_ingestor.py

# [4] Tạo khuôn 3 index ES, làm sạch 41,17M Taxi -> 39,04M & Spatial Join 2,16M NYPD (P02)
python src/02_nosql_elasticsearch_etl/elasticsearch_index_manager.py
bash scripts/submit_spark_batch.sh src/02_nosql_elasticsearch_etl/spark_taxi_etl.py --hdfs --engine pyspark
bash scripts/submit_spark_batch.sh src/02_nosql_elasticsearch_etl/spark_nypd_spatial_etl.py --hdfs
python src/02_nosql_elasticsearch_etl/spark_nypd_spatial_etl.py  # Xuất thêm bản local data/03_cleaned/nypd_crashes_cleaned.parquet cho ES/P03/P04
python src/02_nosql_elasticsearch_etl/sync_to_elasticsearch.py   # Nạp 263 vùng + 1,92M NYPD lên ES

# [5] Phân tích lô: SRI, MA_7/MA_28, O-D, 6.312 ngưỡng IQR, Variety Join & đồng bộ PostgreSQL (P03)
bash scripts/submit_spark_batch.sh src/03_spark_batch_analytics/spark_multidim_analytics.py --hdfs --engine pyspark
bash scripts/submit_spark_batch.sh src/03_spark_batch_analytics/spark_trend_and_od_matrix.py --hdfs --engine pyspark
bash scripts/submit_spark_batch.sh src/03_spark_batch_analytics/spark_iqr_congestion_detector.py --hdfs --engine pyspark
python src/03_spark_batch_analytics/spark_variety_correlation.py
python src/03_spark_batch_analytics/spark_performance_and_serving_sync.py --sync-only --pg-host localhost --pg-port 5432

# [6] Tạo bản lưu dự phòng (replay) + bật cụm Streaming, chạy Spark Streaming & Kafka Producer song song (P04)
python src/04_streaming_dashboard/spark_streaming_pipeline.py --mode replay
bash scripts/run_cluster.sh --profile streaming
python src/04_streaming_dashboard/realtime_alert_detector_and_es_sink.py
python src/04_streaming_dashboard/lambda_serving_layer.py
# Mở 2 cửa sổ chạy song song (Cửa sổ 1 dùng địa chỉ nội bộ Docker `kafka:9092` & `elasticsearch:9200`;
# nếu muốn ghi checkpoint lên HDFS thay vì `/tmp`, bật thêm `--profile storage`, tạo `/checkpoints` rồi đổi `--checkpoint-dir`):
#   Cửa sổ 1 (nhận luồng):
MSYS_NO_PATHCONV=1 bash scripts/submit_spark_batch.sh src/04_streaming_dashboard/spark_streaming_pipeline.py \
  --mode cluster --kafka-bootstrap kafka:9092 --es-host http://elasticsearch:9200 \
  --trigger-seconds 10 --starting-offsets latest --checkpoint-dir "/tmp/p04_run_$(date +%s)"
#   Cửa sổ 2 (đợi Cửa sổ 1 hiện `[+] Checkpoint: ...` thêm ~15-20s rồi chạy — phát luồng):
python src/01_ingestion_hdfs/kafka_trip_producer.py --original-time --speedup 12 --loop

# [7] Build React & chạy Web Dashboard (FastAPI phục vụ cả API/SSE lẫn giao diện 4 tab)
(cd frontend && npm run build)        # Trên Windows Git Bash dùng `npm.cmd run build` nếu cần
uvicorn backend.app.main:app --port 8000     # Mở http://localhost:8000
```

> **Mẹo trả lời nhanh:** Phần bạn (Trụ cột 1) chính là **Bước [1], [2]** và lệnh phát luồng **`kafka_trip_producer.py`** ở **Bước [6]** — tất cả kết quả của P02, P03, P04 đều ăn trực tiếp từ dữ liệu và hạ tầng mà bạn dựng sẵn.

