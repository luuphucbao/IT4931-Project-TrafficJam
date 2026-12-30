# Cẩm Nang Đọc Hiểu Code — Trụ Cột 4 (Đặng Trung Hiếu · `202416201`)

**Phạm vi của bạn:** **Spark Structured Streaming**, **Watermark 10 phút / Cửa sổ trượt 5p–1p**, **`alert_rules.py`**, **Kafka Alert Topic & SSE**, **FastAPI Backend (gồm `/api/alerts/search`)**, và **React 19 Dashboard (4 tab)**.  
**Cách mở link nhanh trong VS Code:** Preview (`Ctrl + Shift + V`) rồi bấm trái (hoặc giữ `Ctrl` + click trực tiếp trong editor).

---

## 1. Bức tranh toàn cảnh (Nhớ trong 30 giây)

Phần của bạn là **mắt xích hội tụ đầu-cuối**: nhận luồng từ Kafka + 6.312 ngưỡng IQR + 5 bảng PG + lưới tai nạn ES để **phát cảnh báo thời gian thực và vẽ lên Web**:

```text
Kafka (traffic-trip-events) ──► spark_streaming_pipeline.py (WM 10p, Win 5p/1p, alert_rules.py)
                                   ├──► Elasticsearch (traffic_realtime_alerts, delete _id, CB 60s)
                                   └──► Kafka (traffic-congestion-alerts)
                                           └──► FastAPI + AlertHub (SSE, đệm 500, Last-Event-ID)
                                                   └──► React 19 (4 tab, deck.gl, MapLibre, Recharts)
```

---

## 2. Chi tiết từng file code (theo đúng thứ tự luồng chạy)

### A. Tầng xử lý luồng & quy tắc cảnh báo (`src/04_streaming_dashboard/`)

| Tệp | Vai trò (1 câu) | Điểm code quan trọng cô dễ hỏi (giải thích dễ hiểu) |
| :--- | :--- | :--- |
| [alert_rules.py](src/04_streaming_dashboard/alert_rules.py) | Bộ luật quyết định *“có kẹt xe thật hay không”*, **dùng chung** cho cả chạy cụm lẫn xem lại | • **Tối thiểu 3 chuyến mới chấm điểm (`dòng 20+`):** nếu 5 phút vừa qua chỉ có 1–2 xe đi ngang qua thì bỏ qua (`LOW_SAMPLE`), tránh chuyện 1 bác tài tấp lề nghe điện thoại cũng bị báo kẹt xe giả (đã loại được `1.558` khung giờ nhiễu).<br>• **Dùng tốc độ ở giữa (trung vị) và nâng mốc đỏ lên `≥ 50%` (`dòng 24+`):** không bị 1 xe chạy vút nhanh che mất cảnh kẹt xe chung; tách rạch ròi cảnh báo vàng và đỏ (giảm từ `584` báo động giả xuống còn **`175` cảnh báo thật: `62` đỏ / `113` vàng**). |
| [spark_streaming_pipeline.py](src/04_streaming_dashboard/spark_streaming_pipeline.py) | Bộ não chạy luồng chính: đọc Kafka, gom cửa sổ, so ngưỡng IQR, gửi đi ES & Kafka | • **Cửa sổ 5 phút, bước trượt 1 phút (`dòng 129`, `340` — `Câu 4`):** mỗi lần nhìn lại **5 phút xe chạy** cho kết quả chắc chắn, nhưng **cứ 1 phút lại cập nhật 1 lần** để báo động kịp thời (không phải đợi trọn 5 phút).<br>• **Chờ gói tin trễ 10 phút (Watermark):** xe mất sóng 4G gửi bù trong vòng 10 phút vẫn được cứu lại (**`575 / 738` gói, `77,91%`**); trễ hơn 10 phút thì bỏ qua để bộ nhớ RAM không bị phình đầy.<br>• **Hết kẹt thì tự xóa cảnh báo trên ES (`dòng 403`):** mỗi cảnh báo có mã cố định — lúc xe chạy nhanh trở lại, hệ thống xóa đúng mã đó để **không còn cảnh báo ma** (hết kẹt rồi mà vẫn báo đỏ).<br>• **Đẩy sang kênh cảnh báo riêng (`dòng 442`):** tách cảnh báo sạch vào `traffic-congestion-alerts` để phía Web chỉ cần nghe đúng kênh gọn nhẹ này.<br>• **Cứ 10 giây chạy 1 đợt (`dòng 479`)** và **tự cúp cầu dao 60 giây khi ES tắt (`dòng 571`):** nếu ES gặp sự cố hoặc đang tắt để tiết kiệm RAM, Spark tạm bỏ qua ES trong 60 giây để luồng cảnh báo lên Web vẫn mượt, không bị treo. |
| [lambda_serving_layer.py](src/04_streaming_dashboard/lambda_serving_layer.py) | Trộn số liệu lịch sử + luồng mới cho 263 vùng và đo tốc độ phản hồi | • Giữ sẵn bản gộp trong bộ nhớ tạm để kéo thời gian trả kết quả từ `160,6 ms` xuống còn **`12,1 ms`** (đạt rất xa mục tiêu dưới `100 ms`). |
| [realtime_alert_detector_and_es_sink.py](src/04_streaming_dashboard/realtime_alert_detector_and_es_sink.py) | Chạy nhánh **xem lại (replay) offline** tạo tệp cảnh báo mẫu & đẩy ES | • Dùng chung luật ở `alert_rules.py` để tạo ra tệp dự phòng `reports/p04_realtime_congestion_alerts.parquet` (64 cửa sổ đêm Giao thừa) và kiểm chứng đồng bộ sang Elasticsearch. |
| [summarize_streaming_load.py](src/04_streaming_dashboard/summarize_streaming_load.py) | Tổng hợp kết quả đo chịu tải cụm Spark Streaming (`100 → 2.000 msg/s`) | • Gom log đo từng bậc tải ra bảng tóm tắt `p04_streaming_cluster_load_summary.json` (trung vị tốc độ xử lý, thời gian 1 batch, độ trễ p50, số dòng trạng thái trong RAM) để đưa vào `Table 12` báo cáo. |
| [plot_pillar4_charts.py](src/04_streaming_dashboard/plot_pillar4_charts.py) | Vẽ 4 biểu đồ rõ đẹp cho Trụ cột 4 | • Vẽ tiến trình Watermark 10 phút (`Figure 7`), vận tốc & cảnh báo đêm Giao thừa (`Figure 8`), tốc độ tầng phục vụ và KPI dashboard. |
| [test_pillar4_handoff.py](src/04_streaming_dashboard/test_pillar4_handoff.py) | Chạy **6 bài kiểm tra tự động** nghiệm thu Trụ cột 4 | • Kiểm tra cứu gói tin trễ, luật lọc 3 chuyến / mốc 50%, lưới tai nạn, tốc độ `< 100 ms`, biểu đồ và tài liệu bàn giao. |

### B. Tầng máy chủ trung gian FastAPI (`backend/`)

| Tệp | Vai trò (1 câu) | Điểm code quan trọng cô dễ hỏi (giải thích dễ hiểu) |
| :--- | :--- | :--- |
| [config.py](backend/app/config.py) | Gom toàn bộ thông số cấu hình Backend về 1 chỗ (dễ đổi bằng biến môi trường) | • Lưu địa chỉ kết nối **Kafka**, **Elasticsearch**, **PostgreSQL**, thời gian nhớ tạm lưới tai nạn (`60 s`), tốc độ phát lại bản lưu (**`2,0 giây/cửa sổ`** ở `dòng 36`), kích thước bộ đệm SSE (**`500` sự kiện** ở `dòng 38`). |
| [alert_stream.py](backend/app/alert_stream.py) | Nghe kênh cảnh báo Kafka và đẩy thẳng xuống trình duyệt (kèm chế độ phát lại khi tắt Docker) | • **Nhớ sẵn `500` sự kiện gần nhất (`dòng 52+`):** nếu mạng Wi-Fi rớt vài giây rồi tự nối lại, trình duyệt báo *"em vừa nhận đến số 105"*, máy chủ sẽ **bù đúng số 106, 107, 108** chứ không mất tin. Nếu mất mạng quá lâu (lỡ quá 500 tin), máy chủ gửi lệnh **`reset`** để màn hình xóa phần đứt quãng và nhảy thẳng tới hiện tại.<br>• **Tách biệt các đợt phát (`dòng 181+`):** nếu 2 đợt phát cách nhau hơn 6 tiếng thì tự xóa bộ đệm cũ để không trộn lẫn bản phát lại với luồng sống.<br>• **Kiểm tra mỗi `150 ms` (`dòng 223`)** để đẩy cảnh báo xuống Web gần như tức thì.<br>• **Tự dò Kafka mỗi `30 giây` (`dòng 261+`, `303`):** khi Kafka tắt thì tự phát lại 64 cửa sổ lưu sẵn; hễ Kafka bật lại thì **tự chuyển về luồng trực tiếp**, không cần bấm F5. |
| [data.py](backend/app/data.py) | Lo toàn bộ việc lấy dữ liệu từ ES, PostgreSQL, file bản đồ và dự phòng `reports/` | • **Lấy lưới tai nạn từ ES (`dòng 127`):** gọi thẳng HTTP thường (né lỗi lệch phiên bản thư viện Python `9.x` với máy chủ ES `8.12`), nhớ tạm **`60 giây`** cho đỡ hỏi lặp lại.<br>• **Tìm cảnh báo nóng trực tiếp trên ES (`dòng 201`):** lọc theo mức độ (`WARNING`/`CRITICAL`) hoặc tìm trong bán kính quanh *Times Square* (**không dùng dữ liệu dự phòng**).<br>• **Tự né khi PostgreSQL tắt (`dòng 289`):** lỗi 1 lần là tạm ngưng thử lại trong `30 giây` và tự đọc từ `reports/` để Web không bị đứng.<br>• **Làm gọn bản đồ 263 vùng (`dòng 391`):** bỏ bớt các đỉnh dày đặc trên đường viền → file nhẹ từ **`14,2 MB` xuống chỉ còn `60 KB`** (tải mất `3,7 ms`).<br>• **Đánh dấu ngày bất thường (`dòng 640`):** tìm những ngày tốc độ lệch quá xa nhịp bình thường của cả năm (dùng thước đo bền với ngoại lai MAD). |
| [main.py](backend/app/main.py) | Mở các đường dẫn API cho giao diện Web gọi, nén nhẹ dữ liệu gửi đi | • **Nén sẵn & không gửi lặp (`dòng 56`):** nếu trình duyệt đã có sẵn bản bản đồ giống hệt thì chỉ trả lời *“dùng bản cũ đi”* (mã `304`), cực nhanh.<br>• **Mở API `GET /api/alerts/search` (`dòng 181`):** cho phép Tab 2 tìm cảnh báo trực tiếp trên ES (nếu ES đang tắt thì báo lỗi `503` rõ ràng). |
| [cluster.py](backend/app/cluster.py) | Kiểm tra **13 dịch vụ đang chạy** xem cái nào sống, cái nào tắt | • Chỉ kiểm tra 13 dịch vụ có mở cổng mạng thật (bỏ qua `nodemanager` nội bộ và `kafka-init` chạy 1 lần rồi tự tắt), nhớ kết quả `10 giây` cho Tab *Hệ thống*. |
| [test_backend.py](backend/tests/test_backend.py) | Chạy **21 bài kiểm tra tự động** cho toàn bộ Backend | • Kiểm tra đủ: nối lại SSE không mất tin, tự né về `reports/` khi PG/ES tắt, tìm cảnh báo ES trực tiếp, và đủ 263 vùng bản đồ không trùng. |

### C. Tầng Giao diện Web React (`frontend/src/`)

| Tệp | Vai trò (1 câu) | Điểm code quan trọng cô dễ hỏi (giải thích dễ hiểu) |
| :--- | :--- | :--- |
| [App.tsx](frontend/src/App.tsx) | Khung chính gồm 4 tab + đèn báo *Trực tiếp từ Kafka* / *Phát lại bản lưu* | • **Chỉ tải bản đồ khi mở tab (`dòng 10`):** tách riêng phần bản đồ nặng (vì dùng đồ họa 3D WebGL), giúp trang web mở lần đầu nhẹ hẳn từ **`2,7 MB` xuống `714 KB`**. |
| [useAlertStream.ts](frontend/src/useAlertStream.ts) | Giữ đường ống nhận cảnh báo tự động từ Backend (rớt mạng tự nối lại sau 3 giây) | • **Chỉ tô cửa sổ đã đủ 5 phút (`dòng 27`):** chờ cửa sổ gom trọn vẹn mới tô lên bản đồ để màu sắc **không nhảy loạn** ở những cửa sổ còn đang nhận dở dữ liệu. |
| [useStreamProgress.ts](frontend/src/useStreamProgress.ts) | Hỏi tiến độ chạy micro-batch của Spark mỗi `3 giây` | • Cập nhật chỉ số tiến độ xử lý lô thời gian thực để người xem theo dõi luồng đang chạy hay đứng yên. |
| [ZoneMap.tsx](frontend/src/components/ZoneMap.tsx) | Thành phần **vẽ bản đồ trực tiếp** (`deck.gl + MapLibre`) dùng trong Tab 1 | • Vẽ **263 hình vùng** bằng đồ họa WebGL mượt mà trên nền bản đồ Carto Positron miễn phí, tô màu theo mức chậm, kẻ viền đậm vùng kẹt, và phủ lớp ô lưới tai nạn NYPD mà **không bị reset mức zoom** khi dữ liệu mới tới. |
| [MapTab.tsx](frontend/src/tabs/MapTab.tsx) | **Tab 1:** Bản đồ điểm nghẽn 263 vùng, lớp tai nạn & 10 tuyến đường đông nhất | • Tự động đổi màu từng vùng khi có dữ liệu mới từ SSE (6 màu theo mức chậm hơn thường lệ), vẽ **viền đậm** cho vùng tụt dưới ngưỡng kẹt xe, bật/tắt mượt lớp ô lưới tai nạn NYPD. |
| [LiveTab.tsx](frontend/src/tabs/LiveTab.tsx) | **Tab 2:** Thanh Watermark, biểu đồ theo phút, bảng cảnh báo & ô tìm ES | • Luôn so với ngưỡng đúng **giờ đón khách gốc đêm Giao thừa** (`dòng 27`) chứ không so với giờ trưa lúc bạn đang ngồi thuyết trình.<br>• **Ô tìm cảnh báo nóng ES (`dòng 52`):** cho chọn `WARNING`/`CRITICAL` và bán kính quanh *Times Square* để bấm tìm trực tiếp trên Elasticsearch. |
| [HistoryTab.tsx](frontend/src/tabs/HistoryTab.tsx) | **Tab 3:** Biểu đồ ngưỡng 24h, bản đồ nhiệt SRI, xu hướng cả năm & mưa to | • Lấy số liệu từ **PostgreSQL 15** (tắt Docker thì tự đọc bản lưu trong `reports/`). |
| [SystemTab.tsx](frontend/src/tabs/SystemTab.tsx) | **Tab 4:** Bảng theo dõi tình trạng 13 dịch vụ Docker & ngày cập nhật file báo cáo | • Giúp bạn (và cô) nhìn một phát biết ngay **dịch vụ nào đang bật/tắt thật** trong lúc demo (`dòng 30`). |
| [lib.ts](frontend/src/lib.ts), [bits.tsx](frontend/src/components/bits.tsx), [main.tsx](frontend/src/main.tsx), [index.css](frontend/src/index.css) | 4 tệp phụ trợ dùng chung cho giao diện Web | • `lib.ts`: hàm gọi API, định dạng số/giờ và bảng màu; `bits.tsx`: ô chú giải màu & độ lệch dùng lại ở nhiều tab; `main.tsx` & `index.css`: điểm khởi chạy React và giao diện CSS. |

---

## 3. Top 7 câu cô hay hỏi xoáy vào phần của bạn (Đáp gọn 1–2 dòng)

1. **`Câu 4` — "Delta trượt" ($\delta = 1$ phút) là gì, sao không dùng tumbling 5 phút?**  
   → Cửa sổ **5 phút trượt mỗi 1 phút** (chồng lấp 4 phút): mỗi sự kiện rơi vào 5 cửa sổ giúp **cập nhật cảnh báo mỗi phút** mà trung vị vẫn mượt, không nhấp nháy như cửa sổ nhỏ hay trễ 5 phút như tumbling.
2. **Sao chọn `Watermark 10 phút`?**  
   → Luồng giả lập độ trễ 4G **`2–12 phút`**, nên mốc 10 phút cứu được **`575/738` (`77,91%`)** gói trễ và dọn `163` gói quá hạn — giữ RAM state store ổn định `2.077–3.150` dòng.
3. **Bản đồ Tab 1 cập nhật mấy giây 1 lần? Có mâu thuẫn với `Win 5p/1p` không?**  
   → Không mâu thuẫn: **`Win 5p/1p` và `WM 10p`** là *event time* (giờ đón gốc), còn nhịp đẩy lên bản đồ là *processing time* (**`10 s/batch`** ở chế độ Kafka trực tiếp, hoặc **`2 s/cửa sổ`** ở chế độ Replay bản lưu).
4. **Sao lại gọi thẳng `requests` vào Elasticsearch mà không dùng SDK `elasticsearch`?**  
   → Vì Python `3.14` trên máy host cài `elasticsearch 9.5.1` gửi header `compatible-with=9`, bị server **ES `8.12.0`** từ chối HTTP 400. Gọi `requests` REST trực tiếp gọn và tránh hẳn lỗi này.
5. **Rớt mạng thì SSE xử lý ra sao? `reset` có tua về `#0` không?**  
   → Trình duyệt tự nối lại sau `3 s` kèm `Last-Event-ID`; còn trong đệm **500 sự kiện** thì phát bù mượt. Nếu lỡ quá 500 hoặc server restart thì gửi `reset` để UI **xóa trạng thái cũ hổng và nhảy thẳng sang phần mới nhất** còn trong đệm (không về `#0`).
6. **Tại sao `Tab Hệ thống` đếm `13` dịch vụ trong khi báo cáo ghi `15`?**  
   → `cluster.py` chỉ thăm dò **13 dịch vụ runtime có cổng mạng** (bỏ qua `nodemanager` nội bộ và init container `kafka-init` chạy 1 lần rồi thoát).
7. **Khác nhau giữa dữ liệu cảnh báo từ Kafka và từ Elasticsearch?**  
   → **Kafka** là *dòng đẩy tức thì (push)* qua SSE để bản đồ tự nhảy; **Elasticsearch (`traffic_realtime_alerts`)** là *bảng tra cứu nóng (pull)* hỗ trợ lọc `CRITICAL`, bán kính `geo_distance` (xóa `_id` khi hết kẹt).

---

## 4. Lệnh chạy thử nhanh trên Git Bash

```bash
cd /d/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam

# 1. Chạy 6 test Trụ cột 4 + 21 test Backend (không cần Docker)
python -m unittest src/04_streaming_dashboard/test_pillar4_handoff.py -v
python -m unittest discover -s backend/tests -t . -v

# 2. Build kiểm tra Frontend React
(cd frontend && npm.cmd run build)

# 3. Mở Web Dashboard (chạy trực tiếp trên máy host ngoài Docker)
uvicorn backend.app.main:app --port 8000
# Trình duyệt: http://localhost:8000  |  Swagger API: http://localhost:8000/docs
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

> **Mẹo trả lời nhanh:** Phần bạn (Trụ cột 4) chính là **Bước [6]** (nhận luồng từ `kafka_trip_producer.py`) và toàn bộ **Bước [7]** — hội tụ dữ liệu từ P01, P02, P03 để phát cảnh báo thời gian thực qua SSE và hiển thị trên Dashboard React 4 tab.
