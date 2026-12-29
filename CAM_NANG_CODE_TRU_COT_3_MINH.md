# Cẩm Nang Đọc Hiểu Code — Trụ Cột 3 (Bùi Anh Minh · `202400059`)

**Phạm vi của bạn:** **Phân tích lô (Spark Batch)**, **Ma trận 6.312 ngưỡng IQR**, **Chỉ số SRI**, **Xu hướng `MA_7 / MA_28` & O–D**, **Variety Join (+ kiểm chứng độ nhạy 8 điểm)**, **Cache benchmark & PostgreSQL 15**.  
**Cách mở link nhanh trong VS Code:** Preview (`Ctrl + Shift + V`) rồi bấm trái (hoặc giữ `Ctrl` + click trực tiếp trong editor).

---

## 1. Bức tranh toàn cảnh (Nhớ trong 30 giây)

Bạn nhận dữ liệu sạch từ Hùng Anh + HDFS/Spark từ Bảo, tính **các bảng tổng hợp chiến lược (*Batch Views*)** rồi bàn giao sang PostgreSQL 15 và Spark Streaming (Hiếu):

```text
39,04M Taxi sạch + 263 vùng + Thời tiết NY + NYPD sạch
   ├──► spark_multidim_analytics.py         ──► Hồ sơ 144 ô (6 quận × 24h) + chỉ số giảm tốc SRI
   ├──► spark_trend_and_od_matrix.py        ──► Xu hướng 366 ngày (MA_7, MA_28) + 49.069 cặp O–D
   ├──► spark_iqr_congestion_detector.py    ──► 6.312 ngưỡng IQR (0 NULL) ──► Broadcast cho Streaming
   ├──► spark_variety_correlation.py        ──► Variety Join 3 nguồn (35.745 ô giờ) + Spearman/Pearson
   └──► spark_performance_and_serving_sync  ──► Benchmark cache Spark + đồng bộ 5 bảng PostgreSQL 15
```

---

## 2. Chi tiết từng file code (theo đúng thứ tự chạy)

| Tệp | Vai trò (1 câu) | Điểm code quan trọng cô dễ hỏi (giải thích dễ hiểu) |
| :--- | :--- | :--- |
| [spark_multidim_analytics.py](src/03_spark_batch_analytics/spark_multidim_analytics.py) | Xem tốc độ trung bình của **6 quận qua 24 giờ** và đo mức độ chậm lại giờ cao điểm (**SRI**) | • **Lấy mốc “đường thoáng” riêng từng quận (`dòng 77+`):** dùng tốc độ lúc **4–5h sáng** (ít xe nhất) làm chuẩn so sánh.<br>• **Chỉ số giảm tốc SRI (`dòng 227+`):** cho biết giờ đó xe **bị chậm đi bao nhiêu phần trăm** so với sáng sớm (ví dụ Manhattan tụt từ `29,26 km/h` lúc 5h xuống `13,26 km/h` lúc 15h → chậm hơn **`53,7%`**). Nếu xe chạy nhanh hơn sáng sớm thì giữ ở `0%`, không để âm khó hiểu. |
| [spark_trend_and_od_matrix.py](src/03_spark_batch_analytics/spark_trend_and_od_matrix.py) | Vẽ **xu hướng cả năm 366 ngày** và tìm **những tuyến đường đông khách nhất (O–D)** | • **Làm mượt đường biểu đồ (`dòng 248+`):** cộng trung bình **7 ngày liên tiếp** (`MA_7`) để xóa bớt nhịp trồi sụt giữa ngày thường/cuối tuần, và **28 ngày** (`MA_28`) để thấy rõ xu hướng theo mùa.<br>• **Bảng tuyến đi–đến O–D (`dòng 80+`):** đếm có bao nhiêu chuyến đi từ vùng A sang vùng B — phát hiện `49.069` tuyến (`86,9%` đi lòng vòng trong cùng quận), đông nhất là *Upper East Side South → North* (**`275.528` chuyến**). |
| [spark_iqr_congestion_detector.py](src/03_spark_batch_analytics/spark_iqr_congestion_detector.py) | Tính **`6.312` ngưỡng kẹt xe riêng** (`263 vùng × 24 giờ`) để giao cho luồng cảnh báo trực tiếp | • **Tính vận tốc theo vùng đón (`dòng 38+` — `Câu 5`):** dữ liệu taxi không có GPS từng giây, chỉ có tổng quãng đường & thời gian chuyến, nên nhóm quy tốc độ đó về đúng **vùng đón khách (`PULocationID`)**.<br>• **Tính phân vị 1 lượt quét (`percentile_approx`):** thay vì sắp xếp lại toàn bộ 39 triệu dòng (dễ hết RAM), Spark dùng cách **ước lượng nhanh chỉ đọc qua 1 lần** (Greenwald–Khanna) — kết quả gần như hệt tính chính xác (chỉ lệch TB `0,06 km/h`).<br>• **Bù cho ô ít chuyến (`dòng 82+`):** có `1.494` ô (vùng, giờ) quá vắng (`< 30` chuyến/năm) → mượn tạm ngưỡng trung bình của **cả quận** đó để bảng đủ **`6.312` ô, không có ô trống (`NULL`)** nào.<br>• **2 mức báo động (`dòng 104+`):** tốc độ tụt dưới mức thường gặp 1 chút (`Q1 − 0,5·IQR`, thấp nhất `5 km/h`) → cảnh báo vàng; tụt sâu bất thường (`Q1 − 1,5·IQR`, thấp nhất `3 km/h`) → báo động đỏ. |
| [spark_variety_correlation.py](src/03_spark_batch_analytics/spark_variety_correlation.py) | Ghép **3 nguồn khác loại** (Taxi + Thời tiết + Tai nạn) xem mưa có làm kẹt xe và tai nạn tăng không | • **Chỉ ghép theo GIỜ, không ghép theo tọa độ (`dòng 158+` — `Câu 7`):** dữ liệu thời tiết chỉ có 1 điểm đo nằm hơi chếch ra ngoài ranh giới NYC (`3,21 km`), nên nhóm đổi giờ thời tiết từ **`GMT` sang giờ New York** rồi áp chung cho các chuyến và vụ tai nạn cùng ngày/cùng giờ.<br>• **Kết quả khách quan (`dòng 245+`):** lưu lượng xe đông thì tai nạn tăng nhẹ (`ρ = +0,1724`); còn mưa–tốc độ tính chung cả thành phố thì **liên hệ rất yếu** (`ρ = −0,0272`, cả năm chỉ có `175` ô giờ mưa to nên không vội kết luận mưa là nguyên nhân chính). |
| [check_weather_8pts_sensitivity.py](scripts/check_weather_8pts_sensitivity.py) | Script **chạy thử đối chứng** (chỉ đọc, không sửa hệ thống chính): so **1 điểm** thời tiết với **8 điểm** gần từng vùng | • Chứng minh kết quả rất trung thực: khi lấy 8 điểm (5 quận + 3 sân bay JFK/LGA/EWR) và gán cho mỗi vùng điểm gần nhất (TB `4,88 km`), mức giảm tốc độ ở Manhattan khi mưa to còn nhỏ hơn (**`−5,90% → −1,07%`**), và tương quan cả thành phố vẫn yếu (**`−0,0370`**) → khẳng định **giờ cao điểm mới là thủ phạm chính**. |
| [spark_performance_and_serving_sync.py](src/03_spark_batch_analytics/spark_performance_and_serving_sync.py) | Thử nghiệm bộ nhớ tạm (cache) của Spark & nạp **5 bảng kết quả** vào PostgreSQL | • **5 bảng gọn nhẹ giao cho Web (`dòng 36+`):** ngưỡng IQR (`6.312`), hồ sơ 24h (`144`), top tuyến O–D (`148`), thời tiết–tai nạn (`35.741`), xu hướng 366 ngày (`366`).<br>• **Bài học thực tế về cache Spark (`dòng 139+`):** vì RAM dành cho Spark trên laptop chỉ có `1 GB` (chỗ nhớ tạm ~`434 MB`), nhét cả 39 triệu dòng vào RAM làm tràn ra ổ cứng còn **chậm gấp 7,5 lần** (`87 s` vs `11,6 s` đọc thẳng file nén cột).<br>• **Khử 4 dòng trùng do đổi giờ mùa hè (`dòng 379+`):** sáng **`03/11/2024`**, Mỹ lùi đồng hồ từ `2h` về `1h` nên có **2 lần `01:00`**. Xóa 4 dòng trùng để nạp vào PostgreSQL không bị báo lỗi trùng khóa chính. |
| [plot_pillar3_charts.py](src/03_spark_batch_analytics/plot_pillar3_charts.py) | Vẽ 4 biểu đồ phân tích cho báo cáo Trụ cột 3 | • Biểu đồ hộp 24h Manhattan (`Figure 5`), xu hướng cả năm `MA_7/MA_28` (`Figure 6`), top tuyến O–D, thời tiết & cache. |
| [test_pillar3_handoff.py](src/03_spark_batch_analytics/test_pillar3_handoff.py) | Chạy **6 bài kiểm tra tự động** trước khi bàn giao sang Trụ cột 4 | • Xác nhận đủ `144` ô quận/giờ, `366` ngày, `> 40.000` tuyến O–D, đủ `6.312` ô IQR không ô trống & đúng thứ tự lớn–bé, đủ kết quả kiểm chứng thời tiết & `8` ảnh biểu đồ. |

---

## 3. Top 7 câu cô hay hỏi xoáy vào phần của bạn (Đáp gọn 1–2 dòng)

1. **`Câu 5` — Vận tốc tính theo đa giác hay tọa độ hành chính?**  
   → Yellow Taxi 2024 không có GPS liên tục; nhóm tính `trip_distance * 1.60934 / (dur / 3600)` rồi gom theo **đa giác vùng đón `PULocationID` (`1..263`)**.
2. **`Câu 7` — Taxi dùng 263 đa giác, thời tiết dùng điểm — khớp nhau thế nào?**  
   → Cùng chuẩn WGS84 nhưng điểm lưới thời tiết nằm ngoài NYC `3,21 km` nên **không spatial join**; đổi **`GMT → America/New_York`** rồi **join thời gian 1–nhiều** theo `(date_str, hour_of_day)` (vd `06/08/2024 19:00 GMT` → `15:00 EDT`). Đã chạy kiểm chứng độ nhạy A/B 8 điểm (`scripts/check_weather_8pts_sensitivity.py`): kết quả toàn TP vẫn yếu (`ρ = −0,0370`).
3. **Sao dùng `percentile_approx` thay vì `percentile` chính xác?**  
   → `percentile` phải sắp xếp toàn cục trên 39 triệu chuyến (dễ nổ RAM); `percentile_approx` (**Greenwald–Khanna**) chỉ quét **1 lượt** với sai khác TB rất nhỏ (`0,0558 km/h` ở trung vị).
4. **Sao không dùng 1 ngưỡng kẹt cứng như `< 15 km/h`?**  
   → Vì lúc 17h tại *Midtown Center*, tốc độ bình thường vốn chỉ `10,51 km/h` (ngưỡng 15 báo kẹt giả suốt năm), còn ở cao tốc sân bay JFK bình thường `40 km/h`, tụt xuống `20 km/h` đã kẹt cứng rồi.
5. **Sao `persist(MEMORY_AND_DISK)` lại chậm hơn không cache (`0,13×`)?**  
   → Executor chỉ có `1 GB` heap (`~434 MiB` cache), nhồi 39M dòng gây tràn đĩa + GC nặng (`87,04 s`), còn đọc thẳng Parquet cột nhờ Catalyst pruning chỉ nạp đúng 4 cột (`11,56 s`).
6. **Vì sao phải khử 4 dòng trùng khi nạp PostgreSQL?**  
   → Giờ quay lui **DST `2024-11-03 01:00`** xuất hiện 2 lần (EDT & EST), gây trùng khóa chính `(date_str, hour_of_day, borough)` và làm sập lệnh `INSERT ... ON CONFLICT`.
7. **Sao `Variety Join` chạy DuckDB cục bộ?**  
   → Sau khi gom lên cấp `(ngày, giờ, quận)`, bảng chỉ còn **`35.745` ô giờ** (`< 0,4 MB`), quá nhỏ nên chạy DuckDB nhanh và hợp lý hơn khởi động Spark.

---

## 4. Lệnh chạy thử nhanh trên Git Bash

```bash
cd /d/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam

# 1. Chạy 6 test nghiệm thu Trụ cột 3 (không cần Docker)
python -m unittest src/03_spark_batch_analytics/test_pillar3_handoff.py -v

# 2. Chạy kiểm chứng độ nhạy thời tiết 8 điểm (chỉ đọc)
python scripts/check_weather_8pts_sensitivity.py

# 3. Đồng bộ lại 5 bảng PostgreSQL (khi container postgres đang bật)
python src/03_spark_batch_analytics/spark_performance_and_serving_sync.py --sync-only --pg-host localhost --pg-port 5432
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

> **Mẹo trả lời nhanh:** Phần bạn (Trụ cột 3) chính là **Bước [5]** — nhận dữ liệu sạch từ P02, tính ra bộ **6.312 ngưỡng IQR**, SRI, `MA_7/MA_28`, O–D, Variety Join và đồng bộ **5 bảng Batch View** lên PostgreSQL 15 để P04 dùng.
