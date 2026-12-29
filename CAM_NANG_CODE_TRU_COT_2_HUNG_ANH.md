# Cẩm Nang Đọc Hiểu Code — Trụ Cột 2 (Nguyễn Hùng Anh · `202416113`)

**Phạm vi của bạn:** **MongoDB 6.0 (`2dsphere`)**, **Elasticsearch 8.12 mapping & sync**, **ETL Taxi 5 tầng**, và **Spatial Join khôi phục quận NYPD**.  
**Cách mở link nhanh trong VS Code:** Preview (`Ctrl + Shift + V`) rồi bấm trái (hoặc giữ `Ctrl` + click trực tiếp trong editor).

---

## 1. Bức tranh toàn cảnh (Nhớ trong 30 giây)

Phần của bạn biến dữ liệu thô đa định dạng (bẩn, thiếu quận, lệch múi giờ) thành **kho dữ liệu sạch + chỉ mục không gian** cho Trụ cột 3 và 4:

```text
[Bước 1] MongoDB & múi giờ thời tiết ──► Lưu 263 đa giác GeoJSON (2dsphere) + đổi GMT -> America/New_York
[Bước 2] Lược đồ Elasticsearch 8.12  ──► Tạo 3 index (traffic_zone_views, nypd_crashes, traffic_realtime_alerts)
[Bước 3] ETL Taxi 5 tầng (P02)       ──► Lọc 41,17M -> 39,04M chuyến sạch, tính avg_speed_kmh
[Bước 4] Spatial Join NYPD (STRtree) ──► Broadcast WKB + cây R-tree khôi phục 456.990 vụ thiếu quận
[Bước 5] Đồng bộ Elasticsearch & Test──► Bulk 1.915.979 vụ NYPD + vẽ biểu đồ + 6 bài test P02
```

---

## 2. Chi tiết từng file code (theo đúng thứ tự chạy)

| Tệp | Vai trò (1 câu) | Điểm code quan trọng cô dễ hỏi (giải thích dễ hiểu) |
| :--- | :--- | :--- |
| [mongodb_ingestor.py](src/02_nosql_elasticsearch_etl/mongodb_ingestor.py) | Tìm tâm/khung bao 263 vùng, đổi múi giờ thời tiết & nạp MongoDB | • **Dùng mã `objectid` `1..263` (`dòng 56–89` — `Câu 2`):** tệp bản đồ gốc bị trùng mã vùng `location_id` ở vài đảo nhỏ (`56`, `103`) nên nếu lấy `location_id` sẽ bị mất 3 vùng trên bản đồ. Đổi sang `objectid` đảm bảo mỗi mảnh đất có đúng 1 mã riêng từ `1` đến `263`.<br>• **Đổi múi giờ thời tiết (`dòng 125–155`):** dữ liệu thời tiết tải về dùng giờ quốc tế `GMT`, còn xe taxi chạy theo giờ New York. Code tự quy đổi đúng cả mùa đông (`UTC-5`) lẫn mùa hè (`UTC-4`) để mưa lúc 3 giờ chiều không bị ghép nhầm sang 7 giờ tối.<br>• **Đánh chỉ mục bản đồ `2dsphere` (`dòng 194`):** giúp MongoDB chia mặt đất thành ô lưới nhỏ giống bản đồ phóng to dần — khi hỏi *“Times Square thuộc vùng taxi nào?”* (`dòng 204`), nó khoanh đúng khu quanh đó thay vì dò hết 263 vùng. |
| [elasticsearch_index_manager.py](src/02_nosql_elasticsearch_etl/elasticsearch_index_manager.py) | Tạo sẵn khuôn dữ liệu cho 3 kho tìm kiếm trên Elasticsearch | • **Chọn `3` mảnh / `0` bản sao (`dòng 40+`):** vì laptop chỉ chạy **1 máy Elasticsearch**, nên không tạo thêm bản sao (tránh báo trạng thái vàng *“thiếu máy lưu bản sao”* mãi).<br>• Khai báo rõ kiểu **tọa độ điểm / hình đa giác** cho cả 3 kho (`traffic_zone_views`, `nypd_crashes`, `traffic_realtime_alerts`) để Elasticsearch hiểu và tìm kiếm theo vị trí địa lý được ngay. |
| [spark_taxi_etl.py](src/02_nosql_elasticsearch_etl/spark_taxi_etl.py) | Lọc rác qua **5 cửa** cho **41,17 triệu** chuyến Taxi để tính đúng vận tốc | • **5 cửa lọc dễ nhớ (`dòng 167–175` / `dòng 396–465`):**<br>  1) Chỉ giữ chuyến có điểm đón/trả thuộc 263 vùng hợp lệ (bỏ mã `264/265` không có trên bản đồ).<br>  2) Loại chuyến vô lý: quãng đường quá ngắn/dài (`< 0,1` hoặc `> 100` dặm), tiền cước lỗi (`< 2,5$` hoặc `> 500$`).<br>  3) Điền giá trị mặc định cho vài ô trống nhỏ (số khách `= 1`, phụ phí `= 0`) để **không làm rơi mất chuyến thật**.<br>  4) Bỏ chuyến chạy `< 1 phút` hoặc `> 5 tiếng`, tốc độ `< 0,5` hoặc `> 150 km/h`, và đổi dặm sang km (`dòng 446`).<br>  5) Xóa bản ghi bị lặp giống hệt nhau.<br>• Kết quả: giữ lại **`39,04 triệu` chuyến sạch (`94,82%`)**; bản Spark và bản DuckDB khớp **`99,9999%`** (chỉ lệch `+38` dòng do làm tròn số thực sát biên). |
| [spark_nypd_spatial_etl.py](src/02_nosql_elasticsearch_etl/spark_nypd_spatial_etl.py) | Ghép **2,16 triệu** vụ tai nạn vào 263 vùng bản đồ để **tìm lại tên quận bị thiếu** | • **Vì sao phải làm?** Gần **1/3** dữ liệu tai nạn gốc (`668.540` vụ) bị bỏ trống tên quận, nhưng lại có tọa độ GPS!<br>• **Cây tìm kiếm nhanh `STRtree` (`dòng 25–54` — `Câu 3`):** thay vì lấy từng vụ tai nạn đi thử lần lượt với cả 263 hình vùng (quá chậm), nó bọc mỗi vùng bằng một khung hình chữ nhật đơn giản để **loại ngay những vùng ở xa**, chỉ kiểm tra đường biên thật với 1–2 vùng nằm gần.<br>• **Ép kiểu an toàn (`dòng 73–88`):** cả 29 cột gốc đều đang là *chữ*, gặp dòng gõ sai thì chuyển thành trống chứ không làm sập chương trình.<br>• **Gửi bản đồ dạng gọn xuống worker (`dòng 267+`):** chuyển 263 đa giác sang dạng nhị phân nhẹ (`WKB ~1,4 MB`) để gửi kèm cho mọi máy Spark dùng chung → khôi phục thành công **`456.990` vụ thiếu quận** chỉ trong **`31,15 s`**. |
| [sync_to_elasticsearch.py](src/02_nosql_elasticsearch_etl/sync_to_elasticsearch.py) | Đẩy **263** vùng và **1,92 triệu** vụ tai nạn sạch lên Elasticsearch | • **Gom ô lưới bản đồ (`dòng 33+`):** chia NYC thành các ô chữ nhật nhỏ (`~1,2 × 0,6 km` — Geohash cấp 6) để trình duyệt vẽ mượt thay vì chấm gần 2 triệu điểm rời rạc.<br>• **Gửi theo lô chống trùng:** đẩy từng đợt `10.000` vụ, mỗi vụ dùng chính **mã tai nạn gốc (`collision_id`)** làm khóa — lỡ mạng chập chờn chạy lại thì **chỉ ghi đè đúng vụ cũ**, không bị nhân đôi số liệu. |
| [plot_pillar2_charts.py](src/02_nosql_elasticsearch_etl/plot_pillar2_charts.py) | Vẽ 3 biểu đồ rõ đẹp cho báo cáo Trụ cột 2 | • Biểu đồ phễu lọc rác Taxi (`Figure 3`), biểu đồ số vụ tai nạn tìm lại được quận (`Figure 4`), và biểu đồ tốc độ Elasticsearch. |
| [test_pillar2_handoff.py](src/02_nosql_elasticsearch_etl/test_pillar2_handoff.py) | Chạy **6 bài kiểm tra tự động** trước khi bàn giao sang Trụ cột 3 | • Đảm bảo đủ `263` tâm vùng, đủ `8.784` giờ thời tiết giờ New York, khuôn 3 kho ES đúng, giữ lại `≥ 94,5%` chuyến Taxi, khôi phục `> 440.000` vụ tai nạn, đủ 6 ảnh biểu đồ. |

---

## 3. Top 7 câu cô hay hỏi xoáy vào phần của bạn (Đáp gọn 1–2 dòng)

1. **`Câu 2` — 263 đa giác GeoJSON lưu ở đâu?**  
   → Bản gốc trên **HDFS**, tài liệu GeoJSON + chỉ mục `2dsphere` trên **MongoDB**, `geo_shape`/`geo_point` trên **Elasticsearch**, và bản giản lược Douglas–Peucker (`60 KB`) phục vụ từ **FastAPI**.
2. **`Câu 3` — `STRtree` dùng để làm gì, sao phải broadcast `WKB`?**  
   → `STRtree` (cây R-tree tĩnh trong RAM) giúp lọc thô khung bao MBR trước khi kiểm tra giao đa giác thật; phải broadcast dạng nhị phân **`WKB` (~1,4 MB)** vì đối tượng hình học GEOS/Shapely không pickle được qua mạng Spark.
3. **Sao đổi `location_id` sang `objectid` trong GeoJSON?**  
   → Vì tệp `taxi_zones.geojson` có 263 đa giác nhưng chỉ 260 `location_id` duy nhất (trùng `56`, `103` và thiếu `57/104/105`); dùng `objectid` đảm bảo đủ 263 vùng duy nhất `1..263`.
4. **Sao phải dùng `TRY_CAST` / `TRY_STRPTIME` cho NYPD?**  
   → Toàn bộ **29 cột** trong `NYPD_Crash_Data.parquet` gốc đều lưu kiểu **`string`** và có nhiều dòng rỗng/lỗi; ép kiểu an toàn giúp job không vỡ giữa chừng.
5. **Sao Spark (`39.038.895`) và DuckDB (`39.038.857`) chênh 38 dòng?**  
   → Do làm tròn số thực ở các giá trị sát biên lọc (`0.1 mi`, `0.5–150 km/h`) giữa 2 engine — độ khớp đạt **`99,9999%`**.
6. **Vì sao không đặt replica `1` trên Elasticsearch?**  
   → Đồ án chạy **1 node ES duy nhất** trên laptop; đặt `number_of_replicas = 1` sẽ khiến cụm báo vàng `yellow` mãi vì không có node thứ 2 để chứa bản sao.
7. **Tại sao Bulk vào ES dùng `_id = collision_id`?**  
   → Để đảm bảo tính **lũy đẳng (idempotent)**: nếu mạng lỗi chạy lại script thì ghi đè đúng bản ghi cũ chứ không nhân đôi số vụ tai nạn.

---

## 4. Lệnh chạy thử nhanh trên Git Bash

```bash
cd /d/Hust/Junior_year/First_semester/IT4931/IT4931-Project-TrafficJam

# 1. Chạy 6 test nghiệm thu Trụ cột 2 (không cần Docker)
python -m unittest src/02_nosql_elasticsearch_etl/test_pillar2_handoff.py -v

# 2. Chạy ETL Taxi & Spatial Join NYPD trên cụm Spark HDFS thật (khi đã bật profile batch)
bash scripts/submit_spark_batch.sh src/02_nosql_elasticsearch_etl/spark_taxi_etl.py --hdfs --engine pyspark
bash scripts/submit_spark_batch.sh src/02_nosql_elasticsearch_etl/spark_nypd_spatial_etl.py --hdfs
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

> **Mẹo trả lời nhanh:** Phần bạn (Trụ cột 2) chính là **Bước [3]** và **Bước [4]** — biến dữ liệu thô từ HDFS (P01) thành dữ liệu sạch (`39,04M` Taxi, `1,92M` NYPD khôi phục quận) cùng chỉ mục không gian trên MongoDB & Elasticsearch cho P03 và P04 dùng.
