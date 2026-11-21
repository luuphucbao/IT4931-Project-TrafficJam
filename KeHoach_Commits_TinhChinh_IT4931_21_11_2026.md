# KẾ HOẠCH CHI TIẾT CÁC COMMIT TINH CHỈNH & ĐỒNG BỘ HÓA TOÀN DỰ ÁN (IT4931)
**Học phần:** IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (GVHD: TS. Vũ Tuyết Trinh)  
**Phân hệ:** Toàn dự án — Hạ tầng Docker/HDFS/Kafka (P01), NoSQL/ES/Spark ETL (P02), Spark Batch/IQR (P03), Spark Streaming/Lambda Serving/Streamlit Dashboard (P04) & Bộ Báo cáo LaTeX/Docs  
**Nhóm thực hiện (4 thành viên):** Lưu Phúc Bảo (`202416131` - Lead), Nguyễn Hùng Anh (`202416113`), Đặng Trung Hiếu (`202416201`), Bùi Anh Minh (`202400059`)  
**Nhánh thực thi đề xuất:** Tạo nhánh tích hợp `fix/sync-architecture-and-reports` từ `main` (`b09d23f`), hoặc đồng bộ lại 4 nhánh `feature/p01..p04` từ `main` rồi merge tuần tự P01 $\rightarrow$ P02 $\rightarrow$ P03 $\rightarrow$ P04 $\rightarrow$ `main`  
**Tài liệu tham chiếu gốc:** `IT4931-Project-TrafficJam/RA_SOAT_DIEM_CHUA_KHOP_VA_KE_HOACH_TINH_CHINH_21_11_2026.md`, `KeHoach_BTL_IT4931_Nhom (1).tex`, `BaoCao_PhanTich_DuLieu_IT4931.tex`

---

## 1. ĐÁNH GIÁ HIỆN TRẠNG & KHOẢNG TRỐNG KỸ THUẬT (GAP ANALYSIS)

### 1.1. Hiện trạng nền tảng đã có sẵn trên nhánh `main` (Baseline — tại commit `b09d23f`)
Qua kiểm tra kho lưu trữ `IT4931-Project-TrafficJam` trên nhánh `main` (sau các commit P01–P04 và `b09d23f`), dự án đã đạt các kết quả nền tảng sau:
- **Dữ liệu đầu vào cục bộ (`data/01_raw/`, `data/02_sample_stream/`):** Đủ 29 tệp (`84,519,786` bản ghi, `4,981.28 MB` / `~4.86 GiB`), đã vượt qua kiểm định `verify_local_dataset.py --fast-csv-check` (`29/29 PASS`).
- **Hạ tầng Docker & Scripts (`docker/`, `scripts/`):** Đã có `docker-compose.yml` (15 services: 14 dịch vụ chạy nền + `kafka-init`), `hadoop.env`, `spark.env`, và các script `run_cluster.{sh,ps1}`, `ingest_to_hdfs.{sh,ps1}`, `start_kafka_stream.{sh,ps1}`.
- **Mã nguồn 4 Trụ cột (`src/01..04/`) & Kiểm thử cục bộ:** Toàn bộ `24/24` unit tests (`python -m unittest discover -s src -p "test_*.py"`) và `python src/04_streaming_dashboard/app.py --verify-headless` hiện trả về `PASS` trên bộ tệp kết quả cục bộ trong `reports/`.

### 1.2. Các điểm chưa khớp & khoảng trống cần tinh chỉnh (`G1` – `G14`)
Dựa trên báo cáo đối soát `RA_SOAT_DIEM_CHUA_KHOP_VA_KE_HOACH_TINH_CHINH_21_11_2026.md`, tồn tại **14 khoảng trống kỹ thuật & tài liệu (Gaps)** cần xử lý triệt để theo 4 mức ưu tiên (**P0 $\rightarrow$ P3**):

| Mã Gap | Mức | Hạng mục chưa khớp | Hiện trạng trong Codebase / Tài liệu | Tác động nếu không xử lý |
| :--- | :---: | :--- | :--- | :--- |
| **G1** | **P3** | **Trạng thái Git, Phân công P3 $\leftrightarrow$ P4 & MSSV** | 4 tệp `KeHoach_Commits_Phan1..4_IT4931.md` đang ở trạng thái `D` (Deleted); 14+ tệp `.tex/.pdf/.aux` untracked; Trụ cột 3 và 4 bị hoán đổi giữa `KeHoach_BTL`+Code (`Hiếu=P3, Minh=P4`) và Slide/Handout tuần 9 (`Minh=P3, Hiếu=P4`); sai MSSV tại `README.md`, `HANDOFF_CONTRACT.md`, `HANDOFF_CONTRACT_P02.md`. | Nhầm lẫn vai trò khi TS. Vũ Tuyết Trinh hỏi vấn đáp độc lập từng thành viên; Git working tree bẩn. |
| **G2** | **P1/P0** | **Bug `export_raw_csv.py`, đường dẫn HDFS, cấu hình Spark Worker & thiếu `submit_spark_batch.{sh,ps1}`** | `export_raw_csv.py` (dòng 82) gọi `pyarrow.Table.from_batches` khi chưa `import pyarrow` (gây `NameError`) và mặc định `/bigdata/traffic/benchmark/csv` (lệch `/bigdata/traffic/raw/benchmark_csv`); lệch thông số RAM Worker (`1536m` vs `2048m`) và số container (10/11/12/14/15); thiếu `scripts/submit_spark_batch.sh` như trong Kế hoạch. | Script export CSV sập khi chạy lại; không có lệnh chuẩn để submit PySpark job lên `spark://spark-master:7077`. |
| **G3** | **P1** | **Xung đột `objectid` vs `location_id` trong `taxi_zones.geojson` (`56/57`, `103/104/105`)** | GeoJSON có 263 polygon (`objectid` 1..263) nhưng chỉ có 260 `location_id` duy nhất (`56` lặp 2 lần, `103` lặp 3 lần; thiếu `57, 104, 105`). `mongodb_ingestor.py` dùng `objectid`, còn `spark_nypd_spatial_etl.py` và `sync_to_elasticsearch.py` dùng `location_id`. | Ghi đè document `zone_56`, `zone_103` trong Elasticsearch; bỏ trống `boundary` của `57, 104, 105`; lệch mã vùng giữa NYPD và Centroids. |
| **G4** | **P1** | **Trường giả `snowfall` & lệch tọa độ thời tiết** | `nyc_weather_2024_full.json` chỉ có 6 mảng (không có `snowfall`) tại `(40.738136, -74.04254)`, nhưng `crawl_12_months.py` gọi `(40.7128, -74.0060)`, còn P02/P03 tạo cột `snowfall_cm`/`is_snowing` toàn `0`. | Khẳng định phân tích tuyết rơi nhưng thực tế cột dữ liệu luôn bằng `0` — dễ bị bắt bẻ về tính trung thực khoa học. |
| **G5** | **P0/P1** | **Pillar 2 chạy DuckDB local thay vì PySpark trên HDFS & lệch 5 bản ghi trùng (`39,038,857` vs `39,038,862`)** | `spark_taxi_etl.py` mặc định chạy DuckDB trên local raw; nhánh PySpark thiếu report/zone views, ghi `partitionBy("month")` thiếu `year=2024/`, dùng `F.dayofweek` (`1..7`) lệch với DuckDB (`0..6`); `p02_zone_summary_views` không dedup nên tổng = `39,038,862`. `spark_nypd_spatial_etl.py` chưa có nhánh PySpark `@pandas_udf`. | Thiếu minh chứng Spark Batch ETL thật trên cụm; lệch 5 chuyến đi giữa báo cáo làm sạch và các bảng tổng hợp. |
| **G6** | **P0** | **Schema Elasticsearch `traffic_realtime_alerts` lệch & chưa bulk-sync `nypd_crashes`** | `elasticsearch_index_manager.py` khai báo trường khác với `realtime_alert_detector_and_es_sink.py` (`severity`, `speed_deficit_pct`, `historical_median_kmh`, v.v.); `sync_to_elasticsearch.py` chưa index `nypd_crashes` (`1,915,979` vụ) và ép cứng latency benchmark (`24.5 ms` / `18.2 ms`). | Khi kết nối Elasticsearch thật, `traffic_realtime_alerts` bị dynamic mapping sai kiểu và `nypd_crashes` bị rỗng. |
| **G7** | **P0/P1** | **Pillar 3 chạy 100% DuckDB trên raw (`39,038,862`), chưa có PySpark `percentile_approx`/Cache thật & chưa `INSERT` PostgreSQL** | 5 script P03 đọc `data/01_raw/`, không dùng `percentile_approx`, không đo `.cache()`/`.explain()` thật trên Spark, không tính H2 (`4.8% -> 12.9%`), và `spark_performance_and_serving_sync.py` chỉ chạy DDL mà không `INSERT` dữ liệu vào PostgreSQL. | Spark Master UI trống job khi demo; PostgreSQL `traffic_db` có 4 bảng hoàn toàn rỗng; tên bảng IQR bị gọi 3 tên khác nhau. |
| **G8** | **P0/P1** | **Pillar 4 `--mode cluster` là cờ giả & lệch độ trễ `2–14` vs `2–12` phút** | `spark_streaming_pipeline.py` bỏ qua `--mode cluster`, không import `pyspark`, tự replay local với độ trễ `2–14` phút (lệch `2–12` phút của Kafka Producer). | Không chạy được Spark Structured Streaming đọc thật từ Kafka topic `traffic-trip-events` lúc bảo vệ. |
| **G9** | **P0/P1** | **`lambda_serving_layer.py` không gọi ES `geohash_grid`, thiếu bbox NYPD (`1,921,285`) & hardcode `hour_of_day = 0`** | Dùng DuckDB `ROUND(lat,2)` (`83.9 ms`) thay cho ES `geohash_grid`; thiếu lọc bounding box NYC nên đếm `1,921,285` thay vì `1,915,979`; cố định `WHERE hour_of_day = 0` trong khi stream có cả giờ `23, 0, 1, 2`. | Độ trễ `5.09 ms` thực chất là `.head(200).to_dict()` trong RAM; sai số liệu điểm tai nạn hợp lệ và baseline giờ 23, 1, 2. |
| **G10** | **P0/P2** | **Streamlit Dashboard tĩnh 100%, hardcode thông số sai & nút Tab 4 giả** | `ui_components.py` chỉ đọc file tĩnh `reports/`; `dashboard_tabs_1_2.py` hardcode Docker `"HEALTHY"`, `318.4 MB/s (4.8x)` và lệch ngưỡng màu (`<15/15-25` vs `<20/20-35`); `dashboard_tabs_3_4.py` hardcode `22.75->21.40`, `4.8%->12.9%`, `ρ = -0.38`; nút Tab 4 không hoạt động. | Không phản ánh trạng thái cụm Docker/ES/Kafka trực tiếp và hiển thị sai kết quả thực nghiệm của nhóm. |
| **G11** | **P2** | **`plot_pillar4_charts.py` vẽ từ mảng giả lập & cần tái tạo `reports/` đồng bộ** | Subplot A Hình 1 và Subplot B Hình 3 dùng `np.linspace` và mảng cứng `batch_rates = [420, 680, ...]`; toàn bộ `reports/` đang chứa số liệu cũ chưa deduplicate (`39,038,862`). | Biểu đồ Chương 5 & 6 thiếu dữ liệu telemetry thực nghiệm; số liệu trong `reports/` vênh với `39,038,857`. |
| **G12** | **P2** | **Sai số học & lệch quy tắc trong `KeHoach_BTL` và `BaoCao_PhanTich_DuLieu`** | Ghi `84,529,521` dòng / `4,980.53 MB` (thực tế: `84,519,786` / `4,981.28 MB`), `34 blocks` CSV (thực tế: `37` logical / `74` physical), công thức IQR cũ `Q1 - 1.5*IQR`, thiếu mô tả 22 trường Kafka payload, sai kiểu Arrow `float64` vs `int64`. | Lệch trực tiếp số liệu nền tảng ngay trong 2 tài liệu gốc của nhóm. |
| **G13** | **P2** | **Sai số liệu trong Báo cáo thành phần `p01..p04.tex`, `HANDOFF_CONTRACT*` & Tài liệu Demo** | Bảng Manhattan Chương 4 (`tab:p03_hourly_stats`) dùng số ước lượng sai (`10,245,600` vs `9,291,141`, tổng `30.85M` vs `34.90M`); `p02` ghi `27.53 MB` (thật: `37.82 MB`); `huong_dan_demo.md` ghi `39,036,498`, `100%`, `34/102 blocks`, sai tên script `spark_taxi_cleaning_etl.py` và `test_hdfs_fault_tolerance.py`. | Gây mâu thuẫn số liệu nghiêm trọng giữa slide/báo cáo/lời thoại demo và file kết quả trên đĩa. |
| **G14** | **P3** | **Cập nhật bộ Unit Test `test_pillar1..4_handoff.py` & Nghiệm thu End-to-End Docker** | Các bài test hiện tại chưa kiểm chứng tính đồng nhất `39,038,857`, `1,915,979`, schema `traffic_realtime_alerts`, không `snowfall` giả, và chưa có kiểm thử tích hợp trên cụm Docker đang chạy. | Không phát hiện được lỗi lệch số liệu hoặc lỗi kết nối dịch vụ thực tế trước buổi bảo vệ. |

---

## 2. LỘ TRÌNH 14 COMMIT NGUYÊN TỬ TINH CHỈNH (ATOMIC COMMITS PLAN)

Để xử lý theo đúng thứ tự phụ thuộc kỹ thuật (**Quản trị/Git $\rightarrow$ Dữ liệu/Schema $\rightarrow$ Thực thi Phân tán P01–P04 & Serving Live $\rightarrow$ Tái tạo Artifacts & Đồng bộ Báo cáo/UI/Tests**), kế hoạch sửa chữa gồm **14 commit nguyên tử (Commits #1 – #14)** theo chuẩn *Conventional Commits*:

```text
[GIAI ĐOẠN 1: QUẢN TRỊ GIT, HẠ TẦNG & DỮ LIỆU GỐC (P3 -> P1)]
  [Commit #1]  chore(git-hygiene): clean working tree, ignore LaTeX build files, and unify P3/P4 roles & MSSVs
       │
       ▼
  [Commit #2]  fix(p01-infra): fix export_raw_csv pyarrow bug, align HDFS/Docker specs, and add spark-submit scripts
       │
       ▼
  [Commit #3]  fix(p02-schema): resolve GeoJSON objectid vs location_id collisions and remove non-existent snowfall field

[GIAI ĐOẠN 2: KHÉP KÍN PIPELINE PYSPARK, KAFKA, ELASTICSEARCH & POSTGRESQL THẬT (P0 -> P1)]
       │
       ▼
  [Commit #4]  feat(p02-pyspark-etl): complete PySpark HDFS ETL, add NYPD pandas_udf mode, and enforce 39,038,857 single source of truth
       │
       ▼
  [Commit #5]  fix(p02-elastic-sync): align ES index mappings and add live bulk sync & real geohash benchmark for nypd_crashes
       │
       ▼
  [Commit #6]  feat(p03-pyspark-batch): add real PySpark percentile_approx/cache/Catalyst mode, H2 metric, and PostgreSQL data upsert
       │
       ▼
  [Commit #7]  feat(p04-streaming-kafka): implement real PySpark Structured Streaming --mode cluster from Kafka and align replay delay
       │
       ▼
  [Commit #8]  fix(p04-lambda-serving): query live ES geohash_grid, enforce NYC bbox (1,915,979), and fix dynamic hour baseline

[GIAI ĐOẠN 3: DASHBOARD LIVE, TÁI TẠO ARTIFACTS & ĐỒNG BỘ TÀI LIỆU (P0 -> P2 -> P3)]
       │
       ▼
  [Commit #9]  feat(p04-dashboard-live): connect Streamlit UI to live cluster/ES/Postgres with offline fallback and remove hardcoded stats
       │
       ▼
  [Commit #10] perf(reports-regen): plot P04 charts from real telemetry and regenerate unified reports artifacts
       │
       ▼
  [Commit #11] docs(core-latex): fix arithmetic (84,519,786 / 37 blocks), IQR formula, and real specs in KeHoach & BaoCao TeX
       │
       ▼
  [Commit #12] docs(chapter-reports): recalculate Chapter 4 Manhattan table and sync p01-p04 LaTeX & handoff contracts
       │
       ▼
  [Commit #13] docs(demo-guides): fix incorrect counts, thresholds, and script names in huong_dan_demo & web user guide
       │
       ▼
  [Commit #14] test(e2e-verification): update pillar1-4 handoff tests for unified metrics and validate full Docker E2E pipeline
```

> **Quy tắc phân công thực thi (nếu làm theo 4 nhánh thành viên):**
> - **Nhóm trưởng (Lưu Phúc Bảo - P1):** Chốt Commit `#1`, `#2`, phần P01 trong `#11`, `#12`, `#13`.
> - **Nguyễn Hùng Anh (P2):** Thực hiện Commit `#3`, `#4`, `#5`, phần P02 trong `#10`, `#12`.
> - **Đặng Trung Hiếu (P3) & Bùi Anh Minh (P4):** Chốt lại phân công P3 $\leftrightarrow$ P4 tại Commit `#1`, sau đó thành viên giữ P3 thực hiện `#6` + phần P03 ở `#10`, `#12`; thành viên giữ P4 thực hiện `#7`, `#8`, `#9` + phần P04 ở `#10`, `#12`, `#13`; cả nhóm chạy Commit `#14`.

---

## 3. ĐẶC TẢ CHI TIẾT TỪNG COMMIT

### Commit #1: Làm sạch Git working tree, cấu hình `.gitignore` LaTeX & chốt thống nhất nhân sự / MSSV
- **Mức ưu tiên & Phụ trách:** `P3` — Nhóm trưởng (Lưu Phúc Bảo) & Cả nhóm (`G1`)
- **Commit Message:**
  ```text
  chore(git-hygiene): clean working tree, ignore LaTeX build files, and unify P3/P4 roles & MSSVs
  ```
- **Các tệp thay đổi:**
  - `.gitignore` *(chỉnh sửa)*
  - `README.md` *(chỉnh sửa)*
  - `src/01_ingestion_hdfs/HANDOFF_CONTRACT.md` *(chỉnh sửa)*
  - `src/02_nosql_elasticsearch_etl/HANDOFF_CONTRACT_P02.md` *(chỉnh sửa)*
  - `Handout_BaoCaoTienDo_IT4931.tex`, `slides/BaoCao_TienDo_IT4931_Slides.tex`, `KichBan_ThuyetTrinh_TienDo_IT4931.txt` *(chỉnh sửa)*
  - `KeHoach_Commits_Phan1_IT4931.md` .. `KeHoach_Commits_Phan4_IT4931.md` *(xác nhận xóa khỏi repo hoặc khôi phục thống nhất)*
- **Nội dung công việc chi tiết:**
  1. Cập nhật `.gitignore`: bổ sung `*.aux`, `*.log`, `*.synctex.gz`, `*.nav`, `*.snm`, `*.toc`, `*.out` để không rác `git status` khi biên dịch XeLaTeX/pdfLaTeX; chốt xóa các file `KeHoach_Commits_Phan1..4_IT4931.md` đã di chuyển ra thư mục cha.
  2. Thống nhất **1 bộ phân công duy nhất** cho Trụ cột 3 và Trụ cột 4 (khuyến nghị giữ theo `KeHoach_BTL_IT4931_Nhom (1).tex` và toàn bộ header mã nguồn `src/*`: **Đặng Trung Hiếu (`202416201`) = Trụ cột 3**, **Bùi Anh Minh (`202400059`) = Trụ cột 4** — cập nhật lại `Handout_BaoCaoTienDo_IT4931.tex`, `slides/BaoCao_TienDo_IT4931_Slides.tex`, `KichBan_ThuyetTrinh_TienDo_IT4931.txt` cho khớp; hoặc đảo ngược lại toàn bộ `src/` nếu nhóm chọn theo Slide tuần 9).
  3. Chuẩn hóa MSSV đúng trên mọi tài liệu: Lưu Phúc Bảo (`202416131`), Nguyễn Hùng Anh (`202416113`), Đặng Trung Hiếu (`202416201`), Bùi Anh Minh (`202400059`) tại `README.md` (dòng 37–39), `HANDOFF_CONTRACT.md` (dòng 7–9), và `HANDOFF_CONTRACT_P02.md` (dòng 7–8).
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `git status -s` không còn hiện `*.aux/*.log/*.synctex.gz` hoặc file `D KeHoach_Commits_*`.
  - Kiểm tra không còn MSSV cũ (`20235282`, `20235332`, `20235339`, `202416104`, `202416147`) trong toàn bộ repo.

---

### Commit #2: Sửa lỗi `export_raw_csv.py`, đồng bộ cấu hình cụm Docker & tạo script `submit_spark_batch`
- **Mức ưu tiên & Phụ trách:** `P1/P0` — Trụ cột 1 (`G2`)
- **Commit Message:**
  ```text
  fix(p01-infra): fix export_raw_csv pyarrow bug, align HDFS/Docker specs, and add spark-submit scripts
  ```
- **Các tệp thay đổi:**
  - `src/01_ingestion_hdfs/export_raw_csv.py` *(chỉnh sửa)*
  - `docker/docker-compose.yml`, `docker/spark.env` *(chỉnh sửa comment/cấu hình)*
  - `scripts/run_cluster.sh`, `scripts/run_cluster.ps1` *(chỉnh sửa)*
  - `scripts/submit_spark_batch.sh`, `scripts/submit_spark_batch.ps1` *(tạo mới)*
- **Nội dung công việc chi tiết:**
  1. Trong `export_raw_csv.py`:
     - Thêm `import pyarrow as pa` và sửa dòng 82 từ `pyarrow.Table.from_batches([batch])` thành `pa.Table.from_batches([batch])`.
     - Sửa `HDFS_BENCHMARK_CSV_DIR = "/bigdata/traffic/raw/benchmark_csv"` (dòng 39) để khớp với `hdfs_batch_ingestor.py`.
  2. Trong `docker/docker-compose.yml`, `docker/spark.env`, `scripts/run_cluster.{sh,ps1}`:
     - Ghi rõ số lượng service chuẩn của Compose: **15 services (14 container chạy nền + 1 init container `kafka-init`)** thay cho chuỗi `"12 containers"` cũ.
     - Giải thích rõ `mem_limit: 2048m` của container `spark-worker-1/2` (gồm `SPARK_WORKER_MEMORY=1536m` cho JVM Executor + ~512MB cho Python/OS overhead) để khớp hoàn toàn giữa `docker-compose.yml` và `spark.env`.
  3. Tạo `scripts/submit_spark_batch.sh` và `scripts/submit_spark_batch.ps1`:
     - Hỗ trợ tham số `-Script` kèm `ValueFromRemainingArguments=$true` (hoặc truyền tiếp tham số sau tên script trên Bash) để chạy `docker exec spark-master spark-submit --master spark://spark-master:7077` (kèm tùy chọn `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0` cho Streaming job và biến môi trường cần thiết).
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/01_ingestion_hdfs/export_raw_csv.py --dry-run --months 1` thành công và kiểm thử gọi trực tiếp `convert_parquet_to_csv(...)` trên một lát nhỏ (hoặc file mẫu) không còn lỗi `NameError: name 'pyarrow' is not defined`.
  - Chạy `docker compose -f docker/docker-compose.yml config > $null` trả về exit code `0`.

---

### Commit #3: Xử lý xung đột GeoJSON `objectid` vs `location_id` & loại bỏ trường giả `snowfall`
- **Mức ưu tiên & Phụ trách:** `P1` — Trụ cột 2 (`G3`, `G4`)
- **Commit Message:**
  ```text
  fix(p02-schema): resolve GeoJSON objectid vs location_id collisions and remove non-existent snowfall field
  ```
- **Các tệp thay đổi:**
  - `src/01_ingestion_hdfs/crawl_12_months.py` *(chỉnh sửa)*
  - `src/02_nosql_elasticsearch_etl/mongodb_ingestor.py` *(chỉnh sửa)*
  - `src/02_nosql_elasticsearch_etl/spark_nypd_spatial_etl.py` *(chỉnh sửa)*
  - `src/02_nosql_elasticsearch_etl/sync_to_elasticsearch.py` *(chỉnh sửa)*
  - `src/03_spark_batch_analytics/spark_variety_correlation.py` *(chỉnh sửa)*
  - `src/03_spark_batch_analytics/spark_performance_and_serving_sync.py` *(chỉnh sửa DDL)*
- **Nội dung công việc chi tiết:**
  1. **Giải quyết xung đột GeoJSON (`56/57`, `103/104/105`):**
     - Trong `taxi_zones.geojson`, `objectid` `56, 57` đều có `properties.location_id = 56` (Corona), còn `objectid` `103, 104, 105` đều có `properties.location_id = 103` (Governor's/Ellis/Liberty Island).
     - Chuẩn hóa **1 quy tắc thống nhất** cho cả `mongodb_ingestor.py`, `spark_nypd_spatial_etl.py` và `sync_to_elasticsearch.py`:
       - Lưu trường khóa phụ `polygon_id = int(props["objectid"])` (`1..263`), và trường `tlc_location_id = int(props["location_id"])` (`260` giá trị duy nhất khớp với `PULocationID`/`DOLocationID` trong dữ liệu Taxi thật).
       - Khi gộp `taxi_zone_lookup.csv` (265 dòng) để tạo 263 bản ghi vùng cho `p02_taxi_zone_centroids.json` và ES `traffic_zone_views`: gộp hình học (`unary_union`) cho các đa giác cùng `tlc_location_id` (`56` và `103`) hoặc phân biệt rõ `zone_id = objectid` (nhưng lúc đó phải đồng bộ ở cả `spark_nypd_spatial_etl.py` và `sync_to_elasticsearch.py` để **không bị ghi đè `_id="zone_56"` / `"zone_103"` trên ES và không lệch join giữa NYPD vs Centroids**). *(Khuyến nghị: ánh xạ thống nhất theo `polygon_id = objectid` ở cả 3 script khi làm Spatial Join/Centroid/ES document ID, đồng thời lưu kèm thuộc tính `tlc_location_id` để giữ nguyên vẹn cả 263 vùng và không bị mất `57, 104, 105`.)*
  2. **Loại bỏ trường giả `snowfall` (Phương án A — bám sát 29 tệp thực tế):**
     - Sửa `crawl_12_months.py` (dòng 124) về tọa độ khớp với file đã tải hoặc ghi chú rõ trạm lưới Open-Meteo trả về `(40.738136, -74.04254)`.
     - Xóa `snowfall`, `snowfall_cm`, `is_snowing` và nhánh `WHEN w.is_snowing THEN 'Snow / Freezing'` khỏi `mongodb_ingestor.py`, `spark_variety_correlation.py` và DDL bảng `p03_weather_crash_correlation` trong `spark_performance_and_serving_sync.py`. Giữ đúng 5 chỉ số khí tượng thực tế có trong `nyc_weather_2024_full.json` (`temperature_2m`, `relative_humidity_2m`, `precipitation`, `rain`, `wind_speed_10m`).
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/02_nosql_elasticsearch_etl/mongodb_ingestor.py --offline`: `p02_taxi_zone_centroids.json` có đủ 263 vùng không trùng `_id`; `p02_weather_ny_tz_2024.parquet` không chứa cột toàn `0` `snowfall_cm`/`is_snowing`.
  - Kiểm tra `sync_to_elasticsearch.py` `prepare_zone_documents()` trả về 263 `_id` duy nhất (`zone_1..zone_263`) đều có `boundary`.

---

### Commit #4: Hoàn thiện PySpark Batch ETL trên HDFS & thiết lập Single Source of Truth sạch `39,038,857` bản ghi
- **Mức ưu tiên & Phụ trách:** `P0/P1` — Trụ cột 2 (`G5`)
- **Commit Message:**
  ```text
  feat(p02-pyspark-etl): complete PySpark HDFS ETL, add NYPD pandas_udf mode, and enforce 39,038,857 single source of truth
  ```
- **Các tệp thay đổi:**
  - `src/02_nosql_elasticsearch_etl/spark_taxi_etl.py` *(chỉnh sửa)*
  - `src/02_nosql_elasticsearch_etl/spark_nypd_spatial_etl.py` *(chỉnh sửa)*
- **Nội dung công việc chi tiết:**
  1. Trong `spark_taxi_etl.py`:
     - Hoàn thiện `run_pyspark_taxi_etl()`:
       - Hỗ trợ đọc từ `hdfs://namenode:9000/bigdata/traffic/raw/taxi/year=2024/month=*/*.parquet` (hoặc local path khi không có HDFS), áp dụng đầy đủ 5 tầng lọc & khử trùng lặp `dropDuplicates()`.
       - Sửa công thức `day_of_week` sang `(F.dayofweek("tpep_pickup_datetime") - 1)` (`0..6`, Sunday=0) cho khớp 100% với DuckDB `EXTRACT(DOW ...)`.
       - Ghi dữ liệu sạch đầy đủ 12 tháng ra `hdfs://namenode:9000/bigdata/traffic/cleaned/taxi/year=2024/month=MM/` (hoặc `data/03_cleaned/taxi/year=2024/month=MM/`), đồng thời tự động sinh `reports/p02_taxi_cleaning_report.json` và `reports/p02_zone_summary_views.{parquet,json}`.
     - Sửa `run_duckdb_taxi_etl()`:
       - Xuất đủ 12 tháng sạch đã deduplicate vào `data/03_cleaned/taxi/year=2024/month=MM/` (hoặc tối thiểu tạo bảng view/CTE đã `QUALIFY ROW_NUMBER() OVER (...) = 1` trước khi tổng hợp `p02_zone_summary_views`) để tổng số chuyến trong `p02_zone_summary_views.parquet` khớp chính xác **`39,038,857`** (không còn `39,038,862`).
  2. Trong `spark_nypd_spatial_etl.py`:
     - Thêm cờ `--engine [auto|duckdb|pyspark]`: nhánh `pyspark` sử dụng `spark.sparkContext.broadcast(...)` cho cây `STRtree`/đa giác và `@pandas_udf` trên Apache Arrow để suy diễn `location_id`, `zone_name`, `spatial_borough` song song trên Spark Executors; giữ nhánh DuckDB làm fast local mode.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/02_nosql_elasticsearch_etl/spark_taxi_etl.py`: tổng `total_trips` trong `reports/p02_zone_summary_views.parquet` bằng đúng `39,038,857` (khớp `p02_taxi_cleaning_report.json`).
  - Kiểm thử chạy `submit_spark_batch` với `--engine pyspark` trên cụm Spark Docker (tối thiểu trên sample tháng 1 hoặc 12 tháng) thấy Job hoàn thành trên Spark Master UI (`:8080`).

---

### Commit #5: Đồng bộ Index Mapping Elasticsearch & bổ sung Bulk Sync `nypd_crashes` thật lên ES 8.12
- **Mức ưu tiên & Phụ trách:** `P0` — Trụ cột 2 (`G6`)
- **Commit Message:**
  ```text
  fix(p02-elastic-sync): align ES index mappings and add live bulk sync & real geohash benchmark for nypd_crashes
  ```
- **Các tệp thay đổi:**
  - `src/02_nosql_elasticsearch_etl/elasticsearch_index_manager.py` *(chỉnh sửa)*
  - `src/02_nosql_elasticsearch_etl/sync_to_elasticsearch.py` *(chỉnh sửa)*
- **Nội dung công việc chi tiết:**
  1. Trong `elasticsearch_index_manager.py`:
     - Đồng bộ mapping `traffic_realtime_alerts` khớp 100% với payload mà P04 đẩy lên (`historical_median_kmh`, `tukey_lower_bound_kmh`, `speed_deficit_pct`, `severity: keyword`, `active_trip_count`, `avg_fare_usd`, `timestamp`), giữ cả `q1_speed_kmh` nếu cần và đảm bảo không tạo dynamic `text` field cho `severity`.
     - Đồng bộ `traffic_zone_views`: khớp chính xác danh sách trường với `sync_to_elasticsearch.py` (bổ sung `last_updated` và loại trường thừa hoặc cập nhật sync gửi đủ `total_injured`).
  2. Trong `sync_to_elasticsearch.py`:
     - Khi `is_live=True`: ngoài `traffic_zone_views` (263 docs), bổ sung chunked `helpers.bulk` nạp các vụ tai nạn NYPD có GPS hợp lệ (`1,915,979` docs, có tham số `--crash-limit` mặc định nạp đủ hoặc theo lô 10,000 docs/chunk kèm `refresh=false` lúc bulk rồi `refresh()` cuối) vào index `nypd_crashes`.
     - Khi `is_live=True`: chạy truy vấn Elasticsearch DSL thật (`aggs: {"grid": {"geohash_grid": {"field": "location", "precision": 6}}}` và `geo_distance` 2 km quanh Times Square) để ghi **độ trễ đo thật từ `took` của ES** vào `p02_es_serving_benchmark.json` (loại bỏ đoạn ép cứng `min(..., 35.0)` / `24.5` khi live; ghi rõ `"status": "OFFLINE_SIMULATION"` nếu ES tắt).
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `elasticsearch_index_manager.py --recreate` và `sync_to_elasticsearch.py` khi ES chạy ở `localhost:9200`.
  - `curl http://localhost:9200/_cat/indices?v` hiển thị `traffic_zone_views` (`263` docs) và `nypd_crashes` (`> 0` / `1,915,979` docs).

---

### Commit #6: Bổ sung động cơ PySpark Batch thật cho Pillar 3 & nạp dữ liệu thật vào PostgreSQL
- **Mức ưu tiên & Phụ trách:** `P0/P1` — Trụ cột 3 (`G7`)
- **Commit Message:**
  ```text
  feat(p03-pyspark-batch): add real PySpark percentile_approx/cache/Catalyst mode, H2 metric, and PostgreSQL data upsert
  ```
- **Các tệp thay đổi:**
  - `src/03_spark_batch_analytics/spark_multidim_analytics.py` *(chỉnh sửa)*
  - `src/03_spark_batch_analytics/spark_trend_and_od_matrix.py` *(chỉnh sửa)*
  - `src/03_spark_batch_analytics/spark_iqr_congestion_detector.py` *(chỉnh sửa)*
  - `src/03_spark_batch_analytics/spark_variety_correlation.py` *(chỉnh sửa)*
  - `src/03_spark_batch_analytics/spark_performance_and_serving_sync.py` *(chỉnh sửa)*
- **Nội dung công việc chi tiết:**
  1. **Đọc từ Single Source of Truth sạch (`39,038,857` chuyến):**
     - Sửa tất cả 5 script P03 để đọc từ dữ liệu sạch đã deduplicate của P02 (`data/03_cleaned/taxi/year=2024/` hoặc `hdfs://namenode:9000/bigdata/traffic/cleaned/taxi/year=2024/`, kèm dedup guard nếu fallback về `01_raw/`) để tổng `total_trips` ở `p03_hourly_borough_profile.parquet` và `p03_od_corridor_matrix.parquet` bằng đúng **`39,038,857`**.
  2. **Thêm nhánh `--engine pyspark` thật cho Pillar 3:**
     - `spark_iqr_congestion_detector.py`: chạy thật `F.expr("percentile_approx(avg_speed_kmh, array(0.10, 0.25, 0.50, 0.75, 0.90), 10000)")` trên Spark DataFrame.
     - `spark_performance_and_serving_sync.py`: đo thật `.persist(StorageLevel.MEMORY_AND_DISK)` vs đọc lại từ đĩa trên Spark, và trích xuất chuỗi kế hoạch tối ưu thực tế từ `df._jdf.queryExecution().simpleString()` (hoặc `explain(True)`) lưu vào `p03_spark_caching_benchmark.json`.
  3. **Tính thật Giả thuyết H2 trong `spark_variety_correlation.py`:**
     - Join dữ liệu chuyến đi sạch với `p03_congestion_iqr_matrix.parquet` và `p02_weather_ny_tz_2024.parquet` để tính chính xác tỷ lệ (%) chuyến/ô giờ rơi dưới `congestion_threshold_kmh` lúc trời quang vs mưa lớn (`> 5 mm/h`), xuất thành `hypothesis_h2_iqr_congestion_risk` trong `p03_weather_traffic_crash_correlation.json`.
  4. **Nạp dữ liệu thật vào PostgreSQL (`spark_performance_and_serving_sync.py`):**
     - Sau khi thực thi `ddl_content`, dùng `psycopg2.extras.execute_values` (với `ON CONFLICT ... DO UPDATE`) để nạp dữ liệu thật từ `p03_congestion_iqr_matrix.parquet` (6,312 dòng), `p03_hourly_borough_profile.parquet` (144 dòng), `p03_od_corridor_matrix.parquet` (Top 50 dòng), và `p03_variety_hourly_joined.parquet` (35,745 dòng) vào 4 bảng của `traffic_db`.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/03_spark_batch_analytics/spark_performance_and_serving_sync.py`: kiểm tra `SELECT COUNT(*) FROM p03_congestion_iqr_matrix;` trả về `6312`, `p03_hourly_borough_stats` trả về `144`, `p03_od_top_corridors` trả về `50`, `p03_weather_crash_correlation` trả về `35745`.

---

### Commit #7: Hiện thực hóa Spark Structured Streaming `--mode cluster` đọc Kafka & đồng bộ logic Replay
- **Mức ưu tiên & Phụ trách:** `P0/P1` — Trụ cột 4 (`G8`)
- **Commit Message:**
  ```text
  feat(p04-streaming-kafka): implement real PySpark Structured Streaming --mode cluster from Kafka and align replay delay
  ```
- **Các tệp thay đổi:**
  - `src/04_streaming_dashboard/spark_streaming_pipeline.py` *(chỉnh sửa)*
  - `src/04_streaming_dashboard/realtime_alert_detector_and_es_sink.py` *(chỉnh sửa)*
- **Nội dung công việc chi tiết:**
  1. Trong `spark_streaming_pipeline.py`:
     - Tách rõ 2 nhánh theo `args.mode`:
       - `--mode cluster`: khởi tạo `SparkSession` với package `spark-sql-kafka-0-10_2.12:3.5.0`, gọi `spark.readStream.format("kafka")` đọc từ topic `traffic-trip-events`, giải mã JSON theo schema **22 trường** (19 trường gốc + `orig_trip_duration_sec`, `event_time`, `is_simulated_late`, `simulated_delay_seconds`), áp dụng `.withWatermark("event_time_ts", "10 minutes")`, tính cửa sổ trượt `window("event_time_ts", "5 minutes", "1 minute")` theo `(PULocationID, pickup_hour)`, Broadcast Join với `p03_congestion_iqr_matrix.parquet` và dùng `foreachBatch` ghi idempotent sang Elasticsearch index `traffic_realtime_alerts` (cũng như xuất cập nhật metrics).
       - `--mode replay`: giữ bộ tái hiện tất định trên `stream_sample_10k.json`, sửa khoảng trễ từ `uniform(2.0, 14.0)` thành `uniform(2.0, 12.0)` (hoặc giữ `2.0..12.0` thống nhất với `kafka_trip_producer.py` nếu vẫn tạo đủ evicted > 10m: từ `10.0..12.0` phút là ~16% của 8% $\approx 130$ gói tin bị evicted, đủ kiểm chứng Watermark 10m!), và ghi telemetry thực (`event_time`, `watermark`, `batch_duration_sec`, `batch_rate`) ra `reports/p04_streaming_telemetry.json`.
  2. Trong `realtime_alert_detector_and_es_sink.py`:
     - Bỏ giới hạn `.head(1000)` hoặc bulk theo batch hết toàn bộ cảnh báo `is_congested == True` (hoặc truyền qua `--limit`), đồng thời đảm bảo field tài liệu đẩy lên khớp 100% mapping ES đã sửa ở Commit `#5`.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `kafka_trip_producer.py --rate 100 --limit 500` và chạy `spark_streaming_pipeline.py --mode cluster`: kiểm tra `traffic_realtime_alerts` trên ES (`curl localhost:9200/traffic_realtime_alerts/_count`) tăng lên $> 0$ và không có lỗi mapping.
  - Chạy `spark_streaming_pipeline.py --mode replay`: sinh `p04_streaming_telemetry.json`, `p04_watermark_late_data_stats.json` và `p04_streaming_window_metrics.parquet`.

---

### Commit #8: Kết nối Elasticsearch `geohash_grid` thật cho Lambda Serving Layer & sửa lỗi lọc NYC/Baseline giờ
- **Mức ưu tiên & Phụ trách:** `P0/P1` — Trụ cột 4 (`G9`)
- **Commit Message:**
  ```text
  fix(p04-lambda-serving): query live ES geohash_grid, enforce NYC bbox (1,915,979), and fix dynamic hour baseline
  ```
- **Các tệp thay đổi:**
  - `src/04_streaming_dashboard/lambda_serving_layer.py` *(chỉnh sửa)*
- **Nội dung công việc chi tiết:**
  1. Trong `build_unified_lambda_serving_view()` (dòng 83–91):
     - Thay `WHERE hour_of_day = 0` cứng bằng baseline khớp đúng các khung giờ hoạt động của luồng stream cho từng vùng (ưu tiên `historical_median_kmh` / `congestion_threshold_kmh` tại các `pickup_hour` xuất hiện trong `realtime_alerts` của vùng đó; nếu vùng chưa có sự kiện stream thì lấy trung bình khung giờ đêm `hour_of_day IN (23, 0, 1, 2)` từ ma trận IQR).
  2. Trong `aggregate_geohash_crash_clusters()` & `benchmark_serving_layer()`:
     - Bổ sung bộ lọc `latitude BETWEEN 40.47 AND 40.92 AND longitude BETWEEN -74.26 AND -73.70` ở dòng 199 (khớp với dòng 176) để `total_nypd_crashes_evaluated` bằng đúng **`1,915,979`** (loại 5,306 điểm tọa độ rác ngoài NYC).
     - Khi Elasticsearch online (`http://localhost:9200` phản hồi 200 và index `nypd_crashes` có tài liệu): gọi truy vấn ES thật `_search` dùng `geohash_grid` aggregation (precision 6), lấy tọa độ tâm cell + doc count + độ trễ `took` (ms) từ ES thay cho DuckDB `ROUND(lat, 2)`. Khi ES offline, tự fallback sang DuckDB và ghi rõ trường `"serving_mode": "LIVE_ELASTICSEARCH"` hoặc `"OFFLINE_DUCKDB_FALLBACK"` trong `p04_lambda_serving_benchmark.json`.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/04_streaming_dashboard/lambda_serving_layer.py`: `p04_lambda_serving_benchmark.json` ghi nhận `total_nypd_crashes_evaluated == 1915979`; khi ES online thì `serving_mode == "LIVE_ELASTICSEARCH"`.

---

### Commit #9: Gỡ bỏ số liệu hardcode trên Streamlit UI, đồng bộ màu bản đồ & gắn kết nối Live Online/Offline
- **Mức ưu tiên & Phụ trách:** `P0/P2` — Trụ cột 4 (`G10`)
- **Commit Message:**
  ```text
  feat(p04-dashboard-live): connect Streamlit UI to live cluster/ES/Postgres with offline fallback and remove hardcoded stats
  ```
- **Các tệp thay đổi:**
  - `src/04_streaming_dashboard/app.py` *(chỉnh sửa)*
  - `src/04_streaming_dashboard/ui_components.py` *(chỉnh sửa)*
  - `src/04_streaming_dashboard/dashboard_tabs_1_2.py` *(chỉnh sửa)*
  - `src/04_streaming_dashboard/dashboard_tabs_3_4.py` *(chỉnh sửa)*
- **Nội dung công việc chi tiết:**
  1. Trong `ui_components.py` & `app.py`:
     - Thêm bộ chọn nguồn dữ liệu ở Sidebar (`Tự động Live (ES/Postgres/HDFS) -> Fallback Offline`), bổ sung hàm `check_live_cluster_services()` ping thực tế NameNode (`9870/jmx`), Spark (`8080`), Kafka UI (`8085`), ES (`9200/_cluster/health`), Postgres (`5432`), MongoDB (`27017`).
     - Gỡ các số liệu tĩnh hardcode trên Banner KPI (`84.52M`, `6.41x`, `-5.92%`, `+21.2%`): đọc động từ `p01_benchmark_results.json`, `p03_weather_traffic_crash_correlation.json`, `p04_watermark_late_data_stats.json` và ES/Unified view.
  2. Trong `dashboard_tabs_1_2.py`:
     - Bảng trạng thái cụm ở Tab 1: hiển thị trạng thái thực tế (`ONLINE` / `OFFLINE`) và đúng danh sách **14 container dịch vụ + Streamlit UI** theo `docker-compose.yml`.
     - Mục Lưu trữ HDFS (dòng 66): thay dòng hardcode `318.4 MB/s, 4.8x` bằng số liệu đọc động từ `p01_benchmark_results.json` (`15.97x` Full Scan, `18.49x` Pushdown, Write throughput `MB/s`).
     - Tab 2 Bản đồ 2D: thống nhất ngưỡng tô màu (`< 15 km/h` hoặc `CRITICAL` $\rightarrow$ Đỏ, `15–25 km/h` hoặc `WARNING` $\rightarrow$ Vàng, `>= 25 km/h` $\rightarrow$ Xanh) giữa comment, chú thích UI (thêm legend màu ngay trên map) và code PyDeck; đồng thời chỉnh tooltip xử lý riêng cho lớp tai nạn NYPD để không hiện `{zone_name}` bị thiếu khi hover vào điểm tai nạn.
  3. Trong `dashboard_tabs_3_4.py`:
     - Tab 3 (dòng 100–112): thay toàn bộ số hardcode `22.75 -> 21.40 km/h`, `4.8% -> 12.9%`, `Spearman rho = -0.38` bằng đọc trực tiếp từ `weather_correlation` JSON (hiển thị chính xác `25.64 -> 25.60 km/h` toàn TP hoặc `18.59 -> 17.49 km/h` tại Manhattan, H2 thực đo, và `precip vs speed` $\rho = -0.0272$, `density vs crashes` $\rho = +0.1724$).
     - Tab 4 (dòng 130–132, 152): tính động tỷ lệ `%` `on_time / valid_filtered`; gắn callback thật cho nút *"Kích Hoạt Luồng"* (bắn 1 batch sự kiện test vào Kafka hoặc chạy 1 lượt replay cập nhật cache) và checkbox *"Auto-refresh 3s"* (dùng `st.fragment(run_every=3)` hoặc refresh query live từ ES `traffic_realtime_alerts`).
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/04_streaming_dashboard/app.py --verify-headless` đạt `PASS` và không còn bất kỳ chuỗi hardcode `318.4`, `22.75`, `-0.38` nào trong `src/04_streaming_dashboard/*.py`.

---

### Commit #10: Sửa `plot_pillar4_charts.py` dùng dữ liệu telemetry thực & tái tạo toàn bộ `reports/`
- **Mức ưu tiên & Phụ trách:** `P2` — Trụ cột 2, 3, 4 (`G11`)
- **Commit Message:**
  ```text
  perf(reports-regen): plot P04 charts from real telemetry and regenerate unified reports artifacts
  ```
- **Các tệp thay đổi:**
  - `src/04_streaming_dashboard/plot_pillar4_charts.py` *(chỉnh sửa)*
  - `reports/p02_*`, `reports/p03_*`, `reports/p04_*` *(tái tạo tự động)*
- **Nội dung công việc chi tiết:**
  1. Trong `plot_pillar4_charts.py`:
     - Subplot A Hình 1 (`plot_watermark_and_sliding_window`): đọc mốc thời gian thực tế từ `reports/p04_streaming_telemetry.json` thay vì tự sinh `np.linspace(0, 60, 100)` bằng `np.random.seed(42)`.
     - Subplot B Hình 3 (`plot_serving_latency_and_geohash_benchmark`): đọc throughput và duration từng micro-batch thực tế từ `p04_streaming_telemetry.json` (thay cho mảng cứng `batch_rates = [420, 680, ...]`) và vẽ đúng `latency_raw_gps_scan_ms` thực tế thay vì nhân hệ số `* 3.5`.
  2. Chạy nối tiếp pipeline P02 $\rightarrow$ P03 $\rightarrow$ P04 (và các script `plot_pillar2_charts.py`, `plot_pillar3_charts.py`, `plot_pillar4_charts.py`) để cập nhật toàn bộ `.parquet`, `.json`, `.pdf`, `.png` trong `reports/` theo đúng tập sạch `39,038,857` chuyến và dữ liệu `1,915,979` NYPD GPS.
- **Tiêu chí nghiệm thu (Verification):**
  - Xác nhận tổng `trip_count` / `total_trips` trong `p02_zone_summary_views.parquet`, `p03_hourly_borough_profile.parquet`, `p03_od_corridor_matrix.parquet` đều bằng chính xác `39,038,857`.
  - Xác nhận đủ 22 tệp biểu đồ tái tạo của P02–P04 (`11 PDF + 11 PNG`) và tổng 28 tệp biểu đồ toàn dự án (`14 PDF + 14 PNG`) ở kích thước hợp lệ.

---

### Commit #11: Hiệu chỉnh số liệu, công thức IQR & đặc tả kỹ thuật trong `KeHoach_BTL` và `BaoCao_PhanTich_DuLieu`
- **Mức ưu tiên & Phụ trách:** `P2` — Nhóm trưởng & Cả nhóm (`G12`)
- **Commit Message:**
  ```text
  docs(core-latex): fix arithmetic (84,519,786 / 37 blocks), IQR formula, and real specs in KeHoach & BaoCao TeX
  ```
- **Các tệp thay đổi:**
  - `KeHoach_BTL_IT4931_Nhom (1).tex` & `.pdf` *(chỉnh sửa & biên dịch lại)*
  - `BaoCao_PhanTich_DuLieu_IT4931.tex` & `.pdf` *(chỉnh sửa & biên dịch lại)*
- **Nội dung công việc chi tiết:**
  1. **Sửa lỗi cộng học & đơn vị trong cả 2 tệp `.tex`:**
     - Tổng 29 tệp: sửa `84,529,521` $\rightarrow$ **`84,519,786`** bản ghi; sửa `4,980.53 MB (4.98 GB)` $\rightarrow$ **`4,981.28 MB (~4.86 GiB)`**; sửa `84,519,521` ở dòng tổng `01_raw/` trong `BaoCao` $\rightarrow$ **`84,509,786`**.
     - Khối HDFS của 12 tệp CSV: sửa dòng tổng Bảng 2 (`BaoCao` dòng 259) từ `34 blocks` $\rightarrow$ **`37 blocks`** và sửa `34--37` $\rightarrow$ **`37 logical blocks / 74 physical blocks`**.
  2. **Đồng bộ `KeHoach_BTL_IT4931_Nhom (1).tex` với thiết kế thực tế:**
     - Cập nhật công thức ngưỡng IQR (dòng 477): cảnh báo `WARNING` ở $T_{\text{congestion}} = \max(5.0, Q_1 - 0.5\times\text{IQR})$ và ngoại lai cực đoan `CRITICAL` ở $T_{\text{tukey}} = \max(3.0, Q_1 - 1.5\times\text{IQR})$.
     - Cập nhật bộ lọc ETL (dòng 435–437): `60 <= dt <= 18000`, `0.5 <= v <= 150 km/h`, `total_amount > 0`, `year == 2024`.
     - Cập nhật cấu trúc Docker & Repo (dòng 294–324): 14 container nền + `kafka-init`, Spark Worker `1536m` (`mem_limit: 2048m`), Streamlit chạy tại host (hoặc service riêng), bổ sung `data/03_cleaned/`, `scripts/ingest_to_hdfs.{sh,ps1}`, và ghi rõ kiến trúc Dual-Engine (PySpark trên Cluster + DuckDB xử lý cục bộ).
     - Đồng bộ tên bảng PostgreSQL (`p03_congestion_iqr_matrix`) và dải màu bản đồ Tab 2 (`< 15` / `15–25` / `>= 25 km/h`).
  3. **Đồng bộ `BaoCao_PhanTich_DuLieu_IT4931.tex`:**
     - Ghi chính xác kiểu vật lý PyArrow của `passenger_count` và `RatecodeID` là `int64` (giải thích Pandas đọc NULL ép sang `float64`).
     - Cập nhật điều kiện lọc chuẩn (dòng 317–318) thêm `60s <= dt <= 18000s`, `0.5 <= v <= 150 km/h`, `year = 2024`.
     - Bổ sung đặc tả **22 trường** payload JSON sau khi Kafka Producer làm giàu (`orig_trip_duration_sec`, `event_time`, `is_simulated_late`, `simulated_delay_seconds`) và ghi chú trường hợp GeoJSON `objectid` vs `location_id` (`56/57`, `103/104/105`).
- **Tiêu chí nghiệm thu (Verification):**
  - Biên dịch lại cả 2 tệp bằng `xelatex` không lỗi, không có cảnh báo `Overfull \hbox` mới, và các số tổng khớp 100% với `verify_local_dataset.py`.

---

### Commit #12: Tính lại Bảng Chương 4 & đồng bộ báo cáo thành phần `p01..p04.tex` + Hợp đồng bàn giao
- **Mức ưu tiên & Phụ trách:** `P2` — Cả 4 thành viên (`G13`)
- **Commit Message:**
  ```text
  docs(chapter-reports): recalculate Chapter 4 Manhattan table and sync p01-p04 LaTeX & handoff contracts
  ```
- **Các tệp thay đổi:**
  - `reports/p01_chapter1_and_section2_1.tex`, `src/01_ingestion_hdfs/HANDOFF_CONTRACT.md` *(chỉnh sửa)*
  - `reports/p02_section2_2_and_chapter3.tex`, `src/02_nosql_elasticsearch_etl/HANDOFF_CONTRACT_P02.md` *(chỉnh sửa)*
  - `reports/p03_chapter4_spark_analytics.tex`, `src/03_spark_batch_analytics/HANDOFF_CONTRACT_P03.md` *(chỉnh sửa)*
  - `reports/p04_chapter5_and_chapter6.tex`, `src/04_streaming_dashboard/HANDOFF_AND_DEMO_RUNBOOK_P04.md` *(chỉnh sửa)*
- **Nội dung công việc chi tiết:**
  1. `p01_chapter1_and_section2_1.tex` & `HANDOFF_CONTRACT.md`: sửa số container `11` $\rightarrow$ `14+1`, bỏ `snowfall`/sửa Weather thành 5 chỉ số thực (6 key JSON), sửa `0.1 <= dt <= 18000` $\rightarrow$ `60 <= dt <= 18000`, cập nhật công thức IQR `Q1 - 0.5*IQR` và tên bảng `p03_congestion_iqr_matrix`.
  2. `p02_section2_2_and_chapter3.tex` & `HANDOFF_CONTRACT_P02.md`: sửa kích thước thực `nypd_crashes_cleaned.parquet` (`27.53 MB` $\rightarrow$ `37.82 MB`), bỏ trường `snowfall`, bổ sung mô tả đầu ra sạch đủ 12 tháng (`39,038,857` dòng).
  3. `p03_chapter4_spark_analytics.tex` & `HANDOFF_CONTRACT_P03.md`:
     - Tính lại toàn bộ Bảng `tab:p03_hourly_stats` từ `p03_hourly_borough_profile.parquet` mới tái tạo (khớp từng khung giờ: `04-05h`, `07-09h`, `10-15h`, `16-19h`, `20-23h`, `00-03h`, tổng Manhattan `~34.90M`), bỏ dòng số ước lượng sai `10,245,600` & `30,847,421`; sửa Manhattan nội quận `84.6%` $\rightarrow$ `84.20%`; sửa tổng `39,038,857`.
     - Sửa snippet dòng 65 trong `HANDOFF_CONTRACT_P03.md` từ `F.hour(windowed_stream.window.start)` $\rightarrow$ `pickup_hour` (`F.hour("tpep_pickup_datetime")`) và bỏ nhắc tới tuyết.
  4. `p04_chapter5_and_chapter6.tex` & `HANDOFF_AND_DEMO_RUNBOOK_P04.md`: đồng bộ thang màu bản đồ (`< 15 / 15-25 / >= 25`), giải thích rõ mẫu số tỷ lệ đúng hạn (`9,031 / 9,500 = 95.06%` bản ghi hợp lệ vs `9,031 / 10,000 = 90.31%` tổng đầu vào), cập nhật số liệu latency đo thực từ Commit `#8` và `#10`.
- **Tiêu chí nghiệm thu (Verification):**
  - Mọi con số nêu trong `p01..p04.tex` và `HANDOFF_CONTRACT*.md` đối chiếu khớp 100% với các tệp `.json` / `.parquet` trong `reports/`.

---

### Commit #13: Sửa sai lệch số liệu, tên tệp và kịch bản trong `huong_dan_demo.md` & `HUONG_DAN_SU_DUNG_VA_CHAY_WEB.md`
- **Mức ưu tiên & Phụ trách:** `P2` — Trụ cột 1 & Trụ cột 4 (`G13`)
- **Commit Message:**
  ```text
  docs(demo-guides): fix incorrect counts, thresholds, and script names in huong_dan_demo & web user guide
  ```
- **Các tệp thay đổi:**
  - `huong_dan_demo.md` *(chỉnh sửa)*
  - `HUONG_DAN_SU_DUNG_VA_CHAY_WEB.md` *(chỉnh sửa)*
- **Nội dung công việc chi tiết:**
  1. Trong `huong_dan_demo.md`:
     - Sửa `39,036,498` $\rightarrow$ `39,038,857`; sửa lọc `> 120 km/h` $\rightarrow$ `[0.5, 150.0] km/h`.
     - Sửa `34 khối logic (102 khối vật lý)` $\rightarrow$ `37 khối logic (74 khối vật lý với Replication=2)`.
     - Sửa `"khôi phục thành công 100% toàn bộ 456,990 vụ"` $\rightarrow$ `"khôi phục thành công 456,990/668,540 vụ thiếu Borough (68.36%), hạ tỷ lệ thiếu từ 30.94% xuống 9.79%"`.
     - Sửa `test_hdfs_fault_tolerance.py` $\rightarrow$ `cluster_health_and_fault_test.py` và sửa `10 container` $\rightarrow$ `14 container chạy nền (+ kafka-init)`.
  2. Trong `HUONG_DAN_SU_DUNG_VA_CHAY_WEB.md`:
     - Sửa `spark_taxi_cleaning_etl.py` $\rightarrow$ `spark_taxi_etl.py` (dòng 242).
     - Sửa các số liệu cũ `22.75 -> 21.40 km/h`, `10 container`, dải màu `<20/20-35/>35` cho khớp với UI và kết quả mới nhất sau Commit `#9` và `#10`.
- **Tiêu chí nghiệm thu (Verification):**
  - Mọi lệnh CLI trích dẫn trong cả 2 file `.md` chạy trực tiếp từ terminal đều tồn tại tệp và không báo lỗi file not found.

---

### Commit #14: Cập nhật bộ Unit Test `test_pillar1..4_handoff.py` & Nghiệm thu End-to-End toàn cụm Docker
- **Mức ưu tiên & Phụ trách:** `P3` — Cả 4 thành viên (`G14`)
- **Commit Message:**
  ```text
  test(e2e-verification): update pillar1-4 handoff tests for unified metrics and validate full Docker E2E pipeline
  ```
- **Các tệp thay đổi:**
  - `src/01_ingestion_hdfs/test_pillar1_handoff.py` *(chỉnh sửa)*
  - `src/02_nosql_elasticsearch_etl/test_pillar2_handoff.py` *(chỉnh sửa)*
  - `src/03_spark_batch_analytics/test_pillar3_handoff.py` *(chỉnh sửa)*
  - `src/04_streaming_dashboard/test_pillar4_handoff.py` *(chỉnh sửa)*
- **Nội dung công việc chi tiết:**
  1. `test_pillar1_handoff.py`: cập nhật assertion `p03_congestion_iqr_matrix` (thay cho `zone_baseline_iqr`), kiểm tra `export_raw_csv.py` import `pyarrow` hợp lệ.
  2. `test_pillar2_handoff.py`: bổ sung assertion kiểm tra `p02_zone_summary_views["total_trips"].sum() == 39038857`, kiểm tra `p02_weather_ny_tz_2024.parquet` không còn cột `snowfall_cm`, kiểm tra không trùng `location_id` trong centroids.
  3. `test_pillar3_handoff.py`: bổ sung assertion `df_hourly["total_trips"].sum() == 39038857`, `df_od["trip_count"].sum() == 39038857`, kiểm tra tồn tại chỉ số H2 trong `p03_weather_traffic_crash_correlation.json`.
  4. `test_pillar4_handoff.py`: kiểm tra `bench["total_nypd_crashes_evaluated"] == 1915979`, kiểm tra tồn tại `p04_streaming_telemetry.json`, giữ `app.py --verify-headless` pass 100%.
  5. Thực thi nghiệm thu trực tiếp toàn cụm Docker theo Checklist Verification Gate ở Mục 4.
- **Tiêu chí nghiệm thu (Verification):**
  - `python -m unittest discover -s src -p "test_*.py"` $\rightarrow$ **100% OK**.
  - `python src/04_streaming_dashboard/app.py --verify-headless` $\rightarrow$ **exit code 0**.

---

## 4. BẢNG TỔNG HỢP LỘ TRÌNH THỰC THI NHANH & CHECKLIST NGHIỆM THU CUỐI

### 4.1. Bảng Tóm Tắt 14 Commits Tinh Chỉnh

| Thứ tự | Mức | Mã Commit | Trụ cột | Tệp tác động chính | Lệnh kiểm tra nghiệm thu nhanh |
| :---: | :---: | :--- | :---: | :--- | :--- |
| **#1** | P3 | `chore(git-hygiene)` | Nhóm | `.gitignore`, `README.md`, `HANDOFF_CONTRACT*`, `slides/`, `Handout*` | `git status -s` |
| **#2** | P1/P0 | `fix(p01-infra)` | TV 1 | `export_raw_csv.py`, `docker-compose.yml`, `scripts/submit_spark_batch.*` | `python src/01_ingestion_hdfs/export_raw_csv.py --dry-run` |
| **#3** | P1 | `fix(p02-schema)` | TV 2 | `mongodb_ingestor.py`, `spark_nypd_spatial_etl.py`, `spark_variety_correlation.py` | `python src/02_nosql_elasticsearch_etl/mongodb_ingestor.py --offline` |
| **#4** | P0/P1 | `feat(p02-pyspark-etl)` | TV 2 | `spark_taxi_etl.py`, `spark_nypd_spatial_etl.py` | `python src/02_nosql_elasticsearch_etl/spark_taxi_etl.py` |
| **#5** | P0 | `fix(p02-elastic-sync)` | TV 2 | `elasticsearch_index_manager.py`, `sync_to_elasticsearch.py` | `python src/02_nosql_elasticsearch_etl/sync_to_elasticsearch.py` |
| **#6** | P0/P1 | `feat(p03-pyspark-batch)` | TV 3 | `src/03_spark_batch_analytics/*.py` | `python src/03_spark_batch_analytics/spark_performance_and_serving_sync.py` |
| **#7** | P0/P1 | `feat(p04-streaming-kafka)` | TV 4 | `spark_streaming_pipeline.py`, `realtime_alert_detector_and_es_sink.py` | `python src/04_streaming_dashboard/spark_streaming_pipeline.py --mode cluster` |
| **#8** | P0/P1 | `fix(p04-lambda-serving)` | TV 4 | `src/04_streaming_dashboard/lambda_serving_layer.py` | `python src/04_streaming_dashboard/lambda_serving_layer.py` |
| **#9** | P0/P2 | `feat(p04-dashboard-live)` | TV 4 | `app.py`, `ui_components.py`, `dashboard_tabs_*.py` | `python src/04_streaming_dashboard/app.py --verify-headless` |
| **#10** | P2 | `perf(reports-regen)` | Nhóm | `plot_pillar4_charts.py`, `reports/p02..p04_*` | `python src/04_streaming_dashboard/plot_pillar4_charts.py --dpi 300` |
| **#11** | P2 | `docs(core-latex)` | Nhóm | `KeHoach_BTL_IT4931_Nhom (1).tex`, `BaoCao_PhanTich_DuLieu_IT4931.tex` | `xelatex BaoCao_PhanTich_DuLieu_IT4931.tex` |
| **#12** | P2 | `docs(chapter-reports)` | TV 1-4 | `reports/p01..p04_*.tex`, `HANDOFF_CONTRACT*.md` | Đối soát chéo số liệu với `reports/*.json` |
| **#13** | P2 | `docs(demo-guides)` | TV 1, 4 | `huong_dan_demo.md`, `HUONG_DAN_SU_DUNG_VA_CHAY_WEB.md` | Kiểm tra từng lệnh CLI trong hướng dẫn |
| **#14** | P3 | `test(e2e-verification)` | Nhóm | `src/*/test_pillar*_handoff.py` | `python -m unittest discover -s src -p "test_*.py"` |

### 4.2. Checklist Nghiệm Thu End-to-End Trên Cụm Docker (Trước Giờ Bảo Vệ)

```powershell
# 1. Khởi động toàn bộ cụm dịch vụ phân tán
.\scripts\run_cluster.ps1 -Profile full

# 2. Nạp HDFS (P01) & Chạy ETL / Đồng bộ MongoDB + Elasticsearch (P02)
.\scripts\ingest_to_hdfs.ps1
python src/02_nosql_elasticsearch_etl/mongodb_ingestor.py
python src/02_nosql_elasticsearch_etl/elasticsearch_index_manager.py --recreate
.\scripts\submit_spark_batch.ps1 -Script src/02_nosql_elasticsearch_etl/spark_taxi_etl.py --engine pyspark
python src/02_nosql_elasticsearch_etl/sync_to_elasticsearch.py

# 3. Chạy Spark Batch Analytics & Nạp PostgreSQL Serving DB (P03)
.\scripts\submit_spark_batch.ps1 -Script src/03_spark_batch_analytics/spark_iqr_congestion_detector.py --engine pyspark
python src/03_spark_batch_analytics/spark_performance_and_serving_sync.py

# 4. Bắn luồng Kafka (P01) & Chạy Spark Structured Streaming -> ES -> Lambda Serving (P04)
.\scripts\start_kafka_stream.ps1 -Rate 100 -Limit 2000
.\scripts\submit_spark_batch.ps1 -Script src/04_streaming_dashboard/spark_streaming_pipeline.py --mode cluster
python src/04_streaming_dashboard/lambda_serving_layer.py

# 5. Chạy toàn bộ Automated Tests & Khởi động Dashboard Live
python -m unittest discover -s src -p "test_*.py"
python src/04_streaming_dashboard/app.py --verify-headless
streamlit run src/04_streaming_dashboard/app.py
```
