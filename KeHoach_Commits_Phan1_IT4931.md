# KẾ HOẠCH CHI TIẾT CÁC COMMIT BỔ SUNG & HOÀN THIỆN MẢNG CHUYÊN MÔN 1 (TRỤ CỘT 1)
**Học phần:** IT4931 - Lưu Trữ Và Xử Lý Dữ Liệu Lớn (GVHD: TS. Vũ Tuyết Trinh)  
**Phân hệ:** Trụ cột 1 — Thiết kế Hạ tầng Cụm Docker Phân tán, Thu thập Đa nguồn, Hồ Dữ liệu HDFS & Phát luồng Kafka Giả lập Trễ Mạng  
**Người phụ trách:** Lưu Phúc Bảo (MSSV: 202416131 — Nhóm trưởng)  
**Nhánh phát triển:** `feature/p01-cluster-ingestion-hdfs`  
**Tài liệu tham chiếu gốc:** `KeHoach_BTL_IT4931_Nhom (1).tex` & `BaoCao_PhanTich_DuLieu_IT4931.tex`

---

## 1. ĐÁNH GIÁ HIỆN TRẠNG & KHOẢNG TRỐNG KỸ THUẬT (GAP ANALYSIS)

### 1.1. Những hạng mục đã có sẵn trong nhánh `feature/p01-cluster-ingestion-hdfs` (Baseline — 9 Commits)
Qua rà soát lịch sử Git (`f455d66..076a34c`) và mã nguồn thực tế trong kho lưu trữ `IT4931-Project-TrafficJam`, Trụ cột 1 đã hoàn thành bộ khung nền tảng gồm:
- **Hạ tầng Docker (`docker/docker-compose.yml`):** Đã định nghĩa 12 container dịch vụ trên mạng `bigdata-traffic-net` gồm Hadoop HDFS (`namenode`, `datanode1`, `datanode2`, `resourcemanager`, `nodemanager` với `dfs.blocksize=128MB`, `dfs.replication=2`), Apache Kafka (`zookeeper`, `kafka`, `kafka-init-topics`, `kafka-ui`), Apache Spark 3.5.0 (`spark-master`, `spark-worker-1`, `spark-worker-2`) và 3 hệ CSDL (`mongodb`, `elasticsearch`, `postgres`).
- **Kiểm định dữ liệu cục bộ (`src/01_ingestion_hdfs/verify_local_dataset.py`):** Đã kiểm tra 16 tệp trong `data/01_raw/` và 01 tệp trong `data/02_sample_stream/` (tổng 17 tệp, `43,350,066` bản ghi, `744.19 MB`).
- **Nạp lô HDFS (`src/01_ingestion_hdfs/hdfs_batch_ingestor.py`):** Đã hỗ trợ phân vùng 12 tệp Parquet theo tháng (`/bigdata/traffic/raw/taxi/year=2024/month=MM`) giải quyết bài toán *HDFS Small Files Problem* (gom gọn trong 12 khối 128MB thay vì 366 tệp theo ngày).
- **Kafka Producer (`src/01_ingestion_hdfs/kafka_trip_producer.py`):** Đã cài đặt cơ chế phát luồng từ `stream_sample_10k.json` vào topic `traffic-trip-events` (3 Partitions, `key=PULocationID`), dịch nhãn thời gian sang hiện tại nhưng bảo toàn `orig_trip_duration_sec` và tiêm `8%` sự kiện trễ ngẫu nhiên `2–12 phút`.
- **Benchmark, Fault-Tolerance & Handoff (`benchmark_hdfs_io.py`, `cluster_health_and_fault_test.py`, `test_pillar1_handoff.py`):** Đã có kịch bản đo kiểm CSV vs Parquet, kiểm thử tắt/bật `datanode2` qua JMX NameNode và kiểm thử tự động `unittest`.

### 1.2. Các khoảng trống kỹ thuật cần bổ sung & hiệu chỉnh theo `KeHoach_BTL_IT4931_Nhom (1).tex`
Đối chiếu khắt khe giữa mã nguồn hiện tại trong `IT4931-Project-TrafficJam` với bản Kế hoạch BTL và Báo cáo Phân tích Dữ liệu mới nhất đã được chuẩn hóa (loại bỏ hoàn toàn MLlib, đồng bộ 29 tệp `4.88 GB`, nạp song song CSV & Parquet lên HDFS, chuẩn hóa công thức vận tốc km/h và ngưỡng động $Q_1 - 1.5 \times \text{IQR}$), Trụ cột 1 còn **06 khoảng trống kỹ thuật (Gaps)** bắt buộc phải xử lý:

| Mã Gap | Hạng mục kỹ thuật | Hiện trạng trong Codebase (`IT4931-Project-TrafficJam`) | Tác động nếu không xử lý |
| :--- | :--- | :--- | :--- |
| **G1** | **Thẩm định đủ 29 tệp dữ liệu (`4.88 GB`) gồm cả 12 tệp Raw CSV** | `verify_local_dataset.py` và `test_pillar1_handoff.py` mới chỉ kiểm tra **17 tệp (`744.19 MB`)**, bỏ sót 12 tệp `data/01_raw/csv/yellow_tripdata_2024-[01..12].csv` (`4,237.11 MB` / `4.14 GB`, `41,169,720` dòng). | Lệch số liệu trực tiếp với Bảng 1 của `BaoCao_PhanTich_DuLieu_IT4931.tex` (tổng 29 tệp, `4,981.31 MB` / `4.88 GB`) và mục 2.1 của `KeHoach_BTL_IT4931_Nhom (1).tex`. |
| **G2** | **Nạp 12 tệp Raw CSV (`37 blocks`) lên HDFS `/bigdata/traffic/raw/benchmark_csv/`** | `get_dataset_manifest()` trong `hdfs_batch_ingestor.py` mới chỉ định nghĩa 16 tệp Parquet/JSON/GeoJSON (`16 blocks`), chưa hỗ trợ nạp 12 tệp Raw CSV (`4.14 GB`, `37 blocks 128MB`) lên HDFS. | Không tạo được 37 khối logic (`74` khối vật lý với `Replication=2`) của Raw CSV trên HDFS để đối chứng trực tiếp với 12 khối Parquet (`24` khối vật lý) trên giao diện NameNode UI (`:9870`). |
| **G3** | **Khởi động cụm Docker phân tầng (Phased Startup Profiles) chống tràn RAM** | `scripts/run_cluster.ps1` và `run_cluster.sh` luôn bật đồng thời cả 12 container (`docker compose up -d`), tiêu tốn $>11\text{ GB}$ RAM ngay lập tức. | Dễ gây treo máy hoặc lỗi `OOMKilled` (Exit Code 137) trên laptop 16GB RAM của các thành viên khi chỉ cần chạy riêng tầng HDFS/Batch hoặc tầng Streaming, vi phạm giải pháp giảm thiểu rủi ro tại Mục 8 `KeHoach_BTL_IT4931_Nhom (1).tex`. |
| **G4** | **Đo thực nghiệm thông lượng ghi (Write Throughput) thật & xuất biểu đồ Vector `.pdf`** | Trong `benchmark_hdfs_io.py` (dòng 194), thông lượng ghi `write_throughput_mb_s` đang được ước lượng giả định theo công thức tĩnh (`pq_size_mb / (query_time * 2.0)`) thay vì đo thực tế `pq.write_table()` vs `pcsv.write_csv()`. Đồng thời `plot_pillar1_charts.py` chỉ xuất ảnh `.png`, thiếu định dạng vector `.pdf` và bảng màu chuẩn học thuật HUST. | Kết quả đo thông lượng ghi thiếu tính khách quan thực nghiệm khi bảo vệ trước giảng viên; hình ảnh đưa vào báo cáo LaTeX bị vỡ hạt khi phóng to do thiếu file `.pdf` vector. |
| **G5** | **Đồng bộ Hợp đồng Bàn giao (`HANDOFF_CONTRACT.md`) & loại bỏ tàn dư MLlib / sai lệch nhân sự** | `HANDOFF_CONTRACT.md` và `README.md` vẫn ghi Trụ cột 3 là *"Phạm Quốc Huy — Dự báo MLlib (K-Means & GBT)"* thay vì *"Đặng Trung Hiếu (MSSV: 20235332) — Động cơ Spark Batch & Thuật toán IQR"*; công thức tốc độ tại dòng 142 vẫn tính theo `mph` (thiếu hệ số `1.60934` đổi sang `km/h`) và thiếu quy tắc khớp theo `hour_of_day` (`0..23`) với bảng `zone_baseline_iqr`. | Vi phạm nghiêm trọng định hướng của TS. Vũ Tuyết Trinh (*"Không chạy sang học máy!"*), gây lệch giao thức kết nối dữ liệu giữa Trụ cột 1, Trụ cột 3 (Đặng Trung Hiếu) và Trụ cột 4 (Bùi Anh Minh). |
| **G6** | **Cập nhật Báo cáo LaTeX Chương 1 & Mục 2.1 (`p01_chapter1_and_section2_1.tex`)** | Bảng 1 trong `reports/p01_chapter1_and_section2_1.tex` mới liệt kê 17 tệp (`740.20 MB`), chưa có dòng 12 tệp Raw CSV (`4.14 GB`, `37 blocks`) để đạt tổng 29 tệp (`4.88 GB`), và đang nhúng ảnh `.png` thay vì `.pdf`. | Nội dung báo cáo LaTeX của Trụ cột 1 không đồng bộ 100% với `BaoCao_PhanTich_DuLieu_IT4931.tex` và `KeHoach_BTL_IT4931_Nhom (1).tex`. |

---

## 2. LỘ TRÌNH 06 COMMIT NGUYÊN TỬ BỔ SUNG (ATOMIC COMMITS PLAN)

Để lịch sử Git trên nhánh `feature/p01-cluster-ingestion-hdfs` tiếp nối mạch lạc sau 9 commit hiện có (`076a34c`), toàn bộ công việc hoàn thiện Trụ cột 1 được chia thành **06 commit nguyên tử (Commits #10 – #15)** theo chuẩn *Conventional Commits*:

```text
[Commit #10] feat(p01-audit): expand dataset integrity audit to all 29 files (4.88 GB) including 12 raw CSV benchmark files
     │
     ▼
[Commit #11] feat(p01-hdfs): support ingesting 12 raw CSV benchmark files (37 blocks) to HDFS /bigdata/traffic/raw/benchmark_csv
     │
     ▼
[Commit #12] feat(p01-docker): add phased startup profiles (storage/batch/streaming/full) to cluster scripts for 16GB RAM safety
     │
     ▼
[Commit #13] perf(p01-benchmark): measure real sequential write throughput and export publication-grade vector PDF charts
     │
     ▼
[Commit #14] docs(p01-contract): align handoff contract with km/h velocity, dynamic IQR baseline, and updated Pillar 3 ownership
     │
     ▼
[Commit #15] test(p01-handoff): update automated verification suite for 29-file inventory and sync LaTeX report chapter 1 & 2.1
```

---

## 3. ĐẶC TẢ CHI TIẾT TỪNG COMMIT

### Commit #10: Mở rộng công cụ kiểm định toàn vẹn lên đầy đủ 29 tệp dữ liệu (`4.88 GB`)
- **Commit Message:**
  ```text
  feat(p01-audit): expand dataset integrity audit to all 29 files (4.88 GB) including 12 raw CSV benchmark files
  ```
- **Các tệp thay đổi:**
  - `src/01_ingestion_hdfs/verify_local_dataset.py` *(chỉnh sửa)*
- **Nội dung công việc chi tiết:**
  1. Bổ sung hàm `verify_taxi_csv_file(file_path, month)` vào `verify_local_dataset.py` để kiểm định toàn bộ 12 tệp văn bản thuần tại `data/01_raw/csv/yellow_tripdata_2024-[01..12].csv`:
     - Kiểm tra sự tồn tại và dung lượng từng tệp (tổng `4,237.11 MB` / `4.14 GB`).
     - Kiểm tra dòng tiêu đề (Header) khớp 19 cột chuẩn `TAXI_EXPECTED_COLUMNS` và đối chiếu số dòng dữ liệu từng tháng khớp tuyệt đối với `MONTHLY_EXPECTED_ROWS` (tổng `41,169,720` dòng dữ liệu + 12 dòng tiêu đề).
  2. Nâng cấp quy trình `run_full_audit()` từ 4 phần (17 tệp) lên **5 phần (29 tệp)**:
     - `[PHẦN 1/5]` 12 tệp Yellow Taxi Parquet (`660.90 MB`, `41,169,720` dòng, `12 blocks` HDFS).
     - `[PHẦN 2/5]` 12 tệp Yellow Taxi Raw CSV (`4,237.11 MB` / `4.14 GB`, `41,169,720` dòng, `37 blocks` HDFS).
     - `[PHẦN 3/5]` 01 tệp NYPD Crash Data Parquet (`74.84 MB`, `2,161,034` dòng, `1 block` HDFS).
     - `[PHẦN 4/5]` 01 tệp Stream Sample NDJSON (`3.97 MB`, `10,000` sự kiện Giao thừa).
     - `[PHẦN 5/5]` 03 tệp Không gian, Danh mục & Khí tượng (`taxi_zones.geojson`, `taxi_zone_lookup.csv`, `nyc_weather_2024_full.json`).
  3. Bổ sung cờ `--fast-csv-check` (tùy chọn kiểm tra nhanh kích thước byte + header cho CSV để chạy trong `< 2 giây` khi tích hợp vào unit test, bên cạnh chế độ đếm dòng đầy đủ).
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy lệnh `python src/01_ingestion_hdfs/verify_local_dataset.py` trả về mã thoát `0` với thông báo `[PASS] 29/29 files verified (84,519,786 total rows across 29 files | 4,981.31 MB / ~4.88 GB)`.

---

### Commit #11: Bổ sung pipeline nạp 12 tệp Raw CSV (`37 blocks`) lên HDFS phục vụ đối chứng
- **Commit Message:**
  ```text
  feat(p01-hdfs): support ingesting 12 raw CSV benchmark files (37 blocks) to HDFS /bigdata/traffic/raw/benchmark_csv
  ```
- **Các tệp thay đổi:**
  - `src/01_ingestion_hdfs/hdfs_batch_ingestor.py` *(chỉnh sửa)*
  - `scripts/ingest_to_hdfs.ps1` *(chỉnh sửa)*
  - `scripts/ingest_to_hdfs.sh` *(chỉnh sửa)*
- **Nội dung công việc chi tiết:**
  1. Cập nhật `get_dataset_manifest(raw_dir, include_benchmark_csv=True)` trong `src/01_ingestion_hdfs/hdfs_batch_ingestor.py`:
     - Bổ sung nhóm phân vùng thứ 5: `csv/yellow_tripdata_2024-[01..12].csv` ánh xạ lên đường dẫn HDFS chuẩn `/bigdata/traffic/raw/benchmark_csv/year=2024/month=MM/yellow_tripdata_2024-MM.csv` theo đúng đặc tả tại Mục 2.1 của `BaoCao_PhanTich_DuLieu_IT4931.tex` và Mục 3.1.2 của `KeHoach_BTL_IT4931_Nhom (1).tex`.
     - Bổ sung tham số dòng lệnh `--include-benchmark-csv` (mặc định bật khi chạy đầy đủ) và `--skip-benchmark-csv` (khi chỉ cần nạp nhanh 16 tệp Parquet/JSON `740.20 MB`).
  2. Cập nhật bảng phân tích khối HDFS trong `run_dry_run_analysis()`:
     - Hiển thị rõ sự tương phản trên HDFS (Block Size `128 MB`, `Replication = 2`):
       - **12 tệp Parquet Snappy (`660.90 MB`):** `12` khối logic (`24` khối vật lý).
       - **04 tệp Phụ trợ NYPD/GeoJSON/Lookup/Weather (`79.30 MB`):** `4` khối logic (`8` khối vật lý).
       - **12 tệp Raw CSV Benchmark (`4,237.11 MB` / `4.14 GB`):** `37` khối logic (`74` khối vật lý — từ 3 đến 4 khối 128MB mỗi tệp tháng).
       - **Tổng toàn bộ Hồ dữ liệu HDFS (28 tệp tĩnh):** `53` khối logic (`106` khối vật lý khi `Replication = 2`).
  3. Cập nhật `scripts/ingest_to_hdfs.ps1` và `scripts/ingest_to_hdfs.sh` để kiểm tra `hdfs dfs -du -h /bigdata/traffic/raw/benchmark_csv/year=2024` song song với `/bigdata/traffic/raw/taxi/year=2024`.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/01_ingestion_hdfs/hdfs_batch_ingestor.py --mode dry-run` hiển thị đầy đủ 28 tệp nạp HDFS (`4,977.31 MB`, `53` logical blocks / `106` physical blocks).

---

### Commit #12: Thiết lập chế độ khởi động cụm Docker phân tầng (Phased Startup Profiles) bảo vệ RAM 16GB
- **Commit Message:**
  ```text
  feat(p01-docker): add phased startup profiles (storage/batch/streaming/full) to cluster scripts for 16GB RAM safety
  ```
- **Các tệp thay đổi:**
  - `scripts/run_cluster.ps1` *(chỉnh sửa)*
  - `scripts/run_cluster.sh` *(chỉnh sửa)*
  - `docker/docker-compose.yml` *(chỉnh sửa)*
- **Nội dung công việc chi tiết:**
  1. Hiện thực hóa giải pháp quản trị rủi ro tràn RAM tại Mục 8 của `KeHoach_BTL_IT4931_Nhom (1).tex` bằng cách bổ sung tham số `-Profile` (PowerShell) / `--profile` (Bash) cho `run_cluster.ps1` và `run_cluster.sh` với 4 chế độ vận hành linh hoạt:
     - `storage` (Tầng Hồ dữ liệu HDFS — `~2.5 GB RAM`): Chỉ bật `namenode`, `datanode1`, `datanode2` phục vụ nạp dữ liệu HDFS, đo kiểm I/O và kiểm thử chịu lỗi DataNode.
     - `batch` (Tầng Xử lý Lô & NoSQL — `~6.5 GB RAM`): Bật HDFS + `spark-master`, `spark-worker-1`, `spark-worker-2` + `mongodb`, `elasticsearch`, `postgres` phục vụ Trụ cột 2 và Trụ cột 3.
     - `streaming` (Tầng Luồng Thời gian thực & Dashboard — `~5.0 GB RAM`): Bật `zookeeper`, `kafka`, `kafka-init-topics`, `kafka-ui`, `spark-master`, `spark-worker-1`, `postgres`, `elasticsearch` phục vụ Trụ cột 4.
     - `full` (Mặc định khi máy đủ RAM): Khởi động toàn bộ 12 container theo thứ tự ưu tiên có kiểm tra `healthcheck` giữa các tầng để tránh nghẽn CPU/Disk lúc boot.
  2. Bổ sung cấu hình giới hạn bộ nhớ an toàn (`mem_limit` / `JVM Heap flags`) và `healthcheck` cho `namenode` trong `docker/docker-compose.yml`.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `docker compose -f docker/docker-compose.yml config` trả về exit code `0`.
  - Kiểm tra `.\scripts\run_cluster.ps1 -Help` hiển thị rõ hướng dẫn 4 chế độ `storage`, `batch`, `streaming`, `full`.

---

### Commit #13: Đo thực nghiệm thông lượng ghi tuần tự (Write Throughput) thật & xuất biểu đồ Vector `.pdf` chuẩn học thuật
- **Commit Message:**
  ```text
  perf(p01-benchmark): measure real sequential write throughput and export publication-grade vector PDF charts
  ```
- **Các tệp thay đổi:**
  - `src/01_ingestion_hdfs/benchmark_hdfs_io.py` *(chỉnh sửa)*
  - `src/01_ingestion_hdfs/plot_pillar1_charts.py` *(chỉnh sửa)*
  - `reports/p01_benchmark_results.json` *(cập nhật)*
  - `reports/p01_storage_and_blocks_comparison.pdf` & `.png` *(tạo mới / cập nhật)*
  - `reports/p01_io_throughput_benchmark.pdf` & `.png` *(tạo mới / cập nhật)*
  - `reports/p01_datanode_block_distribution.pdf` & `.png` *(tạo mới / cập nhật)*
- **Nội dung công việc chi tiết:**
  1. Trong `src/01_ingestion_hdfs/benchmark_hdfs_io.py`:
     - Thay thế phép ước lượng tĩnh tại dòng 194 bằng **Bài test #4 thực nghiệm thật (Sequential Write Throughput Benchmark)**: đo thời gian thực tế ghi bảng PyArrow (`pq.write_table(..., compression='SNAPPY')` so với `pcsv.write_csv(...)`) ra tệp tạm rồi xóa sạch sau khi đo, tính chính xác thông lượng ghi `MB/s` và thời gian ghi `write_time_sec`.
     - Bổ sung thông tin tổng hợp toàn bộ 28 tệp trên HDFS (`53` logical blocks = `12` Parquet + `37` CSV + `4` Aux) vào `reports/p01_benchmark_results.json`.
  2. Trong `src/01_ingestion_hdfs/plot_pillar1_charts.py`:
     - Áp dụng bảng màu học thuật chuẩn Bách Khoa (Navy Blue `#102C57`, Crimson Red `#B42828`, Slate Teal `#2B7A78`, Amber Gold `#D97706`), bỏ viền khung thừa (`top`/`right` spines), hiển thị nhãn số liệu sắc nét.
     - Xuất đồng thời cả **2 định dạng `.pdf` (vector độ phân giải vô cực cho LaTeX)** và **`.png` (300 DPI cho README/Slide)** cho cả 3 biểu đồ:
       1. `p01_storage_and_blocks_comparison.{pdf,png}`: Đối sánh dung lượng (`4,237.11 MB` vs `660.90 MB`) & số khối HDFS (`37 blocks` vs `12 blocks`).
       2. `p01_io_throughput_benchmark.{pdf,png}`: Đối sánh thời gian đọc Full Scan, Projection/Predicate Pushdown và thời gian/thông lượng Ghi tuần tự thực tế.
       3. `p01_datanode_block_distribution.{pdf,png}`: Phân bổ khối vật lý cân bằng 50%–50% giữa `datanode1` và `datanode2` cùng cơ chế Failover khi tắt `datanode2`.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/01_ingestion_hdfs/benchmark_hdfs_io.py` và `python src/01_ingestion_hdfs/plot_pillar1_charts.py` sinh đầy đủ 6 tệp đồ thị (3 `.pdf` + 3 `.png`) và cập nhật `reports/p01_benchmark_results.json`.

---

### Commit #14: Chuẩn hóa Hợp đồng Bàn giao (`HANDOFF_CONTRACT.md`) và `README.md` theo kiến trúc phi học máy & ngưỡng động IQR
- **Commit Message:**
  ```text
  docs(p01-contract): align handoff contract with km/h velocity, dynamic IQR baseline, and updated Pillar 3 ownership
  ```
- **Các tệp thay đổi:**
  - `src/01_ingestion_hdfs/HANDOFF_CONTRACT.md` *(chỉnh sửa)*
  - `README.md` *(chỉnh sửa)*
- **Nội dung công việc chi tiết:**
  1. Cập nhật `src/01_ingestion_hdfs/HANDOFF_CONTRACT.md`:
     - **Nhân sự & Phân công Trụ cột 3:** Đổi từ *"Phạm Quốc Huy — Dự báo MLlib"* sang **"Đặng Trung Hiếu (MSSV: 20235332) — Động cơ Xử lý Lô Apache Spark, Xu hướng Giờ cao điểm, Tương quan Đa nguồn & Thuật toán Thống kê IQR Phát hiện Kẹt xe"**; loại bỏ hoàn toàn mọi đề cập tới `Spark MLlib`, `K-Means`, `GBT Regression`.
     - **Bổ sung URI HDFS thứ 5:** `/bigdata/traffic/raw/benchmark_csv/year=2024/month=MM/yellow_tripdata_2024-MM.csv` (`4.14 GB`, `37 blocks 128MB`) phục vụ bài toán Benchmark thực nghiệm.
     - **Chuẩn hóa công thức vận tốc (`km/h`) & Giao thức kết nối Trụ cột 3 $\leftrightarrow$ Trụ cột 4:**
       $$\text{avg\_speed\_kmh} = \frac{\text{trip\_distance} \times 1.60934}{\text{orig\_trip\_duration\_sec} / 3600.0}$$
     - **Quy tắc đối chiếu Ngưỡng Lịch sử Động (`zone_baseline_iqr`):** Ghi rõ Trụ cột 4 trích xuất giờ trong ngày từ thời điểm gốc của chuyến xe (`hour_of_day = hour(tpep_pickup_datetime)` $\in [0..23]$) để Broadcast Join với bảng `zone_baseline_iqr(location_id, hour_of_day, q1_speed_kmh, iqr_speed_kmh, congestion_threshold_kmh)` do Trụ cột 3 kết xuất sang PostgreSQL, đảm bảo dữ liệu phát lại đêm Giao thừa vẫn khớp 100% khung giờ lịch sử.
     - **Quy tắc Tọa độ Tâm Đa giác (Polygon Centroid Lookup):** Ghi rõ Trụ cột 2 và Trụ cột 4 trích xuất tọa độ tâm hình học thực tế `(centroid_lat, centroid_lon)` của 263 vùng từ `taxi_zones.geojson` (tuyệt đối không sinh tọa độ ngẫu nhiên).
  2. Đồng bộ sơ đồ kiến trúc ASCII và danh sách thành viên trong `README.md` (cập nhật Đặng Trung Hiếu ở Trụ cột 3, thay MLlib bằng thống kê phân vị IQR & tương quan Pearson/Spearman, cập nhật kiểm định 29 tệp `4.88 GB`).
- **Tiêu chí nghiệm thu (Verification):**
  - Kiểm tra `grep -i "MLlib\|Quốc Huy"` trong `HANDOFF_CONTRACT.md` và `README.md` trả về `0` kết quả; các công thức toán học và URI khớp 100% với `KeHoach_BTL_IT4931_Nhom (1).tex`.

---

### Commit #15: Nâng cấp bộ kiểm thử tự động `test_pillar1_handoff.py` & đồng bộ Báo cáo LaTeX Chương 1 + Mục 2.1
- **Commit Message:**
  ```text
  test(p01-handoff): update automated verification suite for 29-file inventory and sync LaTeX report chapter 1 & 2.1
  ```
- **Các tệp thay đổi:**
  - `src/01_ingestion_hdfs/test_pillar1_handoff.py` *(chỉnh sửa)*
  - `reports/p01_chapter1_and_section2_1.tex` *(chỉnh sửa)*
- **Nội dung công việc chi tiết:**
  1. Nâng cấp `src/01_ingestion_hdfs/test_pillar1_handoff.py` (6 bài test `unittest` tự động):
     - `test_01_local_dataset_integrity`: Kiểm định đủ **29 tệp dữ liệu (`4,981.31 MB` / `4.88 GB`)** gồm 12 tệp Parquet, 12 tệp Raw CSV, NYPD Crash, GeoJSON, Lookup CSV, Weather JSON và Stream Sample 10k.
     - `test_02_hdfs_monthly_partitioning_and_small_files_solution`: Xác minh manifest trả về đủ **28 tệp tĩnh nạp HDFS (`53` logical blocks = `12` Parquet + `37` CSV + `4` Aux; `106` physical blocks với `Replication=2`)**.
     - `test_03_kafka_producer_late_data_and_duration_preservation`: Kiểm chứng `orig_trip_duration_sec > 0`, xác suất trễ mạng 4G và khả năng quy đổi sang vận tốc `km/h` (`* 1.60934`).
     - `test_04_benchmark_and_charts_artifacts`: Kiểm chứng sự tồn tại và hợp lệ của `p01_benchmark_results.json` cùng cả **6 tệp biểu đồ (3 `.pdf` vector + 3 `.png` 300 DPI)**.
     - `test_05_fault_tolerance_simulation_module`: Kiểm thử module mô phỏng chịu lỗi NameNode JMX & Failover `datanode2`.
     - `test_06_handoff_contract_and_latex_report_existence`: Kiểm chứng `HANDOFF_CONTRACT.md` không còn từ khóa `MLlib`, có đầy đủ quy tắc `1.60934` (`km/h`) và `zone_baseline_iqr`.
  2. Cập nhật `reports/p01_chapter1_and_section2_1.tex`:
     - Mở rộng Bảng 1 (`tab:dataset_summary`) lên **29 tệp (`4,981.31 MB` / `4.88 GB`)**, bổ sung dòng `Yellow Taxi 2024 (12 tệp CSV đối chứng) | CSV | 4,237.11 MB | 41,169,720 | 19`.
     - Chuyển các lệnh `\includegraphics` sang sử dụng tệp vector `.pdf` (`p01_storage_and_blocks_comparison.pdf`, `p01_io_throughput_benchmark.pdf`, `p01_datanode_block_distribution.pdf`) và cập nhật số liệu thực nghiệm mới nhất từ `p01_benchmark_results.json`.
- **Tiêu chí nghiệm thu (Verification):**
  - Chạy `python src/01_ingestion_hdfs/test_pillar1_handoff.py` đạt `Ran 6 tests ... OK (100% PASS)`.

---

## 4. BẢNG TỔNG HỢP LỘ TRÌNH THỰC THI NHANH

| Thứ tự | Mã Commit | Tệp tác động chính | Lệnh kiểm tra nghiệm thu nhanh |
| :---: | :--- | :--- | :--- |
| **#10** | `feat(p01-audit)` | `src/01_ingestion_hdfs/verify_local_dataset.py` | `python src/01_ingestion_hdfs/verify_local_dataset.py --fast-csv-check` |
| **#11** | `feat(p01-hdfs)` | `src/01_ingestion_hdfs/hdfs_batch_ingestor.py`, `scripts/ingest_to_hdfs.*` | `python src/01_ingestion_hdfs/hdfs_batch_ingestor.py --mode dry-run` |
| **#12** | `feat(p01-docker)` | `scripts/run_cluster.ps1`, `scripts/run_cluster.sh`, `docker/docker-compose.yml` | `docker compose -f docker/docker-compose.yml config` |
| **#13** | `perf(p01-benchmark)` | `src/01_ingestion_hdfs/benchmark_hdfs_io.py`, `plot_pillar1_charts.py`, `reports/*.pdf` | `python src/01_ingestion_hdfs/benchmark_hdfs_io.py && python src/01_ingestion_hdfs/plot_pillar1_charts.py` |
| **#14** | `docs(p01-contract)` | `src/01_ingestion_hdfs/HANDOFF_CONTRACT.md`, `README.md` | `python -c "assert 'MLlib' not in open('README.md', encoding='utf-8').read()"` |
| **#15** | `test(p01-handoff)` | `src/01_ingestion_hdfs/test_pillar1_handoff.py`, `reports/p01_chapter1_and_section2_1.tex` | `python src/01_ingestion_hdfs/test_pillar1_handoff.py` |
