# Apache Kafka Streaming Backbone — Thu thập, Lưu trữ & Xử lý Luồng Thời gian Thực

> Module bổ sung cho đề tài *Hệ Thống Dữ Liệu Lớn Giám Sát Lưu Lượng & Phát Hiện Điểm Nóng Ùn Tắc Giao Thông Đô Thị Theo Thời Gian Thực* (IT4931).
> Thư mục: `src/05_kafka_streaming_backbone/` · Overlay hạ tầng: `docker/docker-compose.kafka-ha.yml`

---

## 1. Bổ sung này giải quyết vấn đề gì?

Trước khi có module này, Kafka trong dự án mới chỉ có các phần sau:

| Hạng mục | Trước | Sau khi bổ sung |
| :--- | :--- | :--- |
| Cụm broker | 1 broker, RF = 1 (mất broker là mất dữ liệu) | **3 broker**, RF = 3, `min.insync.replicas = 2` |
| Topic | 1 topic `traffic-trip-events` (thực tế bị *auto-create* với 1 partition do lỗi `kafka-init`) | **4 topic** được tạo tường minh với cấu hình lưu trữ riêng |
| Producer | `kafka-python`, gửi tuần tự, `sleep(1/rate)` mỗi bản ghi, không nén | **librdkafka**, gom lô + nén lz4 + idempotent, đa tiến trình, đọc được 41 triệu dòng Parquet |
| Tiêu thụ / xử lý | **Chưa có consumer thật**: `spark_streaming_pipeline.py --mode cluster` chỉ là tham số, luôn chạy replay bằng DuckDB | **Spark Structured Streaming đọc thẳng Kafka**, watermark 10', cửa sổ trượt 5'/1', join ngưỡng IQR, ghi kết quả ngược lại Kafka |
| Phân phối kết quả | Ghi file Parquet/JSON rồi đồng bộ ES theo lô | Consumer group đồng bộ ES **liên tục**, commit offset sau khi ghi thành công |
| Giám sát | Không | Đo lag consumer group, thông lượng từng topic, tiến độ micro-batch, benchmark |

Module mới **không sửa** code của 4 trụ cột: producer cũ, replay engine của Trụ cột 4 và dashboard vẫn chạy như trước. Payload Kafka giữ **đúng schema** trong `src/01_ingestion_hdfs/HANDOFF_CONTRACT.md` mục 3.2 (producer mới gọi lại chính hàm `enrich_event_with_simulated_delay` của Trụ cột 1).

---

## 2. Kiến trúc tổng thể

```text
                    ┌──────────────────────── CỤM KAFKA 3 BROKER (ZooKeeper) ─────────────────────────┐
 [NGUỒN]            │                                                                                │
 stream_sample_10k ─┐│  traffic-trip-events        6 partitions · RF3 · lưu 48h · key = PULocationID  │
 41M dòng Parquet ──┼┼─►  ▲ (lz4, idempotent, acks=all)                                               │
 synthetic ─────────┘│   │                                                                            │
 high_throughput_    │   │    traffic-trip-events-dlq    1 partition · RF3 · lưu 7 ngày ◄──────┐      │
 producer.py (N proc)│   │                                                                     │      │
                    │   │    traffic-zone-metrics       3 partitions · RF3 · COMPACT ◄──┐      │      │
                    │   │    traffic-congestion-alerts  3 partitions · RF3 · 7 ngày ◄─┐ │      │      │
                    └───┼──────────────────────────────────────────────────────────┼─┼──────┼──────┘
                        │ readStream (maxOffsetsPerTrigger)                         │ │      │
                        ▼                                                           │ │      │
        ┌──────── spark_kafka_streaming_job.py (Spark Structured Streaming) ───────┼─┼──────┼───┐
        │ Query 1: from_json ─► lọc TLC ─► v = d·1.60934/(Δt/3600)                 │ │      │   │
        │          ─► withWatermark(10') ─► window(5', 1') × vùng × giờ đón        │ │      │   │
        │          ─► foreachBatch: Broadcast Join IQR (Trụ cột 3) ─► phân loại ───┘─┘      │   │
        │ Query 2: bản ghi hỏng schema ─────────────────────────────────────────────────────┘   │
        │ Offset + state lưu ở checkpoint (HDFS)                                              │
        └───────────────────────────────────────────────────────────────────────────────────────┘
                        │ consumer group traffic-alert-es-sink (alert_sink_consumer.py, 1..3 instance)
                        ▼
        Elasticsearch `traffic_realtime_alerts` (_id = alert_id)  +  reports/p05_kafka_live_alerts_snapshot.json
                        ▼
                Streamlit Dashboard (Trụ cột 4)
```

Kafka đóng vai trò **xương sống trung gian** (*central log*) giữa các tầng:

* **Thu thập:** mọi nguồn đẩy vào một topic duy nhất, không cần biết ai sẽ đọc.
* **Lưu trữ:** dữ liệu nằm trên đĩa của 3 broker, nhân bản 3 lần, giữ 48 giờ. Nhờ vậy có thể **đọc lại (replay)** khi Spark sập hoặc khi đổi thuật toán.
* **Xử lý:** Spark và các consumer đọc **độc lập** với tốc độ của riêng mình. Producer nhanh hơn consumer chỉ làm tăng *lag*, không làm mất dữ liệu.

---

## 3. Cơ chế hoạt động chi tiết

### 3.1. Topic, partition và khóa (key): song song hóa mà vẫn giữ thứ tự

Một topic được chia thành nhiều **partition**. Mỗi partition là một tệp log chỉ-ghi-nối-đuôi (*append-only*), các bản ghi được đánh số **offset** tăng dần. Partition là đơn vị song song của Kafka:

* Producer ghi vào nhiều partition cùng lúc, và mỗi partition có leader nằm trên một broker khác nhau. Tải ghi vì thế được chia đều cho cả 3 broker.
* Trong một consumer group, mỗi partition được gán cho **đúng 1** consumer. Do đó 6 partition cho phép tối đa 6 tiến trình đọc song song.

**Chọn khóa `key = PULocationID`.** Kafka băm khóa bằng thuật toán `murmur2` để chọn partition (`kafka_config.kafka_partition_for_key`):

```text
partition = (murmur2(key) & 0x7fffffff) mod số_partition
```

* Mọi chuyến đi của **cùng một vùng** luôn rơi vào **cùng một partition**, nên thứ tự sự kiện trong từng vùng được bảo toàn.
* 263 vùng được rải trên cả 6 partition. Test `test_all_zones_spread_over_partitions` kiểm tra điều này.
* librdkafka mặc định dùng CRC32. Module đặt `partitioner = murmur2_random` để ánh xạ khóa giống hệt Java client, Spark và `kafka-python` (producer cũ). Hàm murmur2 bằng Python được kiểm chứng bằng **vector test chính thức của Apache Kafka**.

> **Hot key (khóa nóng):** đêm Giao thừa, các vùng Midtown/Times Square có lưu lượng vượt trội. Khi chạy dry-run với dữ liệu giả lập, partition chứa các vùng này nhận khoảng 28% bản ghi thay vì khoảng 17% nếu chia đều. Đây là đánh đổi có chủ đích để giữ thứ tự theo vùng. Nếu cần cân bằng hơn, có thể tăng số partition hoặc dùng khóa ghép `vùng + tài xế`.

### 3.2. Lưu trữ bền vững: nhân bản, ISR và `acks=all`

Mỗi partition có **3 bản sao** (*replica*) đặt trên 3 broker. Trong đó một bản là **leader**, nhận mọi lệnh đọc và ghi; hai bản còn lại là **follower**, liên tục kéo dữ liệu từ leader. Các replica theo kịp leader tạo thành tập **ISR** (*In-Sync Replicas*).

```text
          Producer ── acks=all ──► Leader (broker 1) ──► Follower (broker 2) ✓
                                                    └──► Follower (broker 3) ✓
          Broker chỉ trả ACK khi số replica trong ISR đã ghi ≥ min.insync.replicas = 2
```

| Tình huống | Ghi (`acks=all`) | Đọc | Dữ liệu đã xác nhận |
| :--- | :---: | :---: | :--- |
| 3/3 broker sống | ✅ | ✅ | An toàn |
| **1 broker chết** | ✅ (ISR còn 2 ≥ 2) | ✅ (follower tự lên làm leader) | **Không mất** |
| 2 broker chết | ❌ `NotEnoughReplicas` (từ chối thay vì ghi không an toàn) | ✅ nếu leader còn sống | Không mất |

* `unclean.leader.election.enable = false`: không cho phép replica bị tụt lại phía sau lên làm leader, vì như vậy sẽ âm thầm mất các bản ghi mà nó chưa kịp nhận.
* **Thời gian lưu (retention)** khác nhau theo vai trò. Topic thô giữ 48h, đủ để replay sau sự cố. Topic cảnh báo và DLQ giữ 7 ngày phục vụ tra cứu. Dữ liệu cũ bị xóa theo từng *segment* 256 MB, không xóa từng bản ghi, nên việc dọn dẹp gần như không tốn chi phí.
* **Ước tính dung lượng:** payload JSON trung bình khoảng 539 B (đo bằng dry-run). Đẩy cả 41.17M chuyến đi năm 2024 sẽ tạo khoảng 22 GB dữ liệu trước khi nén, nhân 3 bản sao là khoảng 66 GB đĩa trên toàn cụm. Nén lz4 theo lô giảm đáng kể con số này vì JSON lặp lại tên trường rất nhiều. Muốn biết tỷ lệ nén thật, hãy xem kích thước log trong Kafka UI sau khi chạy.

**Log compaction cho `traffic-zone-metrics`.** Topic này đặt `cleanup.policy = compact,delete`. Kafka chỉ giữ **bản ghi mới nhất cho mỗi khóa** (`location_id`) và vẫn xóa dữ liệu cũ hơn 24h. Kết quả là topic hoạt động như một *bảng trạng thái* của 263 vùng: một consumer mới chỉ cần đọc từ đầu topic là có ngay trạng thái hiện tại của mọi vùng, không phải xử lý lại toàn bộ lịch sử.

### 3.3. Thông lượng cao phía producer

`high_throughput_producer.py` dùng **librdkafka** (thư viện C, qua `confluent-kafka`). Mỗi bản ghi đi qua các bước sau:

```text
produce() ──► hàng đợi trong RAM ──► gom thành batch theo partition ──► nén lz4 ──► gửi TCP
   (không chặn)        │                 (linger.ms=20, batch.size=256KB)         (≤5 request song song/broker)
                       └── đầy? BufferError ──► poll() chờ broker ACK bớt ──► thử lại   (backpressure)
```

| Kỹ thuật | Cấu hình (`PRODUCER_PROFILES["throughput"]`) | Tác dụng |
| :--- | :--- | :--- |
| **Gửi bất đồng bộ** | callback `on_delivery` | `produce()` trả về ngay. Kết quả gửi được báo về qua callback khi gọi `poll()` |
| **Gom lô (batching)** | `linger.ms=20`, `batch.size=256KB`, `batch.num.messages=10000` | Gửi một request chứa hàng nghìn bản ghi thay vì mỗi bản ghi một request. Giảm số round-trip mạng và số lần ghi đĩa |
| **Nén** | `compression.type=lz4` | Nén cả batch: JSON lặp lại tên trường nên nén tốt. lz4 nén và giải nén rất nhanh. Broker giữ nguyên dạng nén (`compression.type=producer`) nên không tốn CPU nén lại |
| **Idempotent producer** | `enable.idempotence=true` | Mỗi batch mang Producer ID + số thứ tự. Khi retry do mất mạng, broker loại bỏ bản trùng, nên **không ghi lặp** và **không đảo thứ tự** dù có 5 request đang bay |
| **Hàng đợi lớn + backpressure** | `queue.buffering.max.messages=500000` | Hấp thụ các đợt tăng đột biến. Khi hàng đợi đầy, vòng lặp tự chậm lại thay vì làm mất bản ghi |
| **Điều tốc chính xác** | lớp `Pacer` | Lập lịch tuyệt đối `start + n/rate`. Producer cũ gọi `sleep(1/rate)` cho mỗi bản ghi, nhưng trên Windows `sleep` tối thiểu khoảng 1–15 ms nên tốc độ bị chặn ở mức vài trăm msg/s. `--rate 0` tắt giới hạn |
| **Đa tiến trình** | `--workers N` | Mỗi tiến trình có producer riêng, vượt qua giới hạn GIL khi tuần tự hóa JSON. Với nguồn Parquet, các tệp được chia vòng tròn cho các worker |
| **Đọc theo lô cột** | PyArrow `iter_batches(50000)` | Đọc 41M dòng mà RAM chỉ cần đủ cho 50K dòng mỗi lần |

Hồ sơ **`low-latency`** (`linger.ms=0`, batch 16 KB) đánh đổi thông lượng lấy độ trễ thấp nhất. Hồ sơ **`baseline`** (không gom lô, không nén, `acks=1`) dùng làm đối chứng khi benchmark.

### 3.4. Spark Structured Streaming tiêu thụ Kafka

`spark_kafka_streaming_job.py` là phần cài đặt thật của `--mode cluster` mà Trụ cột 4 mô tả.

**(a) Đọc Kafka và backpressure.** Spark tự quản lý offset theo từng partition. Mỗi micro-batch (mặc định 5 giây) đọc các offset mới, nhưng không quá `maxOffsetsPerTrigger = 200000` bản ghi. Nếu dữ liệu dồn về quá nhiều (ví dụ khi replay 41M dòng), Spark sẽ xử lý dần qua nhiều batch thay vì nạp tất cả vào RAM.

**(b) Offset nằm trong checkpoint, không nằm trong consumer group.** Sau mỗi batch, Spark ghi *offset đã xử lý* và *state của cửa sổ* vào `checkpointLocation`. Trên cụm, đường dẫn này là `hdfs://namenode:9000/checkpoints/...`, vì state do executor ở nhiều container cùng ghi nên cần hệ thống file dùng chung. Khi job khởi động lại, Spark đọc checkpoint và tiếp tục **đúng chỗ đã dừng**: không bỏ sót bản ghi nào, và cửa sổ đang tính dở được khôi phục.

**(c) Watermark xử lý dữ liệu trễ.** Producer cố ý làm trễ 8% sự kiện từ 2 đến 12 phút để giả lập mất sóng 4G.

```text
watermark = max(event_time đã thấy) − 10 phút
  event_time ≥ watermark  → vẫn cộng vào cửa sổ cũ (cứu được dữ liệu trễ)
  event_time < watermark  → bị loại; state của các cửa sổ kết thúc trước watermark bị xóa khỏi bộ nhớ
```

State được lưu bằng **RocksDB** (ngoài JVM heap), nên số lượng cửa sổ × vùng tăng lên cũng không gây tràn bộ nhớ. Số bản ghi bị loại do watermark (`numRowsDroppedByWatermark`) được ghi vào `reports/p05_spark_kafka_progress.jsonl` sau mỗi batch.

**(d) Cửa sổ trượt và phân loại ùn tắc.** Với mỗi tổ hợp (cửa sổ 5', trượt 1') × vùng × giờ đón, job tính số chuyến, vận tốc trung bình/min/max, doanh thu, số gói tin trễ được cứu, và `last_ingest_ts` (thời điểm bản ghi mới nhất của cửa sổ vào Kafka). Trong `foreachBatch`, các cửa sổ vừa cập nhật được **Broadcast Join** với ma trận ngưỡng IQR của Trụ cột 3: bảng nhỏ (6,312 dòng) được gửi tới mọi executor nên không cần shuffle. Sau đó mỗi cửa sổ được phân loại theo **đúng luật** của `realtime_alert_detector_and_es_sink.py`:

* `CRITICAL`: vận tốc < cận dưới Tukey **hoặc** giảm ≥ 35% so với trung vị lịch sử.
* `WARNING`: vận tốc < ngưỡng ùn tắc `Q1 − 1.5·IQR`.
* `NORMAL`: các trường hợp còn lại.

**(e) Xuất bản ngược lại Kafka.** Toàn bộ cửa sổ được ghi vào `traffic-zone-metrics`, còn các cửa sổ ùn tắc được ghi vào `traffic-congestion-alerts`, cả hai đều dùng khóa `location_id`. Các phép tính chỉ dùng **hàm built-in của Spark SQL, không dùng Python UDF**, nên toàn bộ chạy trong JVM, không tốn chi phí chuyển dữ liệu qua tiến trình Python.

**(f) Dead Letter Queue.** Query thứ hai lọc các bản ghi JSON hỏng hoặc thiếu trường bắt buộc và chuyển chúng nguyên trạng, kèm topic/partition/offset gốc, sang `traffic-trip-events-dlq`. Một bản ghi lỗi không làm hỏng cả pipeline, và vẫn có thể được điều tra sau.

### 3.5. Ngữ nghĩa giao nhận end-to-end (delivery semantics)

| Chặng | Cơ chế | Đảm bảo |
| :--- | :--- | :--- |
| Producer → Kafka | `acks=all` + idempotence + retry | Exactly-once **trong mỗi phiên producer** (không trùng, không mất bản ghi đã ACK) |
| Kafka → Spark | Offset trong checkpoint, phát lại batch dở dang | Không mất; state cửa sổ được khôi phục |
| Spark → Kafka (`foreachBatch`) | Nếu batch lỗi, Spark chạy lại cùng `batch_id` | At-least-once. Bản ghi có thể bị ghi lại nhưng **cùng khóa và cùng nội dung** cho cùng cửa sổ |
| Kafka → Elasticsearch | Commit offset **sau** khi Bulk API thành công; `_id = alert_id = alert_{vùng}_{epoch cửa sổ}` | At-least-once + ghi lũy đẳng = **exactly-once hiệu quả** (đọc lại chỉ ghi đè cùng tài liệu) |

Đây là mô hình *idempotent sink*: thay vì dùng giao dịch phân tán (tốn kém), hệ thống chấp nhận việc đọc lại nhưng thiết kế khóa sao cho ghi lại không gây trùng lặp.

### 3.6. Consumer group cho tầng phục vụ

`alert_sink_consumer.py` chạy trong consumer group `traffic-alert-es-sink`:

* **Commit thủ công** (`enable.auto.commit=false`): gom lô tối đa 500 cảnh báo hoặc 2 giây, ghi Bulk vào ES và cập nhật snapshot, rồi mới `commit()`. Nếu tiến trình sập trước khi commit, lần chạy sau sẽ đọc lại lô đó; nhờ `_id` cố định nên ES không bị trùng.
* **Sink lỗi thì dừng đọc:** khi ES không phản hồi, consumer không commit, giữ nguyên buffer, chờ theo exponential backoff (1 → 30 s) rồi thử lại, và không đọc thêm trong lúc chờ. Đây là backpressure ngược về Kafka: dữ liệu chờ an toàn trong log, và lag tăng lên để báo hiệu sự cố.
* **Mở rộng ngang:** chạy thêm instance với cùng `--group`, Kafka tự chia 3 partition giữa các instance. Chiến lược `cooperative-sticky` chỉ chuyển những partition cần chuyển, các instance khác vẫn tiếp tục xử lý. Trước khi mất partition, callback `on_revoke` xả buffer và commit để instance tiếp quản không phải đọc lại.
* **Snapshot nguyên tử:** `reports/p05_kafka_live_alerts_snapshot.json` giữ cảnh báo mới nhất của mỗi vùng. Tệp được ghi ra file tạm rồi `os.replace`, nên dashboard không bao giờ đọc phải tệp đang ghi dở.

### 3.7. Độ trễ thấp: thời gian đi qua từng chặng

```text
sự kiện ─► produce ─(linger ≤20ms + ACK ISR, vài ms)─► Kafka ─(≤ trigger 5s + thời gian batch)─► Spark
        ─► Kafka alerts ─(fetch.wait.max.ms ≤100ms + flush ≤2s)─► Elasticsearch / Dashboard
```

* Chặng lớn nhất là **chu kỳ micro-batch của Spark** (`--trigger`, mặc định 5 s). Giảm xuống `1 second` sẽ giảm độ trễ nhưng làm tăng chi phí cho mỗi bản ghi.
* Mỗi bản ghi cảnh báo mang `last_ingest_ts_ms` (thời điểm bản ghi mới nhất vào Kafka) và `processed_ts_ms`. Spark log khoảng *Kafka → Kafka* cho từng batch; consumer đo khoảng *Kafka → sink*, báo p50/p95 trong `reports/p05_alert_sink_stats.json`.
* `benchmark_kafka_throughput.py` đo riêng độ trễ của Kafka: độ trễ ACK của producer (p50/p95/p99) và độ trễ end-to-end producer → consumer ở tốc độ cố định.

---

## 4. Danh mục tệp

| Tệp | Vai trò |
| :--- | :--- |
| `kafka_config.py` | **Nguồn cấu hình duy nhất**: bootstrap, 4 `TopicSpec`, 3 hồ sơ producer, cấu hình consumer, hàm murmur2 |
| `kafka_topic_admin.py` | `plan` / `create` / `describe` topic. RF tự co theo số broker (cụm 1 broker → RF 1), `--expand-partitions` |
| `high_throughput_producer.py` | Producer thông lượng cao, 3 nguồn (`sample` / `parquet` / `synthetic`), `--workers`, `--dry-run` |
| `spark_kafka_streaming_job.py` | Spark Structured Streaming: Kafka → watermark/window → IQR → Kafka, kèm DLQ |
| `alert_sink_consumer.py` | Consumer group: Kafka → Elasticsearch + snapshot, commit sau khi ghi |
| `kafka_lag_monitor.py` | Thông lượng ghi của từng topic (msg/s) và lag của consumer group theo partition |
| `benchmark_kafka_throughput.py` | So sánh `baseline` / `low-latency` / `throughput`, ghi `reports/p05_kafka_throughput_benchmark.json` |
| `test_kafka_backbone.py` | 17 test (không cần broker; test Spark tự bỏ qua nếu thiếu pyspark/Java) |
| `../../docker/docker-compose.kafka-ha.yml` | Overlay: thêm `kafka-2`, `kafka-3`, cấu hình HA/thông lượng, `kafka-init` tạo 4 topic |
| `../../scripts/run_kafka_cluster.{ps1,sh}` | Bật cụm Kafka 3 broker (và Spark/HDFS/ES nếu thêm `-WithSpark`) |
| `../../scripts/submit_kafka_streaming_job.{ps1,sh}` | `spark-submit` job streaming lên cụm Spark trong Docker |

**Thay đổi trong tệp có sẵn:** chỉ sửa `docker/docker-compose.yml` ở khối `kafka-init`, thêm dấu `;` giữa các lệnh. Trước đó YAML dạng `>` gộp mọi dòng thành **một lệnh `echo` duy nhất**, nên topic không bao giờ được tạo bằng lệnh mà bị broker tự tạo với 1 partition.

---

## 5. Hướng dẫn vận hành

### 5.1. Chuẩn bị

```bash
pip install -r requirements.txt        # confluent-kafka đã có sẵn trong requirements
```

> PySpark 3.5 hỗ trợ **Python 3.8–3.11**. Trên Windows, chạy Spark local cần thêm `winutils.exe` (`HADOOP_HOME`). Vì vậy job streaming nên được chạy **trong cụm Docker** (mục 5.3) hoặc trên Linux/WSL.

### 5.2. Bật cụm Kafka 3 broker

```powershell
# Windows
.\scripts\run_kafka_cluster.ps1                 # chỉ Kafka (tổng mem_limit ~4 GB)
.\scripts\run_kafka_cluster.ps1 -WithSpark      # + HDFS, Spark 1 worker, Elasticsearch (tổng mem_limit ~12.5 GB, RAM thực dùng thường thấp hơn)
```
```bash
# Linux / macOS / WSL
bash scripts/run_kafka_cluster.sh --with-spark
```

Nếu trước đó đã chạy cụm 1 broker, hãy xóa volume Kafka/ZooKeeper cũ để topic nội bộ `__consumer_offsets` được tạo lại với RF = 3:
`docker volume rm it4931_kafka_data it4931_zookeeper_data`. Xem thêm ghi chú đầu tệp overlay.

Kiểm tra leader/ISR của từng partition:
```bash
python src/05_kafka_streaming_backbone/kafka_topic_admin.py describe --bootstrap localhost:29092,localhost:29093,localhost:29094
```

### 5.3. Chạy pipeline end-to-end (4 terminal)

```bash
# T1 — Spark Structured Streaming (trong container spark-master)
bash scripts/submit_kafka_streaming_job.sh            # hoặc .\scripts\submit_kafka_streaming_job.ps1

# T2 — Consumer đồng bộ cảnh báo sang Elasticsearch
python src/05_kafka_streaming_backbone/alert_sink_consumer.py --bootstrap localhost:29092,localhost:29093,localhost:29094

# T3 — Phát luồng (demo đêm Giao thừa, 2,000 msg/s, lặp vô hạn)
python src/05_kafka_streaming_backbone/high_throughput_producer.py --bootstrap localhost:29092,localhost:29093,localhost:29094 \
       --source sample --rate 2000 --loop

# T4 — Giám sát thông lượng và lag
python src/05_kafka_streaming_backbone/kafka_lag_monitor.py --bootstrap localhost:29092,localhost:29093,localhost:29094
```

Đẩy toàn bộ dữ liệu năm 2024 (cần 12 tệp `data/01_raw/yellow_tripdata_2024-*.parquet`) với tốc độ tối đa:
```bash
python src/05_kafka_streaming_backbone/high_throughput_producer.py --source parquet --workers 4 --rate 0 \
       --bootstrap localhost:29092,localhost:29093,localhost:29094 --report reports/p05_kafka_producer_run.json
```

### 5.4. Benchmark thông lượng và độ trễ

```bash
python src/05_kafka_streaming_backbone/benchmark_kafka_throughput.py --bootstrap localhost:29092,localhost:29093,localhost:29094 --messages 200000
```
Kết quả được ghi vào `reports/p05_kafka_throughput_benchmark.json`, gồm msg/s, MB/s, ACK p50/p95/p99 cho từng hồ sơ, và độ trễ end-to-end ở 2,000 msg/s. Số liệu phụ thuộc phần cứng, nên hãy chạy trên máy demo và trích kết quả thật vào báo cáo.

### 5.5. Kịch bản demo chịu lỗi (cho hội đồng)

```bash
docker stop kafka-2            # tắt 1 broker khi producer + Spark đang chạy
python src/05_kafka_streaming_backbone/kafka_topic_admin.py describe --bootstrap localhost:29092,localhost:29094
#  -> leader của các partition trên broker 2 chuyển sang broker 1/3; ISR còn 2 replica
#  -> producer KHÔNG báo lỗi gửi, Spark vẫn ra batch, lag monitor vẫn tăng offset đều
docker start kafka-2           # broker 2 tự đồng bộ lại, quay về ISR
```

Thử thêm: dừng job Spark (Ctrl+C) trong 1 phút rồi nộp lại. Job sẽ đọc tiếp từ checkpoint và xử lý phần dữ liệu tích lũy trong thời gian dừng, mỗi batch không quá `maxOffsetsPerTrigger` bản ghi.

### 5.6. Kiểm thử

```bash
python src/05_kafka_streaming_backbone/test_kafka_backbone.py
python src/05_kafka_streaming_backbone/high_throughput_producer.py --source synthetic --limit 20000 --dry-run   # không cần broker
```

---

## 6. Giới hạn và hướng phát triển

* **ZooKeeper vẫn là 1 node** (giữ nguyên từ cụm gốc để tương thích): broker chịu lỗi được nhưng ZooKeeper thì chưa. Hướng nâng cấp: chuyển sang **KRaft** (Kafka ≥ 3.3, `cp-kafka 7.5` đã hỗ trợ), loại bỏ ZooKeeper và dùng 3 controller.
* **3 broker chạy trên cùng một máy Docker:** chịu được lỗi tiến trình broker, nhưng không chịu được lỗi phần cứng. Triển khai thật cần đặt broker trên các máy hoặc rack khác nhau (`broker.rack`).
* **Payload JSON** dễ đọc và gỡ lỗi nhưng dài. Có thể chuyển sang **Avro/Protobuf + Schema Registry** để giảm kích thước bản ghi và kiểm soát việc thay đổi schema.
* **Spark → Kafka** đang là at-least-once. Có thể nâng lên exactly-once thực sự bằng producer giao dịch (transactional), nhưng sẽ tăng độ trễ.
* Chưa có số đo benchmark trên cụm thật. Lần chạy dry-run (chỉ tuần tự hóa JSON, không gửi mạng) đạt khoảng **22,000 msg/s mỗi tiến trình** trên máy phát triển. Thông lượng thực tế khi gửi qua mạng cần đo bằng mục 5.4.
