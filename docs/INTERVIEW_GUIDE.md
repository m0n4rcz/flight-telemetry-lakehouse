# Tài Liệu Phỏng Vấn Data Engineer — Flight Tracking Lakehouse

> Tổng hợp các câu hỏi phỏng vấn thực chiến xoay quanh kiến trúc, trade-offs và kinh nghiệm xử lý sự cố thực tế trong dự án **Flight Tracking System**.

---

## 1. Tại sao dùng Apache Iceberg thay vì ghi Parquet thuần lên S3/MinIO?
- **ACID Transactions & Snapshot Isolation:** Đảm bảo reader (Trino / dbt / Streamlit) không bao giờ đọc phải dữ liệu nửa vời khi Spark Streaming đang commit micro-batch.
- **Upsert (`MERGE INTO`):** Parquet thuần là immutable (append-only); Iceberg hỗ trợ `MERGE INTO` (`merge-on-read`) để xử lý idempotency và deduplicate late-arriving data ở tầng Silver.
- **Time Travel & Audit:** Cho phép truy vấn `FOR VERSION AS OF <snapshot_id>` để kiểm chứng biến động dữ liệu qua từng thời điểm hoặc rollback khi pipeline downstream gặp lỗi.
- **Hidden Partitioning:** Định nghĩa `PARTITIONED BY (days(event_time))` mà không cần tạo cột vật lý `event_date` thừa, đồng thời query lọc theo `event_time` vẫn tự động partition pruning.

---

## 2. Xử lý Small File Problem & Commit Contention trên Iceberg như thế nào?
- **Vấn đề:** Spark Structured Streaming trigger mỗi 5–10 giây sẽ sinh ra rất nhiều file Parquet nhỏ trên MinIO/S3, làm chậm query planning của Trino. Tuy nhiên, nếu chạy `optimize` (compaction) trên toàn bảng trong khi Spark vẫn đang `MERGE INTO` vào ngày hiện tại, Iceberg có thể gặp `CommitFailedException` do Optimistic Concurrency Control.
- **Giải pháp trong dự án:**
  1. Bảng Silver cấu hình `'write.merge.mode' = 'merge-on-read'` và `'commit.retry.num-retries' = '10'`.
  2. DAG `dag_iceberg_maintenance` chỉ chạy `ALTER TABLE ... EXECUTE optimize WHERE event_time < current_date` (**chỉ compact các partition đã đóng**), kết hợp `expire_snapshots` và `remove_orphan_files`.
  3. Trên Trino catalog (`infra/trino/catalog/iceberg.properties`), cấu hình `iceberg.expire_snapshots.min-retention=1m` để có thể demo cleanup ngay mà không bị ngưỡng mặc định 7 ngày chặn.

---

## 3. Data Contract & Dead Letter Queue (DLQ): Validate ở Producer hay ở Spark?
- **Mô hình Defense-in-Depth (2 tầng):**
  - **Tầng 1 (Producer — Shift-Left):** Dùng Pydantic (`FlightStateEvent`) kiểm tra định dạng hex `icao24`, miền giá trị `latitude`, `longitude`, `velocity` ngay trước khi đẩy vào Redpanda. Dữ liệu lỗi được bọc trong `DLQEvent` đẩy sang `flights.raw.dlq`.
  - **Tầng 2 (Spark Bronze — Fault Tolerance):** Nếu một upstream khác đẩy thẳng JSON hỏng vào `flights.raw` (giả lập bằng cờ `bypass_producer_validation` trong Chaos Simulator), `bronze_ingestion.py` dùng `from_json(..., {"mode": "PERMISSIVE"})` kết hợp `valid_flight_condition()` để tách bản ghi hỏng sang `flights.raw.dlq` → `iceberg.bronze.flight_states_dlq` mà **không làm crash stream**.

---

## 4. Xử lý Late-Arriving Data & Duplicate Events trong Spark Streaming ra sao?
- **Event Time vs Processing Time:** Sử dụng `event_time` (chuyển từ `time_position` của máy bay) kết hợp `.withWatermark("event_time", "10 minutes")`.
- **Tránh lỗi `MERGE INTO` cardinality violation:** Nếu cùng 1 micro-batch có 2 bản ghi trùng `(icao24, time_position)`, lệnh `MERGE INTO` của Iceberg sẽ báo lỗi. Trong `foreachBatch`, ta luôn chạy deduplicate nội bộ trước bằng `row_number() OVER (PARTITION BY icao24, time_position ORDER BY ingest_ts DESC) = 1`, kèm lọc khoảng `min_ts..max_ts` của `event_time` để kích hoạt partition pruning.

---

## 5. Tại sao tách 5 Streaming Queries độc lập thay vì gộp chung vào 1 query?
- Spark Structured Streaming **không hỗ trợ nối tiếp 2 phép toán stateful có watermark** (ví dụ `dropDuplicates` có watermark rồi nối sang `window` aggregation có watermark) trong cùng một query.
- Việc tách `bronze_ingestion`, `dlq_sink`, `silver_ingestion`, `anomaly_detector` và `holding_pattern_detector` thành **5 `StreamingQuery` độc lập** (mỗi query có `groupIdPrefix` và `checkpointLocation` riêng) giúp:
  - Không bị lỗi chained stateful operations.
  - Lỗi ở logic cảnh báo không làm gián đoạn luồng ghi Bronze/Silver.
  - **Tối ưu RAM thực tế:** Chạy cả 5 query trong **1 JVM (`run_all_streams.py`, `--driver-memory 1536m`)** giúp tiết kiệm ~3 GB RAM so với mở 5 JVM `spark-submit` riêng lẻ trong môi trường container giới hạn RAM.
  - **Bài học `foreachBatch`:** Bên trong `foreachBatch`, Spark truyền vào sub-session `batch_df.sparkSession`; mọi temp view (`createOrReplaceTempView`) phải chạy SQL qua `batch_df.sparkSession.sql(...)` chứ không phải outer `spark.sql(...)`.

---

## 6. Thuật toán phát hiện Holding Pattern xử lý bài toán góc quay `359° → 1°` như thế nào?
- Thay vì dùng `LAG()` (không hỗ trợ trên streaming DataFrame) hay tính hiệu góc thô dễ sai khi vượt mốc `0°/360°`, `holding_pattern_detector.py` dùng cửa sổ trượt `10 minutes` (trượt mỗi `2 minutes`) trên `(window, icao24)` và kiểm tra đồng thời 3 điều kiện:
  1. Đi qua cả **4 góc phần tư la bàn** (`[0,90)`, `[90,180)`, `[180,270)`, `[270,360]`).
  2. Số điểm quan sát `point_count >= 6`.
  3. Quỹ đạo nằm gọn trong vùng không gian hẹp (`max_lat - min_lat < 0.35` và `max_lon - min_lon < 0.35`).
- Kết quả ghi bằng `MERGE INTO iceberg.silver.flight_alerts` theo `alert_id` băm từ `(icao24, window.start, 'HOLDING_PATTERN')` để cập nhật idempotent khi cửa sổ trượt nhận thêm điểm mới.

---

## 7. Giải thích thiết kế Dimensional Modeling (SCD Type 2 & Sessionization) ở tầng Gold
- **SCD Type 2 (`snap_aircraft.sql`):** Theo dõi lịch sử đổi `operator`, `operator_icao`, `owner`, `registration` của từng tàu bay (`icao24`). Có lệnh `make simulate-aircraft-transfer` để trình diễn trực tiếp 2 phiên bản `valid_from` / `valid_to` và `is_current` trên Dashboard.
- **Sessionization (`fct_flight_segments.sql`):** Dữ liệu ADS-B là chuỗi tọa độ rời rạc. Bảng fact sử dụng `materialized='incremental'` (`merge` strategy, lookback 2 giờ) và hàm cửa sổ `LAG()` để tách chặng bay mới khi mất tín hiệu `> 1800 giây` (30 phút) hoặc thay đổi trạng thái `on_ground`, sau đó tính tổng quãng đường bằng công thức **Haversine**.

---

## 8. Tại sao Streamlit không đọc trực tiếp từ Redpanda/Kafka?
- Streamlit chạy lại toàn bộ Python script sau mỗi tương tác hoặc chu kỳ refresh. Nếu khởi tạo `KafkaConsumer` trực tiếp trong Streamlit sẽ dễ gây treo UI, rò rỉ socket/connection và Kafka consumer group rebalance liên tục.
- **Giải pháp:** Streamlit đọc 100% qua **Trino** (kết hợp `@st.fragment(run_every=5)` ở tab Live Radar), vừa truy vấn được Silver alerts/positions thời gian thực, vừa xem được DLQ, `dq_audit_log`, và **Iceberg Time Travel Snapshots** qua cùng một giao thức SQL thống nhất.
