# Phân Tích Điểm Nghẽn Kỹ Thuật & Rủi Ro Triển Khai

> Tài liệu rà soát kiến trúc (Architecture Review) cho dự án **Flight Tracking System — Real-Time & Batch Lakehouse Platform**.
> Mục tiêu: Nhận diện sớm các bẫy kỹ thuật phổ biến khi triển khai local stack (Spark + Iceberg + Trino + Airflow + Redpanda) để tránh mất thời gian debug và đảm bảo hệ thống chạy ổn định khi demo phỏng vấn.

---

## 1. Bảng Tóm Tắt Rủi Ro (Risk Matrix)

| STT | Điểm nghẽn | Mức độ rủi ro | Ảnh hưởng chính |
| :---: | :--- | :---: | :--- |
| 1 | **Tài nguyên RAM & OOMKilled trên Docker** | Cao | Crash container (`Exit Code 137`), hệ thống không thể khởi động đồng thời. |
| 2 | **Bẫy Stateful Streaming & Iceberg Concurrency** | Cao | Lỗi runtime trên Spark, lỗi cardinality khi `MERGE INTO`, xung đột commit khi compaction. |
| 3 | **Mâu thuẫn luồng dữ liệu & Streamlit Consumer** | Trung bình | Treo UI Streamlit, rò rỉ connection, sai lệch giữa tài liệu thiết kế và code. |
| 4 | **Chi tiết ẩn ở dbt, SCD Type 2 & Maintenance** | Trung bình | Không ghi được DQ Audit Log, SCD2 không có lịch sử để demo, Trino chặn xóa snapshot ngắn hạn. |
| 5 | **Vị trí đặt Data Contract & DLQ** | Thấp (Phỏng vấn) | Dễ bị hỏi vặn về kịch bản upstream đẩy thẳng dữ liệu hỏng vào Kafka/Redpanda. |

---

## 2. Chi Tiết 5 Điểm Nghẽn Kỹ Thuật & Hướng Xử Lý

### Điểm nghẽn 1: Ước lượng RAM 8–10 GB là quá lạc quan

**Vấn đề:**
Stack dự kiến chạy đồng thời: Redpanda, Redpanda Console, MinIO, Postgres, Iceberg REST Catalog, Spark, Trino, Airflow (LocalExecutor) và Streamlit. Riêng bộ ba **Spark + Trino + Airflow** đều tiêu tốn RAM rất lớn (đặc biệt là JVM của Trino và Spark khi chạy nhiều streaming query).

**Rủi ro:**
Trên máy 16 GB RAM, Docker rất dễ bị `OOMKilled (Exit Code 137)` hoặc gây giật lag nặng cho máy host.

**Hướng xử lý:**
- [ ] Chạy Spark ở chế độ **single container (`local[2]`)** thay vì tách riêng cụm Master/Worker.
- [ ] Ép cứng giới hạn tài nguyên (`mem_limit`, `JAVA_OPTS`/`-Xmx`) trong `docker-compose.yml` (ví dụ: Trino ~1.5–2 GB, Spark ~2 GB).
- [ ] Tắt các thành phần không cần thiết của Airflow (`AIRFLOW__CORE__LOAD_EXAMPLES=False`, không bật `airflow-triggerer` nếu không dùng Deferrable Operators).
- [ ] Cân nhắc dùng **Docker Compose Profiles** (ví dụ: `streaming`, `analytics`, `dashboard`) để bật/tắt từng cụm dịch vụ khi đang phát triển.

---

### Điểm nghẽn 2: Bẫy kiến trúc trong Spark Structured Streaming & Iceberg

**Vấn đề:**
Giai đoạn 3 gộp chung trong `silver_and_alerts.py`: Watermark + Deduplication + `foreachBatch` (`MERGE INTO`) + 3 quy tắc phát hiện bất thường (bao gồm `HOLDING_PATTERN` tích lũy góc `true_track` $\ge 360^\circ$ trong cửa sổ trượt 10 phút).

**Rủi ro:**
1. **Chained Stateful Operations:** Spark Structured Streaming không hỗ trợ nối tiếp trực tiếp 2 phép toán stateful (như `dropDuplicates` có watermark nối sang `window` aggregation có watermark) trong cùng một query.
2. **Tính tổng độ lệch góc `true_track`:** Cần so sánh bản ghi hiện tại với bản ghi trước đó (và xử lý góc quay qua mốc $359^\circ \to 1^\circ$). Spark Streaming không hỗ trợ hàm `LAG()` trên streaming DataFrame; bắt buộc phải dùng `applyInPandasWithState` / `flatMapGroupsWithState` vốn phức tạp khi debug.
3. **Lỗi `MERGE INTO` trùng khóa trong micro-batch:** Nếu trong cùng 1 micro-batch có 2 bản ghi trùng `(icao24, time_position)`, lệnh `MERGE INTO` của Iceberg sẽ báo lỗi cardinality violation.
4. **Xung đột ghi (Optimistic Concurrency):** Nếu Airflow chạy `optimize` (compaction) trên bảng Silver đúng lúc Spark Streaming đang `MERGE INTO`, Iceberg có thể bắn lỗi `CommitFailedException`.

**Hướng xử lý:**
- [ ] **Tách riêng Alerting** thành một streaming query độc lập (hoặc file `anomaly_detector.py`), không gộp chung stateful pipeline với Silver.
- [ ] Với `HOLDING_PATTERN`, sử dụng `applyInPandasWithState` cho chuẩn stateful, hoặc tối giản bước đầu bằng cách kiểm tra độ phân tán góc `true_track` kết hợp mật độ điểm bay quanh bán kính sân bay trong cửa sổ 10 phút.
- [ ] Trong `foreachBatch` trước khi `MERGE INTO`, luôn chạy dedup nội bộ trên micro-batch DataFrame (dùng `row_number()` theo `ingest_ts` giảm dần) và kèm điều kiện partition pruning (lọc theo ngày).
- [ ] Cấu hình bảng Iceberg Silver với `write.merge.mode = 'merge-on-read'` và tăng `commit.retry.num-retries` để giảm lỗi xung đột ghi.

---

### Điểm nghẽn 3: Lệch luồng dữ liệu & Cách Streamlit đọc Redpanda

**Vấn đề:**
1. **Mâu thuẫn tài liệu:** Sơ đồ Mermaid vẽ `REF --> AF --> S` (nạp thẳng vào Silver) và `B --> S`, trong khi Giai đoạn 5 mô tả `dag_reference_data_ingestion` nạp vào `iceberg.bronze.ref_*`.
2. **Đọc Redpanda trực tiếp từ Streamlit (`RP_ALERT --> UI`, `RP_DLQ --> UI`):** Streamlit thực thi lại toàn bộ script mỗi khi người dùng tương tác. Khởi tạo Kafka Consumer trực tiếp trong Streamlit rất dễ gây treo UI, mất offset hoặc rebalance liên tục.

**Hướng xử lý:**
- [ ] Thống nhất luồng dữ liệu trên cả sơ đồ và code: Reference data vào `bronze.ref_*`, sau đó dbt chuẩn hóa lên Silver/Gold. Chốt rõ Silver đọc stream từ **Iceberg Bronze** (chuẩn Medallion, dễ replay) hay đọc song song từ **Redpanda `flights.raw`** (độ trễ thấp hơn).
- [ ] Cho Spark/Consumer đẩy `flights.raw.dlq` xuống một bảng Iceberg nhỏ (`iceberg.bronze.flight_states_dlq`).
- [ ] Trên Streamlit, đọc cả **Alerts** (`iceberg.silver.flight_alerts`) và **DLQ** (`iceberg.bronze.flight_states_dlq`) trực tiếp qua **Trino** kết hợp `st.fragment(run_every=5)` để làm mới giao diện mượt mà, không bị rò rỉ connection.

---

### Điểm nghẽn 4: Chi tiết ẩn ở tầng dbt, SCD Type 2 & Iceberg Maintenance

**Vấn đề:**
1. **DQ Audit Log:** `dbt test` mặc định chỉ xuất kết quả ra file `target/run_results.json`, không tự động ghi vào bảng `iceberg.gold.dq_audit_log`.
2. **Demo SCD Type 2 (`snap_aircraft.sql`):** Dữ liệu `aircraft_metadata.csv` là file tĩnh. Nếu chỉ nạp 1 lần, bảng snapshot sẽ không có bản ghi thay đổi lịch sử (`dbt_valid_from`, `dbt_valid_to`) để trình diễn.
3. **Sessionization cho `fct_flight_segments`:** Dữ liệu ADS-B là chuỗi tọa độ rời rạc mỗi vài giây, chưa có định nghĩa rõ luật gom thành một chặng bay hoàn chỉnh.
4. **Ngưỡng bảo vệ của Trino khi chạy Iceberg Maintenance:** Trino mặc định chặn `expire_snapshots` và `remove_orphan_files` nếu thời gian retention nhỏ hơn `7d`.

**Hướng xử lý:**
- [ ] Viết thêm 1 task Python trong Airflow (chạy sau `dbt test`) để parse `target/run_results.json` và insert kết quả vào `iceberg.gold.dq_audit_log` (hoặc dùng macro `on-run-end` của dbt).
- [ ] Bổ sung lệnh `make simulate-aircraft-transfer` (cập nhật đổi hãng khai thác của vài tàu bay trong CSV rồi trigger lại DAG) để demo trực quan SCD Type 2.
- [ ] Định nghĩa rõ luật sessionization cho `fct_flight_segments` (ví dụ: gom theo `icao24` + `callsign`, tách chuyến mới nếu mất tín hiệu > 30 phút hoặc `on_ground = true`) và cấu hình `materialized='incremental'`.
- [ ] Cấu hình `iceberg.expire_snapshots.min-retention=1m` và `iceberg.remove_orphan_files.min-retention=1m` trong file catalog của Trino để có thể demo compaction/cleanup ngay lập tức.

---

### Điểm nghẽn 5: Vị trí đặt Data Contract & DLQ (Góc nhìn phỏng vấn)

**Vấn đề:**
Thiết kế hiện tại validate Pydantic ngay tại **Producer** rồi tách bản ghi lỗi sang `flights.raw.dlq`. Đây là mô hình **Shift-Left / Edge Validation** (tốt khi kiểm soát được Producer), nhưng trong phỏng vấn thường gặp câu hỏi: *"Nếu team upstream gửi thẳng JSON hỏng vào Kafka thì Spark pipeline của bạn có chết không?"*

**Hướng xử lý:**
- [ ] **Lựa chọn A (Nâng cao độ "lì" cho Streaming):** Cho Chaos Simulator bơm dữ liệu bẩn **thẳng vào `flights.raw`**, sau đó để **Spark** kiểm tra schema/ràng buộc và tự định tuyến bản ghi hỏng sang `flights.raw.dlq`.
- [ ] **Lựa chọn B (Giữ nguyên tại Producer):** Ghi chú rõ lý do trade-off (giảm tải cho broker/compute, ngăn dữ liệu rác từ cửa ngõ) vào file `docs/INTERVIEW_GUIDE.md` để trả lời chủ động khi phỏng vấn.

---

## 3. Khuyến Nghị Triển Khai An Toàn

1. **Chốt cứng bộ phiên bản (Version Pinning) ngay từ Giai đoạn 1:**
   Tránh xung đột JAR giữa Spark, Iceberg Runtime và Hadoop-AWS bằng cách build sẵn một `Dockerfile.spark` chứa đầy đủ JAR tương thích (ví dụ: Spark `3.5.x` + `iceberg-spark-runtime-3.5_2.12` + `iceberg-aws-bundle`) thay vì tải runtime qua `--packages` mỗi lần chạy.
2. **Triển khai theo mốc MVP trước khi mở rộng:**
   - **Mốc 1 (Core End-to-End):** Hoàn thành Giai đoạn 1 $\to$ 2 $\to$ 3 (chỉ làm `Squawk 7700` + `Rapid Descent` trước) $\to$ 4 để có dữ liệu thật chảy từ Redpanda tới Gold Mart.
   - **Mốc 2 (Hoàn thiện & Showcase):** Bổ sung `HOLDING_PATTERN`, Airflow Iceberg Maintenance, Streamlit 3 tabs và CI/CD.