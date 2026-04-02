# PART D — Design Question

> **The data volume grows 100x and events must be available for querying within 30 seconds of occurring.**
> What would you change in your current architecture? What would you keep? What are the main trade-offs?

---

## 1. Giả định (Assumptions)

Trước khi đề xuất giải pháp, tôi xác định rõ bối cảnh để lập luận có căn cứ:

- **Kiến trúc hiện tại**: Kafka topic 1 partition, Python consumer ghi từng dòng vào PostgreSQL. 
- **Quy mô hiện tại**: ~300.000 event/ngày (~3.5 event/giây).
- **Quy mô mục tiêu (100x)**: ~30.000.000 event/ngày (~350 event/giây liên tục, đỉnh điểm có thể lên 1.000–2.000 event/giây).
- **Giả định về tổ chức**: Công ty có ngân sách hạ tầng đủ tốt nhưng team kỹ thuật còn nhỏ (2–4 engineers). Vì vậy, tôi ưu tiên các giải pháp có **chi phí vận hành thấp** hơn là tự xây toàn bộ từ đầu.
- **SLA độ trễ**: Event phải có thể truy vấn trong vòng **30 giây** kể từ khi xảy ra — điều này loại bỏ hoàn toàn daily batch pipeline khỏi luồng dữ liệu chính.
- **Tính nhất quán**: Chấp nhận mô hình *at-least-once delivery*; 

---

## 2. Những gì giữ lại

- **Kafka làm message broker**: Cơ chế tách biệt producer và consumer (decoupling) vẫn hoạt động tốt. Vấn đề không phải là Kafka mà là cấu hình của nó.
- **PostgreSQL làm analytical store**: Ở quy mô 30 triệu event/ngày (~20–25 GB/ngày), PostgreSQL với partitioning và index phù hợp vẫn đủ năng lực phục vụ. Chưa cần migrate sang data warehouse ở giai đoạn này.
- **Schema dimensional model (fact + dimension tables)** từ Part A: Cấu trúc này vẫn phù hợp, chỉ cần mở rộng thêm.
- **Airflow**: Giữ lại cho các tác vụ batch hàng ngày như kiểm tra chất lượng dữ liệu (data quality checks), backfill lịch sử, và reconciliation — nhưng loại bỏ khỏi critical latency path.

---

## 3. Những gì tôi thay đổi (What I Would Change)

### 3.1. Mở rộng Kafka: Tăng Partition + Chuyển sang định dạng Avro

Kafka topic với **1 partition duy nhất** là nút thắt cổ chai đầu tiên. Ở mức tải gấp 100 lần, 1 partition đồng nghĩa với chỉ 1 luồng consumer hoạt động — throughput bị giới hạn hoàn toàn bởi tốc độ xử lý của 1 process duy nhất.

**Thay đổi cụ thể:**
- Tăng topic `events` lên **16 partition**, cho phép 16 consumer instance chạy song song trong cùng một consumer group.
- Chuyển đổi serialization từ JSON sang **Apache Avro** kết hợp **Schema Registry**. Avro là định dạng nhị phân, nhỏ hơn ~3–5 lần so với JSON trên mỗi message, giúp giảm đáng kể I/O của broker và băng thông mạng ở quy mô này.
- Cấu hình `retention.ms` giữ dữ liệu ít nhất **24 giờ** để consumer có thể khôi phục từ lag mà không mất event.

### 3.2. Tối ưu Consumer: Ghi theo Micro-Batch thay vì từng dòng

Consumer hiện tại ghi **từng dòng một** vào PostgreSQL. Ở 350 event/giây, điều này tạo ra 350 câu lệnh `INSERT` riêng lẻ mỗi giây — gây ra I/O bottleneck nghiêm trọng, lock contention, và CPU saturation trên database.

**Thay đổi cụ thể:**
- Viết lại consumer để **buffer message trong bộ nhớ** và thực hiện batch insert mỗi **2–5 giây** bằng `COPY` hoặc `executemany()` trong một transaction duy nhất. Cách này giảm write overhead **100–200 lần**.
- Triển khai **nhiều consumer instance song song** (mỗi instance xử lý một subset partition), scale ngang qua Docker Compose hoặc Kubernetes.

### 3.3. Nâng cấp PostgreSQL để chịu tải ghi cao hơn

Ngay cả với batch insert, một cấu hình Postgres mặc định sẽ gặp khó khăn ở quy mô 30 triệu dòng/ngày nếu không được tối ưu.

**Thay đổi cụ thể:**
- **Partition bảng `fact_events` theo `event_date`** (range partitioning). Điều này giữ kích thước index ở mức hợp lý và cho phép archive hoặc xóa các partition cũ dễ dàng.
- Cân nhắc cài thêm **TimescaleDB extension**: hypertable của TimescaleDB tương thích hoàn toàn với Postgres, cung cấp tự động quản lý chunk theo thời gian và tối ưu write throughput cho dữ liệu time-series mà không cần đổi toàn bộ stack.
- Tạo **read replica** để tách biệt analytical queries khỏi luồng write thời gian thực, tránh tranh chấp tài nguyên giữa `SELECT` và `INSERT`.
- Điều chỉnh các tham số Postgres: tăng `wal_buffers`, `checkpoint_completion_target`, `max_wal_size` để giảm checkpoint stall dưới tải ghi cao.


### 3.4. Thêm lớp Stream Processing: Apache Flink

Airflow DAG chạy hàng ngày không thể đáp ứng SLA 30 giây. Cần có một lớp xử lý thời gian thực.

**Thay đổi cụ thể:**
- Đưa **Apache Flink** vào làm lớp xử lý luồng giữa Kafka và PostgreSQL. Flink đọc từ Kafka, thực hiện windowed aggregation (ví dụ: tổng `value` mỗi `zone_id` mỗi phút), và ghi kết quả tổng hợp vào bảng `streaming_agg` trong Postgres mỗi 10–15 giây.

- Giữ lại **Airflow cho reconciliation hàng ngày**: so sánh dữ liệu streaming với batch, phát hiện event bị mất, backfill lịch sử.

---


## 4. Đánh đổi chính (Main Trade-offs)

| Lợi ích | Chi phí / Nhược điểm |
|---|---|
| Event có thể truy vấn trong <30s qua streaming consumer | Flink thêm độ phức tạp vận hành; team phải học stream processing semantics |
| 16 Kafka partition × consumer song song chịu được 100x throughput | Cần orchestration để scale consumer; monitoring phức tạp hơn |
| Avro giảm dung lượng Kafka ~60–70% so với JSON | Schema Registry trở thành dependency mới; thay đổi schema cần migration có kiểm soát |
| Table partitioning giữ Postgres nhanh ở quy mô lớn | Phải tự động hóa quản lý partition (khuyến nghị `pg_partman`) |
| Micro-batch insert giảm write load 100–200x | Consumer buffer thêm tối đa 5 giây latency — vẫn nằm trong SLA 30 giây |
| Kiến trúc dual-path (streaming + batch) cho phép kiểm tra chéo dữ liệu | Hai pipeline song song làm tăng tổng chi phí vận hành và debugging phức tạp hơn |
| Tính nhất quán cuối cùng (Eventual Consistency) cho phép scale ngang | Có thể có độ trễ nhỏ (<5s) giữa các replica; không phù hợp nếu yêu cầu strong consistency |

---
