# DE Assessment - Event Ingestion + Real-time Stream

Hướng dẫn này mô tả cách cài đặt, cấu hình và chạy hệ thống ingestion batch (Airflow + PostgreSQL) và stream (Kafka producer/consumer) trên repository.

### Môi trường yêu cầu

- Linux (Ubuntu, Debian…)
- Docker, Docker Compose
- Python 3.10+
- Kafka-python + psypg2 (cho scripts streaming)

---

## 1. Chuẩn bị dữ liệu và chạy Docker Compose

1. Đảm bảo file `de_assessment_data.csv` được mount vào thư mục phù hợp.
2. Điều hướng vào folder repo:
   - `cd /de_assigemnt`
3. Khởi động toàn bộ dịch vụ:
   - `docker compose up -d`
4. Kiểm tra các container:
   - `docker ps`
5. Logs (nếu cần):
   - `docker compose logs -f airflow-webserver airflow-scheduler postgres kafka zookeeper`

## 2. Kết nối với PostgreSQL

- Host: localhost
- Port: 5432
- Username: de
- Password: de
- Database: assessment

## 3. Chạy các file SQL

1. Chạy schema:
   - `psql/schema.sql`
3. Chạy load:
   - `sql/load.sql`
4. Chạy queries:
   - `sql/queries.sql`


## 4. Cấu hình Airflow Connection

1. Mở Airflow UI: `http://localhost:8080` (airflow/airflow)
2. Vào Admin > Connections
3. Tạo connection mới với:
   - Connection Id: postgres_default
   - Connection Type: PostgreSQL
   - Host: postgres (hoặc localhost nếu từ host)
   - Port: 5432
   - Username: de
   - Password: de
   - Database: assessment

## 5. Chạy Airflow DAG

1. Trong Airflow UI, bật DAG `event_ingestion_pipeline`
2. Trigger Run hoặc chờ schedule `@daily`


## 6. Chạy Kafka stream (producer + consumer)

### 6.1. Cài phụ thuộc Python
- `source venv/bin/activate`
- `python -m pip install kafka-python psycopg2-binary`

### 6.2. Chạy consumer (bắt sự kiện vào DB)
- Mở terminal
- `python streaming/consumer.py`

### 6.3. Chạy producer (gửi CSV vào Kafka)
- Mở terminal khác
- `python streaming/producer.py`

### 6.4. Kiểm tra dữ liệu streaming
- `"select count(*) from fact_events_streaming;"`
- `"select revenue_tier, is_anomaly, value_per_passenger from fact_events_streaming limit 5;"`

## 7. Kiểm tra và gỡ lỗi

- Kafka broker: `localhost:9092`
- PostgreSQL: `localhost:5432` `assessment/de/de`
- Airflow: `http://localhost:8080` (airflow/airflow)
- Nếu `fact_events` null:
  - chắc chắn DAG chạy, CSV load thành công, schema đúng
- Nếu Kafka error:
  - kiểm tra `docker compose logs kafka zookeeper`
  - retry restart `docker compose restart kafka zookeeper`

## 8. Dọn dẹp

- `docker compose down`
- Nếu cần reset dữ liệu: `docker compose down -v`

---



### Lưu ý

- Đảm bảo chạy `consumer` trước `producer` để tránh mất bản ghi khi thiết lập!

