import json
import psycopg2
from psycopg2.extras import execute_values
from kafka import KafkaConsumer
from datetime import datetime

# 1. Cấu hình kết nối DB
conn = psycopg2.connect(
    host="localhost",
    database="assessment",
    user="de",
    password="de"
)
cursor = conn.cursor()

# 2. Cấu hình Kafka Consumer
consumer = KafkaConsumer(
    'events',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    group_id='event-processing-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

BATCH_SIZE = 100
batch_data = []

def process_and_enrich(record):
    """
    Hàm xử lý: Đọc đủ các cột từ CSV và làm giàu dữ liệu
    """
    # Hàm hỗ trợ chuyển đổi kiểu dữ liệu an toàn (tránh lỗi khi CSV có ô trống)
    def safe_int(val):
        try: return int(val) if val else None
        except: return None
        
    def safe_float(val):
        try: return float(val) if val else None
        except: return None

    # Lấy dữ liệu thô
    event_id = record.get('event_id')
    event_timestamp = record.get('event_timestamp')
    entity_id = safe_int(record.get('entity_id'))
    zone_id = safe_int(record.get('zone_id'))
    destination_id = safe_int(record.get('destination_id'))
    vendor_id = safe_int(record.get('vendor_id'))
    event_type = record.get('event_type')
    payment_method = record.get('payment_method')
    rate_type = record.get('rate_type')
    
    # Đảm bảo có giá trị mặc định cho việc tính toán
    duration = safe_int(record.get('duration')) or 0
    value = safe_float(record.get('value'))
    sub_value = safe_float(record.get('sub_value'))
    total_value = safe_float(record.get('total_value')) or 0.0
    passenger_count = safe_float(record.get('passenger_count')) or 1.0

    # DATA ENRICHMENT (Làm giàu dữ liệu)
    revenue_tier = 'HIGH' if total_value > 50.0 else 'STANDARD'
    value_per_passenger = round(total_value / passenger_count, 2) if passenger_count > 0 else 0.0
    is_anomaly = True if duration > 7200 else False
    processed_at = datetime.now().isoformat()

    # Trả về TUPLE theo đúng thứ tự của bảng SQL
    return (
        event_id, event_timestamp, entity_id, zone_id, destination_id, vendor_id,
        event_type, payment_method, rate_type, duration, value, sub_value,
        total_value, passenger_count, 
        revenue_tier, value_per_passenger, is_anomaly, processed_at
    )

def insert_batch_to_db(batch):
    """
    Chèn 1 lô dữ liệu vào PostgreSQL để tối ưu tốc độ I/O
    """
    if not batch:
        return

    try:
        query = """
        INSERT INTO fact_events_streaming (
            event_id, event_timestamp, entity_id, zone_id, destination_id, vendor_id,
            event_type, payment_method, rate_type, duration, value, sub_value,
            total_value, passenger_count, revenue_tier, value_per_passenger, is_anomaly, processed_at
        )
        VALUES %s
        ON CONFLICT (event_id) DO NOTHING;
        """
        execute_values(cursor, query, batch)
        conn.commit()
        print(f"✅ Đã lưu lô {len(batch)} sự kiện vào Database.")
    except Exception as e:
        print(f"❌ Lỗi DB: {e}")
        conn.rollback()

print("Đang chờ sự kiện từ Kafka...")

# Vòng lặp chính xử lý dữ liệu stream
for message in consumer:
    raw_record = message.value
    
    enriched_tuple = process_and_enrich(raw_record)
    batch_data.append(enriched_tuple)
    
    # Khi đủ 100 bản ghi thì đẩy 1 lần
    if len(batch_data) >= BATCH_SIZE:
        insert_batch_to_db(batch_data)
        batch_data.clear()