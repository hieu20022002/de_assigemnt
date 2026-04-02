-- 1. Tạo bảng tạm để chứa dữ liệu thô từ CSV
CREATE TEMP TABLE staging_events (
    event_id UUID,
    event_timestamp TIMESTAMP,
    entity_id INTEGER,
    zone_id INTEGER,
    destination_id INTEGER,
    vendor_id INTEGER,
    event_type TEXT,
    rate_type TEXT,
    duration INTEGER,
    passenger_count NUMERIC,
    value NUMERIC,
    sub_value NUMERIC,
    total_value NUMERIC,
    payment_method TEXT
);

-- 2. Nạp dữ liệu từ file CSV
COPY staging_events FROM '/docker-entrypoint-initdb.d/de_assessment_data.csv' WITH (FORMAT csv, HEADER true);

-- 3. Đưa dữ liệu vào các bảng Dimension (đảm bảo tính duy nhất)
INSERT INTO dim_zones (zone_id) SELECT DISTINCT zone_id FROM staging_events ON CONFLICT DO NOTHING;
INSERT INTO dim_vendors (vendor_id) SELECT DISTINCT vendor_id FROM staging_events ON CONFLICT DO NOTHING;
INSERT INTO dim_payment_methods (payment_method) SELECT DISTINCT payment_method FROM staging_events ON CONFLICT DO NOTHING;
INSERT INTO dim_event_types (event_type) SELECT DISTINCT event_type FROM staging_events ON CONFLICT DO NOTHING;
INSERT INTO dim_destination (destination_id) SELECT DISTINCT destination_id FROM staging_events ON CONFLICT DO NOTHING;
INSERT INTO dim_rate (rate_type) SELECT DISTINCT rate_type FROM staging_events ON CONFLICT DO NOTHING;
-- 4. Chuyển đổi và nạp vào bảng Fact
INSERT INTO fact_events (
    event_id, event_timestamp, entity_id, zone_id, destination_id, vendor_id, event_type, payment_method, rate_type,
    duration, value, sub_value, total_value, passenger_count
)
SELECT 
    event_id, 
    event_timestamp::TIMESTAMP, 
    entity_id, zone_id, destination_id, vendor_id, event_type, payment_method, rate_type,
    duration, value, sub_value, total_value, passenger_count
FROM staging_events;

-- Xóa bảng tạm sau khi xong
DROP TABLE staging_events;
