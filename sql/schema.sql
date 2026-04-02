-- 1. Tạo bảng Dimension cho Khu vực
CREATE TABLE dim_zones (
    zone_id INTEGER PRIMARY KEY
);

-- 2. Tạo bảng Dimension cho Nhà cung cấp
CREATE TABLE dim_vendors (
    vendor_id INTEGER PRIMARY KEY
);

-- 3. Tạo bảng Dimension cho Phương thức thanh toán
CREATE TABLE dim_payment_methods (
    payment_method TEXT PRIMARY KEY
);

-- 4. Tạo bảng Dimension cho Loại sự kiện
CREATE TABLE dim_event_types (
    event_type TEXT PRIMARY KEY
);

-- 5. Tạo bảng Dimension cho Destination
CREATE TABLE dim_destination (
    destination_id INTEGER PRIMARY KEY
);

-- 6. Tạo bảng Dimension cho Rate
CREATE TABLE dim_rate (
    rate_type TEXT PRIMARY KEY
);

-- 7. Tạo bảng Fact Sự kiện chính
CREATE TABLE fact_events (
    event_id UUID PRIMARY KEY,
    event_timestamp TIMESTAMP NOT NULL,
    entity_id INTEGER,
    zone_id INTEGER REFERENCES dim_zones(zone_id),
    destination_id INTEGER REFERENCES dim_destination(destination_id),
    vendor_id INTEGER REFERENCES dim_vendors(vendor_id),
    event_type TEXT REFERENCES dim_event_types(event_type),
    payment_method TEXT REFERENCES dim_payment_methods(payment_method),
    rate_type TEXT REFERENCES dim_rate(rate_type),
    duration INTEGER,
    value NUMERIC(12, 2),
    sub_value NUMERIC(12, 2),
    total_value NUMERIC(12, 2),
    passenger_count NUMERIC (12, 2)
);

-- 8. Tạo Index để tối ưu hiệu suất truy vấn phân tích
CREATE INDEX idx_events_timestamp ON fact_events(event_timestamp);
CREATE INDEX idx_events_zone ON fact_events(zone_id);
CREATE INDEX idx_events_type ON fact_events(event_type);
CREATE INDEX idx_events_rate ON fact_events(rate_type);
CREATE INDEX idx_events_destination ON fact_events(destination_id);
CREATE INDEX idx_events_vendor ON fact_events(vendor_id);
CREATE INDEX idx_events_payment ON fact_events(payment_method);

CREATE TABLE IF NOT EXISTS fact_events_streaming (
    event_id UUID PRIMARY KEY,
    event_timestamp TIMESTAMP NOT NULL,
    entity_id INTEGER,
    zone_id INTEGER,
    destination_id INTEGER,
    vendor_id INTEGER,
    event_type TEXT,
    payment_method TEXT,
    rate_type TEXT,
    duration INTEGER,
    value NUMERIC(12, 2),
    sub_value NUMERIC(12, 2),
    total_value NUMERIC(12, 2),
    passenger_count NUMERIC(12, 2),
    revenue_tier TEXT,
    value_per_passenger NUMERIC(12, 2),
    is_anomaly BOOLEAN,
    processed_at TIMESTAMP
);

