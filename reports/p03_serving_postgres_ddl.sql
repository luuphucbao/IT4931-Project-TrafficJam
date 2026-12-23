-- ==============================================================================
-- POSTGRESQL SERVING LAYER BATCH VIEWS DDL (PILLAR 3: SPARK BATCH ANALYTICS)
-- Author: Nguyễn Hùng Anh (MSSV: 202416113)
-- ==============================================================================

-- 1. Ma trận phân vị và ngưỡng ùn tắc IQR (6,312 dòng: 263 zones x 24 hours)
CREATE TABLE IF NOT EXISTS p03_congestion_iqr_matrix (
    location_id INT NOT NULL,
    borough VARCHAR(50) NOT NULL,
    zone_name VARCHAR(100) NOT NULL,
    service_zone VARCHAR(50),
    hour_of_day INT NOT NULL,
    sample_count BIGINT NOT NULL,
    is_imputed BOOLEAN NOT NULL DEFAULT FALSE,
    centroid_lat DOUBLE PRECISION NOT NULL,
    centroid_lon DOUBLE PRECISION NOT NULL,
    mean_speed_kmh REAL NOT NULL,
    p10_speed_kmh REAL NOT NULL,
    q1_speed_kmh REAL NOT NULL,
    median_speed_kmh REAL NOT NULL,
    q3_speed_kmh REAL NOT NULL,
    p90_speed_kmh REAL NOT NULL,
    iqr_speed_kmh REAL NOT NULL,
    tukey_lower_bound_kmh REAL NOT NULL,
    congestion_threshold_kmh REAL NOT NULL,
    q1_fare_usd REAL NOT NULL,
    median_fare_usd REAL NOT NULL,
    q3_fare_usd REAL NOT NULL,
    iqr_fare_usd REAL NOT NULL,
    fare_upper_bound_usd REAL NOT NULL,
    PRIMARY KEY (location_id, hour_of_day)
);
CREATE INDEX IF NOT EXISTS idx_iqr_lookup ON p03_congestion_iqr_matrix (location_id, hour_of_day);

-- 2. Hồ sơ vận tốc và lưu lượng theo quận và khung giờ (144 dòng)
CREATE TABLE IF NOT EXISTS p03_hourly_borough_stats (
    borough VARCHAR(50) NOT NULL,
    hour_of_day INT NOT NULL,
    total_trips BIGINT NOT NULL,
    mean_speed_kmh REAL NOT NULL,
    stddev_speed_kmh REAL NOT NULL,
    mean_duration_min REAL NOT NULL,
    mean_distance_miles REAL NOT NULL,
    mean_fare_usd REAL NOT NULL,
    free_flow_speed_kmh REAL NOT NULL,
    speed_reduction_index_pct REAL NOT NULL,
    PRIMARY KEY (borough, hour_of_day)
);

-- 3. Top 50 Hành lang giao thông huyết mạch đô thị (O-D Matrix)
CREATE TABLE IF NOT EXISTS p03_od_top_corridors (
    pu_location_id INT NOT NULL,
    pu_borough VARCHAR(50) NOT NULL,
    pu_zone VARCHAR(100) NOT NULL,
    do_location_id INT NOT NULL,
    do_borough VARCHAR(50) NOT NULL,
    do_zone VARCHAR(100) NOT NULL,
    trip_count BIGINT NOT NULL,
    avg_speed_kmh REAL NOT NULL,
    avg_duration_min REAL NOT NULL,
    avg_distance_miles REAL NOT NULL,
    avg_fare_usd REAL NOT NULL,
    is_intra_zone INT NOT NULL,
    is_intra_borough INT NOT NULL,
    PRIMARY KEY (pu_location_id, do_location_id)
);

-- 4. Bảng tương quan đa nguồn Thời tiết - Giao thông - Tai nạn
CREATE TABLE IF NOT EXISTS p03_weather_crash_correlation (
    date_str DATE NOT NULL,
    hour_of_day INT NOT NULL,
    borough VARCHAR(50) NOT NULL,
    trip_count BIGINT NOT NULL,
    avg_speed_kmh REAL NOT NULL,
    avg_fare_usd REAL NOT NULL,
    temperature_2m_c REAL,
    precipitation_mm REAL,
    is_heavy_rain BOOLEAN,
    is_rainy BOOLEAN,
    crash_count INT DEFAULT 0,
    persons_injured INT DEFAULT 0,
    persons_killed INT DEFAULT 0,
    weather_condition VARCHAR(50),
    PRIMARY KEY (date_str, hour_of_day, borough)
);

-- 5. Chuỗi thời gian vận tốc trung bình ngày và trung bình trượt 366 ngày
CREATE TABLE IF NOT EXISTS p03_daily_timeseries (
    date_str DATE PRIMARY KEY,
    total_trips BIGINT NOT NULL,
    daily_speed_kmh REAL NOT NULL,
    morning_peak_speed_kmh REAL,
    evening_peak_speed_kmh REAL,
    ma_7_speed_kmh REAL,
    ma_28_speed_kmh REAL,
    ma_7_morning_speed_kmh REAL,
    ma_7_evening_speed_kmh REAL
);
