-- 1. Drop all existing structures
DROP VIEW IF EXISTS weather_gold_summary; -- Cleaning up the old view
DROP TABLE IF EXISTS weather_gold CASCADE;
DROP TABLE IF EXISTS weather_silver CASCADE;
DROP TABLE IF EXISTS weather_bronze CASCADE;

-- 2. CREATE BRONZE LAYER (Raw Data)
CREATE TABLE weather_bronze (
    id SERIAL PRIMARY KEY,
    raw_content JSONB NOT NULL,
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 3. CREATE SILVER LAYER (Cleaned Data)
CREATE TABLE weather_silver (
    id SERIAL PRIMARY KEY,
    city_name VARCHAR(100),
    temp_celsius NUMERIC(5, 2),
    humidity INTEGER,
    weather_main VARCHAR(50),
    measured_at TIMESTAMP NOT NULL,
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(city_name, measured_at) -- Avoids duplicate records
);

-- 4. CREATE GOLD LAYER (Business/Analytical Data)
-- Now defined as a permanent table as requested
CREATE TABLE weather_gold (
    id SERIAL PRIMARY KEY,
    city_name VARCHAR(100),
    report_date DATE,
    avg_temp_celsius NUMERIC(5, 2),
    max_temp_celsius NUMERIC(5, 2),
    min_temp_celsius NUMERIC(5, 2),
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(city_name, report_date) -- Ensures one record per city/day
);