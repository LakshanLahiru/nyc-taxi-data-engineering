-- ===================================================================
-- Star Schema Database Design for NYC Taxi Analytics
-- Target Database: PostgreSQL 15+
-- Schema: taxi
-- File: schema.sql
-- ===================================================================

CREATE SCHEMA IF NOT EXISTS taxi;

SET search_path TO taxi;

-- =========================================
-- Dimension: Date
-- =========================================
CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE NOT NULL UNIQUE,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,
    day_name VARCHAR(20),
    is_weekend BOOLEAN NOT NULL
);

-- =========================================
-- Dimension: Location
-- =========================================
CREATE TABLE IF NOT EXISTS dim_location (
    location_key SERIAL PRIMARY KEY,
    location_id INTEGER NOT NULL UNIQUE,
    borough VARCHAR(100),
    zone VARCHAR(150),
    service_zone VARCHAR(100)
);

-- =========================================
-- Dimension: Payment
-- =========================================
CREATE TABLE IF NOT EXISTS dim_payment (
    payment_key SERIAL PRIMARY KEY,
    payment_type INTEGER NOT NULL UNIQUE,
    payment_description VARCHAR(100)
);

-- Seed static payment lookup data
INSERT INTO dim_payment (payment_type, payment_description) VALUES
(0, 'Flex Fare trip'),
(1, 'Credit card'),
(2, 'Cash'),
(3, 'No charge'),
(4, 'Dispute'),
(5, 'Unknown'),
(6, 'Voided trip')
ON CONFLICT (payment_type) DO NOTHING;

-- =========================================
-- Dimension: Vendor
-- =========================================
CREATE TABLE IF NOT EXISTS dim_vendor (
    vendor_key SERIAL PRIMARY KEY,
    vendor_id INTEGER NOT NULL UNIQUE,
    vendor_name VARCHAR(150)
);

-- Seed static vendor lookup data
INSERT INTO dim_vendor (vendor_id, vendor_name) VALUES
(1, 'Creative Mobile Technologies, LLC'),
(2, 'Curb Mobility, LLC'),
(6, 'Myle Technologies Inc'),
(7, 'Helix')
ON CONFLICT (vendor_id) DO NOTHING;



-- =========================================
-- Fact Table: Taxi Trips
-- =========================================
CREATE TABLE IF NOT EXISTS fact_taxi_trips (
    trip_id BIGSERIAL PRIMARY KEY,

    pickup_date_key INTEGER NOT NULL,
    dropoff_date_key INTEGER NOT NULL,

    pickup_location_key INTEGER,
    dropoff_location_key INTEGER,

    payment_key INTEGER,
    vendor_key INTEGER,

    passenger_count INTEGER,
    pickup_hour INTEGER,
    trip_distance NUMERIC(10, 2),

    trip_duration_seconds INTEGER,

    fare_amount NUMERIC(10, 2),
    extra NUMERIC(10, 2),
    mta_tax NUMERIC(10, 2),
    tip_amount NUMERIC(10, 2),
    tolls_amount NUMERIC(10, 2),
    improvement_surcharge NUMERIC(10, 2),
    congestion_surcharge NUMERIC(10, 2),
    airport_fee NUMERIC(10, 2),

    total_amount NUMERIC(10, 2),

    FOREIGN KEY (pickup_date_key)
        REFERENCES dim_date(date_key),

    FOREIGN KEY (dropoff_date_key)
        REFERENCES dim_date(date_key),

    FOREIGN KEY (pickup_location_key)
        REFERENCES dim_location(location_key),

    FOREIGN KEY (dropoff_location_key)
        REFERENCES dim_location(location_key),

    FOREIGN KEY (payment_key)
        REFERENCES dim_payment(payment_key),

    FOREIGN KEY (vendor_key)
        REFERENCES dim_vendor(vendor_key)
);

-- =========================================
-- Performance Indexes
-- =========================================
CREATE INDEX IF NOT EXISTS idx_fact_pickup_date ON fact_taxi_trips(pickup_date_key);
CREATE INDEX IF NOT EXISTS idx_fact_dropoff_date ON fact_taxi_trips(dropoff_date_key);
CREATE INDEX IF NOT EXISTS idx_fact_pickup_loc ON fact_taxi_trips(pickup_location_key);
CREATE INDEX IF NOT EXISTS idx_fact_payment ON fact_taxi_trips(payment_key);
CREATE INDEX IF NOT EXISTS idx_fact_vendor ON fact_taxi_trips(vendor_key);
