-- Star schema in Amazon Redshift. Sort keys play the role DuckDB's zone maps and the Parquet
-- row-group statistics play elsewhere: date- and zone-filtered queries skip most blocks.
CREATE TABLE IF NOT EXISTS fact_trip (
    pickup_month      VARCHAR(7)  NOT NULL,
    pickup_date_key   INTEGER,
    pickup_hour       INTEGER,
    pickup_datetime   TIMESTAMP,
    dropoff_datetime  TIMESTAMP,
    pu_location_id    INTEGER,
    do_location_id    INTEGER,
    vendor_id         INTEGER,
    payment_type      INTEGER,
    ratecode_id       INTEGER,
    passenger_count   DOUBLE PRECISION,
    trip_distance     DOUBLE PRECISION,
    duration_min      DOUBLE PRECISION,
    fare_amount       DOUBLE PRECISION,
    total_amount      DOUBLE PRECISION,
    is_reversal       BOOLEAN,
    is_flex_fare      BOOLEAN,
    suspect_distance  BOOLEAN,
    zero_distance     BOOLEAN,
    unknown_zone      BOOLEAN,
    suspect_fare      BOOLEAN
) DISTSTYLE AUTO COMPOUND SORTKEY (pickup_date_key, pu_location_id);

CREATE TABLE IF NOT EXISTS agg_daily_zone_hour (
    pickup_month     VARCHAR(7) NOT NULL,
    pickup_date_key  INTEGER,
    pickup_hour      INTEGER,
    pu_location_id   INTEGER,
    trips            BIGINT,
    gross_revenue    DOUBLE PRECISION,
    net_revenue      DOUBLE PRECISION,
    total_distance   DOUBLE PRECISION,
    total_minutes    DOUBLE PRECISION
) DISTSTYLE AUTO COMPOUND SORTKEY (pickup_date_key, pu_location_id, pickup_hour);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER, date DATE, year INTEGER, month INTEGER, day INTEGER,
    day_of_week INTEGER, day_name VARCHAR(10), is_weekend BOOLEAN
) DISTSTYLE ALL;

CREATE TABLE IF NOT EXISTS dim_location (
    location_id INTEGER, borough VARCHAR(32), zone VARCHAR(64), service_zone VARCHAR(32)
) DISTSTYLE ALL;

CREATE TABLE IF NOT EXISTS dim_vendor (vendor_id INTEGER, vendor_name VARCHAR(64)) DISTSTYLE ALL;
CREATE TABLE IF NOT EXISTS dim_payment_type (payment_type INTEGER, payment_name VARCHAR(64)) DISTSTYLE ALL;
CREATE TABLE IF NOT EXISTS dim_rate_code (ratecode_id INTEGER, rate_name VARCHAR(64)) DISTSTYLE ALL;
