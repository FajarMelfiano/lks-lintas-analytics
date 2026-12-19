-- LintasJatim — Amazon Redshift schema (run in Query Editor v2 on lintas-redshift / lintasdb)
-- Column ORDER matters: COPY ... FORMAT AS PARQUET maps columns by position.

CREATE SCHEMA IF NOT EXISTS lintas;

CREATE TABLE IF NOT EXISTS lintas.route_kpi (
    route_id             VARCHAR(8)    NOT NULL,
    route_name           VARCHAR(80),
    service_date         DATE          NOT NULL,
    total_trips          BIGINT,
    unique_riders        BIGINT,
    revenue              BIGINT,
    avg_duration_min     DOUBLE PRECISION,
    avg_stops            DOUBLE PRECISION,
    student_share_pct    DOUBLE PRECISION,
    peak_hour            INTEGER,
    peak_hour_trips      BIGINT,
    buses                BIGINT,
    fleet_capacity       BIGINT,
    length_km            DOUBLE PRECISION,
    peak_load_factor_pct DOUBLE PRECISION
)
DISTSTYLE KEY DISTKEY (route_id) SORTKEY (service_date);

CREATE TABLE IF NOT EXISTS lintas.hourly_demand (
    route_id     VARCHAR(8) NOT NULL,
    service_date DATE       NOT NULL,
    tap_hour     INTEGER    NOT NULL,
    trips        BIGINT
)
DISTSTYLE KEY DISTKEY (route_id) SORTKEY (service_date, tap_hour);

CREATE TABLE IF NOT EXISTS lintas.stop_segments (
    stop_id             VARCHAR(12) NOT NULL,
    stop_name           VARCHAR(80),
    route_id            VARCHAR(8),
    cluster             INTEGER,
    segment             VARCHAR(24),
    avg_daily_boardings DOUBLE PRECISION,
    share_pagi          DOUBLE PRECISION,
    share_siang         DOUBLE PRECISION,
    share_sore          DOUBLE PRECISION,
    share_malam         DOUBLE PRECISION
)
DISTSTYLE ALL;

CREATE TABLE IF NOT EXISTS lintas.od_matrix (
    route_id         VARCHAR(8)  NOT NULL,
    origin_stop      VARCHAR(12),
    origin_name      VARCHAR(80),
    destination_stop VARCHAR(12),
    destination_name VARCHAR(80),
    time_band        VARCHAR(8),
    trips            BIGINT,
    avg_duration_min DOUBLE PRECISION
)
DISTSTYLE KEY DISTKEY (route_id);

CREATE TABLE IF NOT EXISTS lintas.load_audit (
    loaded_at TIMESTAMP DEFAULT GETDATE(),
    source    VARCHAR(64)
);

-- Views used by analysts
CREATE OR REPLACE VIEW lintas.v_route_monthly AS
SELECT route_id, route_name,
       SUM(total_trips)                   AS trips,
       SUM(revenue)                       AS revenue,
       ROUND(AVG(avg_duration_min), 1)    AS avg_duration_min,
       ROUND(AVG(peak_load_factor_pct), 1) AS avg_peak_load_pct,
       ROUND(AVG(student_share_pct), 1)   AS student_share_pct
FROM lintas.route_kpi
GROUP BY route_id, route_name;

CREATE OR REPLACE VIEW lintas.v_weekday_vs_weekend AS
SELECT route_id,
       CASE WHEN DATE_PART(dow, service_date) IN (0, 6) THEN 'WEEKEND' ELSE 'WEEKDAY' END AS day_type,
       ROUND(AVG(total_trips), 0) AS avg_daily_trips
FROM lintas.route_kpi
GROUP BY 1, 2;

CREATE OR REPLACE VIEW lintas.v_busiest_hours AS
SELECT route_id, tap_hour, SUM(trips) AS trips,
       RANK() OVER (PARTITION BY route_id ORDER BY SUM(trips) DESC) AS rank_in_route
FROM lintas.hourly_demand
GROUP BY route_id, tap_hour;
