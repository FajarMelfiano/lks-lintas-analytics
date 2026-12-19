-- LintasJatim — Amazon Athena (workgroup lintas-workgroup, database lintas_db)
-- Tables are created by the crawlers lintas-crawler-processed and lintas-crawler-curated.

-- Q1. Data quality: clean taps per day (expected 30 days, ~3 300 taps on weekdays)
SELECT service_date, COUNT(*) AS taps
FROM taps_clean
GROUP BY service_date
ORDER BY service_date;

-- Q2. Trips and revenue per route in November 2026
SELECT route_id, COUNT(*) AS trips, SUM(fare) AS revenue, ROUND(AVG(duration_min), 1) AS avg_duration_min
FROM trips
GROUP BY route_id
ORDER BY trips DESC;

-- Q3. Card type mix
SELECT card_type, COUNT(*) AS trips, ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 1) AS pct
FROM trips
GROUP BY card_type
ORDER BY trips DESC;

-- Q4. Top 10 origin-destination pairs in the morning band
SELECT route_id, origin_name, destination_name, trips
FROM od_matrix
WHERE time_band = 'PAGI'
ORDER BY trips DESC
LIMIT 10;

-- Q5. Stops per segment (K-Means result)
SELECT segment, COUNT(*) AS stops, ROUND(AVG(avg_daily_boardings), 1) AS avg_daily_boardings
FROM stop_segments
GROUP BY segment
ORDER BY avg_daily_boardings DESC;
