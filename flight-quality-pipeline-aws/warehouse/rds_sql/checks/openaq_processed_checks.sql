-- ============================================================
-- Data validation checks for dbo.openaq_processed
-- Run these against your Amazon RDS for SQL Server instance (Query editor in Azure Data Studio,
-- SSMS, or `sqlcmd`).
-- ============================================================

-- 0. List actual columns (safest first step - confirms schema before the queries below)
SELECT column_name, data_type
FROM INFORMATION_SCHEMA.COLUMNS
WHERE table_name = 'openaq_processed'
ORDER BY ordinal_position;

-- 1. Row count
SELECT COUNT(*) AS row_count
FROM dbo.openaq_processed;

-- 2. Sample rows (T-SQL uses TOP N, not LIMIT N)
SELECT TOP 10 *
FROM dbo.openaq_processed;

-- 3. Breakdown by country/parameter, with reading time range
SELECT
  country,
  parameter,
  COUNT(*) AS measurement_count,
  MIN(period__datetime_from__utc) AS earliest_reading,
  MAX(period__datetime_from__utc) AS latest_reading
FROM dbo.openaq_processed
GROUP BY country, parameter
ORDER BY country, parameter;

-- 4. Null / data-quality spot check on key columns
-- (T-SQL has no COUNTIF - use SUM(CASE WHEN ... THEN 1 ELSE 0 END) instead)
SELECT
  SUM(CASE WHEN value IS NULL THEN 1 ELSE 0 END) AS null_value_count,
  SUM(CASE WHEN sensor_id IS NULL THEN 1 ELSE 0 END) AS null_sensor_id_count,
  SUM(CASE WHEN location_id IS NULL THEN 1 ELSE 0 END) AS null_location_id_count
FROM dbo.openaq_processed;

-- 5. Duplicate check (same sensor reporting the same reading window twice)
SELECT TOP 20
  sensor_id,
  period__datetime_from__utc,
  COUNT(*) AS dup_count
FROM dbo.openaq_processed
GROUP BY sensor_id, period__datetime_from__utc
HAVING COUNT(*) > 1
ORDER BY dup_count DESC;

-- 6. Distinct locations/sensors actually loaded (sanity check on backfill scope)
SELECT
  COUNT(DISTINCT location_id) AS distinct_locations,
  COUNT(DISTINCT sensor_id) AS distinct_sensors
FROM dbo.openaq_processed;
