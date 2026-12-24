-- Bikes per station in 5-minute buckets, recomputed in full from the raw stream.
-- Written for Spark; the same file runs in DuckDB through fons (source `lab`), which is
-- how ./lab.sh check proves both engines give the same answer.
CREATE OR REPLACE TABLE lab.seoul.bike_station_5m USING iceberg AS
SELECT
  station_id,
  CAST(floor(observed_at_ms / 300000) AS BIGINT) * 300000 AS bucket_ms,
  count(*) AS readings,
  min(bikes) AS min_bikes,
  max(bikes) AS max_bikes,
  CAST(sum(bikes) AS BIGINT) AS sum_bikes,  -- DuckDB sums BIGINT into HUGEINT; pin the type
  max(racks) AS racks
FROM lab.seoul.bike_status_raw
GROUP BY station_id, CAST(floor(observed_at_ms / 300000) AS BIGINT) * 300000
