-- Stations nearly empty in their latest 5-minute bucket: the "few bikes left" list an app
-- would show. Reads the table bike_station_5m.sql builds.
CREATE OR REPLACE TABLE lab.seoul.bike_shortage USING iceberg AS
SELECT station_id, bucket_ms, min_bikes, racks
FROM (
  SELECT
    station_id,
    bucket_ms,
    min_bikes,
    racks,
    row_number() OVER (PARTITION BY station_id ORDER BY bucket_ms DESC) AS rn
  FROM lab.seoul.bike_station_5m
) latest
WHERE rn = 1 AND min_bikes <= 2
