-- Card payments and the busiest level per area, in 10-minute buckets (the feed's refresh).
-- Spark SQL: fields come out of the raw API record with get_json_object, so a field the
-- provider renames changes this file, never the raw table. Paths and level names are the
-- ones in a live response (2026-12-24): area figures sit under LIVE_CMRCL_STTS.
CREATE OR REPLACE TABLE lab.seoul.commerce_area_10m USING iceberg
PARTITIONED BY (truncate(86400000, bucket_ms)) AS
SELECT
  area,
  CAST(floor(observed_at_ms / 600000) AS BIGINT) * 600000 AS bucket_ms,
  count(*) AS readings,
  max(get_json_object(payload, '$.LIVE_CMRCL_STTS.CMRCL_TIME')) AS provider_time,
  max(CAST(get_json_object(payload, '$.LIVE_CMRCL_STTS.AREA_SH_PAYMENT_CNT') AS BIGINT))
    AS payments_max,
  max(CASE get_json_object(payload, '$.LIVE_CMRCL_STTS.AREA_CMRCL_LVL')
        WHEN '한산한' THEN 1 WHEN '보통' THEN 2 WHEN '바쁜' THEN 3 WHEN '분주한' THEN 4
      END) AS busy_level_max  -- 1 한산한 .. 4 분주한
FROM lab.seoul.commerce_status_raw
GROUP BY area, CAST(floor(observed_at_ms / 600000) AS BIGINT) * 600000
