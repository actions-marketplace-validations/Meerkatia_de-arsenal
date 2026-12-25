-- Free spaces per public car park in 5-minute buckets. TPKCT (total spaces) and
-- NOW_PRK_VHCL_CNT (cars parked) arrive as decimals ("1260.0"), which Spark 4's ANSI CAST to
-- INT refuses, so they go through DOUBLE. Only car parks with PRK_STTS_YN = '1' report a
-- live count; the others get no free-space number.
CREATE OR REPLACE TABLE lab.seoul.parking_free_5m USING iceberg
PARTITIONED BY (truncate(86400000, bucket_ms)) AS
SELECT
  parking_id,
  CAST(floor(observed_at_ms / 300000) AS BIGINT) * 300000 AS bucket_ms,
  count(*) AS readings,
  max(CAST(try_cast(get_json_object(payload, '$.TPKCT') AS DOUBLE) AS INT)) AS spaces,
  min(CASE WHEN get_json_object(payload, '$.PRK_STTS_YN') = '1' THEN
        CAST(try_cast(get_json_object(payload, '$.TPKCT') AS DOUBLE)
             - try_cast(get_json_object(payload, '$.NOW_PRK_VHCL_CNT') AS DOUBLE) AS INT)
      END) AS free_min
FROM lab.seoul.parking_status_raw
GROUP BY parking_id, CAST(floor(observed_at_ms / 300000) AS BIGINT) * 300000
