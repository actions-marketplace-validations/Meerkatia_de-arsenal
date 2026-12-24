-- Culture events in the latest daily snapshot: what a culture card benefit could apply to.
-- Spark SQL on the raw API record (TITLE, CODENAME, GUNAME, IS_FREE, STRTDATE, END_DATE, as
-- in a live response on 2026-12-24).
CREATE OR REPLACE TABLE lab.seoul.culture_events_current USING iceberg AS
SELECT
  record_id,
  get_json_object(payload, '$.TITLE') AS title,
  get_json_object(payload, '$.CODENAME') AS category,
  get_json_object(payload, '$.GUNAME') AS district,
  get_json_object(payload, '$.IS_FREE') = '무료' AS is_free,
  CAST(substr(get_json_object(payload, '$.STRTDATE'), 1, 10) AS DATE) AS starts_on,
  CAST(substr(get_json_object(payload, '$.END_DATE'), 1, 10) AS DATE) AS ends_on
FROM lab.seoul.culture_events_raw
WHERE observed_at_ms = (SELECT max(observed_at_ms) FROM lab.seoul.culture_events_raw)
