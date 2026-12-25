-- Everyday goods prices by market in the latest daily snapshot, to put a won value on a
-- discount. Spark SQL on the raw API record; field names as in a live response (2026-12-24):
-- MRKT_MART_NM market, MRKT_TYPE_SE_NM 전통시장/대형마트, SGG_NM district, ITEM_NAME item,
-- UNIT, PRC price (text), CHCK_YMD survey day, YM month.
-- DISTINCT: the provider's pages overlap, and a live snapshot held up to 3 copies of a record.
CREATE OR REPLACE TABLE lab.seoul.market_prices_latest USING iceberg AS
SELECT DISTINCT
  record_id,
  get_json_object(payload, '$.MRKT_MART_NM') AS market,
  get_json_object(payload, '$.MRKT_TYPE_SE_NM') AS market_type,
  get_json_object(payload, '$.SGG_NM') AS district,
  get_json_object(payload, '$.ITEM_NAME') AS item,
  get_json_object(payload, '$.UNIT') AS unit,
  CAST(try_cast(get_json_object(payload, '$.PRC') AS DOUBLE) AS BIGINT) AS price_won,
  CAST(get_json_object(payload, '$.CHCK_YMD') AS DATE) AS surveyed_on,
  get_json_object(payload, '$.YM') AS year_month
FROM lab.seoul.market_prices_raw
WHERE observed_at_ms = (SELECT max(observed_at_ms) FROM lab.seoul.market_prices_raw)
