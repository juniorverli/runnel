-- pokemon_rows (scale run): one output row per input row. JSON function, CAST to VARCHAR, CASE, a
-- declared decimal, a UTC microsecond timestamp and a column that is NULL for nine rows in ten.
SELECT _runnel_raw_id AS source_raw_id,
       CAST(split_part(url, '/', 7) AS BIGINT) AS pokemon_id,
       CAST(CAST(split_part(url, '/', 7) AS BIGINT) AS VARCHAR) AS pokemon_key,
       json_get_str(_runnel_data_json, 'name') AS json_name,
       CASE WHEN length("name") > 9 THEN 'long' WHEN length("name") > 5 THEN 'medium' ELSE 'short' END AS name_class,
       CAST(CAST(split_part(url, '/', 7) AS BIGINT) * 1.25 AS DECIMAL(14, 2)) AS weighted_id,
       arrow_cast(_runnel_extracted_at, 'Timestamp(Microsecond, Some("UTC"))') AS extracted_at,
       CASE WHEN CAST(split_part(url, '/', 7) AS BIGINT) % 10 = 0 THEN "name" END AS tenth_name
FROM pokemon
