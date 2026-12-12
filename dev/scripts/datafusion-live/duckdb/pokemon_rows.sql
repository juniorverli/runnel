-- DuckDB dialect twin of sql/pokemon_rows.sql. External check only.
SELECT _runnel_raw_id AS source_raw_id,
       CAST(split_part(url, '/', 7) AS BIGINT) AS pokemon_id,
       CAST(CAST(split_part(url, '/', 7) AS BIGINT) AS VARCHAR) AS pokemon_key,
       json_extract_string(_runnel_data_json, '$.name') AS json_name,
       CASE WHEN length("name") > 9 THEN 'long' WHEN length("name") > 5 THEN 'medium' ELSE 'short' END AS name_class,
       CAST(CAST(split_part(url, '/', 7) AS BIGINT) * 1.25 AS DECIMAL(14, 2)) AS weighted_id,
       CAST(_runnel_extracted_at AS TIMESTAMPTZ) AS extracted_at,
       CASE WHEN CAST(split_part(url, '/', 7) AS BIGINT) % 10 = 0 THEN "name" END AS tenth_name
FROM pokemon
