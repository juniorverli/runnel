-- pokemon_segments (scale run): UNNEST of an array built in SQL (the list endpoint has no nested
-- array) and a window function, two output rows per input row.
WITH parts AS (
  SELECT _runnel_raw_id AS source_raw_id,
         unnest(string_to_array(split_part(url, '/api/v2/', 2), '/')) AS segment
  FROM pokemon
),
present AS (
  SELECT * FROM parts WHERE segment IS NOT NULL AND segment <> ''
)
SELECT source_raw_id, segment,
       CAST(row_number() OVER (PARTITION BY source_raw_id ORDER BY segment) AS BIGINT) AS ordinal
FROM present
