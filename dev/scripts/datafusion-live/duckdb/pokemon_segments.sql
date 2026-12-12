-- DuckDB dialect twin of sql/pokemon_segments.sql. External check only.
WITH parts AS (
  SELECT _runnel_raw_id AS source_raw_id,
         unnest(string_split(split_part(url, '/api/v2/', 2), '/')) AS segment
  FROM pokemon
),
present AS (
  SELECT * FROM parts WHERE segment IS NOT NULL AND segment <> ''
)
SELECT source_raw_id, segment,
       CAST(row_number() OVER (PARTITION BY source_raw_id ORDER BY segment) AS BIGINT) AS ordinal
FROM present
