-- pokemon_by_initial (scale run): GROUP BY over every input row. substr gives a string view in
-- DataFusion, so the key is cast to VARCHAR for the declared text column.
WITH named AS (
  SELECT CAST(substr("name", 1, 1) AS VARCHAR) AS initial, url FROM pokemon
)
SELECT initial,
       count(*) AS pokemon_rows,
       count(DISTINCT url) AS distinct_urls,
       min(CAST(split_part(url, '/', 7) AS BIGINT)) AS min_id,
       max(CAST(split_part(url, '/', 7) AS BIGINT)) AS max_id
FROM named
GROUP BY initial
