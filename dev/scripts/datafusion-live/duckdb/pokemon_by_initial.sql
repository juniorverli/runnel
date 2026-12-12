-- DuckDB dialect twin of sql/pokemon_by_initial.sql. External check only.
SELECT substr("name", 1, 1) AS initial,
       count(*) AS pokemon_rows,
       count(DISTINCT url) AS distinct_urls,
       min(CAST(split_part(url, '/', 7) AS BIGINT)) AS min_id,
       max(CAST(split_part(url, '/', 7) AS BIGINT)) AS max_id
FROM pokemon
GROUP BY substr("name", 1, 1)
