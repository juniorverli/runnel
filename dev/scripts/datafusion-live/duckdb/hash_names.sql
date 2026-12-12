-- DuckDB dialect twin of sql/hash_names.sql. External check only.
SELECT _runnel_raw_id AS source_raw_id,
       substr("name", 1, 3) AS prefix,
       md5("name") AS name_md5,
       lower(trim("name")) AS lowered,
       CASE WHEN length("name") > 6 THEN upper("name") ELSE "name" END AS shouted
FROM pokemon
