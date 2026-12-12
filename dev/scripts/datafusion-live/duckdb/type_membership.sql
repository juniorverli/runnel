-- DuckDB dialect twin of sql/type_membership.sql. External check only: the product never ships DuckDB.
-- json_each over a missing or empty array gives no row, which is what the DataFusion version's NULL filter does.
WITH flat AS (
  SELECT t."id" AS type_id, t."name" AS type_name,
         json_extract_string(m.value, '$.pokemon.name') AS pokemon_name,
         json_extract_string(m.value, '$.pokemon.url') AS pokemon_url,
         CAST(json_extract(m.value, '$.slot') AS BIGINT) AS slot
  FROM "type" t, json_each(json_extract(t._runnel_data_json, '$.pokemon')) AS m
)
SELECT f.type_id AS type_id,
       CAST(f.type_id AS VARCHAR) AS type_key,
       f.type_name AS type_name,
       CAST(split_part(f.pokemon_url, '/', 7) AS BIGINT) AS pokemon_id,
       f.pokemon_name AS pokemon_name,
       f.slot AS slot,
       CASE WHEN f.slot = 1 THEN 'primary' WHEN f.slot = 2 THEN 'secondary' ELSE 'other' END AS slot_kind,
       p."name" AS listed_name,
       CAST(split_part(p.url, '/', 7) AS BIGINT) AS listed_id
FROM flat f
LEFT JOIN pokemon p ON p.url = f.pokemon_url
