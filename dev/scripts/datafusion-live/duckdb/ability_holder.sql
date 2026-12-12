-- DuckDB dialect twin of sql/ability_holder.sql. External check only.
WITH flat AS (
  SELECT a."id" AS ability_id, a."name" AS ability_name,
         json_extract_string(h.value, '$.pokemon.name') AS pokemon_name,
         CAST(split_part(json_extract_string(h.value, '$.pokemon.url'), '/', 7) AS BIGINT) AS pokemon_id,
         CAST(json_extract(h.value, '$.is_hidden') AS BOOLEAN) AS is_hidden,
         CAST(json_extract(h.value, '$.slot') AS BIGINT) AS slot
  FROM ability a, json_each(json_extract(a._runnel_data_json, '$.pokemon')) AS h
)
SELECT ability_id, ability_name, pokemon_id, pokemon_name, is_hidden, slot,
       CAST(row_number() OVER (PARTITION BY pokemon_id ORDER BY ability_id) AS BIGINT) AS ability_rank,
       count(*) OVER (PARTITION BY pokemon_id) AS abilities_in_window
FROM flat
