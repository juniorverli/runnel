-- ability_holder: one row per (ability, pokemon) pair, with two window functions. UNNEST of the
-- nested `pokemon` array of each ability detail record; json_get_bool reads is_hidden. row_number
-- is unsigned in DataFusion, so it is cast to BIGINT for the declared integer column.
WITH holders AS (
  SELECT "id" AS ability_id, "name" AS ability_name,
         unnest(json_get_array(_runnel_data_json, 'pokemon')) AS holder
  FROM ability
),
present AS (
  SELECT * FROM holders WHERE holder IS NOT NULL
),
flat AS (
  SELECT ability_id, ability_name,
         json_get_str(holder, 'pokemon', 'name') AS pokemon_name,
         CAST(split_part(json_get_str(holder, 'pokemon', 'url'), '/', 7) AS BIGINT) AS pokemon_id,
         json_get_bool(holder, 'is_hidden') AS is_hidden,
         json_get_int(holder, 'slot') AS slot
  FROM present
)
SELECT ability_id, ability_name, pokemon_id, pokemon_name, is_hidden, slot,
       CAST(row_number() OVER (PARTITION BY pokemon_id ORDER BY ability_id) AS BIGINT) AS ability_rank,
       count(*) OVER (PARTITION BY pokemon_id) AS abilities_in_window
FROM flat
