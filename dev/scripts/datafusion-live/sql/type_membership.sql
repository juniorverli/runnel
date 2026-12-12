-- type_membership: one row per (type, pokemon) pair. UNNEST of the nested `pokemon` array of each
-- type detail record, JSON functions over _runnel_data_json, a LEFT JOIN to the pokemon list stream, a
-- CASE, a CAST to VARCHAR and columns that are NULL for most rows (the list holds only the pokemon of
-- its own window). A type with an empty array unnests to one NULL row, which the filter drops.
WITH members AS (
  SELECT "id" AS type_id, "name" AS type_name,
         unnest(json_get_array(_runnel_data_json, 'pokemon')) AS member
  FROM type
),
present AS (
  SELECT * FROM members WHERE member IS NOT NULL
),
flat AS (
  SELECT type_id, type_name,
         json_get_str(member, 'pokemon', 'name') AS pokemon_name,
         json_get_str(member, 'pokemon', 'url') AS pokemon_url,
         json_get_int(member, 'slot') AS slot
  FROM present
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
