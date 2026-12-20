-- pokemon_abilities: one row per ability of each Pokemon. UNNEST in the select list, as Runnel Transform runs it.
-- An empty abilities list unnests to no row. A NULL list unnests to one NULL row, which the filter drops.
WITH abilities AS (
  SELECT "id", "name", _runnel_raw_id, unnest(json_get_array(_runnel_record_json, 'abilities')) AS ability
  FROM pokemon
),
present AS (
  SELECT * FROM abilities WHERE ability IS NOT NULL
)
SELECT "id" AS pokemon_id,
       "name" AS pokemon_name,
       json_get_str(ability, 'ability', 'name') AS ability_name,
       json_get_bool(ability, 'is_hidden') AS is_hidden,
       _runnel_raw_id AS source_raw_id
FROM present
