-- pokemon_primary_type: one row per Pokemon, with the type of its first listed slot. No UNNEST:
-- the JSON functions read the nested path directly, and a missing path gives NULL.
SELECT "id" AS pokemon_id,
       json_get_str(_runnel_record_json, 'types', 0, 'type', 'name') AS primary_type,
       _runnel_raw_id AS source_raw_id
FROM pokemon
