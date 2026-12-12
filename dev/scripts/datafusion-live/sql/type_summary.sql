-- type_summary: one row per type. GROUP BY with aggregates over the unnested `pokemon` array, a LEFT JOIN
-- back to the type rows, a CASE over an aggregate, a cast to a declared decimal (an average, and a value
-- with 21 significant digits that a binary64 cannot hold; the literal is a string cast, because
-- DataFusion reads a bare 123456789012345.123456 as binary64), a cast to a UTC microsecond timestamp,
-- and damage_class, which is NULL for the types that have none.
-- An UNNEST gives no row for an EMPTY list (and one NULL row for a NULL list), so a type with no
-- pokemon has no member row: the join back to `type` keeps it with a count of 0.
WITH base AS (
  SELECT "id" AS type_id, "name" AS type_name,
         json_get_str(_runnel_data_json, 'move_damage_class', 'name') AS damage_class,
         _runnel_extracted_at AS extracted_at
  FROM type
),
members AS (
  SELECT "id" AS type_id, unnest(json_get_array(_runnel_data_json, 'pokemon')) AS member
  FROM type
),
aggregated AS (
  SELECT type_id,
         count(member) AS member_count,
         sum(CASE WHEN json_get_int(member, 'slot') = 1 THEN 1 ELSE 0 END) AS primary_count,
         avg(json_get_int(member, 'slot')) AS mean_slot
  FROM members
  GROUP BY type_id
)
SELECT b.type_id AS type_id, b.type_name AS type_name, b.damage_class AS damage_class,
       coalesce(a.member_count, 0) AS member_count,
       coalesce(a.primary_count, 0) AS primary_count,
       CAST(a.mean_slot AS DECIMAL(10, 3)) AS avg_slot,
       CAST(CAST('123456789012345.123456' AS DECIMAL(38, 6)) + b.type_id AS DECIMAL(38, 6)) AS big_decimal,
       CASE WHEN coalesce(a.member_count, 0) >= 100 THEN 'large' WHEN coalesce(a.member_count, 0) > 0 THEN 'small' ELSE 'empty' END AS size_class,
       arrow_cast(b.extracted_at, 'Timestamp(Microsecond, Some("UTC"))') AS extracted_at
FROM base b
LEFT JOIN aggregated a ON a.type_id = b.type_id
