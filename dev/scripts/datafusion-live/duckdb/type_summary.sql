-- DuckDB dialect twin of sql/type_summary.sql. External check only. json_each gives no row for an empty
-- array, as the DataFusion UNNEST does, and the join back to the type rows keeps the type.
WITH base AS (
  SELECT "id" AS type_id, "name" AS type_name,
         json_extract_string(_runnel_data_json, '$.move_damage_class.name') AS damage_class,
         _runnel_extracted_at AS extracted_at
  FROM "type"
),
members AS (
  SELECT t."id" AS type_id, m.value AS member
  FROM "type" t, json_each(json_extract(t._runnel_data_json, '$.pokemon')) AS m
),
aggregated AS (
  SELECT type_id,
         count(member) AS member_count,
         CAST(sum(CASE WHEN CAST(json_extract(member, '$.slot') AS BIGINT) = 1 THEN 1 ELSE 0 END) AS BIGINT) AS primary_count,
         avg(CAST(json_extract(member, '$.slot') AS BIGINT)) AS mean_slot
  FROM members
  GROUP BY type_id
)
SELECT b.type_id AS type_id, b.type_name AS type_name, b.damage_class AS damage_class,
       coalesce(a.member_count, 0) AS member_count,
       coalesce(a.primary_count, 0) AS primary_count,
       CAST(a.mean_slot AS DECIMAL(10, 3)) AS avg_slot,
       CAST(CAST('123456789012345.123456' AS DECIMAL(38, 6)) + b.type_id AS DECIMAL(38, 6)) AS big_decimal,
       CASE WHEN coalesce(a.member_count, 0) >= 100 THEN 'large' WHEN coalesce(a.member_count, 0) > 0 THEN 'small' ELSE 'empty' END AS size_class,
       CAST(b.extracted_at AS TIMESTAMPTZ) AS extracted_at
FROM base b
LEFT JOIN aggregated a ON a.type_id = b.type_id
