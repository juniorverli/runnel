-- DuckDB dialect twin of sql/pokemon_type.sql. External check only.
SELECT p."name" AS pokemon_name, t."name" AS type_name
FROM pokemon p
JOIN "type" t ON CAST(split_part(p.url, '/', 7) AS BIGINT) = t."id"
