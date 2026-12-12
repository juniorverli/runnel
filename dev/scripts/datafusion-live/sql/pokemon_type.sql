-- pokemon_type (changed-SQL pass): a join of two streams. The `type` stream has no new row in the second
-- window, so the join runs over an empty relation and gives no row.
SELECT p."name" AS pokemon_name, t."name" AS type_name
FROM pokemon p
JOIN type t ON CAST(split_part(p.url, '/', 7) AS BIGINT) = t."id"
