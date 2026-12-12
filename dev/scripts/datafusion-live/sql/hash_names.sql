-- hash_names (changed-SQL pass): the cases that failed or needed a cast before the follow-up fixes.
-- substr, trim, lower, md5, upper and a CASE over strings go into declared `string` columns with no
-- CAST, and md5 is the surrogate-key function of the dbt models.
SELECT _runnel_raw_id AS source_raw_id,
       substr("name", 1, 3) AS prefix,
       md5("name") AS name_md5,
       lower(trim("name")) AS lowered,
       CASE WHEN length("name") > 6 THEN upper("name") ELSE "name" END AS shouted
FROM pokemon
