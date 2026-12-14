-- Runnel Transform starter for stream `pokemon`. Edit freely: rename, cast and filter columns.
-- `pokemon` is the raw relation: the rows the raw pipeline committed.
SELECT
  "name",
  "url"
FROM pokemon
