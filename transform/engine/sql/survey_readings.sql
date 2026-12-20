-- survey_readings: one row per camera reading of each observer of each survey. DataFusion dialect.
-- Camel-case column names are quoted, because DataFusion folds unquoted names to lower case.
-- DataFusion has no lateral UNNEST in FROM, so each nested array is unnested in its own stage.
-- A NULL list unnests to one NULL row by default, so each stage drops those rows before the next stage.
WITH observers AS (
  SELECT "surveyId", "surveyEnd", _runnel_extracted_at, _runnel_raw_id,
         unnest(json_get_array(_runnel_record_json, 'observers')) AS observer
  FROM raw
),
observers_present AS (
  SELECT * FROM observers WHERE observer IS NOT NULL
),
readings AS (
  SELECT "surveyId", "surveyEnd", _runnel_extracted_at, _runnel_raw_id,
         json_get_str(observer, 'role') AS observer_role,
         unnest(json_get_array(observer, 'readings')) AS reading
  FROM observers_present
),
readings_present AS (
  SELECT * FROM readings WHERE reading IS NOT NULL
)
SELECT "surveyId" AS survey_uid,
       "surveyEnd" AS survey_end_at,
       observer_role,
       json_get_str(reading, 'readingId') AS reading_uid,
       json_get_bool(reading, 'memo') AS has_memo,
       _runnel_extracted_at AS extracted_at,
       _runnel_raw_id AS source_raw_id
FROM readings_present
WHERE json_get_str(reading, 'instrument') = 'camera'
