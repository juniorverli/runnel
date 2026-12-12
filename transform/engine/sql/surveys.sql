-- surveys: one row per raw row, typed top-level fields only. DataFusion dialect.
SELECT "surveyId" AS survey_uid,
       "surveyStart" AS survey_start_at,
       "surveyEnd" AS survey_end_at,
       "originDirection" AS origin_direction,
       _runnel_extracted_at AS extracted_at,
       _runnel_raw_id AS source_raw_id
FROM raw
