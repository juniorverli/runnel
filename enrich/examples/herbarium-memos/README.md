# Herbarium memo enrichment examples

- `connections/herbarium-memos-enriched.yaml`: transcription, summary, sentiment, and classifications over a `view` source (`manifests/survey-memos-view/manifest.yaml`).
- `connections/growth-cause-analysis.yaml`: the growth cause population: 31-field `kind: analysis` over the survey_memos, only the survey_memos whose `memo_id` is in the memo list (`enrich.only`, the `listed_memos` stream of `manifests/survey-memos-listed-files/manifest.yaml`), the last 30 days, a media floor and a run cap.
- `connections/pollination-check-analysis.yaml`: the pollination-check population: every memo of the last 30 days, the same media floor and run cap, no list. It keeps six of the growth fields to show the options.
- `connections/herbarium-memos-memo-skip.yaml`: skips survey_memos already analyzed in legacy `enrich.analyses` by reading the Parquet skip list via a `files` source (`manifests/survey-memos-files/manifest.yaml`).

## Population options

- `enrich.only`: the allow list. A row whose key is not in it is left out before any model call (`not_in_population`). It takes the shapes of `enrich.skip`.
- `enrich.recency`: `column` (a timestamp column of the input) and `max_age_days`. An older row is left out (`too_old`). A row with no readable timestamp refuses the window.
- `audio.min_bytes` (the media floor) and `audio.max_bytes` (the cap): a row outside them is left out (`media_too_small`, `media_too_large`).
- `limits.max_calls_per_run`: the most model calls one run may make. The window waits for later runs.
- `budget.max_tokens` (with `period: day`): the most tokens, input plus output, the stage may use in a day.

`runnel-enrich plan --json` prints the count of each reason under `skipped_reasons`. The bucket names in these files are placeholders, and `started_at` must be the name the origin commits its start time under.

## Memo skip list key and source type

- **Key to use:** the raw survey_memos stream names the memo `id` and the survey `surveyId`, so the connection uses `input_key: id` against the list's `list_key: memo_id`. The example's source, outputs and output schema follow the raw names (`surveyId`, `id`). In legacy `enrich.analyses`, `unit_id` for `herbarium_growth_cause` and `herbarium_pollination_check` is the Herbarium `memo_uid` (`memo_id`), never `survey_id`. Because one survey can have multiple survey_memos, skipping on `survey_id` would suppress unanalyzed survey_memos.
- **Source type for GCS Parquet:** `files` (`kind: files`, `format: parquet`) pointing at the GCS prefix holding `legacy_herbarium_analyses.parquet` (columns `pipeline`, `unit_id`, `survey_date`, `survey_id`, `memo_id`), selected as a separate stream with `sync_mode: full_refresh` and referenced by `enrich.skip.stream`. For a local CSV or Parquet file beside the connection document, set `enrich.skip.path` instead.
- **Location (production layout):** one bucket, empty prefix. The survey_memos are read from `gs://example-bucket/raw/herbarium/survey_memos/` and the list from `gs://example-bucket/raw/legacy/analyzed_survey_memos/`, for example `part-00000000.parquet`. Upload the Parquet file only: the `files` source needs no Runnel commit and writes no `_runnel/` record.
