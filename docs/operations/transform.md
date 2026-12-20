# Runnel Transform: transform Parquet in object storage

Runnel and Runnel Transform are two products with two binaries. `runnel` extracts and loads: it reads a source and
commits what it read to a destination. `runnel-transform` transforms: it reads Parquet from GCS, or what Runnel committed to GCS or a local
directory, and writes output tables to GCS or a local directory through the commit protocol. Its input is one of two sources: a [`files` source](../reference/sources/files.md),
any Parquet under a storage prefix, written by anything, so Runnel Transform runs alone; or a
[`view` source](../reference/sources/view.md), the committed view of a Runnel pipeline, with the commit
guarantees that come with it. The `runnel` binary never embeds the transform. It has no
dependency on Runnel Transform or DataFusion in any build, and it refuses a Pipeline with a `transform` stage with
`RNL-TRANSFORM-NOT-IN-RUNNEL` in `validate`, `run` and `serve`, before any request or store access. A serve project
(`runnel serve --serve-project`) is the one exception: it runs such a pipeline as a `runnel-transform run` child, see
[Runnel Transform in a serve project](#runnel-transform-in-a-serve-project).

The `runnel-transform` binary comes from the `runnel-transform-cli` package (`transform/cli`). Its commands include `runnel-transform run`,
`runnel-transform serve`, `runnel-transform validate` and `runnel-transform develop`. It depends on the
[Runnel Transform library](../../transform/engine/README.md) (named Arrow batches and one SQL query per output table in, Arrow
batches out; DataFusion 52.5.0 on Arrow 57), on `runnel-core`, `runnel-runtime`, `runnel-formats`, `runnel-iceberg`,
`runnel-view`, `runnel-files`, `runnel-gcs`, `runnel-gcs-client` and `runnel-secret-manager` (GCS and Secret Manager). It never depends on the `runnel` package,
so it carries no manifest engine; it pulls `runnel-http` only behind the opt-in `events` (Pub/Sub) and
`iceberg` (REST/BigLake) publication features. `dev/scripts/check-transform-tree.sh` and
`runnel/cli/tests/architecture.rs` prove both directions.

```sh
cargo build -p runnel-transform-cli --release                          # target/release/runnel-transform (GCS only)
cargo build -p runnel-transform-cli --release --features events,iceberg # with Pub/Sub events & Iceberg
```

## Runnel Transform alone: a `files` source

A transform pipeline with a `files` source reads the Parquet objects under each stream's prefix that it has
not consumed yet, runs one SQL file per output table over them, and commits each output table. Nothing else has
to run first. A complete bundle is a manifest for the files source and a Pipeline that holds the destination and one stage under `transform`, side by side:

```text
manifests/raw-orders/manifest.yaml
pipelines/orders-derived/pipeline.yaml
pipelines/orders-derived/sql/orders_clean.sql
```

```yaml
# manifests/raw-orders/manifest.yaml: the document of the files source
api_version: runnel/v1
kind: files
format: parquet
streams:
  - name: orders
    path: gs://raw-bucket/exports/orders/
    primary_key: [order_id]
    columns:                      # the columns the SQL reads, as a projection; `runnel-transform validate` plans the SQL against them
      - {name: order_id, type: integer, nullable: false}
      - {name: customer, type: string}
      - {name: amount, type: number}
      - {name: updated_at, type: timestamp}
```

```yaml
# pipelines/orders-derived/pipeline.yaml
api_version: runnel/v1
kind: pipeline
id: orders-derived
source:
  manifest: raw-orders            # manifests/raw-orders/manifest.yaml
destination:
  manifest: gcs
  config:
    bucket: derived-bucket
    format: parquet
streams:
  - name: orders
    sync_mode: incremental
transform:
  orders-derived:                 # the stage id: over a files or view source it may be the Pipeline's own id
    inputs: [{stream: orders}]    # the streams the stage reads, each a relation of the same name
    outputs:
      orders_clean:
        sql: sql/orders_clean.sql
        primary_key: [order_id]
        order_by: updated_at      # optional: the greatest value of a key wins
        schema:                   # the table's own schema; its rows are written to match it
          type: object
          properties:
            order_id: {type: integer}
            customer: {type: string}
            amount: {type: number}
            updated_at: {type: string, format: date-time}
          required: [order_id]
    output:
      prefix: derived/            # where the stage writes its tables
```

```sql
-- pipelines/orders-derived/sql/orders_clean.sql
SELECT
  order_id,
  lower(trim(customer)) AS customer,
  CAST(amount AS DOUBLE) AS amount,
  arrow_cast(updated_at, 'Timestamp(Microsecond, Some("UTC"))') AS updated_at
FROM orders
WHERE order_id IS NOT NULL
```

```sh
runnel-transform run --pipeline pipelines/orders-derived/pipeline.yaml --idempotency-key "orders-derived-${RUN_DATE}" --json
```

The SQL reads each stream as a relation with the columns the stream declares (`columns`), or the Parquet file's own
columns when it declares none; no `_runnel_*` column is needed or added on the input. Each run reads only new objects and objects rewritten under their name (a new generation);
a run with nothing new is `idle`. The output tables carry Runnel's control columns as every output does. The
[files source](../reference/sources/files.md) document covers the document, the order objects are read in, the column
rules, the per-object budget, the cursor and its bound, and the refusals.

## Which source to use

| | `files` | `view` |
| --- | --- | --- |
| Who wrote the data | Anything that writes Parquet to an object store the build reads (GCS; Amazon S3 and Azure Blob Storage in a build with the `s3` or `azure` feature): no Runnel commit needed | A Runnel pipeline, through its commit protocol |
| Incremental unit | An object (name and generation) not yet consumed, in `(update time, name, generation)` order | A committed view object the cursor has not consumed |
| Rewritten objects | Read again in full; outputs (`append_deduped`) converge by key | A rewritten view is read again in full; outputs converge by key |
| Deleted objects | Not detected: rows read earlier stay in the outputs | The origin's view is the authority: only committed objects are read |
| Half-finished loads | A run reads what is listed; a dataset written as several objects can be split across two runs | Never seen: only a committed view is read, each object checked against its pointer (digest, size, rows) |
| Input control columns | None: the Parquet file's own columns | The origin's `_runnel_*` columns |
| Output row identity | `_runnel_raw_id` from the row's content: stable across reruns | `_runnel_raw_id` from the output run's window and row position |

Use `files` when Runnel Transform is the only tool, or the data comes from elsewhere. Use `view` after a Runnel
pipeline: it never reads a half-finished load, and an origin object that does not match its commit stops the
run.

## The Runnel-then-Transform chain: a `view` source

A transform has two pipelines. The *origin pipeline* is a plain Runnel pipeline: a source, a GCS
destination, no `transform` stage. The *transform pipeline* has a `view` source, whose manifest
(`kind: runnel-view`) names the origin pipeline (its ID, its bucket and its format), a GCS destination, and a
`transform` stage. The orchestrator runs
them in order, and the second reads the committed view of the first:

```sh
# 1. Extract and load the origin pipeline.
runnel run --pipeline pipelines/pokeapi/pipeline.yaml --idempotency-key "pokeapi-${RUN_DATE}"
# 2. Transform what step 1 committed.
runnel-transform run --pipeline pipelines/pokeapi-derived/pipeline.yaml --idempotency-key "pokeapi-derived-${RUN_DATE}"
```

In one long-lived process, a serve project runs the second right after each commit of the first, with
`after`: see [Runnel Transform in a serve project](#runnel-transform-in-a-serve-project).

The two commands share nothing but the GCS buckets. Each takes its own idempotency key, and a retry of either step
under its key returns that step's stored outcome (`reused`). If step 1 runs again, step 2 reads whatever is new in
the origin view; with nothing new it commits nothing and the run is `idle`. See
[Orchestrators](orchestrators.md#keys-and-retries) for how an orchestrator keys and retries runs, and
[the runnel-view source](../reference/sources/view.md) for the origin side.

### Pointing Runnel Transform at a deployed Runnel pipeline

A deployed origin pipeline often writes with an output `prefix`, `layout: flat_parts`, a `raw_path` and
streams published under a `raw_name`.
Its bucket then holds two areas under the prefix:

```text
<prefix>/_runnel/control/pipelines/<pipeline_id>/commit-pointer.json   the commit pointer and the other control records
<prefix>/_runnel/staging/<pipeline_id>/<run>/<attempt>/...        the committed objects the pointer names
<prefix>/raw/<raw_path>/<raw_name>/dt=YYYY-MM-DD/part-*.parquet    the published copies (flat_parts)
```

**Through a `view` source** (the committed view, with the commit guarantees). Copy `bucket` and `prefix` from the
origin Pipeline's `destination.config`, and name each stream by the origin manifest's stream name, which is also the
relation the SQL reads. `layout`, `raw_path` and `raw_name` play no part: the view reads the objects the pointer
names, never the `raw/` copies.

```yaml
# manifests/herbarium-view/manifest.yaml, over a pipeline that writes with output.prefix: herbarium
api_version: runnel/v1
kind: runnel-view
origin:
  pipeline_id: herbarium-memos
  bucket: example-bucket
  prefix: herbarium            # the origin pipeline's output.prefix; leave it out when it has none
  format: parquet
streams:
  - name: survey_details_query   # the manifest's name, not the raw_name `surveys`
```

Without `prefix`, the run looks for the pointer under the bucket's own `_runnel/`, finds none, and is idle: it
commits nothing and fails nothing. A run that is idle while the origin is busy usually names the wrong prefix.
The origin's committed schema is checked for the `_runnel_*` control columns through the wrappers its
destination adds (date partitioning, and the write mode of a stream that sets its own).

**Through `files`** (any Parquet under a prefix, here the published copies). Point the stream's `path` at the raw
folder of one stream, give it the name the SQL reads, and a primary key, which a deduplicating destination
requires: the raw-id column the origin wrote is the natural one.

```yaml
# manifests/herbarium-files/manifest.yaml
api_version: runnel/v1
kind: files
format: parquet
streams:
  - name: survey_details_query   # the relation the example SQL reads
    path: gs://example-bucket/herbarium/raw/herbarium/surveys/
    primary_key: [_runnel_raw_id]
```

The listing takes every object under the folder, so all the `dt=` folders are read; the `dt` value is a folder
name, not a column (the rows carry `_runnel_partition_date`). The rows keep the origin's `_runnel_*` columns as
plain columns. Only objects already published are read: a commit whose publication has not run yet is read by a
later run.

`runnel pipeline create` writes the raw Pipeline only. Write the Pipeline with its `transform` stage
by hand, next to the raw one, with `source.manifest` naming the view or files manifest above, and check it with
`runnel-transform validate`.

## Stages in the Pipeline

A Pipeline that extracts may hold its Runnel Transform work itself, as named stages under `transform`. The key is a map from a
stage id to a stage, so one file says what is extracted and what is made of it:

```yaml
# pipelines/tickets-raw/pipeline.yaml, after the extraction's own keys
transform:
  tickets-raw-transform:
    inputs: [{stream: tickets}]
    outputs:
      tickets:
        sql: sql/tickets.sql          # relative to the Pipeline file; reads the relation `tickets`
        primary_key: [id]
        schema:
          type: object
          required: [id]
          properties:
            id: {type: string}
            subject: {type: [string, "null"]}
```

- **What a stage reads.** `inputs` lists the streams, and is always written: it is never filled from `streams`. Each
  input is a stream of this Pipeline (`{stream: tickets}`), or a stream of another Pipeline of the same bundle that
  writes to the same destination store and prefix (`{pipeline: customers-raw, stream: customers, as: crm_customers}`).
  `pipeline` may also name an output of a stage by its id, `<stage>--<table>`. Each input is a relation named by `as`,
  else by its stream. An input that is not in the bundle, does not select the stream, or is written elsewhere is refused
  with `RNL-STAGE-INPUT-ELSEWHERE`.
- **Where it reads.** A stage reads the committed view of its Pipeline: the Pipeline's own `id`, its destination's
  store, its `output.prefix` and its format. `runnel run` must have committed first. The destination is `gcs` or
  `local` (`RNL-STAGE-DESTINATION-UNSUPPORTED` otherwise).
- **What it writes.** Each output is a table of its own, written by the output pipeline `<stage>--<table>`, always
  `append_deduped`. `outputs.<table>.schema` is the table's JSON schema. The stage's `output` holds placement
  (`prefix`, `table_prefix`, `raw_path`, `date_partitioning`, `events`) and the `schema_drift` policy of its tables (see
  [schema drift](../reference/schema-drift.md)); the Pipeline's own `output` applies to the extraction. `limits` is the stage's own.
- **Upgrading from 0.1.7.** The stage's pipeline `<stage>` and each output pipeline `<stage>--<table>` hold data of
  output contract version 2 and are refused with `RNL-CONTRACT-MIGRATION-REQUIRED` until `runnel-ops migrate
  --pipeline <file>`, given the document that declares the stage, has moved them (see
  [Stages](../reference/output-contract.md#stages)). The run checks every output before it reads or queries anything.
- **The stage id names the state.** The pointer is `pipelines/<stage id>/commit-pointer.json`, in the control store
  of the destination. A stage id may not be the id of a Pipeline, of another stage or of an output of the bundle
  (`RNL-STAGE-ID-TAKEN`). Editing a stage does not change what identifies the extraction, and `runnel run` runs the
  extraction and ignores the stages.

`runnel-transform run`, `runnel-transform validate` and `runnel-transform serve` take `--stage ID`. It is needed when the Pipeline holds more than
one Runnel Transform stage (`RNL-STAGE-REQUIRED`), and refused when it names none (`RNL-STAGE-NOT-FOUND`). `runnel validate`
checks the shape of every stage and runs `runnel-transform validate --stage` as a child for each when `runnel-transform` is installed.
`runnel pipeline add --pipeline FILE --with transform` adds a stage to a Pipeline file that exists: it inserts the
stage's lines, keeps every other byte, writes one starter SQL file for each table, and writes nothing when a check
fails. In a serve project, an entry with `stage: <stage id>` runs that stage.

A Pipeline whose source is a `view` or a `files` source (the sections above) holds its stage the same way; the stage
then reads the source as it is, and its id may be the Pipeline's `id`. Its `inputs` name streams of that source, which
the Pipeline selects in `streams`, and may not name another Pipeline. The schema of an input stream is optional: a stream
item of `streams` may carry a `schema`, which `runnel-transform validate` plans the SQL against when it is complete.
Inside one bundle, a `view` Pipeline with a stage whose origin is another Pipeline of the bundle on the same store is
refused with `RNL-STAGE-BELONGS-IN-ORIGIN`: the stage is written in the Pipeline it reads.

## `runnel-transform run`

```sh
runnel-transform run --pipeline pipelines/pokeapi-derived/pipeline.yaml --idempotency-key "pokeapi-derived-${RUN_DATE}" --json
```

It takes the same document as `runnel run`: `--pipeline`, a Pipeline whose `source` and `destination` blocks name
their manifests in the bundle. The Pipeline must hold a
`transform` stage on a `files` or `view` source with a GCS destination.

| Flag | Meaning |
| --- | --- |
| `--pipeline` | The Pipeline document, as for `runnel run`. |
| `--idempotency-key` | Names the run: a run started again with the same key returns the outcome of the first. Without it a key is generated and printed. The logical run ID is the UUID v5 of the pipeline and the key, the same derivation as `runnel run`. |
| `--json` | Print the result, or the failure, as one JSON object. |
| `--memory-limit-bytes` | The memory budget of the process, as for `runnel run`. Run limits (`limits.*`) and batching resources (`resources.batch_records`, `resources.batch_bytes`, `resources.record_bytes`, `resources.parent_cache_bytes`) live in the Pipeline document (Runnel Transform defaults `limits.max_records` to 1000000 and `limits.max_total_bytes` to 256 MiB). |
| `--max-runs` | Run again, up to this many runs in all (1 to 1000, default 1), while each succeeds leaving windows for the next (`windows_remaining`): a backlog continues in this process. The first run has the ID of the key, the next ones IDs derived from it, so the same key retried later finds every run of the chain; the `--json` result of a chain adds `runs`. |
| `--log-level` | `error`, `warn`, `info` (default) or `debug`; overrides `RUNNEL_TRANSFORM_LOG_LEVEL`. |

It refuses, with exit code 2 and a registered code before any effect: a pipeline without a `transform` stage
(`RNL-TRANSFORM-STAGE-REQUIRED`, which names `runnel run`), or a destination type that has no writer for
stage outputs yet (`RNL-DESTINATION-OPERATION-UNSUPPORTED`).

The result and the exit codes are `runnel run`'s. The JSON result has the same keys (`run_id`, `status`, `reused`,
`manifest`, `outputs`, `error_code`, and the optional ones). The run is the *input run*, which commits no object of
its own, so `outputs` is empty; each output table is committed by its own run of the pipeline
`<stage>--<table>`, reported on standard error as `transform output <table>: committed by run <id>`. A failed
run also prints where it stopped, in text and JSON modes, as `Failure: <component> step=<step> code=<code>`: the
component is the source type (`view`, `files`) or the `derived` stage, the step a closed label (for
example `origin_schema`, `object_read`, `query`, `output_run`) and the code the error's (`RNL-EXECUTION-SINK`), never
a value; a failure no component noted prints `Failure: run step=unrecorded code=<outcome code>`. Exit codes:
`0` for a succeeded, idle or reused-succeeded run, `2` for a run that could not start (the failure is printed first),
`3` for a failed run, `4` for a cancelled one. SIGINT and SIGTERM cancel the run, as for `runnel run`: the commit
protocol stops at its next check and the run is `cancelled`. The environment is `runnel run`'s too:
`RUNNEL_PIPELINE_CONFIG_SHA256` (a configuration pin), `RUNNEL_LOCAL_SECRETS_FILE`, `RUNNEL_INSTANCE_MEMORY_BYTES`,
`RUNNEL_DEDUP_SPILL_DIR` and `RUNNEL_DEDUP_SPILL_MAX_BYTES` (where the run spools its rows and spills the dedup merge of
each output, and how many bytes those files may hold; unset, the system's temporary directory and 1 GiB),
and `RUNNEL_TRANSFORM_LOG_LEVEL`. The structured events on standard error keep `runnel`'s names (`runnel_run_lifecycle`,
`runnel_run_progress`, `runnel_events_publication`, `runnel_panic`), so one log monitor covers both tools.

## `runnel transform`: a pointer to `runnel-transform`

Runnel Transform is its own executable, `runnel-transform`, shipped beside `runnel` in the same release. `runnel transform` does not
start it. It refuses with `RNL-COMMAND-MOVED` and exit code `2`, and the message names the command to run instead, with the
arguments given:

```sh
runnel transform --pipeline pipelines/pokeapi-derived/pipeline.yaml --json   # refused: run 'runnel-transform run --pipeline ...'
runnel transform validate --pipeline pipelines/pokeapi-derived/pipeline.yaml --json   # refused: run 'runnel-transform validate --pipeline ...'
```

Run `runnel-transform` itself: see [`runnel-transform run`](#runnel-transform-run) and
[`runnel-transform validate`](#runnel-transform-validate). The `runnel` binary contains none of Runnel Transform, so it has no
dependency on `runnel-transform`, `runnel-transform-cli` or DataFusion.

Where `runnel` looks for the executable, to name it in that message and to start it for a serve project, in this order:

1. The `RUNNEL_TRANSFORM_BIN` environment variable, when it is set and not empty. It must be an absolute path to an
   executable file. A value that is relative or is not an executable file is an error: it is never skipped for another
   location.
2. A file named `runnel-transform` in the directory of the running `runnel` executable.

`PATH` is not searched. When none is found, the message names the places it searched and how to install Runnel Transform:
"Install `runnel-transform` from the same release beside `runnel`, or set RUNNEL_TRANSFORM_BIN to its absolute path"
(`common/runtime/src/companion.rs`). The release image holds it beside `runnel`.

## Runnel Transform in a serve project

A serve project (`runnel serve --serve-project`, see
[several pipelines in one service](cloud-run-scheduling.md#several-pipelines-in-one-service)) may list a
Pipeline document with a `transform` stage (the Pipeline holds its own source and destination blocks). Each run of it is a `runnel-transform run` child of the serve process:
the `runnel-transform` executable found as above (`RUNNEL_TRANSFORM_BIN`, or beside `runnel`), with the document, the run's invocation
key and `--json`. Runnel Transform takes the run's lease and commits as it does from the command line, and its exit code is the
run's outcome: `0` succeeded, idle or reused, `3` failed, `4` cancelled, `2` refused. Add `after` to run it right
after the raw pipeline it reads:

```yaml
api_version: runnel/v1
kind: serve
limits: {max_concurrent_runs: 3, memory_bytes: 1073741824, shutdown_seconds: 9}
pipelines:
  - pipeline: herbarium-memos/pipeline.yaml                # raw, every 60 s
  - pipeline: herbarium-memos-derived/pipeline.yaml         # derived, a runnel-transform run child
    after: herbarium-memos
```

- **`after: <pipeline_id>`.** The entry has no timer of its own. It runs once after each run of the named
  pipeline that committed a new generation: a Runnel run that wrote rows, or a Runnel Transform run that is not idle; never
  a run that read nothing new, an idle run or a reused one. Its idempotency key is `after:<run ID of that run>`, so two
  processes that saw one commit derive one run ID, and the lease refuses the second.
- **One at a time, coalesced.** A follow-up that finds the pipeline running, or no slot free, is held: one per
  pipeline, the latest commit's (`coalesced` in the counts, `runnel_serve_after_coalesced` in the log). It starts
  as soon as a run of the process ends, so many commits during one derived run give one follow-up run, which reads
  everything they committed.
- **Failure isolation.** The raw run's outcome is settled before its follow-up starts: a failed or panicking derived
  run is counted for the derived pipeline only. Each follow-up logs `runnel_serve_after_finished` with its outcome
  and `since_commit_ms`, the time from the commit that asked for it to its end.
- **Bounded chains.** `after` must name another pipeline of the project (`RNL-SERVE-AFTER-UNKNOWN`), the links
  must not loop (`RNL-SERVE-AFTER-CYCLE`), and a chain is at most 3 links long behind the pipeline with its own
  timer (`RNL-SERVE-AFTER-DEPTH-EXCEEDED`), all refused offline. A Runnel Transform pipeline without `after` runs on its own
  `interval_seconds` or `schedule`, as any served pipeline does.
- **Memory and slots.** A Runnel Transform run is admitted like any run: it holds one of `max_concurrent_runs` and one slot of
  its class, so it counts against the process cap and is never started twice. Its memory is one run's share of the
  process, `memory_bytes / max_concurrent_runs` (else the instance memory split the same way): the share is its
  `--memory-limit-bytes` (the input run's envelope) and its `RUNNEL_INSTANCE_MEMORY_BYTES`, so each of its three stage
  buffers is a quarter of the share (see [how a run applies a stage](#how-a-run-applies-a-stage)). These are
  estimates of retained heap, as for every run; the child also has its own process overhead (the `runnel-transform` binary, its
  allocator and DataFusion), outside the estimate, which a `runnel run` child pays too and an in-process run does not.
  Size the instance for it, or lower `max_concurrent_runs`.
- **No request budget.** A Runnel Transform run sends no source request, so no `budget_group` applies to it, and its runs never
  appear in the group counts of `runnel_serve_summary`.
- **Logs.** The child's structured events (`runnel_run_lifecycle`, `runnel_run_progress`, `runnel_events_publication`,
  `runnel_panic`, ...) reach the serve process's log through the path of a `runnel run` child, with the same fields
  kept; its free text is dropped. Each child that ends logs `runnel_serve_transform_exited` with its `exit_code` (`null`
  when a signal ended it) and `elapsed_ms`.
- **Stop.** SIGTERM reaches every child: the child records its run cancelled at its next commit check and exits `4`,
  and the process waits for it within `shutdown_seconds`, as for an in-process run.
- **Readiness and status.** `GET /readyz` checks that the document still names the pipeline with its `transform`
  block and that the `runnel-transform` executable is found; Runnel Transform reaches its own secrets and control store when it runs.
  `GET /status` answers `501 status_unavailable` for a Runnel Transform pipeline. `POST /run?pipeline=<id>` runs it now,
  under the same admission.
- **Validation.** `runnel validate --serve-project` checks each Runnel Transform pipeline with `runnel-transform validate --pipeline
  <document> --json` as a child, offline. A refusal is `RNL-SERVE-TRANSFORM-INVALID` for the entry, followed by
  Runnel Transform's own diagnostics with the entry's place in their path. Without a `runnel-transform` executable the check is skipped
  with the warning `RNL-SERVE-TRANSFORM-MISSING` (exit `0`); `runnel serve` refuses to start instead, and runs the same
  `runnel-transform validate` before it listens.

### Timing: from a raw commit to the end of the derived run

Measured on 2026-11-21 on macOS arm64 (10 CPUs, 16 GiB) with `runnel` and `runnel-transform` built in release without LTO, by
an ignored test that is no longer in the repository, so the figures cannot be reproduced from this tree.

The serve project holds the raw stage of a Orbital Herbarium pipeline in its shape (stream
`survey_details_query` with its output columns, incremental, over a fake API on loopback) and a
derived pipeline (its transform stage, its `survey_readings.sql` and its table schema), after it, both on local
destinations. Each of 20 iterations adds one
survey (two observers, one session each, two segments each) and asks for one raw run; the time is
`since_commit_ms` of `runnel_serve_after_finished`, from the end of the committed raw run to the end of the derived run.

| Run | Median, commit to end of derived | Max | Median of the `runnel-transform run` child alone |
| --- | --- | --- | --- |
| 1 | 0.185 s | 0.303 s | 0.185 s |
| 2 | 0.184 s | 0.265 s | 0.183 s |
| 3 | 0.190 s | 0.268 s | 0.190 s |

The chain adds about 1 ms: almost all of the time is the child itself (process start, the input run over the origin
view, the SQL, the output run and the input commit). A debug build measured 0.295 s. These figures are for small
increments on a local disk; on GCS each commit adds its object store round trips, and an `append_deduped` output
with `incremental_merge: false` (the default) rewrites the whole merged view. Setting `incremental_merge: true` in `destination.config`, for an
unpartitioned `append_deduped` output, merges only objects
touched by incoming keys, keeps untouched objects by reference, releases idle when nothing changed, and publishes diff
snapshots (`append` on new keys only, `overwrite` rewriting only affected manifests on replacements) when targeting
Iceberg.

## `runnel-transform serve`

Run a transform pipeline in response to upstream commits:

```sh
runnel-transform serve --pipeline pipelines/derived/pipeline.yaml --rules downstream.json
```

The rules file is a JSON array. Each rule names an upstream pipeline, its
required committed streams, and the configured transform pipeline:

```json
[
  {
    "source_pipeline": "raw",
    "required_streams": ["surveys"],
    "target_pipeline": "derived"
  }
]
```

Set `commit_notifications: true` in the upstream GCS destination's
[`events` block](../destination-events.md). Deliver binary CloudEvents or
wrapped Pub/Sub push requests to `POST /commit`. Runnel Transform acknowledges unrelated
events and commits that match no rule with HTTP 204. A matching commit runs
the transform with a deterministic idempotency key, so redelivery uses the
existing run outcome when one was recorded. A terminal outcome is returned
as JSON with HTTP 200. A request that could not reach a terminal outcome
returns HTTP 503 for retry.

The default socket is `127.0.0.1:8080`. Set `RUNNEL_TRANSFORM_SERVE_TOKEN` to require an
`Authorization: Bearer` token, or `RUNNEL_TRANSFORM_SERVE_TOKEN_SHA256` (from `runnel serve-token-digest`) to keep only its SHA-256 digest in the process. The token or its digest is required for non-loopback binds.
Use an authenticated HTTPS ingress for external delivery.

## `runnel-transform validate`

```sh
runnel-transform validate --pipeline pipelines/orders-derived/pipeline.yaml
runnel-transform validate --pipeline pipelines/orders-derived/pipeline.yaml --json
```

`runnel-transform validate` is the check for a CI job that must reject a bad pipeline or SQL before a deploy. It takes the
document flag of `runnel-transform run` (`--pipeline`) and `--json`. It works
offline: it opens no store, sends no request and takes no lease, so it needs no bucket, no credential and no origin. It
exits with `0` when the documents are valid and `2` when they are not, as `runnel validate` does, and prints nothing
on standard output for a failure.

It checks, in order:

1. The Pipeline and the manifest of its source load exactly as `runnel-transform run` loads them at its start, with the
   same diagnostics: the document rules, the Iceberg table rules and the `events` declaration of the destination
   (`RNL-DESTINATION-ICEBERG-NOT-COMPILED` and `RNL-DESTINATION-EVENTS-NOT-COMPILED` in a build without those features).
2. The pipeline has a `transform` stage (`RNL-TRANSFORM-STAGE-REQUIRED`, which names `runnel run`, as for `runnel-transform run`), its
   destination is GCS or local, and the stage reads: its SQL files, its table schemas and its `order_by` columns.
3. Every output's SQL, by the Runnel Transform library (`RNL-TRANSFORM-SQL-SYNTAX` for SQL that does not parse as one `SELECT`,
   `RNL-TRANSFORM-INPUT-INVALID` for a table that is not an input stream, `RNL-TRANSFORM-SQL-PLAN` for an unknown
   column or function or a type error), and then each output's columns: every `primary_key` column is a column of the
   SQL result (`RNL-TRANSFORM-PRIMARY-KEY-NOT-IN-OUTPUT`), and the `order_by` column is one too
   (`RNL-TRANSFORM-ORDER-NOT-IN-OUTPUT`) and is an integer or a timestamp (`RNL-TRANSFORM-ORDER-TYPE-INVALID`).

Every failing output is reported, not only the first. A failure of an output's SQL or columns has a `detail` field that
names the output and carries the engine's message (the parser's or the planner's, printable, at most 512 bytes, with
no value, because no row is read). The diagnostics are `runnel validate`'s, an array on standard error:

```json
[{"code":"RNL-TRANSFORM-SQL-PLAN","detail":"output `orders_clean`: Schema error: No field named custmer. Valid fields are orders.amount, orders.customer, orders.order_id, orders.updated_at.","document":"pipeline","message":"The SQL of an output parses but does not plan over the input columns: an unknown column or function, or a type error.","path":"/transform/orders-derived/outputs/orders_clean/sql"}]
```

Without `--json` the same failure prints as `<code> [pipeline] <message> at <path>`, then the detail line.

A valid pipeline prints the report of `runnel validate`, with its `transform` stage: for each output, `sql_check`
(`plan` or `syntax`) and, for a planned SQL, its `columns`. `warnings` lists what could not be checked.

### What the SQL is planned against

The planner builds the query over empty tables, so an unknown column fails here and not in a run. It needs the input
columns. A `view` source has none in its documents: it reads the origin pipeline's committed schema, control
columns included, which a run learns when it reads. A `files` source has them when its stream declares `columns`.

- **`files` stream with `columns`.** The relation is exactly the declared columns, in order, with the declared types
  (`string` Utf8, `integer` Int64, `number` Float64, `boolean`, `timestamp` UTC microsecond, `date` Date32, `binary`) and
  nullability. Each SQL is planned over empty tables of them, so an unknown column (a column the objects hold but the
  document does not declare is unknown too), a type error and a function error fail here with
  `RNL-TRANSFORM-SQL-PLAN`; the planned result must hold the `primary_key` columns (`RNL-TRANSFORM-PRIMARY-KEY-NOT-IN-OUTPUT`)
  and the `order_by` column (`RNL-TRANSFORM-ORDER-NOT-IN-OUTPUT`), and `order_by` must be an integer or a timestamp
  (`RNL-TRANSFORM-ORDER-TYPE-INVALID`). The report lists the planned columns. The declared columns take precedence over
  anything the stream's item of `streams` declares. A `columns` declaration that is not valid is refused offline
  with its own code (`RNL-FILES-COLUMN-DUPLICATE` and the others in the [files source](../reference/sources/files.md)).
- **`files` stream without `columns`.** The one typed declaration of the input offline is the JSON schema of the
  stream's own item of `streams` (`schema`). A stage's output table named like the input stream has its own `schema`, which
  is never the input's. `runnel-transform validate` trusts it as the whole input only when it says so: `properties` with
  `additionalProperties: false`, every column a scalar. Then each SQL is planned over empty tables with those columns and
  their types and nullability, and the planned result must hold the key and order columns. A schema that is a sample of the
  columns (no `additionalProperties: false`), or that has an object or array column, is not trusted: `validate` falls back
  to the next case.
- **`view` source.** The origin's columns are not declared in the transform pipeline's documents, so the SQL is
  not planned.
- **No complete declaration.** The SQL is checked for syntax and for the relations it reads only, and the report has a
  warning `RNL-TRANSFORM-INPUT-SCHEMA-UNDECLARED` for each output whose `detail` says why (exit code `0`). The SQL is planned
  only when every input stream has columns; a stream without any makes all outputs syntax-only. An unknown column, a type
  error and the key and order columns are then checked at run time.

A planned SQL is checked against the types the declaration gives (`integer` is Int64, `number` is Float64, a `date-time`
string or a `timestamp` column is a UTC microsecond timestamp). A Parquet file whose columns differ from a complete
declaration, or that lacks a declared column or holds it with an incompatible type, is the files source's own refusal at
run time (`RNL-FILES-SCHEMA-MISMATCH`), not a validation failure.

`runnel-transform validate` does not compare the planned columns with the destination table's types or nullability (that is
`RNL-TRANSFORM-SCHEMA-MISMATCH` at run time), and it does not check secrets, the configuration pin
(`RUNNEL_PIPELINE_CONFIG_SHA256`) or anything that needs the cloud.

## Prepare Herbarium survey_memos and calls

A survey_memos and calls project writes two
independent derived outputs, each from one input: `survey_memos` from the raw survey_memos stream (with
the `_runnel_file_*` columns, whose audio path is kept only for `stored` and `reused` rows) and
`calls` from the raw surveys stream (queue, agent, times, media type, ANI and DNIS).
A transform sees only the rows each input consumed in the current run, so the project should not
join the two inside Runnel Transform: a survey and its survey_memos usually arrive in different runs.
Join the two derived tables on the survey id in a BigQuery view. Select no names or
attributes in either query.

Run `runnel-transform validate --pipeline <pipeline document>` in the project to plan it offline. Append
deduplication keeps the newest row per key and does not retract rows.

## Post-commit publications and build features

When built with `--features "events,iceberg"`, `runnel-transform run` publishes Iceberg table snapshots (for a transform with one
output) and domain events (`events` in the stage's `output`) after each output run commits:

- **Iceberg tables (`iceberg` feature):** Catalogs and credentials are checked before the input run starts. Each output
  writes Parquet with the table's pre-run Iceberg field IDs and commits its snapshot after the GCS commit succeeds. If
  the catalog commit fails, the snapshot stays pending for the next run (including an idle run) and blocks domain events
  for that run.
- **Domain events (`events` feature):** The event baseline is recorded before commit, and events publish only for rows
  new to the deduplicated table, after any Iceberg snapshot covering the run is durable. A publisher failure leaves
  the events pending for the next run (including an idle run), reporting what was published in the idle `--json` result
  and `runnel_run_lifecycle`.

`runnel-transform run` does not yet emit OpenTelemetry signals.

## `runnel-transform develop`

`runnel-transform develop` is the developer tool of the SQL: one local Parquet file in (every common codec, brotli included),
one SQL file, a printed table or a Parquet file out. It reads no pipeline and touches no cloud storage.

```sh
runnel-transform develop --input raw.parquet --sql transform/engine/sql/survey_readings.sql [--output out.parquet]
```

## A transform stage

The core always parses a stage, so every product that reads a Pipeline document checks it the same way. The
stage names one or more output tables (1 to 16), each with a `sql` file relative to the document, a
`primary_key`, the columns that a retry deduplicates the output on, and an optional `order_by`: one column the
output's stream schema types as an `integer` or a `date-time` string. With `order_by`, the row with the greatest
value of a key wins, in the run and against the rows already committed; without it, a row of the run wins over
a committed one, and within the run the row the SQL gives last (`RNL-TRANSFORM-ORDER-INVALID` for a column of
another type). Changing an output's `order_by` changes its definition, and so its output run keys. The inputs are the streams the stage names in `inputs`, each
read as a relation named by the stream (or by `as`). The core checks the stage offline, with transform diagnostic codes listed
in the diagnostic reference. `runnel-transform run` runs the SQL through the
[Runnel Transform library](../../transform/engine/README.md), which reads no file and opens no connection, and checks every
output against the `schema` of its table: names, types and nullability. Outputs may carry the known `_runnel_file_*` reference columns for downstream audio processing and the `_runnel_enrich_*` row columns of an enriched view; other `_runnel_*` output columns remain reserved for the writer.
Either every output passes or none does, so a failure leaves nothing for a commit.

What `runnel-transform run` accepts:

- **Source.** A `files` source (Parquet under a GCS prefix) or a `view` source (the committed view of
  another pipeline, in GCS or a local directory).
- **Destination.** An object store (GCS, Amazon S3, Azure Blob Storage or a local directory, see [Run locally](run-locally.md)) or a database (DuckDB, PostgreSQL or MySQL), in a build that compiles it in. On a database each output is a table of its own, written by the destination as it writes any run, and the stream the stage reads gets no table. SQL Server, BigQuery and Databricks refuse the stage with `RNL-DESTINATION-OPERATION-UNSUPPORTED` until they have a writer for stage outputs. The origin a stage reads is always in an object store.
  An Iceberg table (`--features iceberg`) writes each output to its own Iceberg table named for the output;
  domain events (`--features events`) publish after commit and snapshot publication.
- **Outputs.** One to 16 output tables. Every output names a non-empty `primary_key` of distinct columns, each
  a property of the output's `schema` when that schema declares properties. A missing or
  empty key refuses the stage with `RNL-TRANSFORM-PRIMARY-KEY-REQUIRED`. A key column that is not distinct, or not
  in the declared schema, refuses it with `RNL-TRANSFORM-PRIMARY-KEY-INVALID`. Every output declares its table in
  `schema` (`RNL-STAGE-OUTPUT-INVALID` when it is missing): the SQL result must match it. The
  `sql` file must be readable and at most 1 MiB (`RNL-TRANSFORM-SQL-UNREADABLE`). The input stream is never
  written, so a stage needs no schema for it.
- **Run.** `runnel-transform run` applies the stage. A pipeline without a `transform` stage is refused with
  `RNL-TRANSFORM-STAGE-REQUIRED`, which names `runnel run`.


`dev/scripts/check-transform-tree.sh` proves the dependency rules: `runnel` and `runnel-ops` never list `runnel-transform`,
`runnel-transform-cli` or `datafusion`, default `runnel-transform-cli` and `runnel-runtime --features gcs` never list `runnel-http`, and
with `--all-features` neither lists `runnel` (`runnel-runtime` also never lists `runnel-transform`, `runnel-transform-cli` or `datafusion`).
The engine and the stage were run against real GCS with PokeAPI data, and every output was compared with an
independent oracle. The live proof of 2026-11-18 found zero differences in any output (DataFusion against the Python oracle and against the DuckDB twin). Its full record is in the archived `datafusion-live-proof.md`.

### How a run applies a stage

The run is the *input run*: it reads its source as any run of that source does, and its sink keeps every page
instead of writing it. A `files` source hands the sink Arrow batches decoded from the Parquet objects (typed pages,
`RecordSink::typed_page`), which it keeps as they are, so the SQL reads the files' own columns, or only the stream's declared `columns`, cast to their declared types. A `runnel-view`
source hands it rows, which the sink types with the origin stream's own schema, announced by the source
(`RecordSink::origin_schema`), so the SQL reads the origin's columns, `_runnel_record_json` and `_runnel_*` columns
included. Neither needs the stage to declare an input schema. The window digest is over the rows in the order the
source read them. The SQL sees the rows the source cursor has not consumed
yet, not the whole view. A run with no new rows in any stream runs no SQL. A stream with no new rows in a run that
has rows in another is an empty relation with the stream's origin schema, so SQL that names it plans and runs, and
a join against it gives no row, which is what "no new data" means. A stream whose origin has never committed has no
schema to type an empty relation with, so SQL that names it fails with `RNL-TRANSFORM-INPUT-INVALID`; for a
`files` source, the empty relation has the stream's declared `columns`, or else the columns its last consuming run read,
and a stream that declares none and never consumed an object has none.

A join sees only the unconsumed increment of each side, never earlier rows of either. A new `pokemon` row does not
find its `kind` row from an earlier run, and a new `kind` row does not find earlier `pokemon` rows. That is by design
for an incremental derived table: the window is what the run commits and replays by key. A join against a slowly
changing dimension is therefore not modelled as an incremental stream of the same pipeline. Model it as a separate
pipeline that reads the dimension in full (a full-refresh view of the origin), and join in a later stage.

When the source has read everything, the sink's finish runs the stage. Nothing has committed during it, so every
failure the stage can find is found here, before the first output commits, and each one stops the run with a
registered code and a pointer that names the output (and column):

- Each output's SQL runs on its own, and its result is checked against the table's declared schema: names, types and
  nullability (`RNL-TRANSFORM-SCHEMA-MISMATCH`). A SQL error is `RNL-TRANSFORM-SQL-INVALID`, followed on standard error by a line with the
  engine's planning message (columns, functions and SQL fragments; printable, at most 512 bytes), or, when the error was
  raised while the query ran over the input, only its class (`cast error`, `parse error`, ...): the engine's own text can
  quote a cell, so no value of the input reaches the diagnostic, standard error, the structured log or the run outcome.
- A primary key column holds no NULL (`RNL-TRANSFORM-PRIMARY-KEY-NULL`), and no float column holds NaN or an
  infinity, which the row conversion would write as NULL (`RNL-TRANSFORM-NON-FINITE-NUMBER`).
- An output has at most `limits.max_records` rows, and the rows it would merge into the committed view fit the dedup
  budget (`RNL-TRANSFORM-LIMIT-EXCEEDED`). An unnest can make an output larger than its input.
- The pipeline ID of each output run is this transform's (see below), and the key of each output run is free or
  already succeeded.

Then each output table is written, in table order, by a nested run of its
own. The nested run is a normal run of a synthetic pipeline `<stage>--<table>` (checked against the
pipeline ID pattern, `RNL-TRANSFORM-OUTPUT-PIPELINE-INVALID`): one stream named for the table, from a
source family that reads the table's rows from the run's spool a page at a time, written with `append_deduped` on the output's `primary_key`, to the pipeline's own
destination and control store, with the output's `schema` as its schema. The input run commits
last, with no object of its own, and its commit advances the source cursor (the origin cursor of a `runnel-view`
source, the consumed objects of a `files` source).

The hashing functions `md5`, `sha224`, `sha256`, `sha384`, `sha512` and `digest` are available; they add the
crates `blake2`, `blake3`, `arrayvec` and `constant_time_eq` to the `runnel-transform` build, and about 117 KB to the binary.
A bare decimal literal such as `1.5` is binary64 (FLOAT64), as in BigQuery, not an exact decimal as in DuckDB or
PostgreSQL: for a value that needs its exact digits, cast a string, `CAST('123456789012345.123456' AS DECIMAL(38, 6))`.
The SQL types are DataFusion's, and a declared column takes them exactly, except that string and binary views and large
variants come back as plain `Utf8` and `Binary`, so `substr`, `trim`, `lower` and a CASE over strings fit a declared
`string` column without a cast. `CAST(x AS VARCHAR)` gives text. A sum of
a decimal widens its precision, so write `CAST(SUM(price) AS DECIMAL(10, 2))`. A bare `CAST(x AS TIMESTAMP)` is
nanoseconds without a zone, so write `arrow_cast(x, 'Timestamp(Microsecond, Some("UTC"))')` for a timestamp column.

- Outputs commit one by one and are not atomic across outputs. A commit failure on the second output leaves the
  first committed and the source cursor where it was, so the next run reads the same increment again, or a larger
  one when the origin view grew or new objects arrived.
- A replay after such a failure must not duplicate rows. The deduplicating mode keeps one row per key, so a retry
  over a larger window writes the same keys again and the destination keeps one row for each. The proof is a test
  in the run path (`transform/cli/tests/transform_run.rs`), including the same retry with `append`, which does
  duplicate rows. Iceberg's `AlreadyPublished` is only an optimization.
- Each output run has a key `H(window, table, definition, n)`. The window is a SHA-256 over the canonical input
  records of the run. The definition is a SHA-256 over the output's SQL text, its declared table schema and its
  primary key, so an edited SQL is not skipped as already written. `n` starts at 0 and increases for each earlier
  run of that window, table and definition that ended in a terminal failure, which the operations guide already
  requires: a terminal failure is final for its key, so a retry after one starts a new run with a new key
  ([Orchestrators](orchestrators.md#keys-and-retries)). A succeeded output is not run again under its key: the
  run finds it and moves on, so it is not committed twice while the window and definition are unchanged. A run
  whose instance was killed keeps its key, as for any run.
- The output pipeline ID `<stage>--<table>` belongs to the transform. Before anything commits, the input run
  marks each ID in the control store (`derived-outputs/<id>.json`, which names the input pipeline). An ID whose
  pointer exists with no mark, because a plain pipeline already has that name, or that another transform marked,
  is refused with `RNL-TRANSFORM-OUTPUT-PIPELINE-IN-USE`. Outputs written before the mark existed are refused the
  same way, and need their ID marked by hand or a new pipeline ID.
- A new pipeline ID over an older pipeline's raw folder is refused, not merged. With `layout: flat_parts`, each
  output publishes into `raw/<raw_path>/<table>/`, and the first output that publishes there owns the folder
  (`owners/<raw_path>/<table>.json` names its output pipeline ID). A new pipeline ID gives every output a new
  ID, so its output run finds the folder owned by the old ID and stops before it writes, and the input run fails in
  its deduplicating finish with `RNL-TRANSFORM-OUTPUT-RAW-FOLDER-OWNED` (failure kind `configuration`). The marker is
  not relaxed, because two pipelines publishing into one folder would mix their parts. Set a `raw_path` of its own
  in the new destination, or keep the old pipeline ID.
- The input run's lease is renewed before each query, before each output's conversion and before each output run.
  Each query runs for at most the time its lease leaves, less a sixth of the lease; a query that passes it stops the
  stage with `RNL-TRANSFORM-STAGE-TIMEOUT` before any commit, so a window cannot fail forever as a lost lease. A
  CPU-bound query cannot be cancelled, so its thread is left to end with the process, which stops soon after. An
  output run that outlasts the lease fails the input run's commit after the outputs committed; the cursor stays
  and the retry replays them by key. The run deadline is shared by the outputs, not granted to each one: an output
  run is handed the time the invocation has left, less the input run's commit tail, so the outputs end inside the
  run deadline. Before the first output commits, the stage checks that the time left covers every output that still
  has to run, at 20 seconds each, the shortest run deadline the core accepts. If it does not, the run stops with
  `RNL-TRANSFORM-DEADLINE-EXCEEDED` and commits no output. An output that the time left cannot cover stops the run
  the same way, after the earlier outputs committed, and the retry replays them by key. A transform whose clock or
  cancellation signal has no worker view is refused with `RNL-TRANSFORM-WORKER-UNAVAILABLE` before any commit,
  because its output runs could then be neither bounded nor cancelled. The key probe of each output leaves a run that
  another instance holds alone until its lease expires past the tolerated clock skew, as the core does for its own
  runs, so an instance whose clock runs slightly ahead cannot take a live output run over.
- Rows move in batches from the origin to the destination, so the memory of `runnel-transform run` does not grow with the
  rows it reads. The origin's Parquet objects are decoded straight into Arrow batches of 2,048 rows, with no JSON
  row in between. The input run writes those batches to spool files (compressed Arrow IPC), because the digest of
  the rows names the run's window before any output can commit and every output's query reads the rows again. Each
  query reads the spool batch by batch and its result goes to the spool batch by batch, checked as it arrives, so
  that a refusal still commits nothing. Each output run then reads its table back a page of 1,000 rows at a time.
- The spool files live in a subdirectory of `RUNNEL_DEDUP_SPILL_DIR`, or of the system's temporary directory when the
  variable is unset, created `0700` with files `0600`, and are removed when the run ends: after success, failure
  or cancellation. They hold row data. Their bytes are held to `RUNNEL_DEDUP_SPILL_MAX_BYTES` (1 GiB, or a quarter of
  a known instance's memory), and a run that passes it stops with `RNL-TRANSFORM-LIMIT-EXCEEDED` and a line on
  standard error with the bytes spooled and the limit. On Cloud Run the local filesystem is memory unless a volume
  is mounted, so the spool counts against the instance there: mount a volume and name it in the variable. A run
  with no directory it can write holds the input and the outputs in memory instead, against the memory budget
  below, and says so on standard error.
- The memory budget of the stage is a quarter of the instance memory that `common/runtime/src/resources.rs` reads
  (`RUNNEL_INSTANCE_MEMORY_BYTES` or the cgroup limit), or 1 GiB without a known instance. It is the working memory of
  one query (`max_memory_bytes`): the groups of an aggregation, the build side of a join.
- The SQL engine has its own limits, in rows and bytes of input tables, and holds neither the input nor a result: a
  query pulls the batches of the relations it reads while it runs and hands over each result batch as it is made
  (`runnel_transform::run_streaming`). The limits are `max_input_rows` (10,000,000 rows over all input streams),
  `max_input_bytes` (1 GiB of Arrow bytes over the input streams) and `max_memory_bytes` (the stage budget above).
  A query that passes one stops the run with `RNL-TRANSFORM-LIMIT-EXCEEDED`, and the line on standard error names
  the limit, its value and what the run had reached: `transform input: limit max_input_rows is 10000000 input
  rows, and the run reached 10000250`.
- The deduplicating merge of each output run spills to local files by default, in the same directory and under the
  same byte limit as the spool, with its own subdirectory. It sorts the table's committed rows and the run's rows
  through those files in buffers of a quarter of its 64 MiB buffer (an eighth of a known instance's memory, 16 to
  256 MiB) and writes the winners as they come, so it holds no table. The rows are kept there as JSON, twice while
  they are sorted: 1.5 KiB of spill for each output row of about 700 bytes. A merge that passes the byte limit stops
  its output run with `RNL-EXECUTION-DEDUP-SPILL-CAP-EXCEEDED`, and the `runnel_run_dedup_refused` event names
  `RUNNEL_DEDUP_SPILL_MAX_BYTES` as the setting to raise. With no directory it can write, the merge is in memory and a
  table that does not fit its buffer stops the output run with `RNL-EXECUTION-DEDUP-BUFFER-EXCEEDED`.
- Measured on the audit's workload (rows of 365 bytes, one projection that keeps every row and one aggregation into
  50 groups, both `append_deduped` to a local directory), with `runnel-transform run --pipeline` and no other flag or
  variable, on macOS: the peak resident memory is 127 MiB at 100 thousand rows and 128 to 138 MiB at 400 thousand,
  and the peak heap stays between 30 and 40 MiB from 20 to 400 thousand rows (`transform/cli/tests/memory.rs`; in the debug build of that test on Linux it moves between 30 and 52 MiB from 35 to 280 thousand rows, with the size of the input and not with its growth, and the test holds the highest peak of the larger runs to 1.25 times the highest of the smaller ones). One
  million rows need about 1.5 GiB of spill, so they stop at the default limit and pass with
  `RUNNEL_DEDUP_SPILL_MAX_BYTES=4294967296`, at 128 MiB. A table is still at most 1,000,000 rows, new and committed
  together, the most `limits.max_records` accepts.
- A `.sql` file is read from inside the pipeline directory: a link whose real path leaves it is refused with
  `RNL-TRANSFORM-SQL-UNREADABLE`. Only `runnel-transform run` reads the SQL files.
- After each output commits, `runnel-transform run` publishes any declared Iceberg snapshot (`iceberg` feature) first and then
  any new-key domain events (`events` feature), while the input run commits only the source cursor (or releases idle
  when no new rows arrived, retrying any pending output snapshot or events).

### Considered and deferred

Core synthetic streams: each output as a stream of the pipeline's own plan, committed in one run with its inputs.
This would make the commit atomic across outputs. It is deferred, because the core indexes every stream by its
position in the source manifest:

- 41 `streams[` indexing sites in core non-test source, across 35 files that touch selection or `source_index`.
- `selected_stream_descriptors` reads `plan.streams[selected.source_index]`, so a stream without a manifest entry
  fails there.
- Estimated size: several hundred to about 1500 lines in core, plus commit-protocol tests for cursors, manifests,
  Iceberg publication and deduplication. A maintainer must review the commit protocol before it starts.

