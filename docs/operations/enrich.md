# Runnel Enrich: enrich what Runnel committed

Runnel Enrich is the enrichment tool. It reads the committed rows of a Runnel pipeline (a `view` source) or
Parquet under a storage prefix (a `files` source), calls a model for each row, and writes each output table to a GCS
or local destination. The `enrich` stages of a Pipeline document say what runs and which columns come out; see
`enrich/examples/herbarium-memos` for a complete project and `runnel-enrich validate` for the offline check.

## Commands

| Command | What it does |
| --- | --- |
| `runnel-enrich validate` | Checks the documents, the `enrich` stages, the prompt and taxonomy files and the output table schemas. Exit code 0 or 2. |
| `runnel-enrich plan` | Prints what the next run would call and cost: items, model calls, results already in the cache, input tokens, an upper bound in tokens and the USD figure of the price list, and for each operation the model it calls and its cost line (see [The model](#the-model)). Nothing is paid and nothing is written. |
| `runnel-enrich status` | Read only. Lists the batch jobs of a stage and their phase, the holds of the installation ledger (one for each open batch job and one for each running invocation) and the tokens used in the period at each level. No model is called and nothing is written or released. Exit code 0 or 2. See [Token limits](#token-limits). |
| `runnel-enrich eval` | Runs one operation over a small labelled set for two or more models and prints each model's agreement with the labels and its cost. It calls the models. Unverified: see [Evaluating models on a labelled set](#evaluating-models-on-a-labelled-set). |
| `runnel-enrich run` | Enriches the window and commits each output table as the pipeline `<pipeline>--<table>`. `--backfill <field>[,<field>]` fills named analysis fields for the rows that lack them, from the start of the input. |
| `runnel-enrich cache prune` | Lists the analysis field entries that no pipeline references and, with `--delete`, removes the unreferenced ones older than `--retention-days` (30). See [Analysis](#analysis-fields-cached-one-by-one). |
| `runnel-enrich ledger release` | Takes back the reservations of a `runnel-enrich run` that died, by the ledger entry it printed (`--entry ID`). See [Token limits](#token-limits). |
| `runnel-enrich taxonomy propose` | Drafts a taxonomy for a smart classification from a sample of the texts it reads. See below. |
| `runnel-enrich taxonomy approve` | Checks an edited draft, stamps it approved and writes the approved taxonomy file. See below. |
| `runnel-enrich taxonomy drift` | Sums the stats of the committed runs over a window and drafts the next taxonomy version when the share of `other` passes the threshold. See below. |
| `runnel enrich <args>` | Does not start `runnel-enrich`: it refuses with `RNL-COMMAND-MOVED` and exit code 2, and the message names the command to run (`runnel-enrich run <args>`, or `runnel-enrich plan` or `runnel-enrich validate` for those). Run `runnel-enrich` itself. |

`runnel-enrich run` takes the flags of `runnel-transform run` (`--pipeline`, `--idempotency-key`, `--max-runs`, `--json` and the limit
flags) and has its exit codes: `0` succeeded, `2` the run could not start, `3` the run failed, `4` it was cancelled by
SIGINT or SIGTERM. The JSON result is the one of `runnel-transform run` with `provider_calls`, `cache_hits`, `cost_usd`,
`skipped`, `items`, `input_tokens` and `output_tokens`.

## Stages in the Pipeline

A Pipeline holds its Runnel Enrich work as named stages under `enrich`, a map from a stage id to a stage.
A stage names the stream it reads in `input: {stream: <name>}`, holds the keys described below, and carries each
output table's JSON schema in `outputs.<table>.schema`.

```yaml
enrich:
  tickets-raw-enrich:
    input: {stream: tickets}
    model: {provider: vertex, project: example-project, location: us-central1, name: gemini-2.5-flash}
    budget: {max_tokens: 50000000, period: month}
    outputs:
      tickets_enriched:
        primary_key: [id]
        operations:
          topic:
            kind: classification
            from: input.body
            taxonomy: {file: taxonomies/tickets-raw-enrich-topic.yaml}
            propose: {sample_size: 300, max_labels: 20, seed: 0}
        schema: {type: object}   # the complete schema is what `pipeline add` writes
```

The stage reads the committed view of its Pipeline (its own `id`, destination store, `output.prefix` and format), so
`runnel run` must have committed first; `input` may also name a stream of another Pipeline of the bundle in the same
store and prefix (`{pipeline: <id>, stream: <name>}`). It writes its own tables through the output pipelines
`<stage>--<table>`, never the table of the stream it reads. The stage id names its state, its spend records and its
token limit, so each stage has a limit of its own, and editing a stage does not change what identifies the extraction.
The rules of stage ids, inputs and placement are the ones of [Runnel Transform stages](transform.md#stages-in-the-pipeline).

**Upgrading from 0.1.7.** The stage's pipeline and each output pipeline `<stage>--<table>` hold data of output contract
version 2 and are refused with `RNL-CONTRACT-MIGRATION-REQUIRED` until `runnel-ops migrate --pipeline <file>`, given the
document that declares the stage, has moved them (see [Stages](../reference/output-contract.md#stages)). The run
checks every output pipeline before its first model call, so a refusal costs no token and commits nothing.

A stage can read the output of a Runnel Transform stage: name the output id `<transform stage>--<table>` as the
pipeline and the table as the stream, `input: {pipeline: <transform stage>--<table>, stream: <table>}`. The check of
the bundle accepts that input when the transform stage writes to this Pipeline's store and prefix, and refuses an output no stage
writes or a stream that is not the output's table with `RNL-STAGE-INPUT-ELSEWHERE`; the
test `an_output_of_a_stage_is_an_input_by_its_output_id` in `runnel/core/tests/unit/transform/stage/tests.rs` covers it.
No test runs `runnel-enrich` over rows that `runnel-transform` committed, so that run is untested.

`runnel-enrich run`, `runnel-enrich validate`, `runnel-enrich plan` and the `runnel-enrich taxonomy` commands take `--stage ID`, needed when the
Pipeline holds more than one Runnel Enrich stage (`RNL-STAGE-REQUIRED`) and refused when it names none
(`RNL-STAGE-NOT-FOUND`). `runnel pipeline add --pipeline FILE --with enrich` adds a stage from flags: the stream,
what the model reads (`--enrich-input text:COLUMN`, `file` or `files:CONTENT_TYPE_PREFIX`), the taxonomy or the default
one to propose and approve, the model and `--enrich-max-tokens`. `runnel-enrich taxonomy approve` still writes its backfill as
three files beside the Pipeline, described below, for a Pipeline in either form.

## What a run commits, and what stops it

The input run reads the origin rows and writes nothing. When it has read them, each output table is enriched and
written by a nested run of the pipeline `<pipeline>--<table>`, deduplicated on the table's primary key (the
greatest `order_by` wins; `_runnel_enrich_enriched_at` by default). The origin cursor moves only after every table has committed.

- Rows whose audio status (`audio.status`, `_runnel_file_status` by default) is not in `audio.status_in` are skipped
  and counted. A stream without that column has no status gate.
- A record that lands several files (`_runnel_files`, a JSON array as text) is read with `audio.list: _runnel_files` and
  `audio.pick.content_type_prefix`, for example `audio/`. The first element whose `content_type` starts with the
  prefix and whose `status` is in `audio.status_in` is the audio of the row. A row with no such element is skipped and
  counted as `no_file`. `list` and `pick` go together, and with them the single-file columns (`path`, `sha256`,
  `content_type`, `size`, `status`) are not named. The cache key and the operation digest do not change: they come
  from the model and the operation, and the audio is keyed by its own SHA-256.
- A row that fails for a reason that is not retryable (a blocked answer, an unsupported file) is committed with
  `_runnel_enrich_status` `failed` or `partial` and the error in `_runnel_enrich_errors_json`.
- Every column Runnel Enrich adds to a row starts with `_runnel_enrich_`. An operation name starts with a lower-case letter, so no
  operation can take the name of a row column.
- The run fails with exit code 3, commits nothing and leaves the cursor where it was when `enrich.<stage>.limits.max_calls_per_run`
  would be passed (`ENR-BUDGET-EXHAUSTED`), when 20 calls in a row fail (`ENR-CIRCUIT-OPEN`), when every row of the
  window failed on a retryable error, when the model refuses the credentials (`ENR-MODEL-AUTH-FAILED`), or when the
  installation's token ledger cannot be read or written (`ENR-TOKEN-LEDGER-UNREACHABLE`). Every paid result is already
  in the cache, so the next run, under a new idempotency key, makes only the calls that are missing.
- A token limit (below) is not a failure. The run stops before the call that would pass it, publishes nothing, leaves
  the cursor where it was and ends with exit code 0, the status `limit_reached` and a `limit` object.
- A SIGTERM stops the claiming of rows, lets the calls in flight finish and cache their results, and ends the run
  cancelled.
- The lease of the run is renewed every 50 ms while the calls run, so a window that takes longer than the lease time
  to live does not lose it.

## Run size

`enrich.<stage>.limits.max_items_per_run` caps the captured rows of the stage's input stream before guards, cache checks, or provider calls. The
default is one row per 64 KiB of instance memory (4,096 rows for a 256 MiB instance), rounded down. The
runtime takes the instance limit from `RUNNEL_INSTANCE_MEMORY_BYTES` or Linux cgroups and assumes 256 MiB
when it has neither. The limit counts each input row once, even when it feeds multiple output tables.
An oversized window fails with `ENR-ITEM-LIMIT` (exit code 3) before advancing the cursor. Use a smaller
origin window or set the cap explicitly for the instance. `runnel-enrich plan` shows the effective cap and whether
the window would exceed it. This cap is independent of `enrich.<stage>.limits.max_calls_per_run`.

Online runs decode and enrich up to 128 input rows at a time per table. The executor carries its rate
limits, budgets and breaker across batches, and releases the working rows after converting each batch
to Arrow. The destination publishes the output through the existing window commit. Local output
parts hold up to 512 rows.

## The result cache

Paid results are kept create-only (at most 1 MiB each). On GCS they live at
`[<prefix>/]_runnel/control/enrich/shared/cache/<operation>/<result_id>.json`. A local destination groups
concurrent answers and their billed usage in durable checkpoints under its hidden `.enrich-paid-*`
directory. A worker waits for its answer to be checkpointed before making it available to dependent work.
A retry can recover a checkpoint whose index was only partly published. The `result_id` is the SHA-256 of
the audio's own SHA-256 (or the input text), the operation's name and its digest, so a rerun, a relanded or
moved audio file, and a new pipeline over the same input reuse paid results. A change of model, prompt
or taxonomy changes the digest. `runnel-enrich plan` shows the effect before a run. The version lock of a taxonomy is written to
`[<prefix>/]_runnel/control/enrich/<pipeline>/taxonomies/<name>/v<N>.lock.json` before the run, and a version whose labels
changed is refused with `ENR-TAXONOMY-EDITED-WITHOUT-VERSION` (exit code 2).

## Batch mode: `mode: batch`

With `mode: batch` the model is asked in Vertex batch prediction jobs (`batchPredictionJobs`, REST, the same
Application Default Credentials and hardened client as `generateContent`): cheaper, and the answers come later. The
contract does not change. Rows, columns, events and what Runnel Transform reads are the same as in online mode, because the
result cache sits between the jobs and the rows. A window commits only when every call of it is answered, and the
rows are built from the cache exactly as an online run builds them. Only `_runnel_enrich_mode` (`batch`), the price and the
latency differ.

```yaml
enrich:
  tickets-enrich:
    # input, model and outputs as above
    mode: batch
    batch:
      submit_interval_seconds: 300   # how often uncached calls are gathered and submitted (at least 60)
      poll_interval_seconds: 60      # how often open jobs are asked for their state (at least 10)
      min_items: 1                   # submit only when this many calls wait ...
      max_wait_seconds: 3600         # ... or when the oldest has waited this long
      max_open_jobs: 2               # the most jobs in flight
```

A run does what is due, in this order:

1. **Recover.** A job record whose job may not exist (a crash between writing the record and creating the job, or a
   create whose answer was lost) is completed: the job is looked up by its fixed name and created only when the
   provider has none.
2. **Collect.** When `poll_interval_seconds` have passed since the last poll, each open job is asked for its state. A
   succeeded job's output is read, and each line is matched to its call by the call key (the label `enrich_call` of the
   request, which the output echoes), never by its place. The answer is written to the result cache under the key an
   online call would use (the SHA-256 of what was asked, plus the operation digest). A line with an error status, or
   a call the job left out, is recorded as a failed call: its row is committed with `_runnel_enrich_status` `failed` and the
   error code, and the call is never asked online. A job that failed, was cancelled or expired is recorded and its
   calls are submitted once more; a second failure fails the window with `ENR-BATCH-JOB-FAILED` (exit code 3),
   committing nothing. A later run starts over with a first attempt.
3. **Submit.** The calls the cache cannot answer, and that no open job holds, go in one job when
   `submit_interval_seconds` have passed since the last submission, fewer than `max_open_jobs` jobs are open, and at
   least `min_items` calls wait or the oldest has waited `max_wait_seconds`. At most 50,000 calls go in one job; the
   rest wait for the next submission. A call that reads the answer of another (a summary of a transcript) has no text
   to send before that answer arrives, so it goes in a later job: a window with such operations takes one submit
   interval per step.
4. **Commit.** A window with nothing left to ask is built and committed by the normal run. The executor finds every
   answer in the cache and makes no model call.

A run that is still waiting ends with status `waiting_for_batch` and exit code 0, commits nothing and leaves the input
cursor where it was, so the next run reads the same window. It skips the calls an open job holds, so nothing is sent
twice. The JSON result adds `batch` with `open_jobs`, `queued_calls` and `submitted_job` (the job this run submitted,
or null).

**Prices and caps.** Set `enrich.<stage>.model.pricing` to the batch prices for a batch pipeline. Each
answer is priced from it, and `_runnel_enrich_input_tokens`, `_runnel_enrich_output_tokens` (thoughts included), `_runnel_enrich_cost_usd` and
`_runnel_enrich_model_version` are per row as online. The spend of the jobs a run collected is counted as that run's spend: in
its `provider_calls`, `cost_usd` and token totals, in its OpenTelemetry totals and in its stats objects. The daily
caps also count billed usage as soon as a job is collected, even while the window is waiting for other jobs.
A submission checks the stage total against that spend, the estimated cost of jobs in flight, and the new job's
estimate, and then the installation total against the ledger. A limit stops the submission with the `limit`
object of [Token limits](#token-limits). The cost of a job is added to the ledger when its results are collected.
Each job uses one model and can submit at most `enrich.<stage>.limits.max_calls_per_run` generation requests when that cap is set.

**State.** Everything lives in the destination's control area, under
`[<prefix>/]_runnel/control/enrich/<pipeline>/batch/`, so a restart, or another process, keeps the cadence:

| Object | Holds |
| --- | --- |
| `state.json` | last submit time, last poll time, and since when calls have waited |
| `jobs/<id>.json` | one job: its fixed name (`enrich-<pipeline>-<id>`), attempt, phase (`created`, `open`, `succeeded`, `failed`), the provider's job name, the spend of its answers |
| `keys/<id>.json` | every call of the job: call key, operation and result id. Written, with the record, before the job is created |
| `input/<id>.jsonl` | the requests, one `{"request": ...}` line each |
| `output/<id>/` | the folder the provider writes its `predictions*.jsonl` in |
| `failures/<call_key>.json` | a call that failed in a job, with its error code |

A GCS destination keeps the input and the output as objects of its bucket, and the job reads and writes them by
`gs://` URI: the Vertex AI service agent of the project needs read and write access to the bucket. A local
destination keeps them as plain files, which only a loopback fake server reads (`file://`); a real endpoint refuses a
`file://` URI. A failure recorded for a call is final for that exact request; change the prompt, the model or the
taxonomy (the digest), or delete `failures/<call_key>.json`, to ask again.

The GCS path is covered offline: `enrich/cli/tests/batch_gcs.rs` runs a batch against the fake Vertex and the fake Cloud
Storage of the `runnel-gcs-client` tests (`common/gcs-client/tests/support/fake_gcs.rs`, a loopback bucket that keeps
many objects, lists and reads exact generations). It checks the create-only input upload, the output the provider
writes back, a failed upload, a missing output object, a partial output line and that no request leaves loopback.
A job that succeeded without an output object fails (`output_missing`) and its calls are submitted once more; a cut or
non-JSON output line leaves that call unanswered, recorded as `invalid_output`.

## The model

Runnel Enrich calls Vertex AI with the caller's Application Default Credentials. Each operation's `model` overrides
`enrich.<stage>.model.name` for generation, token counting, and batch submission. If you include `_runnel_enrich_model` in the
output schema, it contains the distinct model names that produced the row's results, including cache hits.
Multiple names appear in alphabetical order separated by commas. The column is null when no operation produced
a result. `_runnel_enrich_model_version` holds the first reported version in operation order.

By default, an HTTPS `enrich.<stage>.model.endpoint` must use `aiplatform.googleapis.com` or
`<region>-aiplatform.googleapis.com` on port 443. Set `enrich.<stage>.model.allow_custom_endpoint: true` to send the
Google bearer token to a trusted HTTPS proxy. A loopback HTTP endpoint with an explicit port receives a
placeholder token. Runnel Enrich sends a `file://` audio path inline only to a loopback endpoint or with
`allow_inline_audio: true`.

The price list in `enrich.<stage>.model.pricing` applies to all models in the stage. It feeds the USD figures of reports and
plans only: no limit is stated in USD. Runnel Enrich warns with `ENR-PRICING-MISSING` and reports zero USD when prices are
absent.
**Cost per operation.** `runnel-enrich plan` and `runnel-enrich describe` print, for every operation, the model it will
call and its cost line, and `--json` carries the same as `model` and `cost` (`model`, `model_overridden`, `mode`,
`online`, `batch`, `price_source`). The only price data is `enrich.<stage>.model.pricing`: no price is stored anywhere else and
none is invented. The list belongs to the mode of the stage, so an online stage has an online rate and a batch stage has a
batch rate, and the rate of the other mode reads `no price declared`. A stage without a list reads `<model>, online price unknown;
batch no price declared`. An operation with a `model` of its own is marked as overridden, because the stage's list is then
applied to a model it may not have been written for. For example:
`gemini-2.5-flash, online USD 0.3 text in, 1 audio in, 2.5 out per million tokens; batch no price declared`.

Online request and token rate buckets are local to each output-table execution in the Runnel Enrich process.
Separate invocations have independent buckets. `enrich.<stage>.limits.max_calls_per_run` counts generation attempts
across all tables, including retries. Cache hits and token-counting requests use no generation slots.

A Gemini 3 model takes a thinking level. `thinking_budget: 0` sends `thinkingLevel: MINIMAL`, and a budget above
zero is refused. Set `enrich.<stage>.model.location: global` for a model that requires the global endpoint.

### One model per task

A stage names one model in `enrich.<stage>.model.name`. An operation that sets `model:` uses that name instead, for generation, token counting and batch submission; an operation that sets none uses the stage's. The name is a Vertex model name of up to 128 letters, digits, `.`, `-` and `_`. The project, location, endpoint and credentials stay those of the stage, so every model of a stage must be served there. A single explicit model remains the right default for a small job: add an override only when two tasks of one stage justify two models.

The names below are examples of operator-chosen pins, not a statement about the quality or the price of any model. Check that each is offered in your project and location before a run. This recipe has not been run.

```yaml
enrich:
  tickets-enrich:
    input: {stream: tickets}
    model:
      provider: vertex
      project: example-project
      location: us-central1
      name: gemini-2.5-flash        # used by every operation that sets no model
      thinking_budget: 0
      pricing:                      # one list for the whole stage, see below
        input_text: 0.30
        input_audio: 1.00
        output: 2.50
    budget: {max_tokens: 50000000, period: day}
    outputs:
      tickets_enriched:
        primary_key: [id]
        operations:
          topic:
            kind: classification
            from: input.body
            model: gemini-2.5-flash-lite    # the task with a closed label set
            taxonomy: {name: ticket-topic, version: 1}
            labels:
              - id: billing
                description: Charges, invoices and refunds.
              - id: access
                description: Sign-in, permissions and account recovery.
            on_version_change: new_items_only
          summary:
            kind: summary
            from: input.body
            model: gemini-2.5-flash         # the task that writes free text
        schema: {type: object}   # the complete schema is what `pipeline add` writes
```

Pick the model for each task from your own labelled sample, not from its name. A reasonable order of work is: a classification must meet the recall you need on the rare labels of a sample you labelled; a summary must pass a person's check that it states nothing the text does not. Choose the cheapest pin that passes each check. Runnel Enrich does not choose or switch models on its own: the model of an operation changes only when the document changes.

**What changes when an override changes.** The model is part of the operation's digest ([The result cache](#the-result-cache)), so editing one operation's `model:` makes new calls for that operation, and for any operation that reads its answer. The results of an operation that does not read it stay cached. Run `runnel-enrich plan --stage tickets-enrich` before the run to see the calls and the cache hits per operation. In batch mode each job uses one model, so operations with different models are submitted in separate jobs.

**What `describe --with-usage` prints.** The text form names the stage's model and does not name the operations' models; the JSON form (`--json`) names the model each operation resolves to, so use it to check an override. The lines below follow the golden files of the herbarium example (`enrich/cli/tests/golden/describe_herbarium_memos_usage.txt` and `.json`). Their figures are those of a stage with nothing spent yet and `<LEDGER>` stands for the ledger directory, as in the golden. They are not measurements of this recipe, and the order of the `Operation` lines is the order the tool prints, which may differ from the document's.

```text
Stage tickets-enrich
  Input stream: tickets
  Mode: online
  Model: vertex gemini-2.5-flash (example-project, us-central1)
  Limits:
    Per call: input not limited, output at most 8,192 tokens a call.
    Stage (enrich.tickets-enrich.budget.max_tokens): 50,000,000 tokens, period day; used 0, remaining 50,000,000.
    Installation (RUNNEL_TOKEN_LIMIT): 1,000,000 tokens, period month, ledger <LEDGER>; used 0, remaining 1,000,000.
  Output tickets_enriched -> pipeline tickets-enrich--tickets_enriched
    Primary key: id
    Order by: _runnel_enrich_enriched_at
    Operation topic (classification) reads input.body
    Operation summary (summary) reads input.body
    Schema:
      ...
```

```json
{
  "kind": "classification",
  "model": "gemini-2.5-flash-lite",
  "name": "topic",
  "reads": "input.body"
}
```

The JSON object above is one entry of `stages[].outputs[].operations`, with the keys `instructions` and `prompt` left out (both `null` here); the `summary` entry has the same keys with `"model": "gemini-2.5-flash"`, the stage's model, because it sets none.

**What `plan` prints.** `plan` does not print a model name. It prints the stage's totals, then one line per operation, in the format of `enrich/cli/src/plan.rs` (no golden file holds a plan, so the numbers below are placeholders, not results):

```text
Plan for <pipeline id>:
  <items> item(s) to enrich, <skipped> skipped.
  <calls> model call(s), <hits> result(s) already in the cache.
  <input tokens> input token(s), at most <output tokens> output token(s).
  Estimated cost: at most $<usd>.
  tickets_enriched.topic: <calls> call(s), <hits> cache hit(s), $<usd>
  tickets_enriched.summary: <calls> call(s), <hits> cache hit(s), $<usd>
```

`plan --json` carries the same per operation as `calls`, `cache_hits`, `input_tokens`, `audio_tokens`, `max_output_tokens` and `usd`, under `tables[].operations[]`, and no model field either.

**Prices with two models.** `enrich.<stage>.model.pricing` is one list for the whole stage ([above](#the-model)), so the USD figures of `plan` and of the reports price every operation with the same three rates, whichever model it ran. With two models they are therefore not the cost of either. The token counts are what the model reported and are not affected. To keep the dollar figure an upper bound, put in `pricing` the highest of the rates of the models you use for each of the three prices, and take the real bill from your provider's invoice. A separate price per model is not yet a feature.

The column `_runnel_enrich_model` of each row lists the distinct model names that produced its results, in alphabetical order separated by commas (here `gemini-2.5-flash,gemini-2.5-flash-lite`); `_runnel_enrich_model_version` holds only the first reported version.

## Sending less to the model: `allow_input`

By default an operation sees every column of the input row through its `metadata` template and the instruction.
`enrich.<stage>.allow_input` is a list that narrows that to what the model needs:

```yaml
enrich:
  tickets-raw-enrich:
    input: {stream: tickets}
    allow_input: [body, payload.customer.note, channel]
```

An entry is an input column (`body`) or a path of names joined by dots into a JSON column
(`payload.customer.note`, at most 8 names; a path reaches objects, not array elements). At most 64 entries. The list is applied where a
prompt is rendered, before anything is counted, hashed, cached, batched or sent: the `input` the instruction and the
`metadata` template see holds the allowed fields and nothing else, so a template that names another column renders it
empty. Without `allow_input` nothing changes.

- `runnel-enrich validate` refuses an entry whose first name is not an input column (`ENR-ALLOW-PATH-UNKNOWN`), and an operation that reads a
  whole column with `from: input.<column>` that the list does not name (`ENR-INPUT-NOT-ALLOWED`).
  When the input rows are read, an entry that names a column the rows do not have is refused the same way.
- A path that one row lacks is absent from that row's input; it is not an error.
- An entry that names a column allows the whole column, nested paths included. List a path to allow part of a JSON column.

**Masking before enrich.** `allow_input` removes fields; it does not rewrite values. To mask the text itself (an email address,
a number, a name) before it leaves, add a [Runnel Transform stage](transform.md#stages-in-the-pipeline) that reads the table and writes
the masked table, and point the Runnel Enrich stage at that output:

```yaml
transform:
  tickets-mask:
    inputs: [{stream: tickets}]
    outputs:
      tickets_masked:
        sql: sql/tickets_masked.sql
        primary_key: [id]
        schema: {type: object, required: [id]}
enrich:
  tickets-enrich:
    input: {pipeline: tickets-mask--tickets_masked, stream: tickets_masked}
    allow_input: [body]
```

```sql
-- sql/tickets_masked.sql: keep the key, mask the text, drop the rest
SELECT
  id,
  regexp_replace(
    regexp_replace(body, '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+', '[email]', 'g'),
    '[0-9]{6,}', '[number]', 'g') AS body
FROM tickets
```

The masking is the SQL's, and a pattern misses what it does not describe: review the output table before a run, and keep
`allow_input` to the columns the masked table holds. The two stages are separate commits, so the Runnel Enrich stage reads only
what the Runnel Transform stage committed. This recipe is documentation: no test runs `runnel-enrich` over rows that
`runnel-transform` committed (see [Stages in the Pipeline](#stages-in-the-pipeline)).

## Evaluating models on a labelled set

`runnel-enrich eval --pipeline FILE [--stage ID] --operation NAME --set FILE --models A,B[,C...] [--table T] [--column C] [--json]`
runs one operation of a stage over a small labelled set once for each model and prints, for each model, how many items it
answered and agreed with the labels, how many failed, the agreement, the calls and tokens, and the cost at the stage's price list
(`unknown`, never zero, without one). It makes no judgement between models; it prints the figures.

The set is a JSON Lines file, at most 10 000 lines and 16 MiB. Each line has exactly these keys:

```json
{"id": "t-001", "input": {"body": "The invoice total is wrong."}, "label": "billing"}
```

- `id`: a unique text, at most 128 bytes.
- `input`: an object, the input row's columns as the operation reads them (`from: input.<column>` and `metadata`).
- `label`: the answer a person judged right, any JSON value but `null`, compared with the operation's column by JSON equality: for a
  classification the label id, for a sentiment its `sentiment` text.

The stage is used as it is; only the model changes. Each model replaces the model of the operation and of the operations
it reads, and runs with an empty cache of its own, so each is really asked. Every call counts against the three token limits and
its usage joins the stage's spend records, as a run's does, and `allow_input` applies to the set's input. Nothing is committed and no
output table is written. An operation that reads audio is refused. Exit codes: `0` a report, `2` it could not start (`ENR-EVAL-SET-INVALID`,
`ENR-EVAL-SELECTION-INVALID`), `3` stopped by a limit or a failure (`ENR-EVAL-STOPPED`).

Agreement is a count over a small set: it says nothing about items outside it, and a set that a person labelled once carries that person's
view. **Unverified.** The command calls a model; it has been written and has not been run against one, and no test runs it.

## Analysis: fields cached one by one

`kind: analysis` answers a set of fields in one call per row. The fields are the built-in `summary` and `sentiment`
(`automatic:`), and manual JSON-schema properties (`fields:`). `groups:` lists fields that are asked and cached
together. The full design is `docs/architecture/enrich-analysis-operation-2026-11-21.md`; the example is
`examples/herbarium-memos/pipelines/growth-cause-analysis.yaml` (31 fields in six groups).

```yaml
cx:
  kind: analysis
  from: audio
  automatic: [summary]
  fields:
    tone:
      type: string
      enum: [calm, upset]
      instructions: {file: ../prompts/tone.md}   # or inline text
    had_survey: {type: boolean}
  groups:
    survey: [had_survey, tone]
```

- Each field is cached on its own under its digest (name, properties, required flags, instruction text, model,
  generation and group) and the input (the audio's SHA-256 or the input text's). A row asks one call for the fields
  its cache lacks; a row with nothing missing makes no call.
- Adding a field asks it for the rows the run visits from then on. Old rows keep their values, and their new field
  stays null until a backfill.
- Changing a field's instructions or schema asks that field again. A group is asked as a unit.
- Removing a field keeps its cache entries. `runnel-enrich cache prune --pipeline <path>` reports the entries no
  pipeline references. `--delete --retention-days 30` removes the old ones; nothing is deleted without `--delete`.
  On a local destination, pruning removes the cache entry from the index. A checkpoint can still hold
  its bytes while the checkpoint is referenced by other results or billed usage.
- `runnel-enrich run --backfill tone` fills a field for the rows that lack it: one call per such row, with only the missing
  named fields. It reads the input from its start and does not move the pipeline's cursor. A row that has the
  fields makes no call and produces no row. `runnel-enrich plan --backfill tone` gives the rows affected, the calls, the input
  tokens and an upper bound in USD before any spend; the token limits stop a backfill like a run, and the next run
  resumes from the cache.
- `runnel-enrich plan` prints, for each analysis operation, each field's rows cached and rows missing.
- Columns are `<op>_<property>`; arrays and objects are JSON text in `<op>_<property>_json`.

The old kinds (`transcription`, `summary`, `sentiment`, `classification`, `structured`) are unchanged: their cache
keys, columns and digests do not move, and an upgrade re-asks nothing.

## Taxonomies: propose and approve

A smart classification (`taxonomy: {file: taxonomies/x.yaml}`) has no labels until a person approves a taxonomy.
`runnel-enrich validate` warns `ENR-TAXONOMY-NOT-APPROVED-YET` while the file is missing, and refuses a file that is still a
draft (`ENR-TAXONOMY-DRAFT`). Both commands load the pipeline offline like `runnel-enrich validate`, take `--operation` when
the pipeline has several smart classifications, and exit with `0` done, `2` refused before anything changed (invalid
documents, an invalid draft, nothing to sample, a version that is not newer) and `3` failed after the work began (the
model or a store). `--json` prints the result as JSON; a refusal prints its diagnostics as `runnel-enrich validate` does.

### `runnel-enrich taxonomy propose`

```sh
runnel-enrich taxonomy propose --pipeline enrich/pipelines/herbarium-memos-enriched.yaml \
  --seed 7 --sample-size 300 --out-dir /tmp/drafts
```

1. The pipeline's input is read from the start (the pipeline's cursor neither limits nor moves). For each row the
   text is what the classification reads: an input column (`from: input.<column>`) or the result of the operation
   before it, taken from the result cache. A result that is not cached is not there, and proposing makes no call
   to produce one, so run the pipeline first, with the taxonomy still missing, to fill the cache.
2. The sample is deterministic: the texts whose row key ranks lowest under the SHA-256 of the seed and the key, at
   most `--sample-size` of them. The same seed over the same cache gives the same sample whatever the order of the
   rows. The defaults come from the `propose:` block (`sample_size`, `max_labels`, `seed`), and the flags override
   them. Without a block: 300 texts, 20 labels, seed 0.
3. The sample is split into chunks of at most `--chunk-tokens` input tokens (default 30000, at least 500). Chunks are
   packed by an estimate and each is measured with `countTokens`; one over the limit is split, and one text alone
   over it is cut. Each chunk is mapped to candidate labels by one `generateContent` call, and one reduce call merges
   the candidates of all chunks. A sample that fits one chunk needs no reduce call. A text is cut to 8000
   characters. The model is the one of the enrich stage (or the operation's own).
4. The draft is made valid before it is written: label ids are normalized to lower-case identifiers, made unique,
   `other` is dropped, texts are cut to their schema limits, and the result is parsed as a taxonomy.
5. The draft is written create-only to
   `[<prefix>/]_runnel/control/enrich/<pipeline>/taxonomies/<name>/v<N>.draft.yaml` in the destination's store, as
   `status: draft` with `proposed: {reason: initial, model, sample_digest, cost_usd, at}` and `parent_version` when an
   approved file exists. `--out-dir` also writes `v<N>.draft.yaml` there, unless the file is there, and is how to get a
   file to edit (a local store names its objects by digest).

`<name>` is `--name`, else the name in the approved file, else the file's name; `<N>` is `--version`, else the approved
file's version plus one, else 1. The draft's name is create-only: a second `propose` for the same version reads the
draft, makes no model call and changes nothing (`"status": "exists"`). `propose` writes `reason: initial`; the drift
check writes `reason: drift`.

### `runnel-enrich taxonomy approve`

```sh
runnel-enrich taxonomy approve --pipeline enrich/pipelines/herbarium-memos-enriched.yaml \
  --draft /tmp/drafts/v1.draft.yaml --by owner
```

The draft is the file a person edited. `approve` refuses it, with the diagnostics of `runnel-enrich validate`, when it does not
parse as a taxonomy (label rules, `ENR-LABEL-INVALID`), when it is already approved
(`ENR-TAXONOMY-ALREADY-APPROVED`) or when `--by` is blank. The file it writes is `--out`, by default the taxonomy
file the pipeline names (relative to the pipeline document). If that file exists it must be the same taxonomy,
under an older version (`ENR-TAXONOMY-NAME-MISMATCH`, `ENR-TAXONOMY-VERSION-NOT-NEWER`), so a version is approved
once and an approve repeated for it changes nothing. The approved file has `status: approved` and
`approved: {by, at}`, keeps the labels and the provenance, and is written atomically. Comments of the draft are not
kept. Review of the file is a pull request in the configuration repository.

When the classification has `on_version_change: reclassify` (or `{reclassify: since, ...}`), `approve` also writes the
backfill pipeline stub beside the pipeline document, create-only (a file that is there is kept):
`<pipeline>-reclassify-<operation>-v<N>.yaml`, and the view manifest it names, `manifests/<pipeline>-reclassify-<operation>-v<N>/manifest.yaml`. The stub reads the committed
view of `<pipeline>--<table>` (a `view` source over the same destination) and runs only that classification
over the same text (`from: input.<column>`), keyed by the input key and `<operation>_taxonomy_version`, into the table
`<operation>_v<N>`. The main table is never rewritten. A `since:` date is recorded as a comment: the enrich stage has
no row filter yet. The stub passes `runnel-enrich validate`; run it once with its own idempotency key.

## Token limits

Runnel Enrich bounds what it spends in tokens, input plus output, the unit the provider bills. Three limits apply, and
a call is checked against them in this order before it is made: the call, the stage, the installation. Before a call
Runnel Enrich reserves its worst case (the input it will send plus `max_output_tokens`), and after the call it settles the
reservation against what the call cost. A limit therefore stops the run before the call that would pass it.

| Limit | Where it is set | What it bounds |
| --- | --- | --- |
| Per call | `budget.max_input_tokens_per_item`, `budget.max_output_tokens_per_item` | One item's input and the output it may return. An item over it is skipped as `too_large`, and the skip names the key. |
| Per stage | `budget.max_tokens`, with an optional `period: day` or `month` (UTC) | Everything the stage spends. Without a `period` the total never restarts. `runnel-enrich validate` refuses a stage without `max_tokens` (`ENR-TOKEN-LIMIT-REQUIRED`). |
| Per installation | `RUNNEL_TOKEN_LIMIT`, `RUNNEL_TOKEN_LIMIT_PERIOD`, `RUNNEL_TOKEN_LEDGER` | Everything every Pipeline of the installation spends. Optional. |

The per-run caps (`max_tokens_per_run`) and every USD cap are gone, because one run is not a bound and a price list is
not a unit of account: the old keys are refused with a message that says where each one went. `enrich.<stage>.limits.max_calls_per_run`
and `enrich.<stage>.limits.max_items_per_run` stay, as `limits`, and stop the run as before.

**What a stop does.** When the stage or the installation total would be passed, the window publishes nothing, the input
cursor stays, results already paid for stay in the cache and are not paid again, and the run ends with exit code 0,
the status `limit_reached` and a `limit` object: `level` (`pipeline` or `global`), `key` (the key to change,
`enrich.<stage>.budget.max_tokens` or `RUNNEL_TOKEN_LIMIT`), `used`, `limit`, `needed`, `remaining`, `period`, `reached`,
`items_done` and `items_remaining`. The message says that nothing of the window is published yet, how many items
are done and cached, and how many remain. Raise the limit, or wait for the period to restart, and run again: a window
larger than one period's total completes over several periods and publishes once.

**The cache a stop leaves.** A paid answer is kept, create-only, at
`[<prefix>/]_runnel/control/enrich/shared/cache/<operation>/<result id>.json` in the destination; for a local
destination the same entries live in the checkpoint directory `.enrich-paid-<digest>` beside it. Nothing expires
them: only `runnel-enrich cache prune --delete` removes entries, and only the analysis-field entries that no pipeline
references any more and that are older than `--retention-days` (30); an entry of any other operation stays until
someone deletes it. A cached answer costs no tokens against any of the three limits when a later run reuses it:
its tokens were counted once, when it was paid. If an entry is lost between runs (deleted, or the store was
replaced), the next run pays that answer again, one call for each lost entry, and counts its tokens again against
the totals, because the spend record of the first payment stays.

**The installation total.** `RUNNEL_TOKEN_LIMIT` is the total, in tokens, of every Pipeline that shares the
ledger. `RUNNEL_TOKEN_LIMIT_PERIOD` (`day` or `month`, UTC) restarts it; without it the total never restarts.
`RUNNEL_TOKEN_LEDGER`, required with the limit, is an absolute directory or a `gs://<bucket>[/<prefix>]`
location, the same one for every Pipeline that shares the limit. Each `runnel-enrich run` process writes one record,
`enrich/shared/tokens/<period>/<entry>.json` in the ledger's control area, with the tokens it has reserved and the
tokens it has used; it writes the entry on standard error when it starts, as the `ledger_entry` field of the
`runnel_enrich_ledger_entry` line (see [Observability](observability.md#runnel-enrich-log-events)).

- Before a call the invocation adds the call's worst case to its reserved tokens and writes the record (a
  compare-and-swap on the record's generation), then reads every record of the period and sums used plus reserved.
  When the sum would pass the limit it takes the reservation back and the run stops. Because every invocation writes
  its reservation before it reads, two invocations that race see one another's, and neither goes on with a total
  that leaves the other out. After the call the reservation becomes the tokens the call used.
- **Overshoot bound.** Output never passes the reserved maximum, so the total can pass the limit only by the estimation
  error of the input: for each call in flight at the same moment, the amount by which its real input exceeds the
  estimate. A batch job holds its upper bound
  (the input it will send plus `max_output_tokens` for each call, the estimate that `plan` prints) in the ledger before
  it is sent, and settles the hold when its results are collected or when it fails. The hold is an entry of its own,
  `job-<job id>`, written before the total is read, so two jobs submitted at the same moment see one another's holds and
  together cannot pass the limit: the later one stops with `ENR-TOKEN-LIMIT-REACHED` and nothing is sent. When
  the results are collected the hold becomes the tokens the job used; a job that fails gives its hold back. A job
  holds against the installation total only: the stage total (`budget.max_tokens`) is still checked against the stage's
  spend records when the job is submitted, with no hold. A hold that a dead invocation left is released with
  `runnel-enrich ledger release --entry job-<job id>`. `runnel-enrich status` lists the holds.
- **A crash** leaves the reservation of the dead invocation counted at its estimate: the ledger over-counts a crashed
  call and never loses it. `runnel-enrich ledger release --entry ID` sets the reserved tokens of that invocation to zero
  in every period; the tokens it used stay counted.
- **An unreachable ledger** (it cannot be opened, read or written) lets no call through: the run stops with
  `ENR-TOKEN-LEDGER-UNREACHABLE` and exit code 3, and the window publishes nothing. `RUNNEL_TOKEN_LIMIT` without
  `RUNNEL_TOKEN_LEDGER`, and a value that cannot be read, stop the run before it starts (exit code 2).
- A period is the UTC day or month in which the run started. One run that runs across midnight
  keeps writing to the record of the period in which it started.

**Reading the state.** `runnel-enrich status --pipeline FILE [--stage ID] [--json]` prints, for one stage, the limits and the
tokens used in the period at the stage and installation levels, the batch state (open jobs, the last poll and submit,
the failed calls), each batch job (id, table, model, phase, attempt, calls, the estimate it held and the ledger entry that
holds it) and every record of the installation ledger for the period, told apart as `batch_job` or `run`. It
reads and writes nothing, calls no model, and an unreachable store or ledger is a refusal (`ENR-SPEND-STORE-FAILED`,
`ENR-TOKEN-LEDGER-UNREACHABLE`, exit code 2). The MCP tool `enrich_status` runs the same command.

**Taxonomy commands.** `runnel-enrich taxonomy propose` counts against all three limits like a run: before each model call
it measures the input, reserves the call's worst case, and refuses the call with `ENR-TOKEN-LIMIT-REACHED` (or
`ENR-TOKEN-LEDGER-UNREACHABLE`) when a limit would be passed; nothing is written then. What it pays joins the stage's
spend records, so the next run counts it. `runnel-enrich taxonomy drift` drafts the next version from the recorded run stats and
calls no model, so it spends no tokens and no limit stops it.

**The stage total.** A stage sets its total at `enrich.<stage>.budget.max_tokens` in the Pipeline document. A refusal
names it at the pointer `/enrich/<stage>/budget/max_tokens`, and `run`, `plan`, `describe` and `status` print the same
key, with the stage's id in place of `<stage>`. The spend records and the ledger records are keyed by the stage id.

## Run stats, the spend records and the drift check

After a run's output commit, `runnel-enrich run` writes one stats object for each operation of each output table, create-only,
to `[<prefix>/]_runnel/control/enrich/<pipeline>/stats/dt=<day>/<table>/<operation>/<run_id>.json` in the destination (`<day>`
is the UTC date of the run's start). These records describe committed rows and feed the drift check.

Each object holds what the operation paid in that run, not what cached results once cost: `provider_calls`,
`cache_hits`, `input_tokens`, `output_tokens` and `cost_usd`, and the number of rows that got a result. A
classification adds `classification`: the `taxonomy_version` (`name@version`) the rows were classified against, how many
rows got a label, the rows per label (a multi-label row counts once for each label), the rows labelled `other`, the
most frequent `other_suggestion` texts with their counts (at most 100; the item texts and the audio are never kept) and
`other_suggestions_digest`, the SHA-256 over every suggestion and its count.

**Spend records.** The token totals of [Token limits](#token-limits) read the pipeline's spend records.
The day is the UTC date the online invocation started or the batch job was submitted. Local online runs
write usage in the same durable checkpoints as the answers. GCS online runs update the invocation's record
after each billed answer under `[<prefix>/]_runnel/control/enrich/<pipeline>/spend/dt=<day>/`.
Batch collection writes a create-only record per job in that control namespace. Both include billed usage from discarded answers when the
provider reports it. A total includes the period's recorded spend and the invocation's reservations or outstanding
batch estimates. Independently leased backfills can share the same snapshot of the period's spend.
A spend-store error stops the run with `ENR-SPEND-STORE-FAILED`.

**Drift.** `drift` in the classification (`other_threshold`, `window_days`, `min_items`) says when the labels no longer
cover the items. The check adds the stats of the classification's active taxonomy version (the approved file's
`name@version`) over the last `window_days` days, today included; stats of another version, table or operation are
left out. It acts only when at least `min_items` items were classified and the share labelled `other` is greater than
`other_threshold`; below `min_items`, or at or under the threshold, it does nothing and says so.

When it acts, it writes `v<N+1>.draft.yaml` beside the other drafts of the pipeline (the same create-only name
`propose` uses), with `status: draft`, `parent_version: <N>` and `proposed: {reason: drift, other_rate,
sample_digest, cost_usd: 0, at}`. The draft is seeded with the current labels, then a label for each distinct `other`
suggestion, the most frequent first, until `propose.max_labels` (default 20) labels are held; a suggestion whose
identifier is already a label is skipped. No model call is made, so a drift draft is free. It is never approved or
activated: the approved file in the configuration repository stays version `<N>`, and the next run still writes
`<operation>_taxonomy_version` as `name@N`. A person edits the draft and runs `runnel-enrich taxonomy approve`. A second check
finds the draft and does nothing.

When the Pipeline's `output` has an `events` block (a GCS destination, in a build with the `events` feature), a draft that
this call wrote is announced with one `taxonomy.proposed` CloudEvent through the same topic, `source` and publisher as
the rows' events. The data is `event_type`, `pipeline`, `table`, `operation`, `taxonomy`, `version`,
`parent_version`, `reason`, `other_rate`, `items`, `window_days`, `draft` (the object's name under the hidden area)
and `proposed_at`; the identity `ce-id` derives from the type, the pipeline, the taxonomy and the version, so a
repeat carries the same one. The event carries no text of any item. A check that finds the draft already there sends
nothing, so an event that failed is not resent: the command exits `3` with `event: failed` so that an operator sees it,
and the draft stays.

`runnel-enrich run` makes the check itself after a commit, for each classification that sets `drift:`, and only reports a
failure on stderr (`runnel_enrich_warning`). `runnel-enrich taxonomy drift` is the same check by hand:

```sh
runnel-enrich taxonomy drift --pipeline enrich/pipelines/herbarium-memos-enriched.yaml --json
```

Flags override the block (`--threshold` 0 to 1, `--min-items`, `--window-days`, `--max-labels`), and without a block
the defaults are 0.15, 200 items and 7 days. The command needs an approved taxonomy file (`ENR-TAXONOMY-NOT-APPROVED-YET`
otherwise). Exit codes: `0` checked (a draft was written, one was there, or there was nothing to do), `2` refused before
reading the store, `3` the store failed or the event could not be sent. The JSON result has `status`
(`below_min_items`, `within_threshold`, `proposed` or `exists`), `event` (`not_due`, `not_configured`, `sent` or
`failed`), `version`, `next_version`, `window`, `threshold`, `min_items`, `runs`, `classified`, `other`, `other_rate`
and `store_object`.

## Skip list

To avoid reprocessing transcripts already analyzed by an earlier enrichment run, configure `skip` in the stage:

- **Exact key to use:** the recording column of the input stream, `input_key: id` for the raw survey_memos stream (`raw/herbarium/survey_memos/`, columns `id` and `surveyId`), matched against the list's `list_key: memo_id`. Never the survey column: `surveyId` is not the recording. For the Herbarium pipelines `herbarium_growth_cause` and `herbarium_pollination_check`, the `unit_id` of an exported analysis is the Herbarium `memo_uid`, and a single survey can have multiple survey_memos.
- **List schema:** the exported Parquet file (`analyzed_memos.parquet`) has columns `pipeline` (string), `unit_id` (string), `survey_date` (date), `survey_id` (string), and `memo_id` (string).
- **Source type that reads the list file:**
  - **GCS Parquet prefix (`files` source):** declare the skip list as a stream in a [`files`](../reference/sources/files.md) source (`kind: files`, `format: parquet`, `path: gs://<bucket>/<prefix>/`), select that stream with `sync_mode: full_refresh` in the pipeline's `streams:` list, and reference it with `skip.stream`. (A `view` source also works if another Runnel pipeline already committed the list.) In the production layout (one bucket, empty prefix) the list sits under `raw/skip_lists/analyzed_survey_memos/`, for example `gs://<bucket>/raw/skip_lists/analyzed_survey_memos/part-00000000.parquet`, and the `files` source reads the plain Parquet object: upload the file only, with no Runnel commit and no `_runnel/` record. See `enrich/examples/herbarium-memos/manifests/survey-memos-files/manifest.yaml` and `enrich/examples/herbarium-memos/pipelines/herbarium-memos-memo-skip.yaml`.
  - **Local CSV or Parquet file:** set `skip.path` relative to the pipeline document (no separate source stream required).

```yaml
# With a `files` source (GCS Parquet prefix):
streams:
  - name: survey_memos
    sync_mode: incremental
  - name: memo_skip
    sync_mode: full_refresh
enrich:
  survey-memos-enrich:
    input: {stream: survey_memos}
    skip:
      stream: memo_skip
      input_key: id
      list_key: memo_id
    # model and outputs as above

# Or with a local file beside the pipeline document (input rows from a stream with raw names):
enrich:
  survey-memos-enrich:
    input: {stream: survey_memos}
    skip:
      path: analyzed_memos.parquet
      input_key: id
      list_key: memo_id
    # model and outputs as above
```

The list must contain valid, nonempty keys; invalid or missing lists stop the run with `RNL-ENRICH-SKIP-INVALID`. Runnel Enrich reloads the list on every run and plan, removes matching input rows before online or batch calls, and reports them under `skipped_reasons.skip_list`. Plan uses local estimates and never calls the model.
