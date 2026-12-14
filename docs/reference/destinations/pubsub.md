# Google Cloud Pub/Sub destination

## At a glance

| Fact | pubsub |
|---|---|
| Evidence | Stand-ins only. Not run against the live service. |
| Stability | Experimental |
| Cargo feature | `pubsub` |
| Full refresh write modes | `append` |
| Incremental write modes | `append` (needs a `control` location) |
| Deduplication | No. A subscriber deduplicates on the `_runnel_raw_id` attribute, which is the same for a record in every attempt of one run. |
| Formats | none |
| How a commit becomes visible | Request. Each batch of `batch_size` records is one `topics:publish` request, and batches are separate requests. Without a `control` location there is no commit pointer or cursor. |
| Schema drift | No. The destination keeps no typed columns to change. |
| `runnel repair` | No. `runnel repair` is refused with `RNL-REPAIR-DESTINATION-UNSUPPORTED`. |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status` and `state reset`: only with a `control` location. `gc`: no. `repartition`: no. |
| Required settings | `project`, `topic` |
| Against a live service | Tested against a loopback server. Not run against the live service. |


> [!NOTE]
> **Experimental.** The Google Cloud Pub/Sub destination is experimental in this release candidate: implemented and tested against stand-ins, not yet proven against the live service in this project's tests; behaviour and settings may change before 0.1.0.
>
> This destination was written against the published Pub/Sub REST reference. Its tests use a recording transport, and it has not been run against the live service.

The `pubsub` destination (`runnel-pubsub`, Cargo feature `pubsub`) publishes each extracted record as one message to one topic. The message data is the lossless JSON text of the record. The message attributes carry the control values of the [output contract](../output-contract.md) (`_runnel_raw_id`, `_runnel_extracted_at`, `_runnel_loaded_at`, `_runnel_generation_id`, `_runnel_metadata_json`) and the stream in `runnel_stream`.

## Configuration

| Field | Required | Description |
| --- | --- | --- |
| `project` | Yes | The project that owns the topic. |
| `topic` | Yes | The topic name. |
| `api_root` | No | Another root for the Pub/Sub REST API (HTTPS, or loopback for tests). |
| `access_token_secret` | No | A secret reference to an OAuth bearer token. Without it, Application Default Credentials are used. |
| `batch_size` | No | The largest number of messages in one `topics:publish` request (default 100, at most 1000). |
| `ordering_key_field` | No | A record field whose value becomes the message's ordering key. |
| `control` | For an incremental stream | The [control location](#incremental-streams-and-the-control-location): the store that keeps the commit pointer, the cursor and the receipts. A block with `type` (`gcs`, `s3`, `azure_blob` or `local`), the namespace of that type (`bucket`, `container` or `path`), an optional `prefix`, and the settings that type needs to open its store (`region`, `endpoint`, `account`, `auth`, `client_id`, `allow_insecure_loopback`). |
| `control_secret` | No | A secret reference for the control location, for a type whose store needs a credential. |
| `write_mode` | No | Only `append`. |

## Sync modes

`full_refresh` runs as it always did: with no `control` setting, every successful run publishes every record the source returned and keeps nothing else.

`incremental` is accepted when the document declares a `control` location. A topic cannot hold a committed cursor and offers no conditional write that could fence one, so the cursor is kept elsewhere (the next section). Without `control`, `runnel validate` refuses an `incremental` selection with `RNL-SYNC-DESTINATION-INCOMPATIBLE`, and the message names the `/control` setting that is missing. The write mode of an incremental selection is `append`.

## Incremental streams and the control location

The control location is an object store or a directory of another destination type: `gcs`, `s3`, `azure_blob` or `local`, the types whose store has a conditional write. It holds what a run needs to read from where the last one stopped and to keep two runs of one pipeline apart:

- the commit pointer, which carries the committed cursor of every incremental stream;
- the run lease, which only one run of the pipeline holds at a time and which a competing run finds held (the run ends with `pipeline_active`);
- one receipt for each attempt of a run, named for this destination, which tells a later reader what the run published.

```yaml
api_version: runnel/v1
kind: pipeline
id: orders-events
source:
  manifest: orders-api
destination:
  manifest: pubsub
  config:
    project: acme-gcp
    topic: raw-events
    control:
      type: gcs
      bucket: acme-runnel-control
      prefix: pubsub/raw-events
streams:
  - name: orders
    sync_mode: incremental
output:
  write_mode: append
```

The publication has the time the lease leaves, and no more: before each batch the run checks its cancellation and the time left, publishes no further batch once the run is cancelled or that time is spent, and cuts the timeout of each request to the time left. A spent budget ends the run with `destination_write_failed`, and a cancel ends it as cancelled. The batches already published stay in the topic and the cursor stays where it was, so a retry publishes them again.

The messages a run holds until it publishes them count against the run's memory budget: the run reserves twice the response bytes it may read (`limits.max_total_bytes`, 64 MiB by default) for them, and at most half the run budget, the same share the file writers take. That is an estimate and not a measurement of process memory. A run whose budget cannot hold the reservation and the share kept free for the reader stops before it reads anything; raise `--memory-limit-bytes` or lower `limits.max_total_bytes`.

The topic is written first and the pointer second. The pointer carries the cursor and the receipt in one conditional write, so a cursor never moves without the receipt, and the cursor never moves for a run that did not finish its batches. The cost of that order is the one a message bus always has, and it is spelled out in the next section: the control location does not make a message reach the topic only once.

A run that finds a cursor reads the source from it. A run with no new records moves no cursor. A cursor written for another cursor field or kind is refused with `cursor_identity_mismatch`, because reading with it would skip or repeat a range.

## Publication is at-least-once

A run is not one atomic publication. The records of a stream are sent in batches of `batch_size` messages, one `topics:publish` request for each batch, and a topic has no way to take a batch back.

- A batch counts as published only when the service answers with one message ID for each message of the batch. Any other answer fails the run.
- When a batch fails, the batches before it stay published. A retry of the run starts again at the first batch and publishes those messages a second time.
- When the answer to a batch is lost, the batch may have been published although the run failed.
- The service itself delivers a message to a subscriber at least once by default, so a subscriber can also receive one published message more than once.

- With a `control` location, the pointer is written after the last batch. When that write fails, the batches stay published and the cursor stays where it was, so the retry reads the same range and publishes the same messages a second time. A retry of that run (the same run identifier) derives the same record IDs, so `_runnel_raw_id` tells a subscriber the repeat.
- With a `control` location, a run that ends failed (the service refused a batch, or an answer was lost) is final: the cursor stays, and the next run is a new run. It reads the same range and publishes it under new record IDs, because the record ID is scoped to the run. A subscriber must then tell a repeat by a key from the record itself.

A subscriber must therefore tolerate repeated messages. The control location bounds the repeat to the run that did not finish; it does not remove it.

## Control column values

The destination keeps no state of a stream, so the control values come from the run, and every message carries all five attributes: `_runnel_generation_id` is never left out. The generation is the start instant of the run in Unix milliseconds (high bits) joined to 20 bits of a digest of the pipeline and run identifiers (low bits), the same for every message of a run and greater in a later run on a clock that does not step back. `_runnel_extracted_at` is the reading of the run's clock when the run starts. `_runnel_loaded_at` is the reading when the load begins, after the destination is configured and before the first record is encoded, and never earlier than `_runnel_extracted_at`. A retry of a run publishes the same record IDs, and a new generation and load timestamp, so a subscriber must drop repeats by `_runnel_raw_id` and not by generation. Timestamps in attributes have millisecond precision. The rule is in the [output contract](../output-contract.md#destinations-without-a-commit-pointer).

## Schema drift

Pub/Sub sends the record as JSON text and has no typed columns, so it declares no `schema_drift` values, and `runnel validate` refuses a policy key. See [Schema drift](../schema-drift.md#destinations-that-cannot).


## Message identity for deduplication

The attribute `_runnel_raw_id` is the record ID of the message. It is a UUID derived from the pipeline, the run, the stream and the position of the record in the stream. The attempt and the clocks are not part of it, so a retry of the same run that reads the same records in the same order publishes the same IDs, and a subscriber can drop a message whose `_runnel_raw_id` it has already processed.

The record ID is scoped to the run. Another run of the same pipeline publishes the same source records under new IDs, because a full refresh is a new copy of the data. To recognise a record across runs, use a key from the record itself. The message ID that the service assigns is new for every publish request and does not identify a record.
