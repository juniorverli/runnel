# runnel-view source

## At a glance

| Fact | view |
|---|---|
| Status | Tested. |
| Cargo feature | `view` |
| Sync modes | `incremental` only. |
| Change capture | No. |
| What a stream is | One stream of the committed view of another pipeline in the same deployment (Avro or Parquet objects). |
| Required settings | `origin` with `pipeline_id` and `format`, plus the bucket and prefix of a Cloud Storage origin, or a local directory. Read by `runnel-transform run` only. |
| Against a real server | Tested in the tests of this repository; no live cloud store is involved. |


The `view` source family reads the committed output of another pipeline in the same
deployment. A run using it does not call an API or a database. It reads the origin's
`commit-pointer.json`, finds the stream view, and decodes only the objects its cursor has not
consumed yet. It is compiled in by the `view` feature, see [build features](../../operations/build-features.md).

## The view document

The document is saved as `manifests/<id>/manifest.yaml`, and the `source.manifest` of a Pipeline names `<id>`:

```yaml
api_version: runnel/v1
kind: runnel-view
origin:
  pipeline_id: herbarium-memos
  bucket: raw-bucket    # or: path: /var/lib/runnel/raw
  format: parquet
streams:
  - name: surveys
```

- `origin.pipeline_id` names the origin pipeline whose pointer is read. It must be a valid
  pipeline identifier.
- `origin.bucket` is the bucket of the origin's control store. The composition root opens the
  store for it; this family names no storage provider.
- `origin.prefix` is the origin pipeline's `output.prefix`, when it has one: its commit pointer lies under
  `<prefix>/_runnel/`, not under the bucket's `_runnel/`. Copy the value from the origin Pipeline's `output.prefix`.
  Without it, a prefixed origin has no pointer where the run looks, and the run is idle with no row (it does not
  fail). It goes with `bucket` only; a local origin's `path` is its whole store. The origin's `layout`,
  `raw_path` and the streams' `raw_name` do not matter here: the view reads the committed objects the pointer
  names, by the origin's own stream names (the manifest's, not the `raw_name` folders). See
  [pointing an origin at a deployed pipeline](../../operations/transform.md#pointing-runnel-transform-at-a-deployed-runnel-pipeline).
- `origin.path` is the other way to name the origin: the absolute directory of an origin that wrote to a `type: local`
  destination (see [Run locally](../../operations/run-locally.md)). Name exactly one of `bucket` and `path`; both, or
  neither, is `RNL-VIEW-ORIGIN-INVALID` at `/origin`. A path must be absolute, with no empty, `.` or `..` segment
  and no trailing slash. The directory must exist when the run starts: the run opens it to read and never creates it,
  so a mistyped path is an error and not an empty view.
- `origin.format` is `avro` or `parquet`, the format of the origin's objects. The object identity
  holds a digest, so the document states the format.
- `streams` lists the origin's stream names, between 1 and 256, without duplicates. Each stream is
  an object with a `name` field only.

Unknown fields are refused with `RNL-VIEW-FIELD-UNKNOWN`. Other refusals use the `RNL-VIEW-*` codes
in the [diagnostic reference](../diagnostics.md).

## Records

Records are the origin's rows, decoded with `runnel_formats::decode_committed_records`. They keep
the origin's control columns, including the raw-id column `_runnel_raw_id`.

The stream's key column is `_runnel_raw_id`, which every pipeline's object output carries. The origin's
committed schema is the authority: before the first row of a stream, the run checks that the committed schema
document describes an output with the `_runnel_*` control columns (inside the wrappers a destination adds around
it: the date-partitioned output's, and outside it the stream write mode that a pipeline whose stream
sets its own `write_mode` binds to every stream). An origin without them stops the run with
`RNL-EXECUTION-SOURCE-ORIGIN-MISMATCH`, nothing is emitted, and the cursor does not advance. Each object's row count must match the
count its pointer declares, or the run fails before the rows reach the sink.

## Budget

Each origin object is decoded under its own budget, so the run never holds more than one object's
rows at a time. The budget comes from the run:

- the bytes of one object are at most the pipeline's `limits.max_total_bytes`, and at most 64 MiB;
- the rows of one object are at most the pipeline's `limits.max_records`, and at most 1 000 000;
- the decoded memory is the run's memory share, and at most 512 MiB.

An object over its byte or row limit fails with `RNL-RUN-BUDGET` before it is read. The limits
are per object, not per run: a view cannot resume mid-run, so a total over the run would fail every
later run of a large increment the same way. Raise `max_records` or `max_total_bytes` in the
pipeline's limits when an origin object is larger than the default allows.

## Cursor

The cursor is a `sync_token` state. Its token is a JSON document with three values:

- the origin pointer generation the cursor was taken at;
- how many view objects, oldest first, it consumed;
- a SHA-256 over the identities (path, generation, digest) of those objects.

The cursor keeps a digest instead of the object list. The cursor state is capped at 16 KiB, and a
view that grows with every origin commit passes that cap within a day. The digest is fixed-size.

A read compares the digest with the first objects of the current view:

- **Pure append.** The consumed objects are still the first objects of the view. Only the objects
  after them are read.
- **Rewrite.** The origin compacted or replaced an object the cursor had consumed. The whole view is
  read again, and the run sets `rewritten` in the core reader. Records of the re-read objects
  repeat rows the destination already holds.

The cursor is committed with the run's rows. A run that fails before its commit leaves the previous
cursor, so the next run reads the same objects again and nothing it did not commit is lost.

## Destination requirement

A rewrite repeats rows, so the destination must deduplicate on the origin's raw-id column. The family
declares that column (`_runnel_raw_id`) as the primary key of each stream, and validation refuses a pipeline
whose stream does not write a deduplicating mode with that key, with
`RNL-SOURCE-DEDUPLICATION-REQUIRED` at `/write_mode`. Write each stream with `write_mode: append_deduped`,
the only mode an incremental stream takes here. An `append` destination is refused: it would
duplicate rows after the origin compacts.

## When a run refuses

A run that cannot read its source stops before it emits anything from the refused object. The run
fails with one of these codes, and the cursor does not advance.

- **`RNL-EXECUTION-SOURCE-OBJECT-INTEGRITY`**: an origin object does not match the reference its
  committed pointer records, or its bytes do not decode. Check the origin's committed objects
  against its pointer. If the origin republished the view, run the origin pipeline again, then
  run this stream. Nothing is lost: the cursor did not advance.
- **`RNL-EXECUTION-SOURCE-CURSOR-INVALID`**: the committed cursor of this stream is corrupt or names
  another schema version, so the run does not start from it and reads nothing. Reset the stream:

  ```sh
  runnel state reset --pipeline <pipeline-file> \
    --stream-key <stream-key> --confirm <stream-key>
  ```

  The next run reads the whole origin view again, from its first object. Rows the destination
  already holds come back, so the destination must deduplicate on the origin's raw-id column. Runnel does not
  reset a cursor on its own.

### A stored failure of a derived run

A derived run that fails or is cancelled commits nothing, so its view cursor stays where it was. Its
Pub/Sub push is acknowledged, and the cursor catches up on the next notification that reaches the
service: each run reads from the cursor it committed, so any later push delivers the rows this run
did not commit. The staleness is the time to the next raw commit, and in a quiet period it is
unbounded. A tick message on a fixed schedule sets the bound; see
[Cloud Run scheduling](../../operations/cloud-run-scheduling.md). The push subscription needs
a dead-letter topic, as the same document describes.
- **`RNL-RUN-BUDGET`**: an origin object is over the pipeline's `limits.max_records` or
  `limits.max_total_bytes`. Raise `limits.max_records` or `limits.max_total_bytes` so the object
  fits, then run again.

## Pub/Sub push trigger

`POST /pubsub` on `runnel serve` runs the one pipeline the service was configured with. The push
message body does not name a pipeline: `data`, `attributes` and `subscription` are checked for shape
and never read for behaviour, so an "unknown pipeline" in a body still runs the configured one.
The idempotency key is `pubsub-<messageId>`; see [Cloud Run scheduling](../../operations/cloud-run-scheduling.md).

A malformed envelope is answered `400` and is not acknowledged, on purpose, so a dead-letter policy
can catch it. A push subscription that receives such a message must have a dead-letter topic and a
maximum delivery attempts. Without them, a poison message is redelivered until the subscription's
message retention duration ends (7 days by default). Set both on the subscription; the service does
not change its answer to avoid redelivery.

## Transforming the view

A pipeline with this source may hold a `transform` stage (a map from stage id to stage, see
[Stages in the Pipeline](../../operations/transform.md#stages-in-the-pipeline)): one SQL file per output table, run over the
origin rows the cursor has not consumed, each output written to its own table. The input stream is then not
written, and the origin cursor advances after every output has committed. A stream with no new row in a run that has rows in another is an
empty relation, and a join sees only the unconsumed increment of each side, by design.

To transform Parquet that no Runnel pipeline committed, use a [files source](files.md) instead; it
has no origin commit to rely on, and [Runnel Transform](../../operations/transform.md#which-source-to-use) compares the two.

`runnel` does not run such a pipeline: it refuses the stage with `RNL-TRANSFORM-NOT-IN-RUNNEL`. The Runnel Transform tool
runs it, with `runnel-transform run`, after `runnel run` has committed the origin pipeline this source reads. See
[Runnel Transform](../../operations/transform.md) and [a transform stage](../../operations/transform.md#a-transform-stage).
