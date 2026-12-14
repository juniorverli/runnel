# Conditional requests for a stream that polls

Status: written, not compiled, not run. Sections 1 to 4 are the design as it was written; section 5
says what was written and where it differs. The line numbers of sections 2 to 4 cite files at the
head of the branch that wrote the design and have moved.

Reader: someone who has the compiler and wants to build it.

## 1. What is wanted

A stream of a snapshot feed is pulled every 15 to 30 seconds, and most pulls find the snapshot the
publisher has not replaced. Today such a pull downloads and decodes the whole body, and the record
filter of the manifest drops what it already committed. A server that supports validators answers
`304 Not Modified` to a request that carries the validators of the last response, with no body.

The stream should be able to ask for this:

- the manifest declares it on a stream (proposed: `conditional_get: true`, a Runnel key of the
  `SimpleRetriever`, next to `pagination_reset`);
- the first request of a read sends `If-None-Match` with the last `ETag` and `If-Modified-Since`
  with the last `Last-Modified`, whichever the last response carried;
- a `304` ends the read of the stream with zero records, writes nothing and succeeds; the run is
  idle on an object destination, and `runnel run --json` shows it, for example as
  `not_modified: ["<stream>"]`;
- a `200` stores the validators of its response with the cursor, in the same commit, so they never
  run ahead of the data they describe.

## 2. Why the validators cannot ride on what exists

The validators must persist from one run to the next, and the only durable per-stream state is the
cursor checkpoint, `CursorCheckpoint` (`runnel/core/src/commit/pointer.rs:163`).

- Its `value` is checked by kind: an incrementing cursor holds a number or a string of digits
  (`incrementing_value_is_valid`, `commit/cursor_state.rs:118`), a datetime cursor a date. A
  validator does not fit any of them.
- A sync-token cursor stores an opaque token that is sent back on the next pass, which is the shape
  of an `ETag`. `sync_token::validate_stream` (`execution/sync_token.rs:29`) refuses what a
  conditional stream needs: an `IGNORE` rule (the `304`) and a decoder that does not select
  records from JSON (the protobuf decoder). It also replaces the record cursor the feed's
  filter uses.
- A file beside the process, or a sidecar object, would work on one machine and break on a stateless
  one, and a sidecar written before the commit could run ahead of the data.

So the validators need a field of their own in the checkpoint, written by the commit that publishes
the records.

## 3. Where it touches

Persisted format, the same way `boundary_records` was added (`#[serde(default,
skip_serializing_if = ...)]`, so old checkpoints read and a checkpoint without validators is
written as before, and the golden digests do not move):

- `CursorCheckpoint.http_validators: Option<HttpValidators>` with `etag` and `last_modified`,
  each bounded (a header value is at most a few hundred bytes). `commit/cursor_state.rs` checks the
  bounds and counts them in `MAX_CURSOR_STATE_BYTES`.
- Every struct literal of `CursorCheckpoint` takes `http_validators: None`. There are 32 of them
  (`grep -rn "boundary_records:"`), in `runnel/core`, `runnel/cli`, `common/formats`,
  `adapters/duckdb`, `adapters/local` and `providers/gcp/bigquery`, most of them tests.

From the run to the checkpoint:

- `ExecutionOutcome` (`execution/runner.rs:55`) gets `http_validators: BTreeMap<usize,
  HttpValidators>`, filled when a first request of a conditional stream gets a `200`.
- `ExecutionPlan::selected_cursor_checkpoints` (`execution/plan.rs:1034`) puts the stream's entry in
  the checkpoint it builds. A read that observes no cursor keeps the prior checkpoint
  (`execute_commit.rs:827`), which keeps its validators; so does a `304`.

From the checkpoint to the run:

- `LeaseSupervisor::take_cursor_boundary` (`execution/ports.rs:806`) is how the saved boundary of a
  stream reaches the runner. A sibling method `take_http_validators(index)` with a default that
  returns `None` does the same for validators, so the supervisor of the ClickHouse adapter
  (`adapters/clickhouse/src/run.rs:84`) needs no change and never sends a conditional request.
- `DestinationRunControl` (`execution/lease.rs:29`) gets the map, built where `cursor_boundary` is
  (`execute_commit.rs:321`, `execute_publish.rs:424`), and the three other literals of the source
  take an empty one. Its nine literals in `tests/unit/execution/lease/tests.rs` take it too.
  `SharedLease` (`runner/shared_lease.rs`) forwards the new method.

In the read:

- The first request of the first window gets the two headers, after `Stream::request`
  (`execution/request.rs:549`) and before `send_stream_request_as`
  (`runner/stream.rs:168`). Not a request of a later page, and not a request of a stream with
  pagination, partitions or parents: the compile step refuses those with `conditional_get`.
- The `200` response's `etag` and `last-modified` headers (lower case in `HttpResponse.headers`)
  are the candidate.
- `mapped_response` (`execution/retry.rs:90`) maps `300..=399` to a failure, because Runnel does not
  follow redirects. A conditional stream adds the rule `{codes: [304], action: IGNORE}` when it
  compiles. The `IGNORE` branch (`runner/stream.rs:422`) returns `ResponseIgnored`, which
  `page_request_failed` (`runner/read_window/page_outcome.rs:55`) turns into `PageFlow::Ignored`:
  an empty window, as a manifest author can write today. What is new is counting a `304`
  there, in `ExecutionReport` (`runner/report.rs:38`, a field skipped when zero).

On the surface:

- The count reaches `runnel run --json` through the closure `print_run_result` already gives
  `result::print_run_result_with` (`runnel/cli/src/commands/run.rs:545`), as the quality results and
  the schema changes do. A run that is idle already reports `idle: true`; `not_modified` says why.
- The manifest key: the `SimpleRetriever` field list (`manifest/registry.rs:243`), the native
  lowering (`native_manifest.rs`), `schemas/runnel-manifest.schema.json`, and a case in
  `tests/manifest_schema_coverage.rs`.

## 4. Behaviour to settle with the compiler

- A server that sends a weak or a changing `ETag` for an unchanged body only costs a download.
- A server that answers `304` to a request whose validators it should not match would hide a new
  snapshot until the next change. The validators come from a response whose records were committed
  with them, so a `304` can only repeat what is committed.
- A `200` with new validators and no new record does not move the checkpoint; the next pull sends
  the old validators and the server answers `200` again, which costs a download and nothing else.
- Validators are bound to the request URL. The checkpoint's cursor identity
  (`CursorIdentity`) covers the manifest digest, which covers the URL template, but not the
  rendered URL of a config that changed; a changed config value should drop the validators. Compare
  them with the rendered URL's digest, stored with them.

## 5. What was written

Written in one pass with no compiler, so every statement below is what the code is meant to do, not
what a run showed. The test plan of the branch lists the commands and the doubts.

- **Persisted format.** `CursorCheckpoint.http_validators: Option<HttpValidators>` (`etag`,
  `last_modified`, `url_sha256`), absent in old records and omitted when `None`, so no existing
  digest moves. `commit/cursor_state.rs` bounds each validator at 512 printable ASCII bytes,
  requires at least one, refuses validators on any checkpoint that is not a scalar incrementing
  one, and counts them in `MAX_CURSOR_STATE_BYTES`. The 30 struct literals of `CursorCheckpoint`
  take `http_validators: None`.
- **Run to checkpoint.** The runner keeps the validators of a `200` in `ExecutionReport`
  (`http_validators`, never serialized), not in `ExecutionOutcome` as section 3 proposed: the
  report already crosses the worker boundary and `runner.rs` is at the size guard.
  `selected_cursor_checkpoints` reads them from `outcome.report`. A `200` without a validator, or
  with one the checkpoint refuses, stores none. A read that observes no cursor keeps the prior
  checkpoint, validators included.
- **Checkpoint to run.** `LeaseSupervisor::take_http_validators(index)` (default: none), implemented
  by `DestinationRunControl` and forwarded by `SharedLease`; the ClickHouse supervisor keeps the
  default. The commit builds the map from the prior checkpoints in the two places that build
  `cursor_boundary`. The validators are taken once, so only the first request of a run carries
  them, and only in `Mode::Extract` without a repair.
- **The URL digest** (section 4's last point) is `url_sha256` in the checkpoint, the SHA-256 of the
  request URL. The compiler therefore refuses a stream whose url or path reads a secret, and one
  whose authenticator puts its credential in the query. It does not check `params` for a secret.
- **The 304.** Not an `IGNORE` rule added at compile time, but a branch in
  `send_stream_request_as`: a `304` to a request that carried a validator of a `conditional_get`
  stream is treated as `IGNORE`, so `page_request_failed` ends the window as it does for any
  ignored response. A `304` to any other request stays the failure every redirect status is. The
  stream's name goes into `ExecutionReport.not_modified`.
- **The result.** `execution::take_not_modified()` (a thread-local, as the schema drift notes are)
  is read by `runnel run`, which adds `not_modified` to `--json` and prints one line per stream in
  text. A run that read nothing else is idle and reports `idle: true` as before.
- **The manifest.** `conditional_get: true` on a native stream (schema, lowering in
  `native_manifest/conditional_get.rs`, the retriever key in the field registry). The native
  lowering refuses what the compiler refuses, with the path of the stream; the compiler checks the
  same again for a manifest that reaches it another way. It needs an `incrementing_count` cursor,
  which the sketch of section 3 did not say: the checkpoint stores the validators beside that
  cursor's value, and a datetime cursor reads in windows.
- **The `gtfs-realtime` source** sets it on its three streams.

Not done: `conditional_get` on an Airbyte manifest imported through `airbyte-import` (the key is a
Runnel key, not in the pinned schema), a stream with pagination, partitions or windows, and a
destination that is not an object store has not been looked at. No publisher was asked whether it
sends validators and answers `304`.
