# Checkpoints for partitioned streams (2026-11-23)

## Status

`commit_granularity: window` supports date-partitioned append on GCS for one
selected incremental stream. An unpartitioned stream checkpoints each completed
datetime window. A child with per-partition datetime state checkpoints after
processing all the partitions of one stepped datetime window from its single
unpartitioned `ParentPartitions` parent with `incremental_dependency: true`.
The child's output parts, parent cursor and bounded `partition_retry` ledger are
published together.

Other partition router shapes and deduplicating output modes still use run-level
commits. Checkpoints are opt-in.

## Catch up and keep running

Use one pipeline per selected incremental stream with
`commit_granularity: window` and append output. Set the source's `start_date`
to the beginning of the history to read and leave `end_date` unset. Keep running
that pipeline on its normal schedule. Each run reads from its published
checkpoint through the live upper bound, including any delay configured on the
parent. A run that reaches its work limit after advancing a checkpoint returns
`windows_remaining: true`; the next run reads the unfinished window again. The
parent step and run limits need to allow at least one window to finish.

Config values read only by API budgets, paginator page sizes, and datetime end
bounds, steps and lookbacks can change without rebinding the scoped append
identity. The initial history scope and config also read by transformations,
record filters, request paths or authentication remain identity-bound. During an
upgrade, run once with the previous config if the existing scoped output included
those tuning values. This lets Runnel verify the old fingerprint and continue the
same view under the tuning-independent fingerprint.

For memos, set `partition_retry.accepted_reprobe: PT10S` on the stream
selection to re-probe an HTTP 202 once during the same run. The runner batches
pending partitions, waits for the specified minimum, and puts any still pending
in the existing bounded owed ledger.

## Why partitioned streams were excluded

Five gates refused a partitioned checkpoint. Four were implementation gaps, and
one was the runner's rule for child and router streams.

1. `ExecutionPlan::can_checkpoint` (`runnel/core/src/execution/execute_commit.rs`)
   returned false for any stream with `date_partitioning`. `load.rs` then refused
   the pipeline.
2. `load/object_destination.rs::validate_partition_plan` refused
   `commit_granularity: window` next to a date policy with a dedicated
   diagnostic.
3. `common/formats/src/lib.rs::with_checkpoints` refused a partitioned Avro or
   Parquet sink (`has_partitioning()`).
4. `common/formats/src/pages.rs::take_objects` staged only the unpartitioned open
   part of the stream. The open parts of every date would have stayed buffered,
   so a checkpoint would have published an incomplete window.
5. `runner/stream.rs::checkpoints` requires `stream.partition.is_none()` and an
   empty partition map. A child stream has a parent router, and a router-partitioned
   stream has a non-empty partition map, so both fail this gate. The runner itself
   does not know about dates: date partitioning lives in the sink.

`docs/architecture/date-partitioning.md` also listed checkpoint publication as
excluded. That sentence is updated with this change.

## Invariants the change keeps

- **Atomic data and cursor.** `commit::commit_checkpoint` publishes the staged
  objects and the cursor in one compare-and-swap of the commit pointer. The
  objects are appended to the stream's view. Date partitioning changes only the
  object paths, not the protocol.
- **Lease, owner and fence.** A checkpoint is fenced by the pointer read after
  verification (owner, fence, run and attempt must match, and the lease must not
  have expired). It keeps `active_run`; only the final commit clears it. None of
  this depends on the output layout.
- **Crash idempotence.** A checkpoint whose write lands and whose acknowledgement
  is lost is recognised by its bytes (`commit_checkpoint` reads the pointer back).
  A checkpoint whose write does not land leaves its objects unreferenced; they are
  removed by maintenance (`commit/gc.rs`), and the next run starts at the committed
  cursor.
- **Part names.** Staged names are `staging/<pipeline>/<run>/<attempt>/<stream>/[partition_date=D/]part-NNNNN.<ext>`.
  The part counter is kept per stream and date (`FormatSink::flush` replaces a part
  with `next_part`), so a date's parts within one attempt never reuse a name, even
  across checkpoints. The attempt ID is part of the path, so a replay in a new
  attempt never reuses a name either.
- **Cursor identity.** `validation::stream_cursor_identity` is computed from the
  source, the stream descriptor, the pipeline and the manifest version. This
  change adds no input to it. A plain stream checkpoints a datetime cursor. A
  child checkpoints its existing partition-state map with the parent's datetime
  cursor and any owed partitions. (Since 0.1.6 the digest is built
  from the meaning of the stored cursor, which includes the partition scheme; see
  `docs/reference/schema-drift.md#cursor-identity`.)
- **Raw folders and record metadata.** `claim_raw_folders` runs before any effect,
  and the record-metadata allocation (`extracted_at`) is reserved before source
  I/O. Both are unchanged. A replay reuses the durable ingestion clock, as today.

## What the flat parts and Iceberg readers see

`layout: flat_parts` publishes the committed view after every successful
checkpoint CAS. It copies each window's committed parts into
`raw/<raw_path>/<raw_name>/[dt=YYYY-MM-DD/]part-NNNNNNNN.parquet` (below the
configured destination prefix), so readers see the parts while extraction is
still active. A failed later window leaves the earlier windows' published files
in place. Each attempt uses the same publication state and create-only copy
operations as the final publication, preserving the part numbers within each
folder.

Checkpoint publication is best-effort and bounded by the active run's remaining
work and lease. A failed copy leaves the checkpoint committed. The next checkpoint,
the publication after a successful or idle run, or a maintenance pass can finish
pending copies under the same names. Iceberg publication still runs after a
successful run.

## Request window subdivision

When a source subdivides a scheduled window, Runnel waits for every subdivision to finish
before checkpointing the original window. If a split would replay rows already staged for a
plain append checkpoint, the run fails before publishing that window. Completed earlier
windows remain durable. A keyed deduplicating sink can reconcile a replay within its transaction.

## Replay and the boundary window

After a crash the next run starts at the last committed cursor. In `append` mode
the extraction re-reads the cursor's boundary window, so a record at that boundary can
appear twice. That is the existing unpartitioned behaviour, and the partitioned
tests expect the same rows as the unpartitioned ones.

## Tests

`runnel/cli/tests/unit/commands/run/checkpoint_partitions.rs`, with a pointer-CAS
fault injection in `runnel/cli/tests/unit/tests.rs` (`CasFault`, `Store::faulted_write`):

- `a_partitioned_backfill_checkpoints_each_window_and_resumes_after_a_failed_window`
  (Avro and Parquet): window 3 fails; windows 1 and 2 are committed with the
  partition folders of their rows; the next run resumes at the committed cursor;
  the rows equal those of the same backfill without partitions at every step.
- `a_checkpoint_whose_acknowledgement_is_lost_publishes_its_window_once`: the
  checkpoint of day 3 lands but reports failure; the run succeeds and every row is
  committed once.
- `a_checkpoint_that_does_not_land_leaves_its_window_for_the_next_run` (Avro and
  Parquet): the write of day 3's checkpoint is refused twice, so the run ends with
  `commit_failed`; nothing of day 3 is committed; the next run reads day 3 again.
- `a_partitioned_run_without_checkpoints_commits_only_at_its_end`: with the default
  `run` granularity a failed window commits nothing, as before.
- `a_stream_partitioned_by_routers_still_refuses_checkpoints`: a stream with a
  list partition router keeps refusing the setting.

`common/runtime/tests/flat_parts_run.rs` observes the raw Parquet parts before the
next window's request, and checks that the first two parts survive the third
window's failure and retain their names and generations on catch-up.

## What remains

Other router-partitioned streams would need to checkpoint the whole partition map
with only the completed partition advanced.

## Why opt-in

A checkpointed run writes one object per date per window instead of one per date
per run, so object counts grow with the number of windows. The default would also
change the commit cadence of every existing GCS, BigQuery and DuckDB pipeline.
The setting is therefore opt-in per pipeline, and the operator chooses it for
backfills and for long windowed runs.
