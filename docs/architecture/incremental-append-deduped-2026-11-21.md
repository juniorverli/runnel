# Incremental append_deduped by key (2026-11-21)

## Problem

An `append_deduped` stream rewrites its whole view on every run that has new raw. The sink reads every
committed object, merges the run's rows with them, and stages every winner again as new objects. The
pointer then replaces the stream view with those objects, and the Iceberg publication lists every live
file as one `overwrite` snapshot. Measured on dev: a run that added three keys to 1,711 keys produced an
`overwrite` snapshot whose `added-records` was the whole table.

The rule is to merge by key. New keys become new files. A key whose content changed replaces only the
object that held it. An unchanged key writes nothing. A run with only new keys publishes an Iceberg
`append` snapshot that lists only the new files. A run with no change publishes nothing.

## How it works today (code read on 2026-11-21)

| Step | Where | Behavior |
| --- | --- | --- |
| Preflight | `runnel/core/src/execution/execute_commit.rs` `preflight_selected_streams` | An `append_deduped` incremental stream reads the stream view refs (`resolve_stream_view_for_read`) unless `compact_every_runs > 1` decides to append a delta. |
| Read | `execute_commit.rs` `execute_and_commit`, dedup block (about lines 545-700) | Every committed object is read under the dedup byte cap and handed to `finish_deduplicated_supervised_with_metrics` as `committed_objects: BTreeMap<usize, Vec<Vec<u8>>>`. The bytes carry no object identity. |
| Merge | `common/formats/src/dedup_sink.rs` `finish`, `common/formats/src/dedup.rs` `merge_output_records_with_progress` | All committed rows and the run's rows are ranked with `WinnerRank` (cursor, then current run, then position). Winners go to one `ConfiguredRecordSink` writer, which stages every winner as new objects. |
| Output | `execute_commit.rs` `stream_objects` | `prepared.objects` = carried objects + the staged objects whose path names this run and attempt. |
| Pointer | `runnel/core/src/commit/publish.rs` `prepare_incremental` | For `AppendDeduped`, the new view is `prepared.objects` (the whole stream view). The old view is dropped. Segments are dropped too (`view.rs`, `view_segments.rs`). |
| Validation | `publish.rs` `validate_prepared`, `validation.rs` `output_is_scoped_to` | Every object must sit under this run and attempt, or under a carried attempt of a live continuation. A committed object from an earlier run fails this check. |
| Iceberg | `common/runtime/src/iceberg_publication.rs` `publish_stream` | Lists every view object as `files` and passes `operation = "overwrite"` for `AppendDeduped`. |
| Iceberg snapshot | `destinations/iceberg/src/publish.rs` `plan_base` | `overwrite` lists every file in one manifest and carries nothing. `append` carries the current manifests only when the current snapshot's view digest is a prefix of the new view. |
| Iceberg manifests | `common/formats/src/iceberg.rs` | The writer emits only `ADDED` entries. The list decoder refuses `deleted_files_count != 0`, so a manifest list with deleted files is not read. |

Two facts decide the design. A pointer view is an ordered list of object refs, and an Iceberg snapshot is
the set of files its manifests list. Both must change together when a key's object is replaced.

## Chosen design

### 1. Touched objects, kept by reference (dedup)

For a non-partitioned `append_deduped` stream with `compact_every_runs: 1`, the merge tags each committed
row with the index of the committed object it came from. A key is *changed* when the run's row wins its
rank and its value differs from the committed row (`serde_json::Value` equality). Then:

- A committed object holding a changed key is *touched*. Its rows are written again, as new objects, with
  the winners substituted. Its other rows are copied unchanged.
- A committed object with no changed key is *kept*. Its ref is reused unchanged.
- A key with no committed row is *new*. Its winner is written into new objects.
- If nothing is touched and nothing is new, the run is idle: no objects, no pointer write.

The merge output is the same set of winners as the current full rewrite. Only the object boundaries and
the physical position of rows differ. The view order becomes: kept refs in their old order, then the new
objects in staged order.

Partitioned streams (`date_partitioning`) and delta views (`compact_every_runs > 1`) keep the current
whole-view replacement. Their touched-object rules need a separate contract (per-date routing, duplicate
keys across deltas) and are out of this change.

Spill mode (`ConfiguredRecordSink::with_dedup_spill`) keeps the whole-view rewrite in this change. Its
merge streams winners in key order and does not carry object identity yet.

### 2. Pointer: the view is the full ordered list (commit protocol)

`PreparedStream.objects` stays the complete new view: kept refs, then new objects. The pointer
replacement is unchanged: the view becomes `prepared.objects`. Two things change:

- Validation accepts a kept ref only when it is exactly an element of the stream view in the pointer that
  the commit compares against (same path, generation, digest and size). A kept ref that is not in the
  current view fails with `InvalidPreparedOutput`. The check runs inside the pointer CAS retry loop, so a
  view that moved refuses the commit rather than publishing a mix.
- History records only the objects this run staged, not the kept refs. GC already treats every view ref
  as referenced, so a kept object is never garbage.

### 3. Iceberg: diff snapshot with manifest carry (publication)

For the same streams, the publication diffs the table's current `main` snapshot against the pointer view:

- Base files come from the current snapshot's manifests, read in list order. The base digest is checked
  against the summary's `runnel.view-sha256`. A mismatch, or any unreadable manifest, falls back to the
  full listing with its existing relist reason.
- `removed` = base files not in the view. `added` = view files not in the base, in view order.
- No removed file: `append` with the existing prefix logic (carried manifests by reference, one new
  manifest of `added`).
- Some removed: `overwrite`. A manifest with no removed file is carried by reference. A manifest with
  removed files is rewritten with its surviving entries as `EXISTING`, keeping each entry's original
  snapshot ID and sequence number. A manifest whose files are all removed is dropped. The new `added`
  files go into one new `ADDED` manifest.
- The summary adds `deleted-data-files` and `deleted-records`. The totals come from the carried entries
  after the rewrite.

No `DELETED` entry is written. A removed file is absent from every manifest the new list names, which
is the live set. Keeping `deleted_files_count` at zero leaves the list decoder's guard in place.

A catch-up run diffs from whatever `main` is, not from the previous run. A publication that failed after
a commit is therefore repaired by the next run. The snapshot ID is still the pointer generation, so a
repeated publication of the same generation stays `AlreadyPublished`.

### 4. Invariants kept

- Pointer CAS: the new view is written only through the existing compare-and-swap loop. A conflict
  re-reads the pointer and re-validates kept refs against it. No retry blindly writes the old view.
- Lease and fencing: the merge still runs under the run's fenced lease. Reads of committed objects renew
  the lease exactly as today; the commit still checks the fence and the lease deadline.
- Invocation-key idempotency: each run stages under its own `staging/<connection>/<run>/<attempt>/`
  prefix. A replayed attempt writes the same content-addressed paths or new ones; kept refs are immutable
  generations, so a replay does not change the view.
- Failed run commits nothing: staged objects are invisible until the pointer names them. A failed merge
  or failed commit leaves the previous view. Kept refs are not written, so nothing changes on failure.
- Readers through the pointer see one consistent view: a reader resolves the pointer, then the view
  segments, then verifies each ref. Old objects stay referenced by history until GC's minimum age passes
  and no view names them, so a reader that resolved the previous pointer can still read its objects.
- Existing guards stay: the identity, schema evolution, cursor-kind and `compact_every_runs` checks,
  `reject_empty_overwrite`, the Iceberg bucket check, and the manifest list decoder's refusals.
- Iceberg consistency: the publication refuses a table whose `main` digest does not match its manifests
  (full-listing fallback). It never publishes a snapshot whose live set differs from the pointer view.

### 5. Risks

- Reading every committed object per run stays. Touched-object detection needs each object's keys, so
  the current read cost is kept. Only writes and the snapshot shape shrink. A key index in the view would
  remove the read cost and is a later change.
- A touched object is rewritten whole, so one changed key costs one object's bytes. Objects are capped at
  16 MiB, so the cost is bounded.
- Value equality is strict. A row that differs only in its representation (for example number width)
  counts as changed and is rewritten, which is safe but not free. Tests pin the common shapes.
- Manifest rewrite is new Iceberg code. Its risk is a wrong `EXISTING` entry or a count mismatch. The
  digest check and the summary totals catch both, and tests pin the counts.
- Carry limit: each rewrite adds at most one manifest, so `MAX_CARRIED_MANIFESTS` is reached sooner. The
  existing regroup handles it, and the regroup lists every live file, as it does today.

## Not in this change

- Partitioned streams and `compact_every_runs > 1` deltas: unchanged.
- Spill mode: unchanged (whole-view rewrite).
- A key index, or any change to the read path.
- BigQuery external destinations: unchanged.

## Status

Implemented offline and enabled in `examples/herbarium-cloud/transform-derived/`:
- Destination option `incremental_merge: bool` (default `false`) in `runnel/core/src/destinations/objects.rs` with `RNL-DESTINATION-INCREMENTAL-MERGE-INVALID` validation and `ProtocolWrite` exclusion.
- Core commit protocol (`PreparedStream.kept_objects`, `validate_prepared_with_view`, `prepare_incremental_with_view`, `idle_release`, `run_manifest.rs`, `execute_commit.rs`): validates kept refs against the live view (including segmented views), records only newly staged objects in `history`, and releases idle when the full view is kept unchanged.
- Iceberg diff publication (`common/formats/src/iceberg.rs` `encode_diff_snapshot` / `encode_existing_manifest`, `destinations/iceberg/src/publish.rs` `plan_diff`, `common/runtime/src/iceberg_publication.rs`): `append` on new keys only, `overwrite` carrying untouched manifests and rewriting only affected manifests with `EXISTING` (`status = 0`) entries on replacements, and no publication on unchanged runs.
