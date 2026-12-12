# Event publication for `append_deduped` and mid-run resume

This note explains how Runnel publishes only newly added rows for `append_deduped` streams and how event publication resumes inside a large run without changing the commit protocol. For operator configuration and repair procedures, see [Destination events](../destination-events.md).

## Context

Event publication (`runnel_core::events::publish_after_commit`) runs after a commit pointer update and reads committed objects named in commit history. It does not intercept source records during extraction.

An `append_deduped` commit writes the complete merged view as its committed objects, replacing the previous view. Publishing every row of every `append_deduped` history entry would republish the entire table on every run, including empty runs. Separately, a run whose committed objects hold more rows than a single Pub/Sub batch (at most 1,000 messages or 8 MiB per publish call) needs durable progress inside the run so a crash or transport failure does not restart from row zero.

Both behaviors work without adding fields to `CommittedRun` or the commit pointer:

- The delta is derived by comparing the entry's committed view with the stream's previous committed view in history.
- Mid-run progress is stored in the event cursor (`connections/<connection>/event-cursor.json`), which only event publication reads and writes.

## Computing the `append_deduped` delta

For each pending history entry whose mode is `append_deduped`:

1. **Resolve the previous view.** Runnel walks history entries for the same stream before the current entry, newest first, through the commit pointer's inline window and archive segments. Plain `append` entries accumulate into the view; any replacing mode (`append_deduped`, `overwrite`, `overwrite_deduped`) terminates the walk.
2. **Build the previous key set.** Runnel decodes the previous view under the same per-object and decode budgets as current reads and hashes each row's event `key` template value to 128 bits. Rows whose key template cannot be evaluated are tracked in a separate set by `_runnel_raw_id` so unchanged unkeyable rows are not repeatedly counted as skipped.
3. **Reuse across consecutive entries.** When several pending entries for the same stream are published in one pass, the key set built for one entry is reused as the previous table for the next, so each historical table is read at most once per pass.
4. **Emit only new keys.** A row in the current entry enters event construction only if its event key is absent from the previous key set (or, when unkeyable, its `_runnel_raw_id` is absent from the fallback set). Updates to an existing event key emit no event.

### Edge cases and fallback

- **Schema changes (`SchemaMismatch`).** If the previous view cannot be decoded under the current schema after an additive schema change, delta comparison is unavailable and Runnel publishes the full current entry once. Stable event IDs allow downstream consumers to deduplicate repeats. Transient read failures stop publication so the run remains pending.
- **Other write modes.** Plain `append`, `overwrite`, and `overwrite_deduped` entries publish every selected row they commit; delta comparison applies only to `append_deduped`.
- **Deferred compaction (`compact_every_runs > 1`).** Intermediate runs commit as plain `append` entries containing only their delta rows, so every row in those delta objects (including updates to existing keys) is emitted. The subsequent compacting `append_deduped` run compares against the full preceding view (previous base plus intermediate deltas) and does not re-emit keys already published.
- **Object budget.** `DEFAULT_MAX_OBJECTS` (`256`) and `DEFAULT_MAX_EVENTS` (`50,000`) bound pending current runs; reading the previous view for the first pending `append_deduped` entry is additional read work bounded by that stream's table size.
- **Event key stability.** Delta comparison uses the configured event `key` template, not the stream's destination primary key. An unstable key that changes on update makes an updated row look new, and two distinct rows that share a key hide each other.

## Cursor version 2 and mid-run resume

The event cursor normally uses `schema_version: 1` with `run_id` naming the newest run covered in full. While a run is partly published, Runnel writes `schema_version: 2` with a `position` object:

```json
{
  "schema_version": 2,
  "connection_id": "example-derived",
  "run_id": "run-41",
  "pointer_generation": 17,
  "position": {
    "run_id": "run-42",
    "object": 3,
    "object_sha256": "9f2c...",
    "records": 20000,
    "row": 14000
  }
}
```

- `position.object` is the zero-based index across the run's committed entries and their objects in history order.
- `position.row` is the count of rows in that object already handled (published, skipped, or excluded by the delta).
- `object_sha256` and `records` pin the object metadata from history so stale positions are detected.
- Once a run finishes, the cursor write advances `run_id`, drops `position`, and returns to `schema_version: 1`. A version 1 cursor carrying `position` is rejected as invalid.

### Save cadence, resume, and delivery window

- **After every accepted batch.** Once the topic accepts a flushed batch (up to 1,000 messages or 8 MiB), Runnel updates the cursor with a compare-and-set write (`CONTROL_TIMEOUT = 60s`). If the cursor write fails or conflicts, publication stops immediately without sending another batch.
- **Resuming.** On the next publication pass, Runnel validates that `position.run_id` is the first pending run, that `position.object` matches the history entry's digest and record count, and that `position.row <= records`. It then skips earlier objects without reading them, decodes `position.object`, skips `position.row` rows, and continues. For an `append_deduped` entry, the previous table is still loaded once for that stream because delta membership depends only on the previous view, not on earlier rows of the current object.
- **Stale position.** If validation fails (for example, after history was rewritten or reset), publication refuses with `RNL-EVENTS-CURSOR-POSITION-STALE` without publishing or modifying the cursor. An operator repairs the cursor by dropping `position` (replaying the run) or advancing `run_id` past it.
- **At-least-once duplicate window.** If the process stops after the topic accepts a batch and before the cursor write commits, the next pass resends at most that single batch (at most 1,000 messages and 8 MiB) with identical deterministic event IDs.
- **Late enablement and empty runs.** `prepare_run` creates the initial cursor anchored at the newest committed run if absent; `publish_after_commit` never creates one. The first `append_deduped` run after enabling events compares against that anchor view so prior history is not sent. Empty runs produce an empty delta and still advance `run_id`.

## Limits

- Reading the previous view adds one table decode per pending `append_deduped` publication pass; very large tables are bounded by the existing object and row decode limits.
- Mid-run resume checkpoints progress across batches after interruptions, but does not split a single run across separate invocation budgets (`max_events`, `max_objects`).
- With `compact_every_runs > 1`, intermediate append runs emit events for key updates as well as inserts.
