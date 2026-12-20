# The idle run: a run with nothing new

Status: design note, written on 2026-11-19 before the code changes it describes. The line numbers
cite files at commit `c5a8535d`. This note covers the idle run (cadence items 2 and 3 of
API patterns and run cadence (archived as `api-patterns-and-cadence.md`), section 5).

Reader: someone who knows the commit protocol of `runnel/core/src/commit/` and wants to know
what a run with no new data costs, what the idle path changes and why it is safe.

## 1. Why

At a 30-second cadence a pipeline runs 2,880 times a day. Most of those runs find nothing new.
Today every one of them still writes a commit record, a run manifest, a pointer history entry and a
terminal outcome. The pointer grows by about 1.4 KB a run (measured: 41 runs left a 58,433-byte
pointer), and the archive chain grows by one segment about every 128 runs. Each claim walks the whole
chain to prove its run ID is fresh, inside a 10-second budget. At this cadence the repository's own
history envelope (about 6,000 runs, `docs/operations/commit-history-claim-scaling.md`) is reached in
about 2 days and the claim-walk ceiling in 4 to 18 days, after which every claim fails closed. The
service would stop by itself.

## 2. What a run with no new data does today

Assumptions: one incremental `append` stream, an object destination, no destination secret pins, no
record metadata, no Iceberg, no events, a fresh run ID, the previous run committed. `S` is the number
of archive segments in the pointer's chain. Reads and writes are control-store operations.

| Step | Reads | Writes | Code |
| --- | --- | --- | --- |
| A. Look up the run ID | 1 pointer + S segments | 0 | `commit/run.rs:291` calls `prior_terminal_guarded_with_history` (`run.rs:563`); the pointer read is `run.rs:625`; the lookup walks the inline window, then the chain (`commit/archive.rs:520`, `archive.rs:524`) |
| B. Recover before the run (no active run): rebuild the last run's manifest | 4: pointer (`recovery.rs:472`), pointer again (`run_manifest.rs:149`), the last run's `commits/` record (`run_manifest.rs:165`), the existing manifest (`run_manifest.rs:631`) | 1: create-if-absent of `manifests/<pipeline>/<run>.json` (`run_manifest.rs:625`), which fails because it exists | `commit/run.rs:307`, `commit/recovery.rs:498-512`, `commit/run_manifest.rs:609` |
| C. Claim the lease | 1 pointer (`lease.rs:194`) + S segments (`lease.rs:201`) | 1 pointer CAS (`lease.rs:271`) | `commit/lease.rs:166` |
| D. Preflight: the stream's schema document and the cursor | 2: schema document (`schema_docs.rs:43`), pointer (`view.rs:175`) | 0 | `execution/execute_commit.rs:138`, `execute_commit.rs:178` |
| E. Record secret versions | 0 | 0 (no pins: `execution/lease.rs:406`) | `execute_commit.rs:440` |
| F. The source requests | 0 | 0 | |
| G. Commit | 1 pointer (`publish.rs:242`) | 2: the `commits/<pipeline>/<run>/<attempt>.json` record (`publish.rs:369`), the pointer CAS (`publish.rs:406`) | `commit/publish.rs:195` |
| H. Materialize this run's manifest | 2: pointer (`run_manifest.rs:149`), the record just written (`run_manifest.rs:165`) | 1: the manifest (`run_manifest.rs:625`) | `commit/run.rs:337` |
| Total | 11 + 2S | 5 | |

Facts behind the table:

- An empty read keeps the committed cursor: `execute_commit.rs:775-789` falls back to the prior
  checkpoint when the source observed none.
- The commit adds a history entry for every stream and a terminal outcome whatever the outputs
  (`publish.rs:361-364`, `prepare_incremental` at `publish.rs:737`).
- Step B re-verifies the previous run's outputs (`run_manifest.rs:288-335`): a previous run with `N`
  objects adds `N` object reads, so every run after a data run re-reads that run's raw objects.
- The pointer is read 7 times and written 2 times. A lease renewal, destination secret pins or record
  metadata each add a pointer write.
- A run with data adds `N` object writes and `2N` object verifications (commit, step H), plus `N` in
  step B of the next run: 11 + 2S control reads, 3N object reads, 5 control writes, N object writes.

The archived note, section 3.2, lists the same steps but adds them up to 10 + 2S; the
steps sum to 11 + 2S. The tests of this change measured 11 reads and 5 writes for S = 0 with a counting
control store before the change (section 11).

## 3. What "idle" means

A run is idle when, after its source finished successfully and was not cancelled:

1. every selected stream staged zero objects, and
2. every selected stream's cursor checkpoint is unchanged, and
3. applying the run's commit transitions to the pointer would change nothing but the two lists that
   record the run itself, `history` and `terminal_outcomes`, and
4. the run made no other durable control effect that a terminal record must account for.

Condition 3 is checked on the pointer itself, not on the run's report: the commit's own transitions
(`prepare_incremental`, `prepare_full_refresh`) are applied to a copy, the copy loses the new history
entries and the active run, and it must equal the observed pointer without its active run. So any
change to a stream view, a view identity (including an additive schema evolution), a cursor
checkpoint, a continuation, a metadata generation or an external stream view makes the run commit as
before. In particular:

- **A run that only advances a cursor commits.** Its checkpoint differs, so condition 3 fails.
- The first run of a stream commits: it creates the stream's view (its identity), even with no rows.
- An `overwrite` run with no rows commits, unless the view was already empty. Replacing an empty view
  with an empty view is no change.
- An `append_deduped` run that rewrites its view stages objects, so it commits.

Condition 4 excludes, conservatively:

- a run that published a checkpoint (`commit_granularity: window`): its windows are already
  visible and its final record must list them (`checkpoint_outputs`). A checkpoint with nothing to
  publish writes nothing (`commit/checkpoint.rs:73-80`), so an idle checkpointed run stays idle;
- a run that reserved record metadata: the reservation wrote an immutable allocation record
  (`commit/metadata.rs:111`) and changed the pointer under the lease. A run reserves when it maps
  its first record (section 13), so a run with no record reserves nothing;
- a run that carried a full-refresh continuation (`carried` or a continuation summary is not empty);
- a stream that reports `windows_remaining`, partition-state evictions or a deduplication delta.

A run that failed, was cancelled, lost its lease or ran out of time is never idle: those paths end
before the commit and keep writing their terminal outcome.

## 4. Invariants

| Invariant | How the idle path keeps it |
| --- | --- |
| A failed, cancelled or stale run never advances state | Idle is decided only on the success path, after the source finished and the cancellation check. A failed or cancelled run still writes its outcome (`finish_failed_run`). The release is fenced exactly like a commit: the pointer must still hold this run, attempt, owner and fence, with a lease deadline in the future, and the write is a CAS on the observed generation. A stale owner cannot release. |
| Outputs and the next state are published atomically | An idle run publishes neither. The release writes the observed pointer with `active_run` removed, nothing else, in one CAS. If anything other than this run's lease renewal changed the pointer since the observation, the release refuses with `ConcurrentModification` and the run ends `commit_failed`, as a commit would. |
| Recovery is idempotent across crashes | A crash between the claim and the release leaves an active run, exactly as a crash before a commit does today. Recovery records it `failed` with `ended_by_expiry` (`recovery.rs:632-652`), and the same run ID may run again. A release whose answer was lost is recognized by re-reading the pointer: the same bytes mean it landed. |
| An invocation key's outcome | A stored outcome is still returned (`reused`). An idle run stores none, so a repeat of its key finds nothing and runs again as a new attempt: it is idle again, or it commits what arrived since. At most one durable effect exists per run ID, and an idle attempt has none. `release_run_for_retry` (`recovery.rs:101-147`) already releases an attempt without an outcome, so a released run ID with no outcome is a state the protocol knows. |
| Fencing epochs only grow | The claim advances `fencing_epoch`, and the release keeps it. See section 7. |
| One active run per pipeline | Unchanged: the claim is the same claim. A concurrent run is refused with `pipeline_active` while the idle run holds the lease. |

## 5. What an idle run durably changes

Only the commit pointer, twice: the claim (sets `active_run`, advances `fencing_epoch`) and the
release (removes `active_run`). After the release the pointer equals the pointer before the claim
except for `fencing_epoch`, which is one higher. No commit record, manifest, history entry, terminal
outcome, archive segment or view segment is written. The pointer's size does not grow (apart from the
digits of the epoch), and the archive chain does not grow at all. A lease renewal during a long idle
run adds one pointer write, as it does today.

The source may still have had effects of its own that are not control records: async job records
(`pipelines/<id>/source-jobs/`), which are keyed by run and handled by their own lifecycle, and
rotated OAuth refresh tokens. Neither is referenced by a terminal record today.

## 6. What each surface reports

| Surface | Idle run |
| --- | --- |
| `runnel run --json` | `status: "succeeded"`, `idle: true`, `reused: false`, `manifest: null` (no manifest exists), `outputs: []`, exit code `0`. Text output says the run found nothing new. |
| Lifecycle events | The terminal `phase: run` event has `state: "idle"`, no committed `attempt_id`, one event per selected stream with its `stream_sha256`. Stream names are fingerprints, as for every lifecycle event: plain stream names never enter logs (`run-status-and-logs.md`). |
| `POST /run`, `POST /pubsub` | `200` with the run's answer, which keeps `idle: true`. Pub/Sub acknowledges it as a success. |
| `prior_terminal` | `None` for the idle run's ID: no terminal record exists. |
| Recovery before the next run | Nothing to recover; the last terminal record is still the last committing run's. |
| `runnel status`, `GET /status` | `pending` while the idle run holds the lease, then `RNL-STATUS-RUN-NOT-FOUND` from the command and `404 run_not_found` over HTTP. An idle run leaves no record, so status cannot tell it from a run ID never used. The run's own answer and lifecycle event are the evidence that it ran. |
| Telemetry | `runnel.outcome` is `idle`. |
| `--max-runs` chain | Stops: an idle run has no windows left. |

## 7. Why the pointer is not byte-identical after an idle run

The brief asked that the pointer bytes be identical after 100 idle runs. They cannot be without
rolling `fencing_epoch` back. A claim advances the epoch, and the fence it hands out is written into
records outside the pointer: continuation holders (`continuation.rs:273`), metadata allocations,
external publication intents (`external_write.rs:17`). If the release restored the old epoch, the
next claim would hand out the same fence number again, and a record written by an earlier attempt
with that fence could be taken for the new attempt's. The idle path therefore keeps the epoch, and
the test checks that the pointer after 100 idle runs equals the pointer before them except for
`fencing_epoch`, which grew by exactly 100. Nothing else changes, and the size stays constant.

## 8. Events and Iceberg publication

An idle run publishes nothing of its own: no object joined any view, and the pointer names the same
newest committed run. It still retries what an earlier run left pending, so a quiet period does not
leave a derived table or its events stale without bound: a scheduled idle run bounds the staleness, as
an empty committing run did before. The publications are post-commit steps over state already
committed; they change nothing in the pointer.

Whether anything is pending is decided from reads the run makes anyway, so an idle run with nothing
pending makes no extra operation:

- The idle manifest carries `newest_committed_run`, the run of the pointer's newest inline history
  entry, which is the run whose commit the pointer shows (idle runs add no entry).
- Iceberg: the pre-run read that loads each table's field IDs also records the run the table's `main`
  snapshot names (`runnel.run-id`). A table at another run, or with no snapshot, is pending.
- Events: the events baseline (`events::prepare_run`) reads the event cursor before every run; it now
  returns where the cursor stood. A cursor at another run, or one it cannot decode, is pending.
- An unknown newest committed run (an inline history emptied by archiving) counts as pending.

Only the pending publications run: a table that already shows the newest committed run is not
published again. That matters because the Iceberg snapshot ID is the pointer generation, which the
idle release changes without changing any view, so publishing an up-to-date table from an idle run
would add an empty snapshot every run. A pending snapshot an idle run publishes takes the pointer
generation the idle run left; the summary still names the run that committed the view. Events wait
for the snapshot, as after a commit.

The run stays idle. Its answer and its terminal lifecycle event add `published`
(`iceberg_snapshots`, `events`, counts only) when it published something.

## 9. Design

**(a) Do not rebuild a manifest that exists.** In recovery's no-active-run branch
(`recovery.rs:498-512`), read `manifests/<pipeline>/<run>.json` first. When it exists, parses as a
Run Manifest, and names the same pipeline, run and attempt as the pointer's newest terminal record,
return it. Otherwise materialize as today: that is the crash repair for a run whose manifest was never
written, and the replacement of a manifest whose attempt ended by expiry. This removes 2 reads and the
failing create from step B, and the re-reads of the previous run's outputs. It does not change what
is written.

Trade-off, and the reduced check. Before (a), step B re-verified the previous run's outputs and
compared the stored manifest's bytes with a rebuilt one. No digest of the manifest exists: the pointer
holds the SHA-256 of the terminal record (the `commits/` or `outcomes/` object), not of the manifest,
and the record holds none either. Adding one would be a persisted-format change, so (a) does not.
Instead the reused manifest is cross-checked, with no extra read, against what the pointer already
holds of its record: for a commit record, the succeeded status, the reference's record count, and
each output's stream, generation, SHA-256, size and record count against the history entries that
reference the record (when they are still inline; for a part that `runnel-ops migrate` rewrote, which
replaced the one the run wrote and deleted it, the stream and record count only); for a failure or
cancellation, no output. Any
other record (maintenance, external) is always rebuilt. A mismatch falls back to rebuilding, which
fails with `ManifestIntegrity` when the stored bytes differ, as before. Fields the pointer does not
hold (timestamps, configuration digests, cursor boundaries, schema observations, checkpoint outputs)
are not checked: a manifest changed only there is reused. `runnel-ops history audit` and a reader of
that run still verify the record and the outputs.

**(b) The idle release.**

- The commit function gains an opt-in idle mode. The object run entry point
  (`run_object_with_destination_pins`) opts in; every other caller keeps today's behavior, so
  destinations with their own publication (BigQuery, DuckDB, StarRocks) are unchanged.
- After the transitions are applied to a copy, the commit checks section 3. When the run is idle it
  writes no record and releases the lease with one CAS, retrying on a conflict caused by this run's own
  lease renewal, and returns a receipt marked idle.
- The run control tracks whether the run published a checkpoint (condition 4).
- The run entry point skips manifest materialization for an idle receipt and returns an in-memory Run
  Manifest marked idle (`status: succeeded`, no outputs). The mark is never serialized
  (`#[serde(skip)]`), so no stored record or golden byte changes.
- The CLI reports `idle`, the runtime publishes only what is pending (section 8), `serve` forwards
  `idle` and `published`.

No persisted format changes: no new pointer field, no new record, no schema version.

## 10. Expected cost after the change

| Run | Reads | Writes |
| --- | --- | --- |
| Idle, before | 11 + 2S | 5 |
| Idle, after | 7 + 2S (A: 1 + S, B: 2, C: 1 + S, D: 2, G: 1) | 2 (claim, release) |
| With data (N objects), before | 11 + 2S control, 2N + N(previous) object | 5 control, N object |
| With data, after | 9 + 2S control, 2N object | 4 control, N object |

The two archive walks (A and C) remain. They no longer grow during idle periods, because idle runs add
no outcome, but runs with data still grow the chain. Bounding them is the run index
([run index note](run-index-note.md)).

Since the run index (built 2026-11-20) the lookup (A) hands its pointer to recovery (B) and the claim
(C), so B reads only the stored manifest and C reads no pointer, and the claim's walk is the only one;
with a current run index that walk is the index root and one page. An idle run now reads 5 control
objects with no archive chain and 7 with one, whatever its length (was 7 + 2S); a run with data
reads 7, or 9 with a chain (was 9 + 2S). Writes are unchanged. `execution::tests::idle_runs` pins
these counts for S = 0, 3 and 10.

## 11. Tests

Failing first, with a counting control store:

- exact reads and writes of an idle run with S = 0 and S = 3, and of a data run;
- the pointer after 100 idle runs equals the pointer before them except for `fencing_epoch`;
- a run with data writes the same objects, byte for byte, as before the change (digests recorded on
  the old code);
- a cursor-only advance commits;
- a failed run and a cancelled run still write their outcomes;
- a crash between claim and release is recovered as `ended_by_expiry`, and the run ID runs again;
- an idle run after a failed run;
- two concurrent runs: the second is refused `pipeline_active`, the first is idle;
- the recovery step does not rebuild an existing manifest, and still repairs a missing one.

## 12. Not covered by this note

- No cloud measurement. The counts are from code and an in-memory store; experiment E1 of the
  cadence document confirms them on GCS.
- A run that reserved record metadata never takes the idle path (condition 4). Section 13 defers
  the reservation to the first record for the declarative source; the cases it leaves are listed
  there.
- The two archive walks per run, and the history ceiling for pipelines that receive data often.

## 13. The idle run of a pipeline's own `append` stream

Added on 2026-11-30 (a repeated-row defect). Two causes kept every `runnel run` of an object
destination from being idle. Both are removed.

**The records at the cursor value.** An incremental stream asks its source again for the committed
cursor value, because the lower bound is inclusive: a record that arrives later with that value
must not be lost. So the records at that value come back on every run, and `append` wrote them
again. A run with nothing new staged one object and committed.

Every incremental `append` stream with one datetime cursor value now commits, in its cursor
checkpoint, the count of each record it published at that value, keyed by the SHA-256 of the
record as the source sent it (`boundary_records`, at most 256 digests). Before, only a run of one
stream with `commit_granularity: window` did. The next run restores the counts when it starts the
stream (`runner/checkpoints.rs`, `restore_boundary`) and, while it maps records
(`runner/read_window.rs`, `map_judged_records`), skips a record at the committed cursor value
while its digest still has a count left. Every other record is written. This keeps the delivery
guarantee:

- a record that shares the cursor value and was not published has another digest and is written;
- a record equal to a published one is skipped only as many times as it was published, so one
  more copy is written;
- the counts are committed in the same pointer write as the rows they count. A failed or
  cancelled run commits neither, and the next run writes everything the failed one read;
- a cursor state with no counts (more than 256 distinct records at the value, or a cursor that
  ended at a window's end, where no record was read) skips nothing: the rows repeat, none is lost.

Each selected stream has its own counts: the run's control hands a stream's counts to the worker
that reads it. A stream whose cursor state is one value per partition, and a cursor that is not a
datetime, keep no counts and behave as before. Records older than the cursor value that a
lookback reads again are still written again.

With the records skipped, a run with nothing new stages no object and its checkpoint equals the
committed one, counts included, so conditions 1 to 3 hold.

**The reservation.** Every pipeline writes the control columns, so every run reserved record
metadata before it read its source, and condition 4 then made it commit. For the declarative
source (`api`), the commit coordinator (`execute_commit.rs`) no longer reserves in its preparation:
it hands the streams to the run's control (`DestinationRunControl::deferred_metadata`), which
reserves them all, in one allocation as before, when the runner asks for the context of the first
record it maps (`LeaseSupervisor::record_context`, `execution/lease.rs`). A page with no record left
asks for no context. A run that maps no record writes no allocation record and no pointer change,
and is idle. The allocation, the generation rule and `extracted_at` (the claim time) are unchanged.

A reservation that fails now fails the run while it reads, with `execution_failed`, where it
failed before the first request with `commit_failed`. The view, the cursor and the metadata
generations are unchanged in both cases.

Not deferred, so still never idle when their output has the control columns:

- a native source adapter whose pages the coordinator maps (`native_metadata.rs`), and a sink that
  maps its own rows (`wants_record_contexts`): both take their contexts before the source is read;
- the coordinator of destinations with their own publication (`execute_publish.rs`: BigQuery,
  DuckDB, PostgreSQL), which has no idle path.

Tests: `execution::tests::idle_runs` (`records_that_share_the_cursor_value_are_each_written_once_across_runs`,
`each_selected_stream_keeps_its_own_boundary`, `a_failed_run_leaves_the_boundary_of_the_last_commit`,
`a_run_with_no_record_reserves_no_record_metadata_and_is_idle`) and, with the binary, the idle-run
tests of `runnel/cli/tests/audit_regression/paths.rs`.
