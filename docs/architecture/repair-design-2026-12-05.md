# Repair: design (2026-12-05)

Status: units 0 to 8 and the MCP mirror are implemented (experimental); units 9, 10, 12, 13 (BigLake), and 14 remain planned. The user's page is
[Repair a stream's history](../reference/repair.md); the state is
[Repair state contract](../reference/repair-state.md). This note answers how the capability fits the commit
protocol, what each failure leaves, which alternatives were rejected, and in which units it is built. The
integrity corrections of the commit path (the second pass of the integrity review, the lease-bounded publication
and the correction of unit 0) are merged, because a repair uses the same files.

> **Update 2026-12-18.** The deduplication value `none` that this note names was renamed `replace` and now replaces the
> period of a window instead of adding its rows beside the old ones (see
> [Replacing the period](../reference/repair.md#replacing-the-period)); `append_deduped` takes no value. Where this
> note says `--dedup none`, read the behaviour of the day it was written.

Each answer names the code it rests on, as `path:line` in the tree the integrity corrections left (merge
`3880a18b`). Lines in the files that units 1 to 3 change (`pointer.rs`, `archive.rs`, `publish.rs`, `lease.rs`)
name the function as well, because those lines move.

## The word

The capability is named once: `repair`. The command group is `runnel repair`, the pointer field `repairs`, the
run IDs `repair-<id>-<n>`, the control object `repair-yield.json`, and the diagnostic family `RNL-REPAIR-*`.
Adoption keeps its own family, `RNL-ADOPT-*`. A rename replaces that one word.

Two meanings that the repository mixes today get two terms:

- **catch-up**: the live cursor advancing from its start over one or several runs, which `runnel run
  --max-runs`, checkpointed runs and several pages call a backfill today;
- **repair**: a named range of one stream behind the live cursor, with its own state, which never moves the
  live cursor.

The sentences that must change are listed in [Sentences to change](#sentences-to-change).

## Shape in ten lines

1. `runnel repair plan|run|list|abandon`; `plan` alone resolves defaults, `run` takes `--from`, `--to`,
   `--dedup` and `--step` explicitly.
2. One stream per command; the range is half-open `[from, to)` on the cursor field.
3. A repair is identified by its key: pipeline, stream, range, deduplication, cursor identity, output
   identity.
4. Its state is an entry in the commit pointer (`repairs`), written only by the lease holder.
5. Each window commits its files and the repair's progress in one pointer compare-and-swap, appending to the
   live view and leaving `cursor_states` untouched.
6. The window bounds go to the runner directly, never through `config`, so the output identity is the live one.
7. The live run and the repair share one lease; a live run that finds a repair leaves a yield request, and the
   repair stops at its next window boundary.
8. `--dedup skip_existing|when_changed` reads the keys of the folders a window touches, from the committed view,
   under the lease.
9. No staged object outlives its run, so collection needs no new protection.
10. Adoption copies inbox files through the same commit; prune and the maintenance tick never see the inbox.

## Overlap with existing commands

For every intent exactly one command applies. One sentence states each boundary.

| Command | What it does near a repair | Boundary |
| --- | --- | --- |
| `runnel run` | Extracts from the live cursor onward and moves it. | `run` extracts what follows the live cursor and moves it; `repair run` extracts a named range behind it and never moves it. |
| `runnel run --max-runs` | Chains runs of a catch-up while windows remain (`runnel/cli/src/commands/run.rs:61`). | `--max-runs` continues a catch-up of the live cursor; `repair run --max-runs` continues one repair, and neither command continues the other. |
| `runnel dry-run` | Reads a bounded sample of the configured window and discards it (`runnel/cli/src/main.rs:59`). | `dry-run` checks that a pipeline works; `repair plan` reports what a named range holds and never samples records. |
| `runnel read` | Prints records from a given state and writes nothing (`runnel/cli/src/commands/read.rs:1`). | `read` shows records; `repair plan --count source` shows counts per day and never prints a record. |
| `runnel state reset` | Clears the live cursor so the stream is extracted again from its start (`runnel/cli/src/commands/state.rs:22`). | `state reset` restarts the live cursor; a repair fills a range without touching it. |
| `runnel status` | Describes one run by its run ID (`runnel/cli/src/commands/status.rs:9`). | `status` describes one run, a repair run included; `repair list` describes repairs across their runs. |
| `runnel-ops flat-parts` | Finishes publication, prunes and compacts the raw folder from the pointer (`runnel/ops/src/commands/flat_parts.rs:1`). | `flat-parts` lays out rows already committed, and `--adopt` commits files that already exist; `repair run` commits rows it extracts from the source. |
| `runnel-ops gc` | Deletes staged objects no commit references (`runnel/core/src/commit/gc.rs:1`). | `gc` deletes unreferenced staging; `repair abandon` deletes nothing. |
| `runnel-ops repartition` | Rewrites committed history under another date partitioning (`docs/operations/repartition.md`). | `repartition` rewrites rows already committed; a repair adds rows from the source. |
| `runnel-enrich run --backfill` | Fills analysis fields that Runnel Enrich rows lack (`docs/operations/enrich.md:14`). | Runnel Enrich's `--backfill` computes missing derived fields; a repair extracts missing source rows. |

No flag of an existing command repairs, and no repair flag runs, prints records, or changes a cursor. `plan`
never writes and `run` never only prints.

## A. State

The contract is [the repair state contract](../reference/repair-state.md). Its reasons:

- **In the pointer, not in a record of its own.** A window's rows and the repair's progress must become visible
  together (rule R3). The pointer compare-and-swap is the only atomic write the object destinations have
  (`runnel/core/src/commit/checkpoint.rs:25`, `commit_checkpoint`, publishes objects and a cursor in one swap).
  A separate record would need a second write, and a crash between the two writes would read a committed window
  again, which `--dedup none` turns into duplicates. The continuation registry made the other choice
  (`runnel/core/src/commit/continuation.rs:1`) because its pages do not fit in the pointer; a repair entry is
  about 1 KiB.
- **Beside the live cursor, apart from it.** The entry lives in `repairs`, and `cursor_states`
  (`runnel/core/src/commit/pointer.rs:39`) stays the live run's alone. The commit function of a repair window
  starts from the pointer it read and refuses any candidate whose `cursor_states` differ from it (rule R1). It
  does not reuse `prepare_incremental` as it stands, because that function requires a cursor checkpoint for any
  object with records (`runnel/core/src/commit/publish.rs:956`, `prepare_incremental_with_view`); the repair commit
  calls the same view append (`publish.rs:988`, which checks the identity at `publish.rs:990`) without the cursor
  step.
- **Version 10.** `CommitPointer` does not deny unknown fields (`pointer.rs:22`), so an older binary would drop
  `repairs` on its next write. A new pointer version makes older binaries refuse the pointer, exactly as
  continuations did (`continuation.rs:37`, `archive.rs:109`).
- **Identity from the arguments.** The repair key holds the explicit range, the deduplication, the cursor
  identity and the output identity. The same command therefore continues the same repair, and a manifest change
  makes a new one. The ID itself (`r<sequence>`) comes from a counter that never goes back, so run IDs are never
  reused, even after an entry leaves the pointer. A run ID reused would make the claim return the old run's
  terminal outcome (`runnel/core/src/commit/run.rs:299`).
- **Complete entries stay.** A complete entry keeps answering `complete` to the same command, so `repair run`
  is idempotent. Without it, a second run of a finished `--dedup none` repair would write the range twice.
  Abandon is the explicit way to release a range.
- **Live cursor, read once and recorded.** Rule R2 lets a repair read `cursor_states[<stream>]` to bound `to` and
  for nothing else. The claim of every run checks `to ≤` the live cursor again, because `runnel state reset` can
  move it back; the first claim records the value. The windows are cut from `from`, `to`, `--step` and
  `done_through` (below), never from the live cursor.

## B. One writer

### The lease

A pipeline has one lease, the `active_run` of its pointer (`pointer.rs:71`). A run claims it with a
compare-and-swap, renews it every third of its 90-second time to live, and gives it up with its terminal record
(`runnel/core/src/commit/run.rs:92`, `object_run_lease_policy`; `runnel/core/src/commit/lease.rs:16`). A claim
that finds a live holder fails with `pipeline_active` (`run.rs:303`). A repair run is a run: it claims the same
lease, under its own run ID, with `active_run.repair_id` set. Everything that fences a live run fences a repair
run: a lost lease fails the next window's commit (`checkpoint.rs:63` compares run, attempt, owner and fence), and
recovery ends an expired repair attempt as it ends any other.

- **When.** The claim happens after every offline check (eligibility, range, overlap, identity), so a refused
  repair never takes the lease.
- **How long.** From the claim to the terminal record, at most the run's `--deadline-seconds`, as for any run
  (`lease.rs:91`, the deadline bounds the lease). Before each window the run checks that the window can be read
  and committed in the time left, using the same work budget the checkpoint path uses (`lease.rs:83`).
- **What the loser sees.** A live run that loses to a repair gets `pipeline_active`, its existing outcome. A
  repair that loses to anything gets `pipeline_active` too. Neither waits inside the claim.

### Fairness

A long repair must not keep the scheduled run out, and the reverse.

- **The live run has priority.** A live claim that finds `active_run.repair_id` set writes
  `pipelines/<c>/repair-yield.json` (state contract, "The yield request"). This is one extra write on the live
  path, only when it meets a repair; the pointer it needs is the one it already read. The repair reads the request
  before each window (one control read per window). If the request is newer than its claim, the repair commits the
  window it is reading, records its terminal outcome with `stopped_by: yield`, and releases the lease. The live
  run's next start then finds the pipeline free. The live run waits at most one window of the repair plus its
  own cadence.
- **The request is outside the pointer.** A live run that does not hold the lease must not write the pointer:
  the holder's next window commit reads the pointer and swaps on that generation (`checkpoint.rs:56`,
  `checkpoint.rs:112`), and a foreign write in between fails the holder's commit. A separate object avoids that.
- **The repair does not come back at once.** With `--max-runs`, the next run of the chain waits until the request
  is satisfied (a non-repair run created after `requested_at` appears in the pointer) or one deadline has passed.
- **The repair is not starved.** A live run holds the lease at most its deadline, and a scheduled pipeline
  leaves the lease free between its runs. A repair started then gets it. A live pipeline whose runs never end
  leaves no room for anything; that is a configuration to fix, and the repair reports `pipeline_active`.

### Several repairs

Two repairs of one pipeline never run at the same time, because they share the lease. Two open repairs of one
stream may not overlap (rule R6): overlap with `--dedup none` would write the same range twice, and the order of
two overlapping deduplicating repairs would decide which rows each skips. Non-overlapping repairs of one stream,
and repairs of different streams, may both be open and run one after the other.

### `runnel serve`

`serve` does not start repairs in this release. Its loops see a repair only as a holder of the lease: a tick that
finds one fails with `pipeline_active`, leaves the yield request, and the next tick runs. Its scheduling
classes (`runnel/cli/src/commands/serve/project.rs:9`) are named by the user; the example class `backfill` in the
code comment and the documents becomes `catch-up`, because it caps long catch-up pipelines, not repairs.

## C. Windows, checkpoints and resume

### Cutting the range

- The range is `[from, to)` on the cursor field. Instants are RFC 3339 or dates at midnight UTC. `from` and `to`
  must be exact in the cursor's output format; formatting and parsing them must give the same instant, or the
  range is refused (`RNL-REPAIR-WINDOW-UNALIGNED`).
- Windows are cut by `--step`, which `plan` resolves to the manifest's `incremental.step`, or `P1D` when there is
  none. A step longer than the manifest's is refused, because the manifest's step is often the API's own limit on
  one request. A shorter step is always allowed, and it is the remedy when a source splits windows
  deterministically (a split after a delivered page is refused on every path after the integrity corrections).
- Each window is `[begin, next)`, sent to the API as the live code sends a window: start `begin`, end
  `next − granularity`, clamped to `to − granularity` (`runnel/core/src/execution/runner/window.rs:105` to `window.rs:125`). Windows
  never overlap, so no record at a boundary is requested twice and no boundary-record counts are needed. A cursor
  whose granularity is `PT0S` makes the API's end inclusive of the next window's start; the window's filter to
  `[begin, next)` (step 2 below) keeps the boundary record in one window. The cursor's granularity is the manifest's
  `cursor_granularity` (one second when it declares none), not the format's resolution, so a step that begins a
  window at an instant the format cannot write is refused (`RNL-REPAIR-STEP-INVALID`), and so is a range of more
  than 100000 windows.
- The runner receives the bounds directly. Today `cursor_intervals` resolves the cursor's configured start and end
  (`window.rs:80`) and floors the start at the committed cursor minus the lookback (`window.rs:171`). A repair
  passes an explicit range instead: the start is `done_through`, the end is `to`, the lookback is not applied, and
  `config` is not read for the bounds. The bounds must not go through `config`: under the scope-bound composition
  policy, the config keys a stream reads are part of its output identity, so a run with another `end_date` writes
  under another identity and its append is refused
  ([Window bounds in the output identity](window-bounds-in-identity-2026-11-24.md)). Passing them to the runner
  keeps the identity of the live stream.

### What one window does

1. Read the window's pages, as the live window read does (`runner/read_window.rs`), with every limit and every
   refusal of that path.
2. Drop each record whose cursor value lies outside `[from, to)`, and count it in `rows_outside_range`. A record
   without a cursor value fails the window (`RNL-REPAIR-CURSOR-MISSING`).
3. With `skip_existing` or `when_changed`, filter the mapped rows against the folder's keys (F).
4. Stage the rows, verify the objects, and commit: the objects join the stream's view, the history gains an entry
   with `repair_id`, and the entry's `done_through`, `windows_committed` and `counts` move, in one swap. The swap
   is fenced by the active run as a checkpoint is (`checkpoint.rs:56` to `checkpoint.rs:72`).
5. Publish the window's objects to the raw folder, as a live checkpoint does with `commit_granularity: window`.

A window that writes no row commits no object. Its progress is carried by the next window's commit, or by the
run's terminal commit, so a quiet range does not write the pointer once per window. A crash before that commit
reads the quiet windows again, which costs requests and writes nothing.

### What a crash leaves

The table follows one window W of a repair whose earlier windows are committed. "Rows of W" means the rows the
source returns for W after filtering. The multiplicity is how many times each row of W is in the committed view
after the next run of the same repair completes W, given that the row was not in the folder before (with
`skip_existing`, a row already there stays at one copy in every case).

| Stopped | Left in storage | Pointer | Next `repair run` | Each row of W |
| --- | --- | --- | --- | --- |
| Before staging (during the read) | Possibly partial staged objects under the attempt. | Unchanged; `done_through` is W's start. | Waits for the lease to expire (`pipeline_active` until then), recovery ends the attempt, then reads W again. | 1 |
| Between staging and the commit | Staged objects of W, unreferenced. | Unchanged. | As above. The old staged objects become collectable once the attempt is no longer active and they pass `min_age` (`gc.rs:86` to `gc.rs:95`). | 1 |
| The commit applied, its answer lost | W's objects. | Moved, or not: the run reports `commit_outcome_unknown` and exits 3. | Reads the pointer. If the swap landed, `done_through` is past W and W is not read again; if it did not, W is read again. | 1 |
| After the commit, before the progress is recorded | No such state: the progress is in the same swap. | — | — | 1 |
| During the copy to the raw folder | W's objects, some copied under their final names. | Moved. | Any later run of the pipeline, a repair or a live one, or `runnel-ops flat-parts`, finishes the copy from the pointer. | 1 in the view; 0 or 1 in the raw folder until the copy finishes, then 1 |
| The lease lost while reading W | As before staging. | Unchanged; the commit is refused as `FencedOwner`. | As above. | 1 |
| After the last window's commit, before the terminal record | The last window's objects. | `status: complete`, set in the last window's swap. | Answers `complete`, makes no request. | 1 |

A failed or cancelled run keeps every window it committed, as a live checkpointed run does.

### Staged objects and collection

A repair carries no staged object from one run to the next: a window is either committed in the run that read it
or read again. Collection therefore needs nothing new. The active attempt is protected as for any run
(`gc.rs:94`), committed objects are referenced by the view and the history, and everything else is garbage after
`min_age`. This is deliberate. The continuation path carries pages across attempts, and the integrity review found
two ways for collection to delete such a page (report R6, finding 1, and the clock skew finding of the review of
its correction). A repair does not open that door. `abandon` therefore releases a range, not storage.

## D. Sources

| Stream | Decision | Why |
| --- | --- | --- |
| Datetime cursor with a step or without, both bounds sent (`incremental.start_param` and `end_param`, or request templates reading `stream_interval.start_time` and `end_time`) | Allowed. | The API returns the window. |
| Request templates read a configuration key that the cursor bound also reads | Refused, `RNL-REPAIR-BOUND-FROM-CONFIG`. | The request would carry the configured date, and the repair would extract another period. |
| Start bound only | Refused, `RNL-REPAIR-NO-END-BOUND`, unless `--client-side-range` (0.1.7). | Reading from `from` until the cursor passes `to` needs the source to return records in cursor order, which Runnel cannot check (the data feed caveat of `docs/reference/delivery-guarantees.md`). Reading to the present and dropping later records costs every request up to today, and the plan cannot bound it, so it is an explicit choice: with it each partition is read to the present in one window and keeps the rows of `[from, to)`. |
| End bound only, or neither | Refused, `RNL-REPAIR-NO-START-BOUND` (or `NO-END-BOUND`), unless `--client-side-range`. | Every window would send the same start and read the same data. With the choice it is the same single window to the present. |
| Client-side incremental or data feed with both bounds sent | Allowed. | The bounds reach the API. Without them, the live code already refuses several windows (`window.rs:146`). |
| Incrementing or sync-token cursor, full refresh | Refused, `RNL-REPAIR-CURSOR-UNSUPPORTED`. | No datetime range exists. |
| Child of a parent, partition routers, per-partition cursors, `global_substream_cursor` (0.1.7) | Allowed: one window sequence for each partition the live run would read. | See [Partitions in a repair](#partitions-in-a-repair). |
| Asynchronous job whose creation request sends the window (0.1.7) | Allowed: one job for each window. | The job runs inside the window's read, so a repair window reuses the live path; the bounds are those of the creation request, which the cursor's own options do not reach. |
| A stream that switches between a full and an incremental branch (`StateSwitchStream`) | Refused in this release, `RNL-REPAIR-STREAM-UNSUPPORTED`. | It has no one cursor. |
| `files` block | Refused in this release. | A repair would land the files again; their reuse and collection rules need their own design. |
| `lookback_window` | Ignored. | The range is explicit. |

Every refusal happens before the first request: the checks read the compiled stream, the documents and the
pointer. A stream the pipeline does not select is refused with `RNL-REPAIR-STREAM-NOT-SELECTED`.

`ExecutionPlan::resolve_repair` (`runnel/core/src/execution/repair_range.rs`) runs these checks in this order and
stops at the first: range, stream, stream shape, cursor, alignment, step, bounds, destination, write mode,
deduplication, start date, then, with the pointer, the live cursor, the identities and the overlap. It takes no
HTTP port and no store, so a refusal cannot have made a request or a write. The caller says whether the destination
takes part, because the plan does not know the destination's layout.

### Partitions in a repair

Decision of 0.1.7 (owner, 2026-12-18): every stream with a datetime range can be repaired, partitioned or not.

- **Window-major.** The unit of a repair is the window. For each window the runner reads every partition the
  live run would read (the live code builds the partitions, so the parents, their `incremental_dependency` floors,
  read here from `from`, and the substreams are the live ones), in the order of `partition_state_key`, stages
  all of them, and commits them as one window. An earlier design read each partition through the whole range and
  kept a watermark (partition, position) in the entry; it needed a second field, could not resume per
  (partition, window) inside the entry's size, missed a partition that appeared behind the watermark, and could
  not replace a period without deleting the rows of the partitions not yet read. With the window as the unit the
  entry holds one `done_through`, a new partition is read in every later window, and a replacement deletes the
  period once, after all partitions of the window are staged (write, commit, then delete).
- **Where a partition ends.** With a cursor for each partition, a partition is read up to one granularity after its
  own live cursor (or `to`): the live run reads everything after it, and the rows dated at the cursor are read again
  so that a replacement of the window's period replaces them too. A window that begins at or after that end has
  nothing of the partition in it. A partition with no cursor is the live run's; with one shared cursor every
  partition is read through the range.
- **The claim.** `live_cursor_at_creation` of a per-partition cursor is the digest of the map, so the claim's
  byte-for-byte comparison (R2) still catches a live run that moved a partition between the check and the claim.
- **Cost.** The window's requests, pages and rows add up over its partitions, so the limits of a window bound all
  of them; a stream with many partitions takes a shorter `--step`.
- **Never written.** `cursor_states`, the parent floors and the owed-partition ledger stay as the live run left
  them (R1). The retry ledger of partitions that failed is not used by a repair: a failed window fails the run.
- **The plan.** It reports the partitions the manifest lists, the parents the rest come from, and the fewest
  requests (`windows × partitions`, three for each window of a job); it cannot bound pages or the parents' own
  requests, and says so.

## E. Write modes

| Write mode | Repair | `--dedup` |
| --- | --- | --- |
| `append` | Allowed. Each window appends its objects to the view, which the raw folder mirrors as an append (`providers/gcp/gcs/src/flat_parts.rs:890`). | All three values. |
| `append_deduped` | Designed, not in the first release. The window's rows would go through the deduplicating merge, which keeps the newest row of each key (highest cursor, then the current run). Each commit replaces the whole view, so the raw folder is copied again in full (`flat_parts.rs:920`), and a deduplicating output commits only at the end of a run (`docs/architecture/date-partitioning.md`). | Refused: the write mode decides. |
| `overwrite`, `overwrite_deduped` | Refused. | — |

An overwrite stream's folder holds one complete view, and the next run replaces it. A repair would either add
rows to a view that disappears at the next run, or replace the view with the range alone and lose everything
else. The raw folder of an overwrite stream holds the newest view only (decision on finding 4 of report R6), so a
repair has nothing to add to. Running the pipeline is the repair of an overwrite stream.

## F. The deduplication read

### Which folders a window opens

The `dt=` folder of a row is the UTC day of the value at the date partitioning's `source_path`, read from the
original record, or the run's ingestion day when that value is absent
([Date partitioning](date-partitioning.md), "Date selection and errors").

| Partitioning | Folders a window opens | When |
| --- | --- | --- |
| On the cursor field | The days the window covers. With `P1D` steps aligned on midnight, one. | When the window's first row of that day arrives. |
| On another field | The days of the window's rows, which only the rows tell. | When a row of that day first arrives. |
| None | The whole stream: one folder. | Once per run; kept across the run's windows. |

A key is looked for only in the folder the row is written to. This makes the read bounded and predictable. Its
cost is stated on the user page: a key that lives in another day is written again.

### What is read

- The source of truth is the committed view in the pointer, not the raw folder. The view's objects of a day are
  the objects whose staged path holds `partition_date=<day>` (`flat_parts.rs:212`, `staged_folder`). Reading the
  view is consistent with the generation the commit swaps on, covers rows whose raw copy is still pending, and is
  unaffected by compaction, which leaves the view as it is (`flat_parts/compaction.rs:7`).
- Each object is read by projection: the key columns only, plus the cursor column for nothing. A key path that is
  not a column (inside `_runnel_data_json`) makes the read include `_runnel_data_json`, because the key is then extracted the
  way the deduplicating merge extracts it (`common/formats/src/dedup.rs:503`, `value_at_output_path`).
- `when_changed` reads every column of the stream's own schema and computes a SHA-256 over the canonical JSON of
  those values, leaving out the `_runnel_…` columns.
- Keys compare as the deduplicating merge compares them: the canonical JSON of each key path's value, in key order,
  after decoding from the output column. A composite key is the tuple of its paths.
- Rows the repair commits are added to the folder's set as they are written, so a key the source returns twice is
  written once.

### Memory

- Each existing row of an open folder is charged 48 bytes (a 16-byte truncated SHA-256 of the key and the set's
  overhead), and 64 bytes with `when_changed` (a 16-byte content digest more). The charge counts against the run's
  memory budget (`--memory-limit-bytes`, `common/runtime/src/resources.rs:220`), shared with the sink's own buffers.
- The sets of a window's folders are dropped after the window commits, except for an unpartitioned stream, whose one
  set lives for the run.
- A charge that would pass the budget fails the window with `RNL-REPAIR-DEDUP-MEMORY`. The message names the folder
  (`dt=2026-03-14`, or the stream) and the setting. Nothing of the window is committed. A repair never switches to
  `none` by itself.
- A 128-bit digest makes a collision between two different keys negligible. A collision would skip one row; the
  digest length is the price of the memory bound.

### Rows without a key

- A row of the window with a missing or null key path fails the window with `RNL-DEDUP-PRIMARY-KEY-MISSING`, the
  code the deduplicating sink uses (`common/formats/src/dedup_sink.rs:298`).
- An existing row without a key cannot match. It is counted as `existing_rows_without_key` and reported.

### A key committed between the read and the commit

It cannot happen through Runnel. The repair reads a folder's keys while it holds the lease, and every writer of the
view holds the lease to commit: the live run, other repairs, adoption and repartition. The repair's commit swaps on
the pointer generation it read after verification, fenced by its own active run (`checkpoint.rs:56`). A writer
outside the protocol that moves the pointer makes the swap fail, and the window is read again by the next run.

## G. Plan

`plan` answers two questions: where the gap is, and what a run would do.

### Without the API

`--count metadata` reads the pointer and the stream's view segments only. Each view object is an `ObjectRef` with a
`records` count (`pointer.rs:213`) and a staged path that names its day. Per day, the plan sums objects and rows. It
reads no data file and makes no request.

- The start date is the cursor's `start` bound resolved as the live window resolves it (`window.rs:80`), with the
  same configuration. The plan prints the first day with rows, the days from the start date to it, the days without
  rows or with few rows inside the range, and the rows on days before the start date.
- When the partition column is not the cursor field, the days are partition days, and the plan says so in words and
  in `count.partition_is_cursor`.
- A stream without date partitioning has one folder. `metadata` then gives totals only. `--count data` reads the
  cursor column of each view object by projection and counts rows per UTC day of the cursor: storage reads, no
  request.

### With the API

`--count source` reads the range from the source with the same requests a run makes, under the same limits, and
counts rows per day; with `skip_existing` or `when_changed` it also runs the deduplication read and reports what a
run would write and skip. It writes nothing and claims no lease, so its comparison can be stale by the time a run
starts; the run decides again under the lease. A limit that stops it is reported as `partial`, with the day it
counted through.

### Output

Text for people and one JSON document for programs, specified field by field on the user page. `run_arguments` is
the exact argument set of `repair run`, and `gaps` lists each run of empty or low days as a range that can be planned
on its own.

## H. Maintenance afterwards

A repair adds parts to days that are closed and may already be compacted.

- **Numbering.** A day's counter never goes back (`flat_parts.rs:12` to `flat_parts.rs:17`), and compacted files do
  not take numbers. A repair's part of a compacted day takes that day's next number.
- **Prune** deletes published names outside the stream's current list (`flat_parts/prune.rs:59`). A repair's parts
  are in the list, so a prune that runs after their publication keeps them. See the finding below for a prune that
  runs during it.
- **Compaction** merges every Parquet file of a closed day, whatever its name (`flat_parts/compaction.rs:204`), and
  deletes only the files it listed, each at its listed generation (`compaction.rs:382`). A repair part published
  after the listing stays and is merged by the next compaction. A repair never changes the list's base, so the
  base check (`compaction.rs:370`) never abandons a compaction because of a repair.
- **Collection** treats repair objects as any committed object: referenced by the view and the history, never
  collected.

What an external table over the raw folder sees, for one day D of a repair:

| Moment | Files of D listed |
| --- | --- |
| Before the repair commits | The live files, or D's compacted file. |
| After the commit, before the copy | The same: the raw folder trails the pointer. |
| During the copy | The same, plus some of the repair's new parts of D. |
| After the copy | The same, plus all of them. Every row once. |
| During the next compaction of D | The same, plus the new compacted file, until the sources are deleted: merged rows can count twice, never fewer (as today, `docs/architecture/bigquery-readable-raw-layout-2026-11-20.md`). |
| After that compaction | One compacted file. Every row once. |

### Finding, corrected on the main line (unit 0): a prune during an append's publication

Designing H found a defect of the code at `1eb91744`: a publication that continued the list numbered the new
positions in memory and copied them before it wrote the record, so a prune that read the record before that write
did not hold the new names (`holds_current`, `flat_parts.rs:440`) and deleted them, and the publisher then recorded
the list as copied while the raw folder lacked those parts. The maintenance tick prunes every hour and is skipped
only for runs of its own service (`docs/operations/automatic-maintenance.md:49`), so a run on another instance, or a
repair started from a shell, could meet it.

Commit `e469ff89` corrected it, with another rule than the one this note first proposed (prune deleting only names
below each folder's first number). The publication now records the new positions' numbers before the first copy
(`flat_parts.rs:908` to `flat_parts.rs:921`, "recorded before any copy of them"), prune reads the record after it
lists (`prune.rs:49` to `prune.rs:54`), and a publication that continues an unfinished list sweeps, before it records
the list as whole, the names below each folder's first number that the list does not hold (`retire_below_first`,
`flat_parts.rs:1065`; the sweep at `flat_parts.rs:1029`). The three tests that prove it are
`a_prune_beside_an_append_keeps_the_part_that_append_has_copied`,
`a_prune_whose_listing_meets_a_publication_that_finished_keeps_its_part` and
`a_late_copy_below_the_lists_first_number_is_swept_by_the_next_publication`. A repair raises the exposure, because
it publishes appends to closed days that maintenance is pruning; the correction covers it, and test 3 below keeps a
repair's publication under it.

## I. Events and the companions

- **Events.** A repair window's commit adds a history entry like any commit, so the event publication covers it:
  one `runnel.row_written` event per written row, after the raw copy, at-least-once, with the stable identity of the
  row's raw ID (`docs/destination-events.md:130`). Skipped rows are not written and have no event. This is what the
  companions need: a derived table that is fed by events receives the repaired rows.
- **Telling them apart.** With `commit_notifications`, the `run.committed` event (`runnel/core/src/downstream_trigger.rs:9`,
  `pipeline_id`, `run_id`, `streams`) gains an optional `repair` object: `id`, `stream`, `from`, `to`. A consumer
  that ignores unknown fields is unaffected. Row events stay as they are: adding the run to a row event is the open
  decision recorded on finding 4 of report R6, and a repair does not take it.
- **No silent switch.** A switch would need the event cursor to skip chosen history entries, which it cannot express
  today (it moves past runs in order, `docs/destination-events.md:182`). It would also leave derived data without the
  repaired rows, which defeats the purpose. Not offered.
- **Readers through the pointer.** A `runnel-view` cursor reads only the objects after those it consumed while the
  consumed ones are still the first of the view (`docs/reference/sources/view.md:85`). A repair only appends, so Runnel Transform
  and Runnel Enrich inputs read the repaired rows as new rows, with no rewrite and no full re-read. A derived table that
  aggregates per day must recompute the days the repair touched; that is the derived pipeline's own logic.

## J. Adoption: `runnel-ops flat-parts --adopt`

### What it is for

Files produced outside Runnel (an export from the source's own tool, a rescue from another system) that hold rows of
a stream, to be made part of the stream so that every reader sees one stream.

### Where the files go: an inbox, not the raw folder

The files go under `raw/<raw_path>/_adopt/<raw_name>/[dt=D/]`. This changes the framing of the request, which placed
them in the stream's folder, for three reasons the code shows:

1. Prune deletes every `part-…` name outside the stream's list (`prune.rs:59` to `prune.rs:68`), and the maintenance
   tick prunes every hour. A file placed in the folder is deleted before anyone adopts it.
2. A foreign name at a folder's next number makes the next publication of that number fail with
   `published_name_taken` (`flat_parts.rs:750`, `flat_parts.rs:1005`), and the stream's raw folder stays pending until someone removes it.
3. Compaction merges foreign Parquet files of a closed day into the raw folder (`compaction.rs:1` to `compaction.rs:5`)
   without adding them to the pointer, so the raw folder and the pointer readers then disagree: a stream and a patch.

An inbox is outside every stream prefix: a raw name never starts with `_`
(`docs/architecture/bigquery-readable-raw-layout-2026-11-20.md`, layout rules), so prune, compaction and publication
never list it, and an external table over a stream's folder never reads it.

### What happens

Without `--apply`: list the inbox, check each file, print the result, write nothing. This is the default, as
`runnel-ops gc` lists unless `--delete` is given.

With `--apply`:

1. Check every file (below). One refusal refuses the whole adoption.
2. Claim the lease, as a run (`active_run`, run ID `adopt-<sequence>`).
3. Copy each file inside the bucket to the attempt's staging path,
   `staging/<pipeline>/<run>/<attempt>/stream=<stream>/[partition_date=D/]part-<n>.parquet`, with a source
   generation precondition equal to the generation that was checked. A changed file fails the copy
   (`RNL-ADOPT-FILE-CHANGED`).
4. Verify the staged copies (size and SHA-256 equal to the checked file), then commit them as one append to the
   stream's view, in one swap, with a history entry.
5. Publish: the copies take the next numbers of their days, as any append does. Numbering simply continues.
6. Record the terminal outcome and release the lease.

The inbox files stay. Adoption never deletes or moves a file. A second `--adopt` reports each file whose size and
SHA-256 equal a view object of its day as `already_present` and skips it, so a second `--apply` adopts nothing twice
without any extra state.

### Checks before a file enters the list

- **Name and folder.** Directly under the stream's inbox; under `dt=D/` with a valid day exactly when the stream is
  date-partitioned; the `.parquet` extension; nothing deeper.
- **Format.** The stream writes Parquet. Avro adoption is not in the first release.
- **Schema equal to the live output.** The file's Arrow schema, from its footer, equals the schema the stream's live
  writer produces, which is the schema of the empty part the writer encodes for the stream
  (`common/formats/src/parquet_encoding.rs:224`, `encode_empty_parquet`). Equal means: the same field names, in the
  same order; the same data types, including timestamp unit and time zone, decimal precision and scale, and nested
  children; the same nullability; the same `PARQUET:field_id` of every field (`parquet_encoding.rs:84`); and file
  key-value metadata `runnel.pipeline_id` and `runnel.stream_index` equal to the pipeline's and the stream's
  (`common/formats/src/format_sink.rs:595`). `runnel.run_id`, `runnel.attempt_id` and other keys are not compared.
- **Output identity.** The stream's committed view has the identity that its documents compute now. Otherwise the
  stream itself is in another identity, and adoption is refused (`RNL-ADOPT-IDENTITY-MISMATCH`).
- **Partition value.** Every row's `_runnel_partition_date` equals D, read by projection.
- **Raw ID.** Every row has a non-null `_runnel_raw_id`, unique within the file. Events use it as the row's version
  (`docs/destination-events.md:130`), so a missing or repeated one would merge or lose events.
- **Generation pinned.** The listing gives each file's generation; every check reads that generation; the copy to
  staging carries it as a precondition.

### What it does not check

Rows of a file that repeat rows already in the stream. The text output says so before the list of files, and the
JSON carries `rows_compared: false`. `--check-keys` runs the deduplication read of F for each file's folder and reports
how many rows of each file have a key that the folder holds; it adopts nothing. Raw IDs are not compared with the
stream's, so an external raw ID equal to one Runnel wrote gives two rows the same event identity.

### Flags together

`--adopt` conflicts with `--prune` and `--compact`, so each invocation does one thing and no order between them has to
be learned. Run adoption first, then prune and compaction in their own invocation if wanted.

## K. Diagnostics

The new codes, each with when it happens, what the user sees and what to do, are on the user page
([Diagnostics](../reference/repair.md#diagnostics)). They go through the diagnostic registry, and the generated
reference is regenerated, in the unit that first emits each code. Run outcome codes (`pipeline_active`,
`commit_outcome_unknown`, `lease_lost`) keep their existing meaning, and a repair adds none: stopping for a live run is
`stopped_by: yield` in a succeeded run, not an error.

## L. Tests

"Local" runs with the in-memory stores and fakes of the repository, with no container. "Emulator" needs the storage
emulator. "Service" needs a real bucket and BigQuery, is written `#[ignore]` with the reason, and runs in the hosted or
manual proof.

The requirements list, made precise:

1. **A crash between stage and commit.** Local. A fake source returns 3 day windows of 2 rows each (keys 1 to 6).
   The control store fails the commit swap of window 2 after the objects of window 2 are staged. Assert: the view
   holds keys 1 and 2 once; `done_through` is window 2's start; window 2's staged objects exist and are unreferenced;
   `cursor_states` is byte-identical to its value before the repair. Expire the lease, run the same repair again.
   Assert: the view holds keys 1 to 6 once each; `status` is `complete`; the first attempt's window 2 objects are
   returned by `unreferenced_staging` once older than `min_age`. Variants: the swap applied with its answer lost
   (`commit_outcome_unknown`, then keys 1 to 6 once); cancellation between staging and the swap; a lost lease while
   reading window 2.
2. **A run concurrent with the live run.** Local, two threads on one in-memory store. The repair holds the lease
   and reads window 1. A live run claims: assert `pipeline_active` and a yield request. The repair commits window 1
   and ends with `stopped_by: yield`. The live run claims and commits keys after the live cursor. The repair runs
   again and finishes. Assert: the live cursor moved only by the live run's commit; the repair entry was written only
   by repair runs; every key is in the view once; the raw folder numbers continue across both writers without a gap
   that reuses a number. Emulator variant with two processes.
3. **Prune, compaction and collection after the repair.** Local and emulator. Day D holds parts 0 to 2, compacted
   into one file. A repair adds 2 rows to D. Run `--prune`: nothing deleted. Run `--compact`: the compacted file and
   the new part merge; rows equal 3 parts' rows plus 2. Run `gc --delete`: only the staged objects of a failed attempt
   are deleted. Assert the rows of D read through the pointer and through the raw folder are equal.
   A second case, which the main line's correction of unit 0 made pass (H, finding): a prune that reads the record while
   a repair's publication copies its parts; assert the parts survive and the record's `verified` matches the folder.
4. **Reading through BigLake.** Service, ignored. An external table with Hive partitioning over the raw folder; a
   repair of one day with a gap; `COUNT(*)` per `dt` equals the pointer's rows per day before compaction, after the
   repair, and after compaction.
5. **Schema equality with the live output.** Local. A live part and a repair part of the same stream: equal Arrow
   schemas, equal field IDs, equal `runnel.pipeline_id` and `runnel.stream_index`; the view's identity is unchanged
   by the repair commit; a repair under a scope-bound composition stream keeps the live identity (the window bounds do
   not reach `config`).

Added by these answers:

6. **R1 everywhere.** Local. For every crash case of test 1 and for test 2, `cursor_states` before and after each
   repair commit are byte-identical, and the next live run starts from the same cursor.
7. **Range cutting.** Local. Half-open bounds, the last partial window, a date cursor refused at noon with the nearest
   exact instants named, a step longer than the manifest's refused, a shorter step accepted, a change of step between
   two runs of one repair continuing at `done_through`.
8. **Rows outside the range.** Local. A source that ignores the end bound: rows after `to` are dropped and counted.
   A row without a cursor value fails the window and commits nothing.
9. **`skip_existing`.** Local. Exact counts: 10 existing keys in D, a window returning 12 rows of which 4 exist →
   8 written, 4 skipped; the same key twice in one window → written once; a key existing only in another day → written
   (documented limit); a null key in a new row → `RNL-DEDUP-PRIMARY-KEY-MISSING`, nothing committed; an existing row
   without a key → counted; a composite key; an integer key matching its integer.
10. **`when_changed`.** Local. Unchanged row skipped; changed value written as a second version; `_runnel_` columns
    differing alone do not count as a change.
11. **Memory.** Local. A folder whose keys pass a small `--memory-limit-bytes` fails the window with
    `RNL-REPAIR-DEDUP-MEMORY` naming the folder; nothing committed; no row written as if `none`.
12. **Identity and idempotence.** Local. The same arguments continue; another range starts another repair; a manifest
    change gives a new key and an overlap refusal; a complete repair answers `complete` with zero HTTP requests; after
    abandon, the same command starts a new repair with a new ID.
13. **Abandon.** Local. Open → removed, committed rows stay; running → `RNL-REPAIR-RUNNING`; unknown ID → exit 1.
14. **Pointer version.** Local. A golden version 11 pointer; a binary limited to version 10 refuses it; a pointer with
    `repairs` at version 10 is refused; the invariants of the state contract each refused when broken.
15. **Plan without the API.** Local. `--count metadata` makes zero HTTP requests and reads no data object (count the
    store's reads); empty and low days flagged; start date, first day with rows, days missing before it and rows
    before the start date reported; the JSON field names match a golden file; `run_arguments` run unchanged.
16. **Refusals before the first request.** Local. One test per row of D and E, each asserting the code and zero
    requests and zero writes.
17. **A split after a delivered page.** Local. The refusal of the integrity corrections applies inside a repair
    window; the entry and the view are unchanged.
18. **Events.** Local with the events feature. A repair commit produces one row event per written row and none for a
    skipped row; `run.committed` carries `repair`.
19. **Yield.** Local. The request is written only when the holder is a repair; the repair stops at the window boundary;
    a `--max-runs` chain waits for the live run, and stops waiting after one deadline.
20. **Adoption.** Local and emulator. Each check refused with its code; a file replaced between check and copy →
    `RNL-ADOPT-FILE-CHANGED`, nothing committed; accepted files published under the next numbers; prune and the
    maintenance tick never list the inbox; a second `--apply` reports `already_present`.
21. **MCP.** Local. The four tools exist with closed input schemas, the two writing tools only with
    `--allow-effects`.

## M. Not in the first release

- `write_mode: append_deduped` (designed in E).
- Destinations other than GCS with `layout: flat_parts`. The port below is designed; no other destination implements it.
- `files` blocks, incrementing and sync-token cursors, and `StateSwitchStream`. (Child streams, partition routers,
  asynchronous jobs and APIs that take no window bound were added in 0.1.7.)
- Deduplication read of Avro output, and adoption of Avro files.
- Reading a repair's windows in parallel.
- Repairs started by `runnel serve`.
- A run identity on row events, and a switch to keep a repair silent.
- Updating or deleting rows. A repair only adds.
- A key comparison across days.

## The destination port

A destination takes part through one port, so the design does not close the door on the others:

```rust
/// What a destination does for a repair. Every method runs under the pipeline's lease.
pub trait RepairDestination {
    /// Whether this stream can be repaired here, and the refusal otherwise.
    fn repair_support(&self, stream: usize) -> Result<(), Diagnostic>;
    /// Rows and objects per partition day, from metadata only.
    fn day_inventory(&mut self, stream: usize, days: DayRange) -> Result<Vec<DayCount>, RepairError>;
    /// The key digests (and content digests) of one folder, within a memory budget.
    fn existing_keys(&mut self, stream: usize, folder: &Folder, read: KeyRead, budget: &mut Budget)
        -> Result<KeySet, RepairError>;
    /// Commit one window's staged rows and the entry's new progress atomically.
    fn commit_window(&mut self, window: StagedWindow, entry: RepairEntry) -> Result<Committed, RepairError>;
}
```

- **Object destinations** (GCS in both layouts, the local directory): the pointer holds the entry, `existing_keys`
  reads the view's objects by projection, `commit_window` is the pointer swap, and flat parts publication follows. The
  local directory and the GCS staging layout need no other code than tests; they are left out of the first release only
  to keep its proof small.
- **Database destinations** (DuckDB today, PostgreSQL and MySQL being written): the entry lives in the control tables
  where the destination keeps its pointer, and `commit_window` is one transaction. `skip_existing` is an anti-join in
  the statement that moves staged rows into the table (`INSERT … SELECT … WHERE NOT EXISTS (… same key …)`), so
  `existing_keys` is not called and no key set is held in memory. `when_changed` compares a content digest column in
  the same statement.
- **BigQuery** commits a checkpointed run's windows only with the run, so its repair would commit per run, not per
  window.
- A destination that does not implement the port is refused by `repair plan` and `repair run` before anything is read,
  with `RNL-REPAIR-DESTINATION-UNSUPPORTED`.

## Alternatives rejected

- **A second pipeline with its own `start_date` and `end_date`.** This is how a historical period is read today. It
  changes the output identity under scope-bound composition, so its files cannot join the live view
  ([Window bounds in the output identity](window-bounds-in-identity-2026-11-24.md)), and its own cursor is a second
  live cursor.
- **Resetting the live cursor** (`runnel state reset`). It extracts everything again from the start and, in `append`,
  repeats every row already there.
- **State in a record of its own.** Two writes where one is atomic: a crash between them repeats a window.
- **Carrying staged objects across runs, as continuation does.** It needs collection to protect them, and that path
  had two loss defects in the integrity review. A window is short; reading it again is cheaper than protecting it.
- **Writing parts directly to the raw folder.** Readers through the pointer (Runnel Transform, Runnel Enrich, `runnel-view`) would never
  see them, and prune would delete them.
- **Comparing keys in the raw folder.** The raw folder trails the pointer and compaction rewrites it; the view is the
  authority and does not move under compaction.
- **Comparing keys across the whole stream for every stream.** Its memory grows with the stream's history, not with the
  window. Kept only for unpartitioned streams, where the stream is the folder.
- **`when_changed` by cursor value.** Cheaper (key and cursor columns only), but it misses a change that keeps the
  cursor, which is what a corrected extraction often is.
- **`when_changed` by comparing all columns.** Exact, but it holds whole rows in memory. The digest holds 16 bytes.
- **The live run waiting for the repair to yield inside its claim.** It would hold a `serve` slot idle, and the claim
  path has no wait today. The next tick is enough.
- **Preemption through the pointer.** A non-holder's pointer write fails the holder's next swap.
- **Defaults on `repair run`.** Two ways to name one range, and a range that depends on when the command runs. Only
  `plan` resolves defaults.
- **Several streams per command.** Each stream has its own start date and live cursor, so one `--from` and `--to`
  cannot serve several streams without defaults per stream.
- **Adoption in place, files in the stream's folder.** Prune, the maintenance tick, publication and compaction all
  treat those names already (J).

## How the integrity findings shape the design

| Finding | Where a repair would meet it | Answer |
| --- | --- | --- |
| R6-1, R8-2: collection deletes a carried part of a resumed attempt, also across clock skew | Carrying staged windows across runs | Nothing is carried (C). |
| R6-3, R8-3, R8-4: a request-window split after a delivered page replays rows | Every repair window | The corrected refusal applies; `--step` is the narrowing that needs no document change (C). |
| A15: publication to the raw folder cut by the lease and left pending | The copy after each window | Any later run, or `runnel-ops flat-parts`, finishes it from the pointer; the run reports it in `publication_warnings` (C, table). |
| R6-4, A15 decision: events announce committed rows; an overwrite stream's raw folder holds the newest view | Events of repaired rows | Repairs are append only (E); their events are ordinary append events (I). |
| R6-5: an ambiguous commit | A window's swap | The progress is in the swap, so the next run reads the pointer and knows (C, table). |

## Sentences to change

Each sentence below calls a catch-up of the live cursor a backfill. The unit that ships `repair` changes them to say
catch-up, so that "repair" and "catch-up" each have one meaning.

| Where | Today | Change to |
| --- | --- | --- |
| `runnel/cli/src/commands/run.rs:62` (help of `--max-runs`) | "a backfill continues in this process" | "a catch-up continues in this process" |
| `common/runtime/src/result.rs:542` (printed by `runnel run`) | "Windows remain: the next run continues this backfill from its cursor." | "Windows remain: the next run continues this catch-up from its cursor." |
| `runnel/core/src/commit/run_manifest.rs:70` | "the backfill continues with the next run" | "the catch-up continues with the next run" |
| `common/runtime/src/progress.rs:2` | "a long backfill shows how far it" | "a long catch-up shows how far it" |
| `runnel/core/src/execution/runner/parallel_windows.rs:1` | "Reading a backfill's datetime windows in parallel" | "Reading a catch-up's datetime windows in parallel" |
| `runnel/core/src/execution/runner/stream.rs:1113` | "backfill's windows can be read by a pool" | "catch-up's windows can be read by a pool" |
| `runnel/core/src/execution/runner/checkpoints.rs:383`, `:407`, `:411`, `:479`, `:578` | `is_backfill_limit`, `stop_child_backfill`, "long backfill" | `is_catch_up_limit`, `stop_child_catch_up`, "long catch-up" |
| `runnel/core/src/commit/schema_docs.rs:180` | "a window backfill and its live" | "a bounded catch-up pipeline and its live" |
| `common/formats/src/lib.rs:670` | "while a backfill makes a sixteenth" | "while a catch-up makes a sixteenth" |
| `runnel/cli/src/commands/serve/multi.rs:11` | "keep a long backfill from taking the slots" | "keep a long catch-up from taking the slots" |
| `runnel/cli/src/commands/serve/project.rs:9`, `:15`; `runnel/core/tests/document_schemas.rs:664`, `:667` | class `backfill` | class `catch-up` |
| `docs/source-execution.md:115` | "it gains the backfill over several runs" | "it gains the catch-up over several runs" |
| `docs/source-execution.md:150` | "so a backfill finishes over several runs" | "so a catch-up finishes over several runs" |
| `docs/operations/cloud-run-scheduling.md:135`, `:137`, `:140` | "A multi-day backfill runs as …", "while the backfill is not done", "until the backfill is done" | "catch-up" in each |
| `docs/operations/cloud-run-scheduling.md:312`, `:316` | class `backfill` | class `catch-up` |
| `docs/operations/run-status-and-logs.md:93` | "A backfill …" | "A catch-up …" |
| `docs/operations/run-status-and-logs.md:480` | "(for example `end_date` on a backfill)" | "(for example `end_date` on a bounded catch-up pipeline)" |
| `docs/architecture/multi-pipeline-serve-2026-11-21.md:25`, `:31`, `:76`, `:78`, `:157` | class and prose `backfill` | `catch-up` |
| `docs/operations/runnel-config-outside-image.md:73` | "Independent backfill `--from` and `--to` arguments are not implemented yet" | "A named range is repaired with `runnel repair` (see the repair reference)." when the commands ship |
| `docs/operations/orchestrators.md:38` | "for long runs/backfills" | "for long runs and repairs" |
| `docs/operations/source-identity.md:98` | "unless it is backfilled again" | "unless it is extracted again" |

Historical notes (`docs/architecture/window-bounds-in-identity-2026-11-24.md`,
`checkpoint-partitioned-streams-2026-11-23.md`, test names) keep their wording: they record what was decided then.
Runnel Enrich's `--backfill` is another product's flag with another meaning; renaming it is a separate decision.

## Implementation plan

Each unit can be written, reviewed and tested alone, in this order. Sizes: S up to about 150 changed lines of
production code, M up to about 400, L above.

| Unit | What | Files | Closed by tests | Size |
| --- | --- | --- | --- | --- |
| 0 | Done on the main line (`e469ff89`): a list's new numbers are recorded before the first copy, prune reads the record after it lists, and a continued publication sweeps what a late copy left (H, finding). | `providers/gcp/gcs/src/flat_parts.rs`, `providers/gcp/gcs/src/flat_parts/prune.rs` | Three tests of the commit, named in H | S |
| 1 | State: `repairs`, `RepairEntry`, `active_run.repair_id`, `CommittedRun.repair_id`, pointer version 11, invariant checks, golden fixtures. | `runnel/core/src/commit/pointer.rs`, new `runnel/core/src/commit/repair.rs`, `commit/archive.rs`, `commit.rs` | L-14 | M |
| 2 | Done: offline resolution: range parsing and alignment, step rules, eligibility (D, E), start date, live cursor bound, the key, the entry's disposition. | new `runnel/core/src/execution/repair_range.rs`, `execution/request.rs` (the start-bound and config-key reads) | L-7, L-16 | M |
| 3 | Done: the repair commit: claim with an entry, window commit without `cursor_states`, progress-only commit, terminal guard, abandon. | new `runnel/core/src/commit/repair_commit.rs`, `commit/lease.rs`, `commit/checkpoint.rs` (the swap a checkpoint and a window share), `commit/publish.rs` (shared view append, terminal guard) | L-1 at the commit level, L-6, L-13 | L |
| 4 | Done: runner: the range's windows instead of `cursor_intervals`, filter to the window, window commit hook, flat parts publication per window (the yield check is unit 6). | new `execution/runner/repair.rs` and `execution/execute_repair.rs`; `runner/read_window.rs` (the filter), `runner/stream.rs`, `runner/checkpoints.rs`, `execution/lease.rs`, `execution/ports.rs`, `execution/execute_commit.rs` | L-1 end to end, L-5, L-8, L-17 | L |
| 5 | CLI: `repair run`, `list`, `abandon`, with `--dedup none` only, text and JSON, exit codes. | new `runnel/cli/src/commands/repair.rs`, `runnel/cli/src/main.rs`, `common/runtime/src/result.rs` | L-12, L-13, CLI golden JSON | M |
| 6 | Done: yield request: written by a live claim that meets a repair, read by the repair, chain wait. | `runnel/core/src/commit/run.rs`, `commit/repair.rs`, `runnel/cli/src/commands/repair.rs` | L-2, L-19 | M |
| 7 | Deduplication read: key sets by projection from the view, memory charge, filter stage, `skip_existing` and `when_changed`. | new `common/formats/src/repair_keys.rs`, `common/formats/src/dedup.rs` (shared key extraction), sink filter in `runnel/core/src/execution/runner/` | L-9, L-10, L-11 | L |
| 8 | Done for `--count metadata`: `repair plan`: metadata, data and source counts, start date report, gaps, JSON. | `runnel/cli/src/commands/repair.rs`, `runnel/core/src/commit/view_segments.rs` (read use) | L-15 | M |
| 9 | Events: `repair` in `run.committed`; documentation of events. | `runnel/core/src/downstream_trigger.rs`, `runnel/core/src/events/publish.rs`, `docs/destination-events.md` | L-18 | S |
| 10 | Adoption: inbox listing, checks, `--apply` commit, `--check-keys`. | `runnel/ops/src/commands/flat_parts.rs`, new `providers/gcp/gcs/src/flat_parts/adopt.rs` | L-20 | L |
| 11 | MCP tools. | `runnel/mcp/…`, `docs/operations/mcp.md` | L-21 | S |
| 12 | Catch-up wording (table above) and the delivery guarantees page. | the files of the table, `docs/reference/delivery-guarantees.md` | Repository text tests | S |
| 13 | Emulator tests and the ignored BigLake proof. | `providers/gcp/gcs/tests/…` | L-2, L-3, L-4, L-20 emulator variants | M |
| 14 | `append_deduped` repairs. | `runner/`, `common/formats/src/dedup_sink.rs` | New tests per E | M |

Units 0 to 8 make the first release. Unit 0 and the integrity corrections are merged; units 1 to 3 are the first to
build.

## Open questions

Each has a recommendation.

1. **The name.** `repair` also names the run index repair of `runnel-ops history index`, and Runnel Enrich keeps a
   `--backfill` that fills analysis fields. Recommendation: keep `repair` for the command group; it is a separate
   binary from `runnel-ops history`.
2. **One stream per command.** The request allowed several `--stream`. Recommendation: one, because each stream has its
   own start date and live cursor, and the one-path rule forbids defaults on `run`.
3. **The adoption inbox.** The request placed adopted files in the stream's folder. Recommendation: the inbox (J), for
   the three reasons there.
4. **`when_changed`.** Recommendation: a content digest over the stream's own columns. The cheaper cursor comparison
   misses corrections that keep the cursor.
5. **APIs with a start bound only.** Recommendation: refuse in the first release; later, an explicit choice to read to
   the present and drop later rows, priced by `plan`.
6. **Silent repairs.** Recommendation: none; derived data needs the rows, and the event cursor cannot skip entries.
7. **Repeating a complete range.** Recommendation: `abandon`, then the same `run` (one path, two explicit steps),
   rather than a flag on `run`.
8. **Scope.** Recommendation: also accept the GCS staging layout and the local directory in the first release, since
   their path is the same pointer swap and the local directory makes the end-to-end tests run without an emulator.
9. **Value spelling.** The request wrote `skip-existing`. The command line spells values in snake case elsewhere
   (`runnel init --mode full_refresh`, the write modes), so this note uses `skip_existing` and `when_changed`. Recommendation: snake
   case.

## Unit 3 as built

Where the code made the design more exact (no change to the commit order, to an object path or to a destination
trait):

- **The claim derives the run ID.** `claim_repair_run` reads the pointer, finds the entry by key, and takes the run
  ID `repair-<id>-<runs + 1>` (`repair-<next>-1` for a new entry) from it. `claim_once` applies the entry in the
  claim's own swap and proves the ID against the pointer it writes over, so two claims of one repair race on one
  compare-and-swap and the loser reads again. A complete entry is answered without a claim or a write. The
  claim refuses a pointer whose live cursor is not byte for byte the value the resolution judged
  (`ConcurrentModification`, so the caller resolves again) and a view under another output identity.
- **Window and checkpoint share one swap.** `commit_checkpoint` was cut in two: the part that proves the run, owner
  and fence with a live lease, builds the next pointer through a transition, and writes it with the retry and the
  lost-answer read-back, is now `swap_active_run`. `commit_repair_window` is the second caller. A swap that carries no
  object records progress alone, and writes no history entry.
- **The run's own terminal commit is guarded.** While a repair run holds the lease, `prepare_incremental_with_view`
  refuses a prepared stream that carries an object or a cursor checkpoint, and `prepare_full_refresh` refuses any.
  Rows reach the view only through `prepare_repair_window`, in the swap that moves `done_through` (R1, R2 and R3 of
  the state contract). A repair run that committed no window releases the lease as an idle run does, with no
  terminal record.
- **Abandon is one swap on an idle pointer.** The design said a claim and a commit. It takes no lease: it removes
  the entry in one compare-and-swap and refuses while any run holds the pipeline, which is the design's rule
  that a repair whose run holds the lease is refused. The counter stays, so an abandoned ID is never reused.
- **New errors.** `RepairLimit`, `RepairOverlap`, `RepairNotFound` and `RepairRunning` are `CommitError` variants
  whose codes are `RNL-REPAIR-LIMIT`, `-OVERLAP`, `-NOT-FOUND` and `-RUNNING`. Other outcomes keep their codes:
  a lease held is `pipeline_active`.

What unit 4 (the runner) will need from this:

1. Cut windows with `RepairResolution::window_from`; pass each window's `request_start` and `request_end` as the
   interval, bypassing the `config` bounds, the lookback and the client-side or data-feed window filter, and filter
   the window's records to `[begin, end)` (`RepairResolution::locate`), counting the others in `rows_outside_range`.
2. Stage a window's rows as an ordinary attempt does, then call `commit_repair_window` with the window's counts and
   `done_through = window.end`; call it with no object to record quiet windows before the run ends or yields.
3. End the run with the ordinary terminal commit and an empty prepared stream (no object, no cursor checkpoint).
4. Publish a window's objects to the raw folder after each swap, as a live checkpoint does.

## Unit 4 as built

Where the code made the design more exact (no change to the commit order, to an object path or to a destination
trait):

- **`cursor_intervals` is not touched.** The runner branches before it: `read_partition_windows` hands a stream
  that is the plan's repair to `read_repair_windows` (`runner/repair.rs`), which cuts its windows with
  `RepairResolution::window_from` and passes each window's `request_start` and `request_end` as the interval of its
  requests. The configured bounds, the lookback, the committed cursor and the client-side or data-feed window are
  not read, so the repair needs no change in `window.rs` and cannot be reached by a configuration key.
  `restore_boundary` returns for a repair, so no row is skipped for sharing the live cursor's value.
- **The plan carries the repair.** `ExecutionPlan::set_repair` gives a plan its `RepairResolution`;
  `execute_repair_and_commit` is the entry. A complete repair is answered without a claim. Any other run goes
  through the same `execute_and_commit` as a live one, which claims with `claim_repair_run` instead of
  `claim_selected_run` when the plan has a repair. The plan must select the repair's stream alone, as an
  incremental `append`, and the sink must commit window by window through the control store
  (`wants_checkpoints`); anything else is `Configuration`, refused before the lease is claimed.
- **The run ID comes from the resolution.** A sink names its staging area with the run ID, and the sink is built
  before the claim, so the claim could not be the first to learn the ID. `RepairResolution::run_id` carries the ID
  the pointer read for the resolution derives, `RepairClaimRequest::expected_run_id` carries it to the claim, and
  the claim refuses a pointer that derives another (`ConcurrentModification`) before it writes. The state contract
  says the same.
- **The filter has three outcomes.** `RepairResolution::judge` keeps a record in `[begin, end)`, leaves a record
  that lies elsewhere in `[from, to)` to its own window, and counts a record outside the range in
  `rows_outside_range`. The design counted every dropped record; a boundary record of an API whose end bound is
  inclusive is in the range, so it is not a loss. A record without a cursor value, or with one the date format
  cannot read, fails the window (`RNL-REPAIR-CURSOR-MISSING`, now emitted and registered).
- **Quiet windows are flushed before the run ends.** A window that stages no object adds its progress to what the
  runner carries in memory; the next window that stages an object commits it with them, and the windows left over
  after the last one are committed by a progress-only swap before the run's terminal commit. The terminal commit is
  then an ordinary one: no object, no cursor.
- **The history holds an entry per window.** Each swap adds an entry under the repair, as the entry's design said,
  and the terminal commit adds one more, so a repair of three windows leaves four entries under its ID.

What unit 5 needs from this: narrow the pipeline document to the repair's stream before compiling the plan;
resolve, then name the sink's staging area with `resolution.run_id`; call `set_repair`, then
`execute_repair_and_commit`; read the run's report (`report.repair`: windows read, counts, `done_through`) for the
output. A resolution made against an older pointer than the claim reads comes back as `ConcurrentModification`,
and the command resolves again.

## Unit 5 as built: the destination port the command layer reads

Unit 5 added `runnel repair plan|run|list|abandon`. What differs from the plan this section replaced:

- **Where a run reaches a destination.** `commands/run.rs` and `commands/repair/*` share one load, `commands/open.rs`
  (`open_pipeline`), so a repair is refused for the same reasons, in the same order, as a run. A repair is a run whose
  plan carries a `RepairResolution`: `DestinationRuntime::run` is the one entry, and
  `run_object_with_destination_pins` (`core/src/commit/run.rs`) calls `execute_repair_and_commit` when
  `loaded.plan.repair()` is set. The sink is built with checkpoints on for a repair
  (`common/runtime/src/object.rs`). There is no separate `repair` method on the port.
- **The port.** Two methods on `DestinationRuntime`, each with a default that refuses:
  - `repair_support(&self, loaded) -> Result<(), &'static str>`: the default answers
    `RNL-REPAIR-DESTINATION-UNSUPPORTED`, and `resolve_repair` is never reached. GCS answers yes only for
    `layout: flat_parts`. The `local` runtime also answers yes, which the specification did not ask for: it lets the end-to-end
    tests run without a cloud. A database runtime answers when it implements the next method and a per-window transaction.
  - `open_control(&self, ControlInvocation) -> Result<Box<dyn CommitControlPort>, &'static str>`: what `plan`, `list` and
    `abandon` read the pointer through, since they start no run. GCS returns `GcsObjectStore` under the destination prefix;
    `local` returns the store of the directory, or `pipeline_not_found` when the directory does not exist yet.
    `Box<dyn CommitControlPort>` implements `CommitControlPort` by forwarding, so the commit code takes it unchanged.
- **The plan is narrowed to the stream.** `load_pipeline_stream` filters the pipeline's `streams` selection to the
  stream named by `--stream` and recomputes the canonical bytes; `pipeline_sha256` is the digest of the file and does not
  change. A name the pipeline does not select leaves the selection as it was, and `resolve_repair` refuses it with
  `RNL-REPAIR-STREAM-NOT-SELECTED`.
- **Defaults live in the engine.** `ExecutionPlan::repair_defaults` returns the start date, the live cursor, the manifest's
  step and the primary key; the command resolves `--from`, `--to`, `--dedup` and `--step` from it and keeps the basis of each
  for the plan's output. Only `plan` resolves a default.
- **Stops.** `RepairRunReport.stopped` carries `window_limit` (the run read `--max-partitions` windows), `deadline` (no work
  time left for another window) and `yield`. All three end the run cleanly between two windows. After a deadline
  stop the quiet windows still carried in memory are not committed, and the report is rolled back to what was committed. A
  limit reached inside a window fails the run; the window is read again. The value `limit` of `stopped_by` in the
  specification is therefore never emitted, and the documentation no longer lists it.
- **Abandon is not a run.** `abandon_repair` is one conditional swap of the pointer, on an idle pipeline. It takes no
  lease and writes no run record, so `abandon --json` returns `run_id: null`. The specification text that said it
  takes the lease for a short commit is corrected.
- **Stream label.** The JSON `stream` field is the label (`name` or `namespace/name`), as text output; the state contract
  keeps the key tuple.
- **Completed in units 7 and 8.** `--dedup skip_existing` and `when_changed` and `--count data|source` are now implemented; a claim that finds the pointer changed under `resolve_repair` surfaces as a failed run (`commit_failed`), and the command does not resolve again by itself.
- **Output contract.** The rows of a window are one commit unit. `read_repair_windows` in
  `core/src/execution/runner/repair.rs` carries a marker comment (`OUTPUT CONTRACT (repair rows)`) where a window's rows
  would take `_runnel_loaded_at` once per window and `_runnel_metadata_json` with `run_id` and `origin_type = "repair"` (the other value is `run`). Nothing of that contract is built here.

## Unit 6 as built: yielding between a repair and the live run

- **The request.** `commit/repair_yield.rs` holds the object of the state contract: `write_yield_request` (one
  compare-and-swap on the generation read, or a create; a lost swap is a success, since the winner wrote the same kind of
  request), `read_yield_request` (an unreadable object is no request, so it never holds a repair back) and
  `yield_satisfied`.
- **Who writes it.** `claim_once` (`commit/lease.rs`) writes the request when a claim that is not a repair finds a repair
  run holding an unexpired lease. Every such claim does, including the claims of the maintenance commands of `runnel-ops`,
  since each one is refused for the same reason and a repair that steps aside serves them too. A failed write changes
  nothing for the caller, which is refused as before. The pointer is never written.
- **Who reads it.** `LeaseSupervisor::repair_yield_requested` reads the object once per window the run starts after its
  first. The request counts when `requested_at` is later than the run's own claim. The first window of a run is always
  read, so a repair that is asked again and again still advances. The run ends cleanly between two windows with
  `RepairStop::Yield`, the quiet windows it carried committed, and `stopped_by: yield`. A read that fails answers "no
  request": the request is a courtesy, and a store that fails fails the next commit as well.
- **Satisfied.** A request is satisfied when the run that holds the lease is not a repair and was created after
  `requested_at`, or when the newest terminal outcome of a run that is not a repair, read through its run manifest, was
  created after it. A record that cannot be read leaves the request unsatisfied. This differs from the state contract in
  one detail: the contract also names `history`, whose entries carry no time, so only `active_run` and the terminal outcomes
  are read.
- **The chain.** After a run that yielded, `repair run --max-runs` waits (`wait_for_yield_satisfied`, polling every 2
  seconds) until the request is satisfied, one deadline of the repair has passed or the command is cancelled, then claims
  again. A wait that ends by the deadline does not fail the chain: the next claim reports `pipeline_active` if the live run
  still holds the pipeline.

## Unit 8 as built: the plan's counts from file metadata

- **Counting.** `commit/view_counts.rs` sums a stream's view (inline objects and segments, through `view_objects`) by the
  `partition_date=` segment of each object path. An object with no such segment, or two, or a date that is not canonical,
  is counted as undated. `analyze_days` reads those counts over the range: the empty and low days against the median, the
  gaps clipped to the range, the first day with rows, the days missing before it and the rows before the start date.
- **Not date-partitioned.** The plan lists the range's days with no count, gives the whole stream's totals and warns. It
  does not guess a day from the cursor, which the paths do not carry.
- **The command.** `plan` reads the pointer once, from the store behind the destination's port, and counts from that
  pointer, so the counts and the resolution see one state. `RepairDefaults::partition_source_path` says which field the
  stream's partitioning reads, so `partition_is_cursor` compares it with the cursor field.
- **Completed.** `--count data` and `--count source` are now implemented using the committed-row decoder and read-only runner path. The test that counts the store's reads and proves that no data object is read (L-15) is
  proved at the unit level only: `count_view_by_day` takes the store and reads segments, never an output; the command-line
  test proves zero source requests.
