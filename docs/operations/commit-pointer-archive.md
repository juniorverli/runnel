# Commit pointer archive

Each connection's commit pointer, `connections/<connection_id>/commit-pointer.json`,
stays bounded no matter how many runs the connection has committed. The pointer
keeps only its newest committed-history entries, terminal outcome refs, and state
reset audits. Older entries move into immutable archive segments that the pointer
reaches through its `archive_head`. Nothing is dropped.

Control paths on this page (`connections/...`, `runs/...`, `commits/...`, `outcomes/...`,
`maintenance/...`) are logical. In a GCS bucket each is the object `[<prefix>/]_runnel/<path>`, under
the hidden root of the destination's prefix; every tool takes that prefix from the connection
documents or from `--prefix`, and refuses with `connection_not_found` when no commit pointer is
there (see [BigQuery-readable raw data](../architecture/bigquery-readable-raw-layout-2026-11-20.md#layout)).

## Where segments live

Segments are stored under the connection's control prefix:

```text
connections/<connection_id>/pointer-archive/<sequence>-<sha256>.json
```

- `sequence` is 1 for the oldest segment, and each newer segment adds one.
- `sha256` is the digest of the segment's exact bytes, so the path is
  content-addressed.

A segment contains:

- `schema_version` (1)
- `connection_id`
- `sequence`
- `parent`: a ref to the next-older segment (path, generation, sha256, bytes,
  sequence), or `null` for the oldest segment
- the moved `history`, `terminal_outcomes`, and `state_reset_audits`, oldest
  first

A segment is written create-if-absent before the pointer update that references it.
If that update never lands, the segment is an unreferenced orphan, and readers
ignore it. A retry with the same content reuses the same object.

Readers check the pointer first, then follow `archive_head` newest to oldest.
At every hop they verify the segment's exact path, generation, size, digest,
connection, and sequence. A missing or corrupt segment fails closed: status, manifest
reads, duplicate-run detection, and new claims for that connection return a safe
error instead of guessing. A lookup of one run ID (a claim, the prior-outcome lookup,
status, the expiry retry count) first asks the pointer's run index, when it has a
current one, which segments can hold that ID, and reads only those; see
[Run index](#run-index).

`runnel status` and run recovery read segments with the same access as the pointer,
because segments sit under the `connections` folder.

History lookups now share one monotonic deadline across their nested terminal,
manifest and checkpoint-history searches. A segment read receives only the time
remaining, up to its per-read timeout; a late read cannot produce a successful
match or a new claim. Run lookup/recovery phases use a 10-second total bound,
and a claim uses its lease policy's renewal timeout. These short bounds apply to
control phases, independently of source transfer. Cancellation is checked before
and after each segment read and callback, and before claiming. An in-flight
blocking store read must return before cancellation can be observed; it receives
only the remaining deadline as its timeout. A late adapter result is rejected.

The `history_error` JSON field reports only `failure`, `segment_sequence`,
`segments_verified` and `elapsed_ms`. Verified counts include repeated visits
when one operation needs multiple searches. It never includes a stored path,
record contents or credentials. `history_deadline_exceeded` means the operation
stopped before proving the requested history; `cancelled`, `storage_failed` and
`control_state_invalid` retain their usual meanings.

## Read-only integrity audit and recovery

Run a complete archive-chain check without claiming, recovering, materializing a
manifest or writing any control object. The check is `runnel-ops history audit`, from the separate operator binary that the `ops` image target ships; `runnel` refuses `history` with `RNL-COMMAND-MOVED`:

```sh
runnel-ops history audit --connection <connection-file> --json
```

`--timeout-seconds` sets one total audit bound (60 seconds by default, from 1 to
86400); each read receives at most 10 seconds of that remaining budget.
Interrupting the command stops it at the next control-read boundary.
GCS needs only read access under `connections/<id>/`; DuckDB is opened in read-only
mode. Success reports the exact pointer generation, head sequence, verified
segment count, inline-plus-archived entry counts and elapsed time. The audit
verifies that pointer snapshot and the complete immutable chain it reaches; a
concurrent writer may publish a newer pointer while it runs. Exit 0 means the
snapshot and chain passed, exit 1 means the pointer was absent, and exit 2 means
the audit could not complete. A partial traversal never reports success.

The audit checks pointer schema, archive reference paths, exact generations,
sizes, digests, segment schema, connection identity and descending parent
sequence. **It does not audit terminal payloads, destination output objects or
append-view segments**, and does not establish their availability or correctness.
It verifies the serialized archive envelopes and chain links; it does not validate
every contained history or reset entry against destination business rules.
It stops at the first invalid archive link and never skips, repairs, deletes or
rewrites a segment.

If an audit fails:

1. Preserve the JSON diagnostic. Failure JSON does not include the pointer
   generation; capture a pointer snapshot and its generation separately through
   the control store, noting that a concurrent writer may have advanced it.
   For a timeout or
   transient storage error, retry with a suitable total deadline and verify read
   permissions and storage availability.
2. For an invalid link, read the pointer snapshot and follow the canonical
   `archive_head`/`parent` references to the reported sequence. Treat the stored
   paths as untrusted input; use the documented connection prefix and expected
   content-addressed path. Check the exact referenced generation, byte length and
   SHA-256 before taking any recovery action.
3. If the exact object was deleted, use the storage provider's version/soft-delete
   recovery or a verified backup to restore the **original referenced generation
   and bytes**. A restore that creates a new generation does not satisfy the old
   reference. Re-run this read-only audit before resuming runs.
4. If the original referenced generation cannot be restored, keep the connection
   stopped and preserve all surviving objects for a separately reviewed recovery.
   Do not remove the head, rewrite hashes/generations, drop history, reset the
   pointer or use garbage collection as a repair. This command deliberately
   provides no repair. `runnel-ops history index` builds a run index, it does
   not repair a broken chain: its walk stops at the same invalid link.

## Pointer schema version

| `schema_version` | Meaning |
| --- | --- |
| 1 | No archive. The pointer is byte-identical to the format before archiving existed. |
| 2 | The pointer has an `archive_head`. Older entries live in `pointer-archive/` segments. |
| 3 | A stream view may hold `segments` (see below), with or without an `archive_head`. A pointer that reaches 3 stays at 3, and a view segment is valid only at 3. |
| 4 | Full-refresh `continuations` may be present. |
| 5 | Record-metadata `metadata_generations` may be present. |
| 6 | The pointer is bound to an `object_namespace`. |
| 7, 8 | Maintenance (repartition) records and resumable maintenance; see [repartition](repartition.md). |
| 9 | The pointer may reference a `run_index` (see [Run index](#run-index)). The archive writer starts the index with a chain's first segment, so every newly archived pointer is at 9. |

Each version accepts the features of the versions below it, and each feature's field
requires its version. Every other combination is rejected as invalid control state.
That includes version 1 with an `archive_head`, version 2 without one, a version this
binary does not know, and a `run_index` below version 9.

## Run index

Without an index, proving that a new run ID is not already terminal reads the pointer
and then every archive segment, one after another; the claim has one 10-second budget,
so a long enough chain fails every claim closed (see
[claim cost as terminal history grows](commit-history-claim-scaling.md)). The run index
bounds that proof to three reads at any chain length. Its objects are immutable and
content-addressed under the connection's control prefix:

```text
connections/<connection_id>/run-index/root-<covers>-<sha256>.json
connections/<connection_id>/run-index/page-<P>-<k>-<sha256>.json
connections/<connection_id>/run-index/segments-<chunk>-<sha256>.json
```

- The pointer's `run_index` references the root by path, generation, size, SHA-256 and
  `covers_through_sequence`, the newest segment the index covers.
- The root names that newest segment exactly, lists the `P` pages (a power of two, at
  least 16, raised when the average page would pass 4,096 run IDs; at most 1,024) and
  the segment directory.
- Page `k` holds, sorted, every run ID whose digest (the first 16 bytes of the SHA-256
  of `<connection_id>/<run_id>`) starts with the bits `k`, each with the sequences of
  every segment holding a terminal outcome of that ID. Every reference of the shape
  `<prefix>/<connection_id>/<run_id>/<attempt>.json` is indexed, whatever its prefix.
- The segment directory holds the exact reference of every covered segment, 256 per
  chunk, so a listed segment is read without walking to it.

A lookup of a run ID checks the inline window, then reads the root and the ID's page.
Absent from the page of an index whose `covers_through_sequence` equals the head's
sequence, the ID is fresh: the pointer, the root and one page, 3 reads. Present, only
the listed segments are read (plus one directory chunk unless the segment is the head),
and the exact terminal reference in them decides; two IDs sharing a truncated digest
cost those reads, never a wrong answer. The expiry retry count reads the same listed
segments. Each object is checked against its exact reference and its own rules
(sorted entries on the right page, covered sequences, consecutive directory
references ending at the head, no unknown field). An index that is missing, corrupt,
inconsistent, or stale (`covers_through_sequence` short of the head) is never used:
the lookup walks the chain as before, and never treats the ID as absent.

The archive writer extends the index in the same pointer write that adds segments: it
creates the segments, the pages the batch touched (a batch of about 128 run IDs touches
all 16), the last directory chunk and the root, all create-if-absent and unreachable
until that write lands, like the segments. A crash at any point leaves either the old
pointer (the new objects are ignored orphans; a retry adopts identical ones) or the new
one. To merge, the writer reads the root, the touched pages and the partial directory
chunk: about 18 reads and 18 writes per archive batch, about 0.14 of each per run. The
first segment of a chain starts a new index. A chain archived before the index existed,
or one whose index was dropped, gets no index from the writer, which never walks: a
store failure while reading the index fails the write, and an index whose own objects
fail their checks is dropped from the pointer. Such a connection walks until an
operator builds its index:

```sh
runnel-ops history index --connection <connection-file> --json
runnel-ops history index --connection <connection-file> --remove --json
```

`history index` reads the pointer, walks the chain once, writes the index objects, and
swaps the pointer to reference them with a compare-and-swap on the generation it read.
It refuses (`connection_active`, exit 2) while a run holds the lease, because a run's
fenced writes and renewals expect the generation they last wrote. When a run moved the
pointer during the walk, it reads the pointer again and reads only the segments added
since (at most 8 rounds, then `commit_failed`). An index that is already current is
reported as `current` and nothing is written; a pointer without a chain as
`not_archived`. `--remove` writes the pointer back without `run_index` at version 8, the
newest version the release before the index reads, as an explicit fenced rollback step
(`removed`, or `not_indexed` when there was nothing to remove); the index objects stay,
unreachable, and the writer adds no index to that chain until `history index` runs
again. `--timeout-seconds` sets one total bound (600 by default, 1 to 86400); each read
gets at most 10 seconds of it. Exit 0 reports the status, the pointer generation and
version, the head and covered sequences, the segments read and the elapsed time; exit 1
means the pointer was absent. The identity needs read and create access under
`connections/<connection_id>/` and write access to the pointer.

### Collecting superseded index objects

Every archive batch writes a new root, the pages it touched (all of them with a batch of
about 128 run IDs over 16 to 32 pages) and the last directory chunk, and the objects of
the generation before become unreachable. Pages and full directory chunks that did not
change keep their content-addressed name and are shared by both generations. Nothing
else ever deletes an unreachable object, so without collection the stored index objects
grow with the square of the history while the reachable index grows with the history
(see [claim cost as terminal history grows](commit-history-claim-scaling.md#stored-run-index-objects)).
Two things collect them.

**The archive writer collects the generation two back, best effort.** A root records the
root it extended (`previous`, which readers never follow). When a batch extends root `N`,
it finds root `N - 1` through it and deletes the objects of `N - 1` that neither `N` nor
the new root reaches, after the new objects are written and before the pointer write. It
deletes only when root `N`, the write that made them unreachable, was stored at least
twice the claim's 10-second history deadline plus the longest lease TTL the writing
process has claimed with ago (110 seconds for the 90-second object run lease; the age is
the store's own write time of root `N`). A batch sooner than that, a process that has
claimed nothing and a store that cannot list and delete (the DuckDB control store) leave
the objects to the command. The step has its own budget, at most half of what the write
has left, so it never fails the write or the claim: a failure is logged as a `WARNING`
event named `runnel_run_index_collection` (with `deleted`, `failed`, an `error_code` when
the step itself failed, and the command to run) and the write goes on. In steady state
the store holds the pointer's generation and the one before it.

**`runnel-ops history index --collect` collects everything else.** It lists
`connections/<connection_id>/run-index/`, keeps what the pointer's `run_index` reaches
(the root, its pages, its directory chunks) and reports the rest, by count and bytes:

```sh
runnel-ops history index --connection <connection-file> --collect --json
runnel-ops history index --connection <connection-file> --collect --apply \
  --lease-ttl-seconds <longest lease in use> --json
```

- **Dry run by default.** Without `--apply` nothing is deleted. The report lists the
  reachable, listed, unrecognized (names the index does not write: kept), too young and
  eligible objects with their bytes. Exit 0.
- **The safety age.** `--min-age-hours` (24 by default, 1 to 8760) is counted from the
  object store's write time of each object, never from a name. It may not be less than
  twice the claim deadline (10 seconds) plus `--lease-ttl-seconds`, the longest lease any
  run of the connection can hold (3,600 by default; an object run holds 90 seconds, a
  DuckDB or BigQuery run its run deadline plus a minute). A smaller age is refused
  (`history_scope_invalid`). The age protects healthy runs, not correctness: a reader that
  still holds an older reference (a claim that read the pointer one generation earlier)
  finds a deleted object missing, falls back to the full archive walk, and fails closed
  if the walk cannot finish, so a deletion can cost that claim a retry and never gives a
  wrong answer.
- **Bounded and resumable.** `--apply` deletes at most `--max-deletes` objects (1,000 by
  default, oldest first) in batches of 16, each at exactly the generation listed (an
  object rewritten since is kept), within `--timeout-seconds`; the report says how many
  remain and the summary says to run again. A listing over `--max-objects` (200,000 by
  default) fails with `gc_object_limit_exceeded` before any deletion.
- **A pointer that moves is handled.** The pointer is read before the listing, again
  after it, and again before every batch of deletions. When its `run_index` reference
  changed, the reachable set is recomputed and an object the new reference reaches is
  never deleted; a reference that keeps moving fails with `commit_failed` before any
  deletion. A run may hold the lease meanwhile: the command writes nothing to the pointer.
- **It refuses to guess.** A pointer at a schema version before 9 fails with
  `run_index_unavailable`, an unreadable pointer or an unreadable current root with
  `control_state_invalid`; nothing is deleted. A store that cannot list objects with
  their write time (a DuckDB destination) fails with `collection_unsupported`. A connection
  without a pointer exits 1 (`connection_not_found`).

One residual race, and why it is harmless: an index batch that finds an identical object
already stored (left by a crashed attempt of the very same batch more than the safety
age ago) adopts it without rewriting it, so its age is old. A collection that deletes it
between the adoption and the pointer write leaves a pointer whose reference is missing an
object: the reader walks (fail closed), the writer drops the index on its next batch, and
`history index` builds it again.

## Stream view segments

An `append` stream view lists every object it ever published. When any stream view
holds more than 256 objects inline, or the pointer is still over 512 KiB after
archiving, the writer moves the view's inline objects, oldest first, into
immutable view segments under
`connections/<connection_id>/view-segments/<sha256>.json` (each at most 1 MiB)
and records them in the view's `segments` list, in the same pointer write. The
newest segment takes the moved objects while it has room (the merged segment is a
new object and the old one an orphan), so a view's references stay few: thousands
of segments, millions of objects, fit a pointer. Segmentation does not depend on
the inline history, which may already have been archived. An object too large for a segment fails the
write with `ArchiveEntryTooLarge`. Reading a view reads every one of its segments,
so its cost grows with the view's history (a dedup run reads its previous view). A
segment holds `schema_version` (1), `connection_id`, `stream` and its `objects`.
A view's objects are its segments' objects in order, then its inline `objects`;
an external reader of the pointer must follow `segments` too. Readers verify each
segment's path, generation, size, digest, connection, stream and object count, and
fail closed. A mode that replaces the view (`overwrite`, `overwrite_deduped`,
`append_deduped`) drops its segments from the pointer; the segment objects stay,
like the staging objects they point to.

## Limits

| List | Inline maximum | Kept after archiving |
| --- | --- | --- |
| `history` | 512 entries | 256 |
| `terminal_outcomes` | 256 entries | 128 |
| `state_reset_audits` | 64 entries | 32 |

- A pointer write also archives when the serialized pointer exceeds 512 KiB, even
  inside these entry windows. It then keeps moving the oldest history, then
  outcomes, then audits until the pointer is under 256 KiB. The newest outcome
  always stays in the pointer.
- Each segment is at most 1 MiB, the same cap as the pointer. A large batch is
  split across as many chained segments as it needs.
- An entry too large for any segment fails the write with `ArchiveEntryTooLarge`.
  A history entry lists every output object of one stream's run, so a single run
  needs thousands of output objects to reach that size.

## Rollback

A binary built before the run index accepts versions up to 8 and refuses a version 9
pointer for that connection. Before rolling back to it, run
`runnel-ops history index --remove` for each connection whose pointer is at 9; the
connection then runs on the older binary, walking its chain. Note that a removal sets
version 8 even on a pointer whose content would need less, so binaries older than
maintenance (version 8) still refuse it.

A binary built before view segments accepts versions 1 and 2 only, so it refuses a
version 3 pointer for that connection (fail closed, no data lost) until a binary
with view segments is redeployed.

Binaries built before archive support accept only `schema_version: 1`. Once a connection
has archived, its pointer is version 2, and an older binary refuses it with a
control-state error for every run, status lookup, and reset on that connection. This
fails closed and corrupts nothing, but it is an outage for that connection until a
binary with archive support is redeployed. Plan rollbacks with that in mind.

## Retention

Never apply bucket lifecycle rules, retention deletion, or cleanup jobs to
`connections/<connection_id>/pointer-archive/`,
`connections/<connection_id>/view-segments/` or
`connections/<connection_id>/run-index/`. A deleted run-index object makes the lookups
walk again (the index fails closed), but only `runnel-ops history index` builds it again;
superseded run-index objects are collected by the archive writer and by
`history index --collect` (see [Run index](#collecting-superseded-index-objects)), which
keep everything the pointer reaches, so no lifecycle rule is needed or safe. Archive segments are the only copy
of the archived run history, and view segments may be the only list of a view's
older objects. Deleting one breaks the chain or the view, and the connection then
fails closed on any lookup or `append_deduped` run that reaches it.

Staged output under `<prefix>/_runnel/staging/<connection_id>/` is also never safe for an
age-based lifecycle rule: committed views and history reference those objects in
place. `runnel-ops gc --connection <c>` takes the connection ID, bucket and prefix from the connection's GCS
documents and lists the staged parts nothing references: a path of exactly
`<prefix>/_runnel/staging/<connection_id>/<run>/<attempt>/<stream dir>/part-NNNNN.<avro|parquet|csv|orc>`
(`<stream dir>` is `stream=<name>`, or `stream=<namespace>.<name>`, each
percent-encoded outside `[A-Za-z0-9_-]`; output staged before named directories,
or for a name longer than the 200-byte segment
limit uses `stream-NNNNN`, the stream's index in that run's source; another
connection's output under a nested prefix never matches), in no stream
view or view segment, in no history entry (inline or archived), outside the
active attempt, last written at least `--min-age-hours` ago (24 by default, up to
8760). These are parts of runs that failed or were superseded before publishing
them; parts an overwrite replaced stay referenced by the history and are kept.
`--delete` removes each at exactly the generation listed: one deleted or
rewritten since is reported as skipped, a failed deletion does not stop the
others, and the command exits 1 if any failed. `--json` prints the found,
deleted, skipped, failed and not-attempted lists.

Landed raw files (`<prefix>/raw/<raw_path>/_files/<raw_name>/`, from a stream's `files` block) are collected
the same way with `runnel-ops gc --files`, which lists them without deleting; add `--delete` to remove them.
A file is a candidate when no row of a committed part carries its `gs://` path in `_runnel_file_path` and it
was last updated at least seven days ago (a longer `--min-age-hours` wins; a reuse of the file refreshes the
update time). The command reads that column of every committed part of the connection's stream views, by
projection, before it deletes anything, and a deadline, an interruption or an unreadable part ends it with
nothing deleted and exit code 1. It deletes each file at the generation listed, so a file rewritten since is
kept (`skipped`). With `--json` the result has a `files` object beside the staging lists. A lifecycle rule on
`raw/*/_files/` is not safe for the same reason as one on staging: committed rows point at those objects.
The local destination follows the same rule with the file's modification time as its age
(`runnel_local::files_gc`). The local destination collects staged objects too: `runnel-ops gc` on a local
destination lists, and with `--delete` removes, the objects under `_runnel/staging/<connection_id>/` that no
committed view or history references, that do not belong to the attempt the commit pointer names as active, and
that were last written at least `--min-age-hours` ago, the same rule as the object stores. The staging of a run that
is alive is therefore never touched, and neither is anything outside that folder, another connection's staging
included. Each object is deleted at the generation listed, so one rewritten since is `skipped`. The store
directory is read as a store: an entry that is a link, not a regular file, is skipped and never followed.
`--files` adds the landed files. The command reads the `file://` paths, lists by default and deletes with
`--delete`, refuses a directory that holds no commit pointer of the connection (`connection_not_found`), and with
`--json` prints `{"path": ..., "staging": {...}, "files": {...}}`, where `files` is null without `--files`. Each
object list (`found`, `deleted`, `skipped`, `failed`, `not_attempted`) carries `path`, `generation` and
`updated_at` for staged objects and `path`, `bytes` and `modified` for files.
`--max-objects` bounds the staged objects and the files listed. The Cloud Storage and local collectors are tested end to end on real
Parquet and Avro parts: referenced files are kept, an orphan stays until the seven day floor, a reuse makes a
file young again, and every committed row still resolves afterwards.

One bound covers the whole run. `--timeout-seconds` (900, 1 to 86400) is a single
monotonic budget shared by the listing, the pointer, archive-segment and
view-segment reads, and every deletion; each storage call receives only the time
left, up to that budget, so ten slow deletions cannot take ten budgets. Ctrl-C
(or SIGINT) is observed before every call; a call already in flight ends within
the remaining budget. When the budget ends or the run is interrupted:

- before or during the reference scan, nothing is deleted and the command fails
  with `history_deadline_exceeded` or `cancelled`: unreferenced objects are
  only ever reported after every reference check completed;
- between deletions, no further deletion starts. Objects already deleted stay
  in `deleted`, the untouched ones are listed as `not_attempted`, `stopped`
  names the reason, and the command exits 1. Run it again to continue; the
  next run re-lists and re-checks everything.

Retained state is bounded. `--max-objects` (200000, 1 to 5000000) caps how many
staged objects one run may list, at roughly 250 bytes of memory each (about 50 MB
at the default); a prefix with more fails with `gc_object_limit_exceeded` before
any history read or deletion, because the unused objects could not be told apart.
The limit counts every object under the connection's staging prefix, before the age
and active-attempt filters, so `--min-age-hours` does not shrink it. Raise the flag
(5000000 is the hard ceiling, about 1.25 GB of memory); a prefix beyond that needs
out-of-band review, because a lifecycle rule would also delete objects a commit
still references. The references are not collected: the scan keeps only the old enough, non-active
candidates and strikes each one off as the history names it, one archive or view
segment (at most 1 MiB) in memory at a time, and stops as soon as no candidate is
left. A missing, corrupt or unreadable history or segment fails the whole run, so
nothing is deleted on partial knowledge. The exception is a run with no candidate at
all (nothing old enough): it reads no history and succeeds, so it does not report a
corrupt history it never needed. Deadline or cancellation before the deletes starts
exits 2 with an error; during the deletes it exits 1 with `stopped` and the
untouched objects as `not_attempted`. Ctrl-C and SIGTERM are observed between
storage calls, not during one, so a hung call holds the process until its remaining
budget (900 s by default) ends. Deletion stays conditional on the listed
generation. A cancellation raised during the single listing call is observed when
that call returns, so a very large listing can run until its remaining budget.

The identity running it needs `storage.objects.list` and `storage.objects.delete`
on `<prefix>/_runnel/staging/<connection_id>/` and read access to
`<prefix>/_runnel/control/connections/<connection_id>/` (the pointer, its archive and view segments). With
soft delete enabled on the bucket (the GCS default), a deleted part can be
restored during its retention window. On a bucket with object versioning, a
deletion leaves a noncurrent version that `gc` does not list; such a bucket needs
its own noncurrent-version lifecycle rule to free space.
