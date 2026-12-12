# A bounded claim walk: the run index

Status: built on 2026-11-20 (options E and A), and the collection of superseded index objects
(the archive writer deletes the generation two back, `runnel-ops history index --collect` the
rest) built the same day; section 7 records what was built and how it differs from this note. The design below is kept as written on 2026-11-19. It covers the run index (cadence
items 4a and 4b of API patterns and run cadence (archived as `api-patterns-and-cadence.md`)) and extends the
"Recommended index design" of
[claim cost as terminal history grows](../operations/commit-history-claim-scaling.md). Line numbers
cite commit `c5a8535d`.

## 1. The problem

Every run proves that its run ID is not already terminal, twice: once in the lookup before the run
(`commit/run.rs:291`, through `archive.rs:511`) and once in the claim (`commit/lease.rs:201`). For a
fresh run ID the proof reads the pointer and then every archive segment, one after another, because
each segment names its parent (`archive.rs:427`). The claim has one 10-second budget; a chain that
cannot be walked inside it fails every claim closed (`history_deadline_exceeded`).

The [idle path](idle-run-note.md) stops runs with nothing new from adding history. A connection whose
source has new data on most runs still adds one terminal outcome per run, so at 2,880 runs a day the
chain still grows by about 22.5 segments a day and reaches the documented envelope (about 50
segments, 6,000 runs) in about 2 days. The idle path removes the growth only for empty runs.

## 2. What grows, and what the archive rules cap

| Structure | Grows with | Capped by | Read per run |
| --- | --- | --- | --- |
| Pointer `terminal_outcomes` (inline) | every terminal run | 256 entries, archived down to 128 (`archive.rs:49-50`) | 7 pointer reads in a run with nothing new |
| Pointer `history` (inline) | every stream of every commit | 512 entries, archived down to 256 (`archive.rs:47-48`), and a byte trigger: over 512 KiB the pointer archives until it projects under 256 KiB (`archive.rs:59-60`) | same reads |
| Pointer `state_reset_audits` | every reset | 64, down to 32 | same reads |
| Archive chain `connections/<id>/pointer-archive/` | one segment per about 128 terminal runs | nothing: no retention, no merge | S segments, twice per run with a fresh ID |
| View segments | one merged segment every 256 objects of a view | each segment 1 MiB; merged | only by readers of the view |
| `commits/`, `outcomes/`, `manifests/` objects | one or two per run | nothing | one or two per run, by exact path |

So the pointer itself is bounded: measured at 150 to 200 KiB from 1,000 to 100,000 runs
(`commit-history-claim-scaling.md`). What is not bounded is the chain, and the claim proof walks all
of it. The measured 58,433 bytes after 41 runs (about 1.4 KB a run) is the inline window filling up;
it stops at the caps above.

## 3. What a solution must keep

1. **The pointer stays the only authority for reachability.** A record that exists but is not
   reachable from the pointer (an orphan commit record, an orphan manifest) never makes a run ID
   terminal. So no prefix listing and no "does `commits/<id>/<run>/` exist" check.
2. **Absence must be proved, not assumed.** A fresh claim must still know that no reachable record of
   the ID exists anywhere in history. Skipping old history is not allowed: a redelivered invocation
   key of any age must return its stored outcome.
3. **Fail closed.** A missing, corrupt or stale index falls back to today's full walk, never to
   "absent".
4. **Expiry retries keep their count.** `retriable_after_expiry_with_history` (`recovery.rs:20`)
   counts a run ID's expired outcomes across the whole chain. The index must find every segment that
   holds an outcome of an ID, not only the newest.
5. **Older binaries must not drop it.** A new pointer field needs a pointer schema version that every
   older binary refuses (they accept only the versions they know, `archive.rs:102`), as archiving
   (version 2), view segments (3), continuations (4), record metadata (5), the object namespace (6)
   and maintenance (7, 8) did.

## 4. Options

### A. Exact run index, paged by digest (recommended)

- An immutable index root object, referenced from the pointer by path, generation, size, SHA-256 and
  `covers_through_sequence` (the newest archive segment it covers).
- The root lists `P` page references (`P` a power of two, 16 to start, chosen from the entry count).
  Page `k` holds the entries whose run-ID digest starts with prefix `k`: a 16-byte truncated SHA-256
  of the connection and run ID, and the sequences of every segment holding an outcome of that ID.
- Written by the archive writer in the same pointer CAS that adds a segment: it creates the segment,
  the pages the batch touched (with 128 entries over 16 pages, usually all 16), the root, and then
  CASes the pointer. All are create-if-absent and unreachable until the CAS lands, like segments today.
- Fresh claim: the inline window (in the pointer), then the root, then one page. Absent from the page
  and `covers_through_sequence` equals the head's sequence: the ID is fresh, 3 reads whatever the
  history length. Present: read only the listed segments and verify the exact terminal reference
  there. A truncated-digest collision costs those reads, never a wrong answer.
- `retriable_after_expiry` reads only the listed segments.
- Missing or bad index: the full walk, and the claim writes no index (an operator command repairs it).

Cost per run: 2 more reads when the inline window misses (root and page instead of S segments); about
17 more writes per archive batch, so about 0.13 writes a run. Index size: 16 bytes plus the sequences
per ID, about 2.5 MB at 100,000 run IDs, split in pages.

### B. A Bloom filter of archived run IDs

One immutable filter object, rewritten at each archive batch. A negative answer proves absence in 1
read; a positive one (about 1 percent at the size chosen) falls back to the walk. Simpler than A, but
the fallback is the walk that fails closed, so 1 percent of fresh claims would fail once the chain is
past the budget. It also does not help `retriable_after_expiry`. Rejected.

### C. Pack archive segments fuller

Merge the newest partial segment into the next batch, as view segments already do. Measured segments
average 80 KiB against a 1 MiB cap, so the chain could be about 13 times shorter. It is still linear,
and it changes how the chain is written (crash safety of rewriting the head segment). Useful as a
second step, not a fix.

### D. A time horizon for run IDs

Treat run IDs older than a horizon (the Pub/Sub retention, 7 days) as fresh. It breaks invariant 2
for manual and Dagster invocation keys, which may repeat at any age. Rejected, unless a per-connection
opt-in is wanted.

### E. Read the pointer once per phase

Independent of the index: the lookup, recovery and claim each read the pointer (A, B, C of the idle
note). A run could pass the pointer it read to the next phase and let the claim's CAS on that
generation prove nothing changed in between. This removes 2 to 3 pointer reads of 150 to 500 KiB per
run without a format change. The second walk (the lookup's) disappears too, because the claim repeats
it on the same generation. Recommended in any case; it does not bound the walk.

## 5. Persisted-format implications of A

- A new pointer field `run_index` and pointer schema version 9. Every binary that must run a
  connection has to read version 9 before any writer emits it: ship the reader first (item 4a), the
  writer later (item 4b).
- New immutable objects under `connections/<id>/run-index/`. They follow the archive's retention
  rule: no lifecycle rule may delete them while a pointer references them.
- Rollback: a pointer at version 9 is refused by older binaries. An operator command
  (`runnel-ops history index --remove`) would write the pointer back without the field, as an
  explicit, fenced step.
- Migration: `runnel-ops history index` walks the chain once, builds the index, and CASes the pointer
  under a claimed lease. Until then a connection uses the walk.

## 6. Recommendation

1. Do E now: it is code-only and halves the walks and pointer reads per run.
2. Build A in two parts: 4a the reader with the full walk as fallback, 4b the writer and the operator
   command. Prove it with the `history_scaling` read counts: a fresh claim makes 3 reads at any chain
   length, and the index equals the walk for a 100,000-run synthetic chain.
3. After A, lower the inline windows (for example 64 outcomes) to cut the pointer's size: with the
   index the chain length no longer costs a claim, and the pointer is read several times per run.
   That is a writer-only change; any reader accepts shorter lists.
4. Measure first (experiment E3 of the cadence document): the GCS round trip per segment decides how
   urgent A is for a connection with data on most runs.

## 7. As built (2026-11-20)

Options E and A are built, E first; B, C and D are not. The product is not in production, so no
stored history is migrated: a chain written before the index walks until `runnel-ops history index`
runs. Read counts below are control reads on the in-memory store, exact.

### Option E

- Code: `commit/run.rs` (`run_object_with_destination_pins`, `prior_terminal_guarded_with_history`
  with `hand_on`), `commit/recovery.rs` (`recover_expired_run_guarded_with_history`, `observed`),
  `commit/lease.rs` (`claim_run_from_observed_with_history`, `claim_once`),
  `execution/execute_commit_entry.rs` (`execute_and_commit_allowing_idle_from_observed`).
- The lookup reads the pointer and checks only its inline window when the pointer has no active
  run. It hands the pointer (its bytes and generation) to recovery, whose first round uses it, and
  to the claim, which proves the run ID on it and writes with a CAS on its generation. A lost CAS,
  or a handed pointer that shows an active run, makes the claim start over from a fresh read, exactly
  as a claim without a handed pointer: a stale pointer can never hide a terminal record or a lease.
- Differs from the note: the walk that remains is the claim's, under the claim's 10-second budget.
  So a run ID found only in the archive is answered by the claim (`RunAlreadyTerminal`, then the
  stored manifest is returned as `reused`), after recovery and after the sink is built, not by the
  lookup. The answer is the same. Only the object run entry point hands its pointer on; other run
  paths (registered destinations, `prior_terminal`) are unchanged.
- Measured (`execution::tests::idle_runs`): a run with nothing new reads 5 + S (was 7 + 2S), a
  run with data 7 + S (was 9 + 2S); with the index the S becomes 2 (root and page) once a chain
  exists.

### Option A

- Code: `commit/run_index.rs` (format, digest, reader: `listed_segments`, `read_root`, `read_page`,
  `read_directory`), `run_index/encode.rs` (`encode_run_index`), `run_index/writer.rs`
  (`extend_for_archive`, called from `archive::archive_overflow_with_history`),
  `run_index/repair.rs` (`index_run_history`, `remove_run_index`), `archive.rs`
  (`find_run_outcome_with_history`, `visit_listed`, the version gate
  `schema_version_valid_through`), `recovery.rs` (`retriable_after_expiry_with_history`), and
  `runnel/ops/src/commands/history.rs` (`history index`).
- Format as in section 5, with these additions. The root also names the newest covered segment
  exactly (`head`), which must equal the pointer's `archive_head`, and lists a **segment
  directory**: chunks of 256 exact segment references. The note did not say how a listed segment is
  read: segments link only from newest to oldest, so without the directory reading segment `s`
  would mean walking to it. Page references carry their entry count. The digest is the first 16
  bytes of the SHA-256 of `<connection>/<run>`; every reference of the shape
  `<prefix>/<connection>/<run>/<attempt>.json` is indexed whatever its prefix, a superset of what
  any run lookup matches. `P` starts at 16, doubles while the average page would exceed 4,096 run
  IDs (at most 1,024 pages), and never shrinks.
- Reads: a fresh run ID costs the pointer, the root and one page, 3 reads at any chain length
  (10,000 runs: 3 against 1 + S = 77 for the walk). A known archived ID costs the pointer, root,
  page, one directory chunk (none for the head segment) and its segments: the oldest of 10,000 runs
  costs 5 reads against 77. The expiry retry count reads the listed segments only.
- Writer: the first segment of a chain starts an index (so every newly archived pointer is at
  version 9); a current index is extended in the same CAS; a chain without a current index gets
  none (the writer never walks). The note did not say what the writer does with a broken index: a
  store failure or a spent budget while reading it fails the write as a failed segment write does,
  and an index whose objects fail their checks is dropped from the pointer, so lookups walk until a
  repair. Cost per archive batch: 18 writes (the segment aside: 16 pages, 1 directory chunk, the
  root) and 18 reads (the root, the 16 pages, the partial directory chunk), against the note's
  "about 17 more writes". The note did not count bytes: a batch of about 128 run IDs touches every
  page, so each batch rewrites the whole index (6.3 MiB at 100,000 runs, 32 pages). Superseded
  objects are collected, see "Collecting superseded objects" below: 2.3 GiB would be stored at
  100,000 runs without it (`measure_claim_growth`).
- Differs from the note: `runnel-ops history index` does not claim a run lease. It refuses
  (`connection_active`) while a run holds the lease and fences its one write with a CAS on the
  pointer generation it read. A claim needs a run ID, manifest inputs and the connection's
  configuration, and a crashed repair would leave an expired attempt whose recovery records a
  terminal outcome for a run that never existed. When a run moves the pointer during the walk, the
  repair reads the pointer again and walks only the segments added since (at most 8 rounds).
- Differs from the note: `--remove` writes version 8, not the version the content alone would need,
  because versions 7 and 8 (maintenance) cannot be derived from the pointer's content. Version 8 is
  what the release before the index reads.
- Behavior change to know: a fresh claim through a current index no longer reads the segments it
  does not need, so a missing or corrupt segment that does not list the ID no longer fails that
  claim closed, and the registered-destination check of archived references applies only to the
  segments a lookup reads. A lookup that reads a broken listed segment falls back to the walk,
  which fails closed as before.
- Not done: lookups by a general matcher (`find_terminal_outcome`), committed-history entries
  (`find_committed_runs`) and state reset audits still walk; recommendation 3 (smaller inline
  windows) is not done; no cloud measurement (recommendation 4). The note's "index equals the walk
  for a 100,000-run chain" is checked at 10,000 runs (every 97th run) by
  `ten_thousand_runs_keep_a_fresh_claim_at_three_reads_while_the_walk_grows`;
  `measure_claim_growth` prints both counts up to 100,000 runs and `measure_index_collection` the collection
  ([claim cost as terminal history grows](../operations/commit-history-claim-scaling.md)).

### Collecting superseded objects (2026-11-20)

- Code: `commit/run_index/auto.rs` (the writer's step), `run_index/collect.rs` (the command's
  collector, `collect_run_index`), `commit/port.rs` (`list_objects`, `delete_object_generation`,
  `collects_objects` on the control port), `runnel/ops/src/commands/history.rs` (`--collect`).
  Operator guide: [commit pointer archive](../operations/commit-pointer-archive.md#collecting-superseded-index-objects).
- Names: every object is content-addressed (`root-<covers>-<sha256>`, `page-<P>-<k>-<sha256>`,
  `segments-<chunk>-<sha256>`), so a page or a full directory chunk that a batch did not change
  has the same name in the next generation and must not be deleted with the old one. Reachability
  is decided by name against the pointer's reference, never by listing order or age alone.
- Who can hold an old reference: any history read that read the pointer before a batch landed and
  is still reading the root, a page or a directory chunk of the generation it read: a claim and the
  lookups before it (10-second budget), expiry recovery, and `history index`. A reader that finds an
  object gone falls back to the full walk and fails closed when the walk cannot finish (tests
  `a_reader_holding_an_older_reference_finds_its_objects_gone_and_walks_to_the_right_answer`). So
  the safety age protects the availability of healthy runs and is never what makes a wrong answer
  impossible.
- The safety age is twice the claim deadline (10 seconds) plus the longest lease TTL, taken from the
  store's own write time. The command defaults to 24 hours and refuses less than that floor; the
  writer uses the floor itself, from the longest lease TTL its process has claimed with (110 seconds
  for the 90-second object lease), so a batch that follows the last by less than that deletes
  nothing and a process that never claimed deletes nothing.
- Format change, no pointer version change: a root gains an optional `previous` (the root it
  extended, skipped when absent, never followed by a reader). The writer reads it to find the
  generation two back without a listing, so the stored size is bounded without a listing per batch.
- Differs from the request: the writer deletes while it prepares the batch that follows the one that
  made the objects unreachable, before that batch's pointer write, not after it. Every write path
  that archives (ten of them, most calling an archive helper that has no handle on its caller's
  swap) would need a hook after its own swap and its ambiguous-swap branches. Doing it before
  the swap is equally safe, because the pointer never goes back to an older index, so the
  generation two back stays unreachable whatever the swap does, and it runs on its own budget of at
  most half of what the write has left.
- Stored size, measured (release build, in-memory store, `RUNS=10000,50000`): 24,257 KiB without
  collection and 1,243 KiB with it at 10,000 runs, 609,552 KiB and 6,322 KiB at 50,000 runs; the
  reachable index is 625 and 3,195 KiB. With collection the store holds twice the reachable index.
- Measured at 100,000 runs (2026-11-21, release build, in-memory store, one local machine under
  normal load, `measure_claim_growth` and `measure_index_collection` with `RUNS=100000`): building
  the history takes 18.7 s without collection and 25.2 s with the comparison runs included; 18,025
  index objects (2,411,360 KiB) are stored before collection, the pointer reaches 37 (6,420 KiB),
  and the writer's automatic collection stores 12,457 KiB. `history index --collect` lists the
  18,025 objects in under 10 ms (dry run, 17,988 eligible), deletes 17,988 in 0.45 s (none failed,
  none remaining) and leaves 37 objects and 6,420 KiB, exactly the reachable set. Two readers on
  other threads (one on the current pointer, one holding the reference of the generation before it)
  ran 420 lookups of committed runs while it deleted and missed none; every sampled run is also
  found afterwards. Peak resident memory: 1.9 GiB for the collection test (it holds the
  2.4 GiB history in memory) and 4.3 GiB for
  `measure_claim_growth`, which holds several copies of the history. Times are in-memory CPU, not
  provider latency: on a real bucket the listing and each deletion are provider calls (the 17,988
  deletes are 1,125 batches of 16 and the default `--max-deletes` of 1,000 needs 18 runs).
- Not done: no page-size cap (the format already allows up to 1,024 pages with no version change,
  but smaller pages trade bytes for reads and writes on the claim's budget, see
  [claim cost as terminal history grows](../operations/commit-history-claim-scaling.md#stored-run-index-objects));
  the DuckDB control store keeps no write times, so its index objects are not collected
  (`--collect` answers `collection_unsupported`); the explicit command is the only way to collect an
  index written before this change or by a process that never claimed.
