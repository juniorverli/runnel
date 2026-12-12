# Claim cost as terminal history grows

Claiming a run ID must prove the ID is not already terminal. A fresh ID is absent from the
pointer's inline window and from every archive segment. Without a run index the proof reads the
pointer and then the **entire** archive chain; each segment names its parent, so the reads are
strictly sequential. Since 2026-11-20 the archive writer keeps a run index, and the
proof reads the pointer, the index root and one page, whatever the chain's length (see
[Run index](commit-pointer-archive.md#run-index) and the
[run index note](../architecture/run-index-note.md)). This page records what both cost and what
was and was not measured.

## What the claim reads

| Lookup | Control reads, current run index | Control reads, no index (walk) |
| --- | --- | --- |
| Fresh run ID (no history entry) | 3: pointer, root, one page | 1 pointer + every archive segment |
| Run still in the inline window | 1 (the pointer) | 1 (the pointer) |
| Published run in the head segment | 4: pointer, root, page, segment | 2 |
| Published run in an older segment | 5: pointer, root, page, one directory chunk, segment | 1 + its distance `d` from the head |
| Oldest published run | 5 | 1 + every archive segment |

A run ID with outcomes in several segments (expired attempts) reads each of them. A pointer
without a current index (a chain archived before the index, or one whose index was dropped or
removed) walks: run `runnel-ops history index` to build it. Every index failure falls back to
the walk, never to "fresh".

A segment holds the outcomes moved out when the inline window passes 256 outcomes (128 are
kept), so the chain grows by one segment per about 128 runs. Pointer size stays bounded (150 to
200 KiB measured, from 1,000 to 100,000 runs).

Every read shares the claim's one monotonic budget, the lease policy's renewal timeout
(10 seconds in `gcs_run_lease_policy`). A chain that cannot be walked inside it fails closed
with `history_deadline_exceeded` and writes no claim: the connection stops running until the
walk fits again. The walk never skips old history, and a manifest's existence is not proof of
publication (an orphan manifest does not make an ID terminal, and does not block a claim). Claim never reads
manifests, so a test about orphans cannot prove publication; the orphan matters later: if that run
claims and commits, writing its run record collides with the orphan and reports
`ManifestIntegrity`, except when the orphan's run ended by expiry. The "hit" read counts below are the
lookup of a terminal record (`find_run_terminal_outcome`) at the head of a claim of an already-used
ID. A claim that finds a record ended by lease expiry walks the chain again to decide whether a retry
is allowed, so its cost can be about twice the hit column; that second walk is not measured.

## Evidence

### Deterministic: read counts

`commit::history_scaling` tests assert the counts above against a synthetic chain of 100 to
10,000 runs. Through the index: a fresh claim makes 3 reads at 1,000, 3,000, 6,000 and 10,000
runs, the oldest run costs 5, the index answers every 97th of 10,000 runs exactly as the walk
does, and a claim fits a budget the walk exceeds. Without the index (the same history with the
index taken out): a fresh claim makes `1 + segments` reads (77 at 10,000 runs), a hit costs its
distance from the head, a published old ID is still refused with `RunAlreadyTerminal`, an orphan
manifest does not block a fresh claim, and a chain that exceeds the claim budget fails without
claiming.

### Measured with the run index (2026-11-20)

Same command, same fixture, debug build, on the in-memory fake store, after the run index was
built. "Index KiB" is the index the pointer reaches (root, pages and directory); "stored" counts
every index object the writer created, superseded ones included. The walk columns are the same
history with the index taken out.

| Runs | Segments | Index KiB | Index stored KiB | Build s | Fresh claim reads, index | Fresh claim CPU ms, index | Hit oldest reads, index | Fresh claim reads, walk | Fresh claim CPU ms, walk | Hit oldest reads, walk |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 0 | 0 | 0.0 | 1 | 0 | 1 | 1 | 0 | 1 |
| 1,000 | 6 | 53 | 202 | 0.1 | 3 | 12 | 5 | 7 | 30 | 7 |
| 10,000 | 76 | 625 | 24,238 | 3.6 | 3 | 12 | 5 | 77 | 283 | 77 |
| 50,000 | 386 | 3,195 | 609,452 | 73.0 | 3 | 21 | 5 | 387 | 1,403 | 387 |
| 100,000 | 774 | 6,420 | 2,411,160 | 280.6 | 3 | 21 | 5 | 775 | 2,806 | 775 |

Run on 2026-11-20 on one local machine, debug profile. The pointer and chain sizes match the earlier
table. At 100,000 runs the index has 32 pages (the writer doubled them past 65,536 run IDs).

The fresh claim stays at 3 reads and the oldest hit at 5 while the walk grows by one read per
about 128 runs; its CPU is the root and one page (up to 4,096 run IDs) instead of the whole chain.
Two costs grow instead, both in the writer, not in the claim:

- Each archive batch rewrites every page it touches, and a batch of about 128 run IDs touches all
  16 pages, so it writes (and first reads) the whole index: about 18 objects, but bytes that grow
  with the history (about 6.4 MiB a batch at 100,000 runs).
- Superseded index objects are unreachable, and without collection the stored total grows with
  the square of the history: 24 MiB at 10,000 runs for a 0.6 MiB index, 2.3 GiB at 100,000 runs
  for a 6.3 MiB one. The archive writer and `runnel-ops history index --collect` now collect them
  (next section). Index objects must never be removed by a lifecycle rule, which cannot tell them
  from the index in use.

### Stored run-index objects

The same fixture and command, release profile, on 2026-11-20 on one local machine, with
`RUNS=10000,50000` (the 100,000-run row measured on 2026-11-21 with `RUNS=100000`); the last column is the same history written by the archive writer with
automatic collection, one archive batch an hour apart. "Reachable" is the index the pointer
reaches; "stored" is every index object left in the store.

| Runs | Reachable KiB | Stored KiB, no collection | Stored KiB, automatic collection | Stored / reachable, collected |
| ---: | ---: | ---: | ---: | ---: |
| 10,000 | 625 | 24,257 | 1,243 | 2.0 |
| 50,000 | 3,195 | 609,552 | 6,322 | 2.0 |
| 100,000 | 6,420 | 2,411,360 | 12,457 | 1.9 |

Without collection, 5 times the runs stored 25 times the bytes. With it, 5.1 times: the store
keeps the pointer's generation and the one before it, so it holds twice the reachable index,
whatever the history length. At 100,000 runs it holds 12.2 MiB against 2.3 GiB without it.

Each archive batch still writes the pages it touches (about 6.4 MiB at 100,000 runs, which is
why the generation two back is worth deleting) but the bytes it leaves behind no longer pile up.
A page-size cap was not adopted: a batch of about 128 run IDs touches `min(128, P)` of the `P`
pages, so smaller pages only reduce the bytes written per batch once `P` passes 128, while each
touched page costs one read and one write on the claim's or commit's 10-second budget. At 100,000
runs, 64 KiB pages would mean 128 pages, about 81 touched per batch (4.1 MiB, against 6.4 MiB
now) for about 166 reads and writes instead of about 68 (32 pages, all touched), which is a
worse trade than the collection.

Reproduce:

```sh
RUNS=10000,50000 cargo test --release -p runnel-core --lib commit::history_scaling::measure_claim_growth -- --ignored --nocapture
```

### Measured before the index: in-memory CPU, debug build, synthetic history

Reproduce (any machine; about 50 seconds):

```sh
cargo test -p runnel-core --lib commit::history_scaling::measure_claim_growth -- --ignored --nocapture
```

Run on 2026-10-27, debug (unoptimized) profile, on the in-memory fake store. The history is the
real writer's archiving applied to one real commit plus synthetic overwrite runs
(1 object and 1 terminal record each, records not stored). Counts are exact. **Times are CPU
only (JSON decode and SHA-256 verification of each segment) and not provider latency.**

| Runs | Segments | Pointer KiB | Chain MiB | Fresh claim reads | Fresh claim CPU ms | Hit newest reads | Hit middle reads | Hit oldest reads | Hit oldest CPU ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 1 | 0.0 | 1 | 1 | 1 | 1 | 1 | 0 |
| 1,000 | 6 | 202 | 0.4 | 7 | 98 | 1 | 4 | 7 | 72 |
| 10,000 | 76 | 183 | 6.0 | 77 | 876 | 1 | 39 | 77 | 885 |
| 50,000 | 386 | 190 | 30.6 | 387 | 3,148 | 1 | 194 | 387 | 2,370 |
| 100,000 | 774 | 157 | 61.3 | 775 | 3,906 | 1 | 388 | 775 | 5,429 |

Reads and CPU grow linearly with history. CPU in a release build will be much lower, but it is
inside the same wall-clock budget, so debug figures are an upper bound for this fixture only.

The measurement was repeated on 2026-10-28 with debug assertions enabled and debug symbols
disabled. All read counts and chain sizes matched the table; the fresh-claim CPU times were
0, 51, 591, 2,103 and 3,551 ms respectively. The raw output is preserved in
`audit-claim-measurement.log`.
These are two local samples, not a provider-latency measurement or a statistical benchmark.

### Modeled, not measured: sequential latency

`reads x assumed round trip`, with the round trip an **assumption** (this change had no cloud
project, so no GCS latency was measured). The walk cannot overlap reads, so latency is the sum:

| Assumed round trip per segment read | Largest chain inside a 10 s claim budget | Runs at about 128 per segment |
| ---: | ---: | ---: |
| 25 ms | about 400 segments | about 51,000 |
| 50 ms | about 200 segments | about 25,600 |
| 100 ms | about 100 segments | about 12,800 |

The budget also has to cover the CPU above and the claim write, so treat these as ceilings.
Segment size here is about 80 KiB; transfer time of larger real segments (up to 1 MiB) adds to
each read. A connection that runs every 5 minutes (288 runs a day) would reach 12,800 runs in
about 44 days at the pessimistic round trip and 51,000 runs in about 177 days at the
optimistic one; hourly connections take 24 times longer.

## Operating envelope

With a current run index the claim no longer depends on the chain's length, so the envelope below
applies only to a connection that walks: a chain archived before the index, or one whose index was
dropped or removed. For such a connection, until a real provider measurement says otherwise, plan
for **about 6,000 runs of history per connection (about 50 segments)** as the point to act, half of
the pessimistic ceiling. Watch
`segments_verified` from `runnel-ops history audit --json` (one fresh-claim walk equals that count
plus the pointer read) and the elapsed time it reports. `runnel-ops` is the separate operator binary, and the `ops` image target ships it; `runnel` refuses `history` with `RNL-COMMAND-MOVED`. Over the envelope, do not raise the
claim timeout; build the index with `runnel-ops history index` (it is not bounded by the claim
budget: one walk under its own `--timeout-seconds`, 600 by default). Per-connection history that
has exceeded the ceiling without an index fails every claim closed, so it is an outage, not a
slowdown.

## Earlier decision and recommended design (superseded)

The decision below was taken on 2026-10-27; the run index was added on 2026-11-20 (pointer
version 9, older binaries refuse it). The design as built differs in the points the
[run index note](../architecture/run-index-note.md) lists in section 7.

Decision then: no index. The evidence is one modeled latency and one in-memory CPU measurement. It
proves the cost is linear and the ceiling exists, not where a real deployment sits, and an index
needs a pointer format change that older binaries must tolerate.

Recommended index design then:

1. **Never an authority for absence on its own.** Publication proof stays the exact terminal
   ref in the pointer's inline window or an archive segment. An index only says *where to look*
   for a present ID and *which segments cannot contain* an absent one.
2. **Complete-through marker.** A new immutable, content-addressed, generation-pinned
   `run-index` object (or a few, sorted, paged by digest prefix) lists a 16-byte truncated
   SHA-256 of each archived terminal run ID with the sequence of its segment, and records
   `covers_through_sequence`. The pointer references it with path, generation, size and digest,
   as it references archive segments.
3. **Fresh claim:** check the inline window; read the one index page for the ID's digest. Absent
   and the index covers the whole chain below the pointer's head: still walk only the segments
   newer than `covers_through_sequence` (a bounded lag). Present: read the one indicated
   segment and verify the exact ref (a truncated-digest collision then costs one read, never a
   wrong answer).
4. **Fail closed.** An index that is missing, corrupt, mismatched or not complete falls back to
   the full walk today's code does, never to skipping history. Both orders keep the claim's
   fencing and the exact terminal-ref proof unchanged.
5. **Migration without trust.** A separate read-only-then-write command (`runnel-ops history index`)
   walks the chain once, writes the index create-if-absent, and advances the pointer by CAS under
   the normal fence; extending it appends. New pointer field means a schema-version decision as
   with archive and view segments: every binary must be able to read it before any writer
   emits it. Do not index `manifests/<connection>/<run>.json`: a manifest can exist for a run
   that never published.
6. **Cheaper first option to evaluate:** pack archive segments fuller. The measured segments
   average 80 KiB against a 1 MiB cap, so merging the newest partial segment into the next
   overflow (as view segments already do) could cut the chain length by about 13 times for this
   workload with no new lookup structure. It changes how the chain is written, so it needs its
   own compatibility and crash-safety review.

Before building either: measure real GCS read latency and segment sizes for a production-like
history with a release build, and set the connection run rate the envelope must cover.
