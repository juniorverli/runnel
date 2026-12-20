# Memory sizing per sync mode

This page gives the measured peak heap of each GCS write mode and planning sizes
for Cloud Run. The numbers come from an offline test,
`dev/benchmarks/memory/tests/memory.rs`, which runs the real execution,
mapping, dedup, and Avro/Parquet writer path against synthetic data. It uses no
network and no cloud service.

## What each number is

Four different quantities appear in this repository. They are not interchangeable.

| Quantity | Where it comes from | What it is not |
| --- | --- | --- |
| Estimated retained bytes | Counters in the runtime: the run's shared budget (`memory_estimate`), the parent cache, destination buffers (`destination_buffer_peak_bytes`) | Heap or RSS: each covers one structure, and a page whose tree is built outside the budget is not in it |
| Allocator heap | The counting allocator in `dev/benchmarks/memory` | RSS: it omits the binary, stacks, TLS, native libraries and fragmentation |
| RSS | `/usr/bin/time` or `VmHWM` of one process | cgroup usage: it omits page cache, temporary files and child processes |
| cgroup memory | `memory.peak` and `memory.events` of a container with a memory limit | A per-allocation figure |

The run reports the first kind as `memory_estimate` (a block of integer counters: `limit_bytes`,
`peak_bytes`, `waits`, `wait_micros`, `forced_admissions`, `rejections`, `streamed_pages`,
`buffered_pages`, `selected_pages`) and the second as `process_peak_rss_kib`. The names are never
shared, so a reader cannot take an estimate for a measurement.

Only cgroup memory decides whether a Cloud Run instance is killed. Allocator-heap
tests on macOS show how a mechanism scales; they cannot certify an instance size.
The Linux cgroup gate [below](#linux-cgroup-gate) is the only measurement here that
can.

```sh
cargo test -p runnel-memory-benchmark --locked -- --nocapture
```

Each `memory-proof` line reports one run. The test fails, and prints the numbers,
if a streaming mode stops being flat or a dedup mode exceeds its budget.

## How it is measured

- The test binary installs a counting global allocator that wraps the system
  allocator. It records live and peak heap bytes. It does not read RSS. Only this
  binary uses the counting allocator, so other test binaries are unaffected.
- Each scenario resets the peak before its run. A reported peak is the highest live
  heap during the run minus the live heap at its start. The window runs from sink
  construction to the pipeline-pointer commit.
- The input is deterministic: 12-field rows of about 380 bytes of JSON each, served
  1,000 rows per HTTP page. The `date` cursor column is declared `format: date`,
  because dedup modes require a typed cursor column, so it is written
  as a typed date in every mode. The sink uses the CLI's batch limits (1,000 records or
  8 MiB per object) and `Limits::default()`.
- Object bytes staged during a measured run are hashed and dropped, as they would be
  after a real upload. Only a seeded prior view is kept, because `append_deduped`
  reads it back. That view is part of the baseline, and its read is counted.
- The allocator count is deterministic. Repeated runs gave identical numbers.

Heap is not the whole process. The binary, TLS/HTTP/GCS clients, thread stacks, and
allocator fragmentation add memory that the counter does not see. The sizing rule
below adds headroom for them.

## Linux allocator measurement (2026-11-26)

The same offline suite was run on Linux aarch64:
`cargo test -p runnel-memory-benchmark --locked -- --test-threads=1 --nocapture`.
All 42 non-ignored tests passed and printed 58 `memory-proof` lines. The
allocator peaks are the requested bytes above the baseline; they are not RSS.

| Case | Path | Input | Peak heap | Runtime estimate | Result |
| --- | --- | --- | --- | --- | --- |
| Ordinary JSON, one selected record, large unselected array | streamed | 1 MiB | 0.70 MiB | 1.13 MiB | 116,494 records |
| The same | streamed | 4 MiB | 0.70 MiB | 1.13 MiB | 466,019 records |
| The same, cursor reads through an index | buffered | 4 MiB | 232.56 MiB | refused at the 256 MiB budget | budget error, 0 records |
| The same, under a 16 MiB retained budget | buffered | 4 MiB | 14.41 MiB | refused | budget error, 0 records |
| `RecordExpander` keeping its parent, 128 children | streamed | 0.5 MiB | 2.82 MiB | 1.84 MiB | 128 records |
| Append Avro, 10k then 40k records | streamed | — | 6.35 then 6.36 MiB | — | flat |
| Append-deduped Avro, seed then N+N | buffered | — | 6.81 then 48.18 MiB | 6.64 heap per budget byte (limit 16) | within budget |
| Append-deduped Parquet, seed then N+N | buffered | — | 5.96 then 47.84 MiB | — | within budget |

The Linux numbers track the macOS ARM64 table for the buffered rows; the
streamed selected array is lower here (0.70 MiB against 1.58 MiB) and the
expander slightly higher (2.82 against 2.33 MiB). The assertions in the suite,
not the platform, define pass or fail.

## Local DuckDB process RSS

The allocator measurements above do not describe the embedded DuckDB process.
For the complete PokeAPI-to-DuckDB path, build the `duckdb_pokeapi` integration
test executable separately, then run
[`measure-duckdb-pokeapi-rss.sh`](../../dev/scripts/measure-duckdb-pokeapi-rss.sh).
The script invokes only that existing binary under `/usr/bin/time -v`; Cargo's
build memory is excluded from the measurement. Pass the binary path explicitly
if it is outside `target/debug/deps` or if more than one matching executable
exists.

This is a live test: it requests all PokeAPI catalog pages and writes a
temporary DuckDB database. Its output reports the process's maximum resident
set in KiB. Do not compare this value with the allocator-only heap rows below;
RSS includes DuckDB, the Rust binary, HTTP/TLS state, stacks, and native memory.
An earlier measurement recorded a live 1,351-record run and a 60–80 MB process RSS range.
That is historical evidence from the earlier test, whose completeness assertion
was weaker. The current test compares a separate reference catalog, exact IDs
and names, and terminal pagination. Its deterministic counterpart also proves
that premature truncation is detected. Re-run the live measurement before
claiming a current process RSS or provider result.

**Volume scaling (host, 2026-10-29).**
[`measure-duckdb-memory.sh`](../../dev/scripts/measure-duckdb-memory.sh) loads `PAGES` pages of 1,000 rows
(about 600 bytes of JSON each) through the same `run_duckdb_with_ports` that `runnel run` calls, at `PAGES`
and at four times it, under `/usr/bin/time`, with the engine's default limits and with
`memory_limit_bytes: 134217728` and `threads: 2`. Every run asserts its exact row count in the table and
the manifest. Peak resident set on macOS ARM64 (release build, brew libduckdb 1.5.6):

| Rows | Default engine limits | `memory_limit_bytes` 128 MiB, 2 threads |
| --- | --- | --- |
| 40,000 | 122 MiB | 122 MiB |
| 160,000 | 258 to 262 MiB | 249 to 253 MiB |
| 640,000 | 914 MiB | 426 MiB |

The DuckDB destination is **not flat**: its resident set grows with the rows of the run. The row-by-row
staging into the temporary table and the publication `INSERT ... SELECT` keep the data in the engine, and
`memory_limit_bytes` bounds only the engine's buffer manager, so it roughly halves the growth (914 to 426
MiB at 640,000 rows) without stopping it. Treat DuckDB as a mode for runs that fit the instance: budget about
1.4 KiB of resident set per further row of this shape for the default engine (0.5 KiB with the limit), set `memory_limit_bytes` below the
instance memory (see Resource controls), and use a GCS or BigQuery destination for volumes that do not fit.
This is a host measurement. It is not a cgroup result: the Linux gate has no libduckdb and does not run
the DuckDB destination (see [What the gate does not cover](#linux-cgroup-gate)). The instance-derived
DuckDB defaults (512 MiB instance: 74 MiB limit, one thread, 64 MiB of spill) have no cgroup measurement
either; the figures above are the only ones.

## Parallel reader queues

Independent stream, datetime-window and partition workers (`partitions.concurrency`) each have an 8 MiB queue of
serialized record chunks, with at most 64 queued chunks per worker to bound
queue metadata even for empty pages. The hard limit of 32 workers therefore permits at
most 256 MiB of queued record bytes. This cap is independent of
`max_total_bytes`; raising the input budget does not retain a whole stream or
window in memory. Each worker also holds its current decoded response/page and
at most one serialized chunk awaiting queue capacity. The coordinator decodes
one chunk at a time, and destination writer buffers remain separate. JSON heap
overhead and the current response are not included in the queue-byte figure.

A full queue blocks its producer. Each worker has its own queue so later
windows cannot consume the capacity needed by an earlier window. Pages larger
than 8 MiB are split between records; an indivisible serialized record larger
than the cap fails with a budget error. Streams sharing a `StreamGroup` run in
separate batches to prevent a blocked producer from holding the resource needed
by an earlier stream.

A stream that sets `partitions.concurrency` reads that many of its partitions at once, in batches of
that size, each batch taken in partition order. The workers borrow the parent rows the children share
(they are neither cloned nor charged again), so a pool adds queue bytes and one decoded response for
each worker, not a copy of the parent. The pool is limited by the handles the run preflights (at most 32,
shared with the datetime-window pool) and does not apply to a stream read as a parent.

The coordinator stages pages in stream/window order while requests are still
running. It checkpoints each successfully completed contiguous window without
waiting for later windows. A failed current window may have staged pages, as in
sequential execution, but it never publishes a checkpoint. Cancellation, deadline
expiry, lease loss, and sink failure close queues and wake blocked producers.
These queue bounds are asserted by Rust stress tests; they are not a new RSS or
allocator measurement of the complete parallel path.

HTTP response capacity is reserved separately before dispatch. A worker waits
when a peer's unsettled reservation temporarily leaves less than its requested
response cap; it does not send with an artificially reduced cap. Once peers
settle, the actual remaining total-byte budget applies. Waiters check run control
and refresh their request timeout before sending. Refused dispatches return the
reservation without consuming a request count.

## Parent-stream rows

A child stream that partitions by a parent reads the parent once per run and its
other children share the rows. Those rows are held in memory until their last
reader is done, and are bounded by one run-wide byte budget, separate from
`max_total_bytes` (response bytes read), from the output formats' buffers
above, and from `max_partitions` (the count of partitions).

- **What is counted.** An estimate of retained heap for each row held: the size of
  each JSON value, its string and key text, array capacity, and a fixed overhead per
  object entry. It is not process RSS and is not exact: allocator rounding and map
  layout are approximated. The partition values a child derives from the rows, and
  the response a page was decoded from, are outside it.
- **The budget.** 64 MiB by default across the run. Each row is charged before it is
  retained. A row that would pass the budget fails the run with a budget error before
  any child request or page, so no partial publication follows. It is a fixed bound,
  not a pipeline option. Streams with a parent run serially:
  `parallel_streams_supported` (`runnel/core/src/execution/runner.rs`) refuses
  the parallel path for any stream that resolves a parent, so one run never holds two
  copies of a parent for concurrent children. The partitions of one such child can be
  read at once (`partitions.concurrency`), over the one copy of the parent. A number is charged for its retained digits too (the
  JSON number text, which `arbitrary_precision` keeps as a string), rounded up to a
  multiple of 16 bytes as a conservative allowance; real allocator overhead varies by
  allocator and platform.
- **What is kept.** Only the fields the children read: each router's parent key and its
  `extra_fields` paths, plus the parent's own slice tag. A parent read through
  `incremental_dependency` keeps its whole rows, because its cursor field is read.
  A parent's wide fields no child reads are dropped as the page arrives.
- **Sharing and release.** The cache and every reader share one `Arc`, so a row is
  neither cloned nor charged again per child. The run counts the reads each parent will
  get from the streams it runs; after the last counted read the rows are dropped and
  their charge returned, even while that child is still extracting. A parent the count
  does not cover is kept to the end of the run. A count that falls short only causes the
  parent to be read again (more source requests, counted against the run's limits).
- **Measured, not RSS.** A synthetic parent of 200 rows of about 8.4 KiB each (a key,
  a name, an owner id, and an 8 KiB payload no child reads) is estimated at about
  1.65 MiB of retained heap when whole (1,728,092 bytes), and about 72.7 KiB
  (74,492 bytes) when only the fields its child reads are kept (a 23x reduction),
  measured again on 2026-10-28 with numeric text included, from the `parent-cache-proof` line of
  `cargo test -p runnel-core --lib parent_rows -- --nocapture`. Before this change
  the cache held a whole-row clone, and every child that read it cloned them again. Those
  are estimates of retained bytes, not allocator or RSS readings; the allocator-measured
  runs above do not include a wide-parent scenario.
- **Outside the budget.** The partition values a child derives from parent rows
  (`router_values` clones keys and `extra_fields`, and `stream` builds the combinations
  of several routers) are not counted. Many `extra_fields` or a cartesian product of
  routers can hold more than the cache reports. `max_partitions` bounds their count, not
  their bytes.

## Aggregate destination buffers

Avro and Parquet writers admit at most 64 MiB of JSON across all open stream
parts by default, or half the run budget when that is less (36 MiB under the 72 MiB
budget of a 256 MiB instance; see [Resource controls](#resource-controls)). They also measure retained encoded capacity (Avro) or encoded
capacity plus the Parquet writer's in-progress memory estimate. Before admitting
more JSON, and after each encoding slice, pressure stages the largest open part.

CSV, ORC and JSON Lines parts go through the same sink. This document has no CSV, ORC or JSON Lines measurements.
A completed page leaves the retained estimate at or below the aggregate limit.
Individual part record/JSON limits continue to apply.

The sink API `with_buffer_limit(bytes)` accepts a nonzero override up to 256 MiB,
configured before records arrive. Conversion slices contain at most 256 KiB of
JSON, or one larger record that fits both the part and aggregate admission limits.
One encoding slice can cross the retained estimate limit before it is measured
and staged. Parquet finalization can grow the output with a pending row group and
footer; codec and footer scratch allocations are additional. This is an admission
and retained-format-buffer bound, not an RSS or allocator cap. Input pages, Arrow
conversion arrays, stream/schema metadata, staged-object references, transport
buffers, and dedup's separately bounded JSON rows are outside the estimate.

Successful GCS run records and CLI JSON expose `destination_buffer_peak_bytes`
when measured; readable run output labels it as an estimate. The peak includes
pressure crossings and the final encoded output capacity, survives consuming
completion, and includes format writing during deduplicated compaction. Older
prepared records/manifests omit the optional field and remain readable. A failed
pressure upload returns an execution error before final publication; already
staged attempt objects remain unreachable unless an earlier checkpoint published
them through the existing fenced commit protocol.

The focused `runnel-formats` test
`many_small_streams_keep_aggregate_buffers_bounded_and_finish_exactly` interleaves
128 streams over three rounds in both formats, with a 32 KiB override, prints the
observed retained-format peak, verifies the bound after each page, then decodes all
384 records and checks per-stream part continuity. It measures the exposed
estimate. The local 2026-10-27 run measured 33,218 bytes for Avro and 34,290
bytes for Parquet with the 32,768-byte override; the small excess is the
measured crossing slice. The historical heap measurements below are separate
evidence.

## Measured peaks

Measured on the debug build, with N = 10,000 rows. Re-measured after the dedup
merge stopped cloning buffered rows and began releasing each completed stream.

| Mode | Format | Rows | Peak heap | Peak per row |
| --- | --- | --- | --- | --- |
| `append` | Avro | 10,000 / 40,000 | 7.32 / 7.34 MiB | flat |
| `append` | Parquet | 10,000 / 40,000 | 8.26 / 8.27 MiB | flat |
| `overwrite` | Avro | 10,000 / 40,000 | 7.32 / 7.34 MiB | flat |
| `overwrite` | Parquet | 10,000 / 40,000 | 8.26 / 8.27 MiB | flat |
| `overwrite_deduped` | Avro, Parquet | 10,000 (10% duplicate keys) | 34.55 MiB | 3,622 B per input row |
| `append_deduped` | Avro | 10,000 committed + 10,000 new (10% overlap) | 62.42 MiB | 3,273 B per merged input row |
| `append_deduped` | Parquet | 10,000 committed + 10,000 new (10% overlap) | 61.17 MiB | 3,207 B per merged input row |

**Streaming modes are flat.** When the input grows 4x, the streaming peak grows
1.003x for Avro and 1.001x for Parquet. The peak depends on page size and writer
batch size, not on how long the run is.

**Dedup modes are bounded by the configured input budget.** The current suite
measures a 10,000-row case; it does not claim a 4x scaling measurement for these
modes. The dedup budget counts serialized JSON bytes for rows entering the merge.
In these measured runs, each budget byte costs at most:

| Mode | Heap per budget byte |
| --- | --- |
| `overwrite_deduped` | 3.18 |
| `append_deduped` (Avro) | 2.87 |
| `append_deduped` (Parquet) | 2.81 |

`append_deduped` also holds the compressed committed objects it reads: 1.79 MiB
(Avro) and 0.55 MiB (Parquet) for 10,000 rows. Synthetic rows compress well, so
real data may read more bytes per row. The merge moves buffered rows and
committed bytes into the merge, releases committed bytes as each stream
completes, and sends merged rows to the bounded writer stream before moving to
the next stream. Each row is still held as a `serde_json::Value`, with a heap
allocation per string and key.

**Rule of thumb: bytes of buffer per row.** The rows of these runs are 1.09 KB of JSON
(10.9 MiB for 10,000 rows). Measured on the debug build with the in-memory merge:

| Mode | Rows the buffer holds | Cost per held row | What a run holds |
| --- | --- | --- | --- |
| `append`, `overwrite` | none: pages are encoded as they arrive | flat, 7 to 8 MiB for any run | one writer batch |
| `overwrite_deduped`, in memory | every row of the run | about 3.3 times the row's JSON: 3.6 KB for a 1.09 KB row | all rows, then the winners |
| `append_deduped`, in memory | every new row, and every row of the committed view | the same, 3.3 KB for each, committed or new | the committed view decoded as full rows, the new rows, and the winners; the compressed objects add 0.06 to 0.18 KB per committed row |
| `overwrite_deduped`, `append_deduped` with a spill directory | a quarter of the buffer, as JSON | independent of the row count: 7.9 MiB with a 4 MiB buffer for 10,000 + 10,000 rows, against 62.4 MiB in memory | the sorted runs live in files |

A committed row costs as much as a new one in memory because the merge writes a replacement of the
whole view, so each committed row is decoded into the same `serde_json::Value` tree as a new row (a
string and a map entry per field, about three times its JSON) and stays held until its key's winner
is chosen. The merge cannot keep only the keys or digests of the committed side, since a winner that
no new row replaces is a committed row that the replacement still has to write. The incremental
merge, which a view that is already deduplicated takes, does keep only keys for the committed
objects it does not rewrite. The buffer therefore admits about `buffer / (3.3 x JSON bytes per
row)` rows in all: at the default 64 MiB and 1.09 KB rows, about 19,000 rows, which is why 10,000
committed and 10,000 new rows are refused and 5,000 + 5,000 are not (31 MiB; the gate's refusal case is 40,000 + 10,000). Size from the largest
row, not the average.

What a user sees when the buffer is exceeded, with no spill directory: while the run's rows arrive,
`RNL-EXECUTION-DEDUP-BUFFER-EXCEEDED`; while the merge decodes the committed view or ranks the
winners, `RNL-RUN-BUDGET`. Either one ends the run before anything is staged, so nothing is
published. A shipped `runnel` run uses a spill directory by default (the system's temporary
directory, when writable), so the refusal is what an in-memory run meets: a destination with
`incremental_merge: true` and no `RUNNEL_DEDUP_SPILL_DIR`, or a host with no writable directory.

## One response, many bytes

The measurements above feed many small pages. A single response behaves differently:
the decoded JSON tree costs many times the serialized bytes, and `max_response_bytes`
(8 MiB by default) counts only the serialized bytes. The audit of 2026-10-28 found that a 4 MiB
response of tiny objects takes 337 MiB of heap.

A page is now read as it arrives, and never held whole, when the transport reads lazily
(the production HTTPS client does), nothing that judges the page reads the whole response,
and either the decoder is incremental (`JsonlDecode`, `JsonItemsDecode`, `CsvDecode`, an
iterable decoder) with an empty extractor path, or the body is **ordinary JSON**
(`JsonDecode`, the default) read by a static `PathExtractor` (a path of object keys and array
indexes, no `*`, no combined extractor), each optionally under `GzipDecode`. The manifest does
not change: manifests that use `JsonDecode` + `PathExtractor` stream as they are.
Anything outside the static path is still parsed under the strict rules (a repeated key or bad
syntax anywhere fails the page) and then dropped.

A paginator that reads `response` through **object keys** streams too, when none of those keys
is the selected path or inside it. The keys are captured as the body is read, and the paginator
is evaluated over them: `{{ response.get('next', '') }}`, `{{ response['meta']['next'] }}` and
a stop condition such as `{{ response.get('done', false) }}` all stream. The captured values
are the same ones the whole document holds at those keys: a missing key, `null`, an empty
string and a repeated token behave as they do on the buffered path. A paginator that reads an
index (`response['pages'][0]`), the whole document (`response`, `response.items()`), or the
selected array itself (`response.get('items', []) | length`) buffers. The captured keys are
capped at 256 KiB per page (16 times the largest page token): a page whose keys exceed the cap
fails with a budget error, and a cursor object over that size is not supported on the streamed
path. The cap is the bound on what the capture holds; it is not charged to the run's budget.

Everything else takes the **buffered fallback**: ZIP and XML responses, a stream whose
paginator reads an index, the whole response or a key the selection addresses, or whose filter
reads `response`, a transport that does not read lazily, property chunking, async reports. The fallback holds the
body and the decoded tree and charges both to the run's retained-memory budget (256 MiB of
estimate by default). The estimate now prices a tree at what the allocator gives it, so the
budget refuses a page when its heap would reach about the budget, instead of letting it run to
the process limit.

The table is the allocator's peak heap above baseline on macOS ARM64 (debug build for the first
table, release for the gate rows, one process per run, through the real executor in
`Mode::Read` with a counting sink), plus the runtime's own estimate of what it retained. The
tests in `dev/benchmarks/memory/tests/memory.rs` reproduce each row and assert its exact records or
budget error and a ceiling.

| Case | Path | Input | Peak heap | Runtime estimate | Result |
| --- | --- | --- | --- | --- | --- |
| Ordinary JSON, one selected record, large unselected array | streamed | 1 MiB | 1.07 MiB | 1.13 MiB | 1 record |
| The same | streamed | 4 MiB | 4.07 MiB | 1.13 MiB | 1 record |
| The same, cursor reads the response through an index (`response.get('items', [{}])[0]`) | buffered | 1 MiB | about 84 MiB | about 1.1x the heap | 1 record |
| The same | buffered | 4 MiB | 232.6 MiB | refused at the 256 MiB budget | budget error, 0 records |
| The same, under a 16 MiB retained budget | buffered | 4 MiB | 14.4 MiB | refused | budget error, 0 records |
| The same, cursor reads one fixed key (`response.get('next', '')`) | streamed | 4 MiB | 4.07 MiB | 1.13 MiB | 1 record; cgroup figure: pending the hosted gate run |
| Many selected records, `max_records` = 1 | streamed | 4 MiB | 4.07 MiB | refused | budget error, 0 records |
| `RecordExpander` keeping its parent, 128 children | streamed | 0.5 MiB | 2.33 MiB | 1.84 MiB | 128 records |
| Dense selected array, every record delivered (`JsonItemsDecode`) | streamed | 4 MiB | 1.58 MiB | 1.13 MiB | 466,019 records |

Before the change the first two buffered rows were 84 MiB and **337 MiB** (accepted, estimate
64.5 MiB), the expander 76 MiB (estimate 1.02 MiB) and the limit case 302 MiB. Three things the table
shows, and that a sizing decision must keep in mind:

- **A streamed page of up to 4 MiB is read whole before its first record is delivered.** The read-ahead (`ExecutionPlan::set_body_prefetch_bytes`, default `DEFAULT_BODY_PREFETCH_BYTES`) keeps a slow consumer from leaving the connection idle mid-body. It is taken from the budget only when the budget can spare it, so a page costs up to 4 MiB more than its batch; a larger page, or one the budget cannot hold, is decoded as it arrives. The streamed rows of this table are measured with the read-ahead off (`set_body_prefetch_bytes(0)`), so they show what the decoding pipeline itself keeps. With the default, a page whose body fits the bound holds that body once more: the 1 MiB selected array peaks at 1.70 MiB instead of 0.70 MiB, and the 4 MiB ordinary-JSON page at 8.07 MiB instead of 4.07 MiB in this harness, which also holds its own copy of the response (macOS ARM64, debug build, 2026-11-29). The test `the_default_read_ahead_costs_a_streamed_page_at_most_its_own_bytes_again` asserts that bound.
- **A streamed page costs its own bytes in this harness and a constant beyond that.** The 4 MiB
  rows include the harness's copy of the response; over the production client (the gate rows
  below) the same pages take 0.94 MiB of heap and the response never exists whole.
- **The estimate now tracks the heap on the buffered path** (heap / estimate between 0.85 and 1.6
  is asserted; it was 3x to 8x). Size a pipeline that must buffer by the budget: a page of tiny
  objects costs about 700 bytes of heap per object, so a 4 MiB page of them needs about 230 MiB. A
  page that reads the response and outgrows `--memory-limit-bytes` fails with a budget error and
  `memory_estimate.rejections >= 1`; raise `--memory-limit-bytes`, `resources.batch_bytes` and
  `resources.record_bytes` together.
- **A fixed-key cursor costs what the same page costs without one.** The 4 MiB page read through
  `response.get('next', '')` peaks at the same 4.07 MiB as the page with no cursor: the captured
  keys are a few bytes, and an index or the whole document is what forces the 232.6 MiB buffer.
- **Some buffered pages are not charged at all.** A page read through property chunking decodes
  without the budget, and an XML tree is charged only once it is built (a large document can still
  take its full size first). Async reports are charged but undercount: see below.

**Async reports.** An asynchronous export's report is one file, decoded whole under the same
budget. Measured through the gate (40,000 wide rows, about 13 MiB of JSON lines): 196 MiB of heap
against a 124 MiB estimate (1.6x), 263 MiB of cgroup memory. At four times the rows the budget
refuses the report (budget error, 237 MiB of heap reached first), so the default budget stops a
report before it takes a 512 MiB instance. The estimate still undercounts this path by about 1.6x,
and a pipeline that raised `--memory-limit-bytes` for its reports has to leave that much room.

What helps without a code change: a provider page size that keeps responses small,
JSON lines or CSV when the provider offers them, a cursor in a header or a count paginator
rather than a field read from the body, internal concurrency 1 for the buffered path, and append
or overwrite (not dedup) for large runs. Lowering `max_response_bytes` alone only rejects pages
that would not fit; it does not make them finish.

## Resource controls

All of these are additive: an option left unset keeps the previous behavior, and an
invalid value stops the process before any effect.

**Run memory envelope.** `runnel run` and `runnel serve` accept
`--memory-limit-bytes` (default from the instance memory, see the profile table below;
4 MiB to 64 GiB), `resources.batch_records` (1,000), `resources.batch_bytes` (1 MiB) and `resources.record_bytes` (8 MiB). The first is the
estimated heap a run may retain at once across decoded batches, queued chunks,
buffered documents and derived partitions; the others cut the batches handed to the
destination and refuse an indivisible record that is too large (the page fails with
a budget error, the record is never delivered, and no checkpoint is cut for the
page). The figures are estimates of retained heap, never process memory: choose
the limit well below the instance memory, leaving room for the allocator, TLS, the
destination's own buffers and native engines. A combination no run could use (a batch
plus a record over one eighth of the limit) is refused as `resources_invalid`
(`run`) or at startup (`serve`).

**Instance-derived defaults.** Without an explicit option, the defaults follow the memory
and CPUs of the instance the process runs in. The instance is `RUNNEL_INSTANCE_MEMORY_BYTES`
(see the [deployment contract](deployment-contract.md#environment-variables)), else the cgroup
v2 `memory.max`, else the cgroup v1 `memory.limit_in_bytes`; with no limit found, every default
stays at the figures above (run budget 256 MiB, dedup buffer 64 MiB, DuckDB its own defaults).
The formulas are in `runnel/core/src/execution/profile.rs`. A quarter of the memory is
the run budget, between 72 MiB (the smallest budget that validates with the default batch and
record sizes) and 256 MiB. The dedup buffer is the smaller of an eighth of the instance,
clamped to 16 to 256 MiB, and three quarters of the actual run budget. DuckDB's
engine total is a third of the memory: its memory limit is that third less 64 MiB and 32 MiB
per thread, at least 16 MiB, and its threads are the CPU count clamped to 1 to 4, dropped while the
limit would fall under 64 MiB. Its temp cap is an eighth of the memory, at least 1 MiB.

| Instance memory | Run budget | Dedup buffer | DuckDB memory limit at 1 / 2 / 4 CPUs | DuckDB threads at 1 / 2 / 4 CPUs | DuckDB temp cap |
| --- | --- | --- | --- | --- | --- |
| 256 MiB | 72 MiB | 32 MiB | 16 / 16 / 16 MiB | 1 / 1 / 1 | 32 MiB |
| 512 MiB | 128 MiB | 64 MiB | 74 / 74 / 74 MiB | 1 / 1 / 1 | 64 MiB |
| 1 GiB | 256 MiB | 128 MiB | 245 / 213 / 149 MiB | 1 / 2 / 4 | 128 MiB |
| 2 GiB | 256 MiB | 192 MiB | 586 / 554 / 490 MiB | 1 / 2 / 4 | 256 MiB |
| 8 GiB | 256 MiB | 192 MiB | 2634 / 2602 / 2538 MiB | 1 / 2 / 4 | 1 GiB |

**What a run reserves before its first request.** A run holds the destination's whole writer buffer
limit in the run budget from the start, and keeps `2 x (resources.batch_bytes + resources.record_bytes)` free for the
reader the run is blocked on; a run whose budget cannot hold both stops before it reads anything
(`execution_failed`, with a `runnel_run_budget_refused` event naming `limit: "destination_buffer"` and
the figures). The writer buffer limit is a pure function of the run budget,
`min(64 MiB, budget / 2)` (`runnel_formats::buffer_limit_for_run_budget`), taken by every
destination except where the deduplicating modes take the smaller of the instance ceiling and three
quarters of the actual run budget (`ResourceProfile::dedup_buffer_for_run_budget`). Validation keeps
`2 x (batch + record)` to a quarter of the budget, so either reservation fits with the head reserve.
The destinations that keep every row of a run in memory until they send it (Pub/Sub, Sheets and ClickHouse) have no
writer buffer; each reserves `min(2 x limits.max_total_bytes, budget / 2)` instead, an estimate of what the rows it
holds take once encoded, and counts the rows it holds against it.
This is admission of estimated retained memory, not a guarantee on peak RSS, codec scratch or allocator
overhead; see the measurements and limitations above.
Until 2026-11-19 the writer limit was a fixed 64 MiB: 64 MiB plus the 18 MiB kept free with the default
batch and record sizes is 82 MiB, which the 72 MiB budget of a 256 MiB instance cannot hold, so every run
on a 256 MiB instance was refused at startup whatever its records, while the same run measured 43 to 54 MiB of
RSS under a 512 MiB profile.

| Instance memory | Run budget | Writer buffer (reserved) | Dedup buffer (reserved) | Kept free for the reader | Left for a buffered page with plain writer | Record limit: default / largest | Most a streamed page costs |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 128 MiB | 72 MiB | 36 MiB | 16 MiB | 18 MiB | 36 MiB | 8 / 8 MiB | its batches (1 MiB) and one record |
| 256 MiB | 72 MiB | 36 MiB | 32 MiB | 18 MiB | 36 MiB | 8 / 8 MiB | its batches (1 MiB) and one record |
| 512 MiB | 128 MiB | 64 MiB | 64 MiB | 18 MiB | 64 MiB | 8 / 15 MiB | its batches (1 MiB) and one record |
| 1 GiB | 256 MiB | 64 MiB | 128 MiB | 18 MiB | 192 MiB | 8 / 31 MiB | its batches (1 MiB) and one record |
| 2 GiB and above | 256 MiB | 64 MiB | 192 MiB | 18 MiB | 192 MiB | 8 / 31 MiB | its batches (1 MiB) and one record |

The record limit is `resources.record_bytes`: the most estimated heap one record may retain, about 2 to 4 times
its JSON text for ordinary records (an 8 MiB limit takes records of 2 to 4 MiB of text, and a record of
many tiny nested objects costs an order of magnitude more per byte). The largest value validation takes is
one eighth of the budget less the batch size (`resources.batch_bytes`, 1 MiB). A page the runtime reads as it
arrives is never held whole; a page it must buffer (see [One response, many bytes](#one-response-many-bytes))
is charged its body and its decoded tree against what the writer leaves of the budget, and a page of tiny
objects costs about 700 bytes of heap per object, so at 256 MiB the largest buffered page of them is about
50,000 objects (a little over 1 MiB of text). A record or page that does not fit ends the run with
`RNL-RUN-BUDGET`, a `runnel_run_budget_refused` event with the limit (`memory` or `record`), the
figures and the setting to change, and no partial publication. A combination of options that validation
refuses (`resources.record_bytes: 16777216` at 256 MiB) stops `runnel run` before anything starts, as
`resources_invalid` with a `message` that names the setting to lower and the memory it would need.

These values are derived by formula. The hosted Linux gate is the only measurement of them, and
it has not run them yet. At 512 MiB the 256 MiB budget reached 277.7 MiB of cgroup memory in the
2026-10-29 local Docker measurement, and the same fit at 128 MiB predicts about 151 MiB; the hosted
gate must confirm that. The runtime applies the run budget and, for deduplicating runs, the dedup
buffer (see GCS deduplication). For a DuckDB destination the DuckDB values apply too, for each
field the document leaves unset (see DuckDB below). Under `serve`, each child derives from its share
of the instance (the memory divided by `--max-active-runs`), so with two runs on 1 GiB each child
gets a 128 MiB budget.

**Service admission.** `runnel serve --max-active-runs N` (default 1) bounds the
extraction children alive at once; a request beyond it gets `503` with
`{"code":"service_busy"}` and `Retry-After: 5`, without spawning anything (see
[Cloud Run scheduling](cloud-run-scheduling.md)). `serve` runs every request in its
own `runnel run` process, so `--memory-limit-bytes` there is the whole service's
figure and each child receives its share, `limit / N`. Without it each child derives its
defaults from its share of the detected instance (see Instance-derived defaults), and keeps
the 256 MiB default only when no instance limit is found, so for N above 1 set it where none is found.

**Process memory in the logs.** The terminal `runnel_run_lifecycle` event
(and the same event `serve` forwards) carries `process_peak_rss_kib` on Linux: the
kernel's peak resident set of the run process (`VmHWM`). It is a different
number from `destination_buffer_peak_bytes` (an estimate for the output format
buffers), from `memory_estimate` (the run budget's counters, see below) and from the cgroup
peak.

**Estimated memory in the output.** `runnel dry-run --json` and `runnel check --json` carry
`memory_estimate`, the run budget's counters: `limit_bytes`, `peak_bytes`, `waits`, `wait_micros`,
`forced_admissions`, `rejections`, `streamed_pages`, `buffered_pages`, `selected_pages`. They are
estimates of retained heap, not RSS, and they sit beside `process_peak_rss_kib`, never in place of
it. A refusal is a failed run with its cause code, not a success with a high `rejections`.

**GCS deduplication.** `overwrite_deduped` and `append_deduped` keep every retained
record, every decoded committed row and every winner entry in memory, charged as an
estimated heap size against the destination buffer limit (64 MiB by default). Since the estimate
tracks the heap, the limit admits about the buffer divided by 3.3 times the JSON bytes of a row
(see the rule of thumb under Measured peaks): on the gate's 1.09 KB rows the default admits 5,000
committed and 5,000 new rows (31 MiB of heap) and refuses 40,000 and 10,000. The
first charge over the limit fails the run with a budget error before anything is
staged, so it publishes nothing. The committed view is read within the room the buffer
has left: when the declared sizes of the committed objects, summed over all streams, exceed
that room, the run fails with a budget error before it reads any of them. The read cap is
the response quota (`total_bytes`) and the 256 MiB process cap, narrowed to the buffer's room (a spilling merge has no process cap and no buffer room to narrow to).
When an instance limit is known, the buffer limit is the smaller of an eighth of the instance
memory (clamped to 16 to 256 MiB) and three quarters of the actual run budget: 64 MiB at
512 MiB, 128 MiB at 1 GiB, and 192 MiB from 2 GiB with default budgets. Without a known
instance limit it uses the plain writer rule, up to 64 MiB. This implements option 1 of the dedup ceiling decision below
for instances up to 1 GiB. By default `append_deduped` and `overwrite_deduped` spill to local files under
`RUNNEL_DEDUP_SPILL_DIR` or the system's temporary directory (see Dedup spill below). The in-memory merge
applies when no writable temporary directory is available or when `incremental_merge: true` is set without
`RUNNEL_DEDUP_SPILL_DIR`, in which case a committed view larger than the buffer is refused rather than spilled.
For a large load, append objects and deduplicate in the warehouse, or use the spill merge below on disk-backed storage.

**Dedup spill.** The same two modes merge through local spill files instead (option 2
of the decision below): under `RUNNEL_DEDUP_SPILL_DIR` when it is set (see the
[deployment contract](deployment-contract.md#environment-variables)), and under the system's
temporary directory when it is not and the process can write there. The in-memory merge above is
what a run does with no directory it can write, and what a destination with
`incremental_merge: true` does unless the variable is set. The run's rows are
held as JSON and written to a per-stream file once they pass a quarter of the buffer; each committed
object is read and decoded straight to a second file, one object at a time, so the view is read up
to the response quota (`total_bytes`), not the buffer's room and not the 256 MiB process cap of the
in-memory merge, and the declared-size refusal above compares the view with that quota only. At finish each stream's rows are read back in
extraction order, ranked by the same core winner rule, sorted in buffers of a quarter of the limit
into runs, and merged by key, at most 64 runs at a time (fewer when 16 KiB reader blocks for them
pass a quarter of the limit). Winners leave in canonical key order, the in-memory merge's order, and
reach the writer in chunks of a quarter of the limit. Everything the merge holds is charged to the
same buffer limit, so its memory does not follow the committed view; the output writer keeps its
own buffers as before. One committed object, compressed, and one decoded batch of it must still fit
the buffer. The record and byte quotas (`records`, and `total_bytes` of merged JSON per stream: up to
256 MiB in memory, up to the quota itself when the merge spills) apply as in memory. A view that
grows past 256 MiB therefore keeps merging while the spill files fit `RUNNEL_DEDUP_SPILL_MAX_BYTES`, and
stops at `RNL-EXECUTION-DEDUP-SPILL-CAP-EXCEEDED` after that. The spill files may hold `RUNNEL_DEDUP_SPILL_MAX_BYTES` at once
(a quarter of the instance memory by default, at most 1 GiB: 128 MiB at 512 MiB, 256 MiB at 1 GiB); past it the run fails with `RNL-EXECUTION-DEDUP-SPILL-CAP-EXCEEDED` and publishes
nothing. The files hold record contents and nothing else, in a per-run subdirectory created `0700`
with files `0600`, removed on success, failure and cancellation (not after the process is killed by
a signal). With `RUNNEL_DEDUP_SPILL_DIR` unset, spill mode still runs using the system's temporary directory when writable (except for `incremental_merge: true`, which stays in memory unless the variable is set). Spill mode publishes the same rows in the same order; object boundaries can differ, because
the writer receives the winners in chunks.

**Cloud Run caveat.** Cloud Run's local filesystem is backed by the instance's memory unless a
volume is mounted, so spilling to it moves the bytes from the heap to the same memory limit. The
setting helps only with a mounted volume or a host whose disk is real storage. No Cloud Run or
cgroup measurement of spill mode exists yet; the figures below are the local allocator benchmark.

**BigQuery.** The destination stages each bounded batch to the attempt's staging table
during extraction instead of holding the run's records until its end, so the
run-wide `max_records` and `max_total_bytes` are cost quotas and no longer bound the
collector's memory. A stream holds at most 1 MiB of estimated heap or 10,000 rows
before it stages a batch, and all open streams together 8 MiB; the largest is staged
first, and a single row larger than the buffer fails the run with a budget error.
Batches have deterministic identities (insert IDs by attempt and stream; load jobs by
table and batch number), so a retried batch finds its object and job. Nothing reaches a
target table before the fenced publication job, and a failure before publication
deletes the attempt's staging tables. With `staging_method: load_job` every batch is its
own load job and control-bucket object, up to a few hundred per stream at the 256 MiB run
cap, where a run used to submit one per stream; BigQuery limits the load jobs a table
may receive per day, so check that quota before scheduling many large runs on `load_job`
(`insert_all` has no such per-batch job). Two limits remain. An overwrite stream with the default
`reject_empty_overwrite: true` holds its mapped rows until
the source ends, because that guard must run before any provider request. That memory has a
bound of its own, 64 MiB of estimated heap: a run that reaches it is refused with a budget error
before any provider request, instead of holding rows until the process is killed (the guard and
dataset identity are unchanged). Setting `reject_empty_overwrite: false` lets rows stage as they are read and permits empty replacements. And the target table is now verified or created by the publication,
after the source ends (before any DML), so an unowned target is reported after the source was
read.

**DuckDB.** The destination configuration takes optional `memory_limit_bytes`
(16 MiB or more), `threads` (1 to 256), `temp_directory` and
`max_temp_directory_bytes` (1 MiB or more). They are validated offline and applied to
the writer connection before its first statement. They are not part of the commit
identity, but the digest of the Pipeline's `destination` block covers every field, so adding one
changes `destination_sha256` like any other edit (apply Terraform again for a
digest-pinned deployment). An unset field takes the instance-derived value of the table above:
the memory limit, the threads and the temp cap. The derivation applies only when an instance limit
is known, from a container limit (cgroup) or `RUNNEL_INSTANCE_MEMORY_BYTES`; with none, DuckDB keeps
its own defaults: 80% of the machine's RAM, one thread per core, and spill files beside the
database. The derived values are runtime settings, never written into the document, so they do not
change `destination_sha256`. A field the document sets is kept, even when it is larger than the
derived value. `temp_directory` is never derived. The memory limit covers the engine's buffer manager
only; other engine allocations come on top, and the process total is not capped. The code
estimates the rest as 64 MiB plus 32 MiB per thread; these are allowances, not
measurements. On Cloud Run the
default filesystem, `/tmp` included, is memory-backed, so a temporary directory
there does not move spill off the instance's memory; only a mount backed by a real
disk does.

**DuckDB past the instance.** The derived limit does not bound a run's total memory, so a run
larger than the instance can still be killed by the kernel. What the code does on the engine's
out-of-memory or full temp directory (read from `destinations/duckdb/src/sink.rs` and `run.rs`,
not run in a test): every engine error while extraction stages records becomes
`ExecutionError::Sink`, which ends the run `execution_failed`. A full temp directory gives the same
code, because the engine's own message is discarded. `storage_failed` is the code only when the
database cannot be opened (`runnel/cli/src/runtimes/duckdb.rs`), not for a run that outgrows
the instance. A publication failure on the database after the extraction is durable is released
for retry, not ended, because its message starts with `database_`. No cgroup measurement of
DuckDB exists: the host figures above show the resident set can pass the memory limit.

## Linux cgroup gate

The allocator tests above run on any platform and show how a mechanism scales. The
gate is the measurement that can decide a container size: it runs the workloads of
[`memory-gate-workloads.tsv`](../../dev/scripts/memory-gate-workloads.tsv) (the `gate_*` tests of
`dev/benchmarks/memory/tests`, ignored by default) in Docker containers with a real memory limit, and
judges what the kernel recorded.

```sh
# Hosted GitHub-managed Linux only; local Docker/VMs remain disabled.
dev/scripts/memory-cgroup-gate.sh pull         # fetch the pinned toolchain and runtime images
dev/scripts/memory-cgroup-gate.sh build        # compile once, in the production toolchain image
dev/scripts/memory-cgroup-gate.sh run 512      # then measure; also: run 1024
```

`build` compiles a release test binary and the production `runnel` binary with the Rust image the
[Dockerfile](../../deploy/Dockerfile) uses and spends nothing the measurement counts. The binary is built
with `--no-default-features --features http,gcs` by default. Set `GATE_RUNNEL_FEATURES` to
replace that list. The CLI defaults also include `localfs` and `secrets`. No workload reads BigQuery or PostgreSQL (whose TLS now uses rustls, so it needs no OpenSSL headers). `run` starts each workload in a fresh `debian:bookworm-slim` container (the
production runtime base) with the limit, no swap, one CPU and a memory-backed `/tmp`, so the process
tree and its temporary files count. It needs Docker with cgroup v2 and a kernel that has `memory.peak`
(5.19 or later), and holds the pinned images, which `dev/scripts/memory-cgroup-gate.sh pull` fetches; `run` itself never pulls.
The Rust [`runnel-ci memory`](../../dev/tools/runnel-ci/README.md) command then judges the evidence, which `run` keeps
under `target/memory-gate/evidence-<limit>`. `runnel-ci memory-report` renders each release's numbers from that evidence; see [release numbers](release-numbers.md).

A workload passes only if all of these hold, **with no exemption for any workload**:

- the container's `memory.peak` stays under the margin: 350 MiB at 512 MiB and 700 MiB at
  1 GiB (the same 68%). The margin is provisional, a target to verify, not a promise;
- `memory.events` records no `oom` or `oom_kill`, and Docker did not report an OOM kill;
- the workload exits 0, so its exact record count (or its exact budget error) held;
- it ended the way the table expects (`outcome=extracted` or `outcome=refused`). A refusal is a
  correct result for an input the runtime must not accept, and the verifier lists it apart: it never
  counts as proof that a workload of that size completes;
- a scaled workload run at 4 times the pages delivers exactly 4 times the records, and both its
  resident set and its cgroup peak stay within 125% of the 1x run (plus 16 MiB and 32 MiB), so a path
  that buffers the run fails while it still fits.

The workloads go through real TLS to a local provider and the production HTTPS client, with the real
executor and Avro or Parquet writers. They are not warmed up: the process pays for everything it
loads. A workload whose process is `production-binary` runs the shipped `runnel` as a child of its
test binary (`runnel dry-run --json` or `runnel run --json`, trusting only the provider's certificate
through `SSL_CERT_FILE`); the cgroup counts the child, the provider that feeds it, the fake GCS the
`run` workload writes to, and `/tmp`.

| Workload | Shape |
| --- | --- |
| `gate_stream_avro_append`, `gate_stream_parquet_overwrite` | 40 and 160 pages of 1,000 rows, committed through the GCS-shaped sink |
| `gate_gzip_jsonl`, `gate_zip_jsonl` | the same rows as one gzip member or one ZIP archive (four files) per page |
| `gate_parents_extra_fields` | `25 x pages` parents, each handing a field to a child request of five records |
| `gate_multi_worker`, `gate_multi_worker_pressure`, `gate_multi_worker_pressure_refused` | four streams, four workers; the second on ordinary JSON whose cursor reads an index of the body, so each page is held whole, under the smallest budget (4 MiB) with pages of 1,000 rows of 512 bytes of text; the third with 4 KiB of text per row, a body over the budget, refused |
| `gate_cli_gzip_jsonl`, `gate_cli_dense_json` | the shipped `runnel dry-run` on gzip JSON lines (40 and 160 pages) and on the dense ordinary-JSON page |
| `gate_cli_run_gcs` | the shipped `runnel run` of the default build on the same gzip JSON lines as `gate_cli_gzip_jsonl` (40 and 160 pages): extraction, Avro staging, publication and commit to a fake Cloud Storage in the same cgroup (`RUNNEL_GCS_LOOPBACK_ENDPOINT`, anonymous credentials) |
| `gate_dedup_overwrite_avro`, `gate_dedup_overwrite_refused` | the bounded dedup mode at 10,000 rows (a tenth repeating keys) and at 40,000 rows, which the default budget refuses |
| `gate_dedup_append_avro`, `gate_dedup_append_refused` | `append_deduped` at the 512 MiB instance budgets (128 MiB run, 64 MiB buffer), in memory: a committed view of 5,000 rows merged with 5,000 new rows, a tenth of them replacing committed ids; and a view of 40,000 rows with 10,000 new rows, which the buffer refuses |
| `gate_async_export`, `gate_async_export_refused` | an asynchronous export whose 40,000-row report is held whole, and the same at 160,000 rows, refused |
| `gate_dense_json_page`, `gate_json_items_page` | a 4 MiB response of tiny objects, one selected record, through ordinary JSON (the audit's unchanged manifest) and through `JsonItemsDecode` |
| `gate_gzip_json_page`, `gate_wide_skipped_object_page` | the dense page under `GzipDecode`, and a page whose skipped part is one object of 100,000 keys |
| `gate_selected_limit_page`, `gate_items_selected_limit_page` | 4 MiB of selected records under a one-record limit: a budget error and no output |
| `gate_expander_page`, `gate_items_expander_page` | a 0.5 MiB parent expanded into 128 children that keep it |
| `gate_items_selected_page` | a dense selected array: 466,019 records |
| `gate_dense_json_buffered`, `gate_dense_json_refused` | the dense page through a manifest that reads the response: refused by the default budget, and by a 16 MiB budget |

The quotas (pages, records, total bytes) are raised for these runs, within the product's own ceilings
(a response may not exceed 32 MiB, a run 10,000 pages): they exist to bound cost, and the gate asks for
the work itself. Volume comes from more pages, never from a larger response.

**Measured on 2026-10-29** (Docker 29.5.2 on a Linux 6.8 kernel with cgroup v2 under colima on macOS,
aarch64, release build, one run per workload; evidence in
the archived measurement summaries,
`integration-gate-512-summary.json` and `-1024-`). The gate passed at 512 MiB and at 1 GiB: 32
runs, no OOM event, 26 extractions and 6 refusals in each. The cgroup column is `memory.peak`;
the resident set is the test binary's, or the child's for the `runnel` rows.

| Workload | cgroup peak | Peak resident set | Allocator heap | Records |
| --- | --- | --- | --- | --- |
| `gate_stream_avro_append`, 40 / 160 pages | 27.9 / 27.8 MiB | 23 / 23 MiB | 2.2 MiB | 40,000 / 160,000 |
| `gate_stream_parquet_overwrite`, 40 / 160 | 30.2 / 30.4 MiB | 25 / 25 MiB | 2.2 MiB | 40,000 / 160,000 |
| `gate_gzip_jsonl`, 40 / 160 | 27.5 / 27.6 MiB | 23 / 24 MiB | 2.0 MiB | 40,000 / 160,000 |
| `gate_zip_jsonl`, 40 / 160 | 32.2 / 32.2 MiB | 28 / 28 MiB | 6.1 MiB | 40,000 / 160,000 |
| `gate_parents_extra_fields`, 40 / 160 | 27.7 / 30.9 MiB | 23 / 25 MiB | 1.4 / 5.4 MiB | 5,000 / 20,000 |
| `gate_multi_worker`, 40 / 160 | 28.0 / 28.2 MiB | 24 / 24 MiB | 2.2 MiB | 40,000 / 160,000 |
| `gate_multi_worker_pressure`, 40 / 160 | 37.4 / 37.5 MiB | 32 / 33 MiB | 5.6 MiB | 40,000 / 160,000 |
| `gate_cli_gzip_jsonl` (`runnel`), 40 / 160 | 41.5 / 41.6 MiB | 23 / 23 MiB | n/a | 40,000 / 160,000 |
| `gate_cli_dense_json` (`runnel`) | 48.0 MiB | 23 MiB | n/a | 1 |
| `gate_dense_json_page` (ordinary JSON, unchanged manifest) | **34.5 MiB** | 27 MiB | 0.94 MiB | 1 |
| `gate_json_items_page` | 34.3 MiB | 26 MiB | 0.94 MiB | 1 |
| `gate_gzip_json_page`, `gate_wide_skipped_object_page` | 26.3 / 32.3 MiB | 23 / 29 MiB | 0.30 / 6.3 MiB | 1 |
| `gate_items_selected_page` | 34.2 MiB | 26 MiB | 1.6 MiB | 466,019 |
| `gate_expander_page`, `gate_items_expander_page` | 28.9 / 28.6 MiB | 24 / 24 MiB | 2.3 MiB | 128 |
| `gate_dedup_overwrite_avro` (bounded mode) | 54.9 MiB | 51 MiB | 25.0 MiB | 10,000 in, 9,000 out |
| `gate_async_export` (report held whole) | 263.0 MiB | 259 MiB | 195.8 MiB | 40,000 |
| *Refusals:* `gate_selected_limit_page`, `gate_items_selected_limit_page` | 30.5 / 30.4 MiB | 26 MiB | 0.2 MiB | budget error, 0 |
| `gate_dense_json_refused` (16 MiB budget) | 42.0 MiB | 37 MiB | 14.4 MiB | budget error, 0 |
| `gate_dedup_overwrite_refused` (40,000 rows) | 88.6 MiB | 84 MiB | 51.7 MiB | refused, nothing published |
| `gate_dense_json_buffered` (default budget) | 277.7 MiB | 273 MiB | 232.6 MiB | budget error, 0 |
| `gate_async_export_refused` (160,000 rows) | 280.6 MiB | 276 MiB | 226.3 MiB | budget error, 0 |

The two `append_deduped` rows were added on 2026-11-13 and have no cgroup figure yet; the first hosted run is their first evidence.

The audit's headline case is fixed for the unchanged ordinary-JSON manifest: the 4 MiB dense page that
took 398.5 MiB of cgroup memory (337 MiB of heap) now takes 34.5 MiB (0.94 MiB of heap), through the test
binary and, as 48.0 MiB of cgroup memory with a 23 MiB child, through the shipped `runnel`. Nothing about
the margin changed and nothing is exempt. A process that serves a trivial run already holds about 24 MiB
resident, so the streamed workloads' 27 to 42 MiB are mostly the process, and the fourfold runs did not
move it.

Three rows are not flat and say why. The buffered fallback and the async report hold their input
whole, so their memory is the input's, bounded by the budget: **the refusals reach 277.7 and 280.6 MiB
of cgroup memory before the budget stops them**. That is inside the 350 MiB margin of the 512 MiB profile
by about 70 MiB, which is the room the default 256 MiB budget leaves. A pipeline that raises
`--memory-limit-bytes` toward the instance size removes that room.

**What the gate does not cover.** Read this before treating a pass as a certificate.

- **`runnel run` is covered against a fake GCS; `runnel serve` admission, BigQuery and DuckDB are not.**
  `gate_cli_run_gcs` runs the production `runnel run` (the staged-output sink, the commit protocol
  and the real HTTPS source client) in a container against a fake provider and a fake Cloud
  Storage. `runnel serve` admission and its spawned child, the BigQuery destination (it needs the
  cloud) and the DuckDB destination (it needs a Linux `libduckdb` that is not available without an
  installation) are covered by the in-process workloads and by the unit and integration tests, not
  by a production process under a cgroup. The fake keeps every staged object in memory inside the
  same cgroup (`fake_gcs_retained_bytes` in the result line), so the cgroup peak of that row
  overstates the `runnel` process by that amount; the child's own peak is `process_peak_rss_kib`.
- **The DuckDB destination is measured on the host only**, above: its resident set grows with the rows.
- **BigQuery runs against fakes**: the collector and stager are measured by tests (one batch held per
  stream, 64 MiB for a guarded overwrite), not under a cgroup with a real REST client.
- GCS is an in-memory store here, there is one provider, and the provider shares the cgroup with the
  process it feeds. The `memory-gate.yml` workflow has not run on GitHub; its first run is the first
  evidence of the Ubuntu runner.

A pipeline that only passes with the margin removed has not met the target: do not raise the margin to
make a workload pass without recording the measurement and the reason here.

## Size matrix

Measured on 2026-11-18 to answer one question: does a run's memory or time depend on how many records
a stream holds? The cells vary records per stream, record width, JSON shape, decoder, page size,
pagination, write mode, destination format and column profile. The harness is `dev/scripts/memory-matrix.sh`
with the cells of `dev/benchmarks/memory/matrix-cells.tsv`; the workloads are `matrix_cell` and
`matrix_inprocess` in `dev/benchmarks/memory/tests/memory/`.

### What each figure measures

- **Linux cells** run the shipped `runnel run` (release build with `http,gcs`) as a child of the test
  binary in a Docker container with a memory limit (512 MiB or 1 GiB), no swap, one CPU, and `/tmp` on tmpfs,
  as the gate does (Docker 29.6 on a Linux 6.8 kernel under colima on macOS, aarch64). The source is a scripted
  TLS provider in the test process, and the destination is a fake Cloud Storage in the same process.
  - *RSS* is the child's `VmHWM`, polled every 5 ms while it ran.
  - *CPU* is the child's user plus system time, polled the same way.
  - *wall* is the child's wall time.
  - *cgroup* is the container's `memory.peak`. It counts the provider, the fake store, tmpfs and page cache
    too. **The fake keeps every object the run stages** (the commit reads them back), so on a wide or long
    cell most of the cgroup figure is the store (`fake_retained_mib` in the evidence: 188 MiB at 1,000,000
    records, 191 MiB at 10,000 records of 20 KB). The run's own memory is the RSS column.
  - Docker's OOM flag and the cgroup's `oom_kill` counter were zero in every cell below.
- **In-process cells** run the same executor, sink and commit in the test process against an in-memory provider
  and store, with no network. The heap is the counting allocator's peak above its baseline (a measurement of
  heap, not RSS), the pointer reads are the commit-pointer reads the run made from the control store, and
  the wall time includes the harness's own work (building the provider's pages and sizing each record: 0.6 s of the
  6.1 s of the 1,000,000-record cell).
- **A wall time on the Linux cells carries a wait this harness does not explain.** A cell sometimes waits ten
  seconds with no CPU between its last source request and its success event, at the commit's read of a staged
  output; the same cell takes 1.1 s or 11.2 s. The store answers no error, and neither one thread for each request
  nor `Connection: close` on the fake removed it. Before the pointer-read fix every cell of 100 or more store reads
  had it (about 17 s for 2 s of CPU); after it, about two runs in five, as if each store request had a small
  chance of waiting for its ten-second timeout and being asked again. It is not placed in the product or in the
  harness. Read speed from the CPU column: a wall time of 10 s or more above a CPU time of about 1 s is this wait.
- **A run reads at most 1,000,000 records, 10,000 pages and 10,000 requests** (`Limits::validate`), whatever the
  stream holds, so the 5,000,000-record cell is not a larger run: it reads 1,000,000 and stops at the quota
  (`a-n5e6-ceiling`).

### Result

- **Memory does not grow with the number of records.** From 1,000 to 1,000,000 records of 200 B the child's RSS
  goes 30 to 50 MiB and the counting allocator's heap stays at 2.6 to 3.3 MiB; the cgroup figure follows the store.
  It grows with record width times page size (9 MiB of heap at 2 KB, 37 MiB at 20 KB, 44 to 59 MiB for one 1 MB
  record), which `max_response_bytes` and the page size bound.
- **The two ways a run grew or died on a big stream were not memory.** A run of wide records, or of tiny nested
  objects, read the commit pointer from the control store for every batch, which on a store that answers in tens of
  milliseconds (and with the fake's) was a wait of seconds per page; and a run longer than a third of its lease
  failed with `execution_failed` when the clock passed the renewal point between two checks. Before the fixes below,
  four cells failed (`a-n1e6` at 60 s, `c-nested`, `c-dense` and `c-arrays` at 30 s) and thirteen took 10 to 50 s for
  1.4 to 3 s of CPU.
- **Only the deduplicating modes grow with records**, and they are bounded by a budget: `append_deduped` holds its
  rows in memory up to an eighth of the instance (64 MiB at 512 MiB) and refuses past it; the opt-in spill takes the
  rows to disk, which on Cloud Run is memory.
- **No cell was killed.** Every cell that cannot finish (`c-dense-1m`, `a-n5e6-ceiling`, `g-dedup-n1e5`, and
  `g-dedup-spill-n1e5` at 512 MiB) ended with exit code 3 and an event naming the limit before the container was
  near its limit.

### Linux cells, 512 MiB and 1 GiB

Evidence for each row: `matrix-result` lines kept under `$HOME/cargo-target-memory-gate` for the run
(`before-512`: the code before this change, `final-512` and `final-1024`: after). The *Before* column was run
with the harness's first version, which had no `--max-partitions` for `f-substream` and a text-only schema for
`d-csv`, so those two failures were the harness's, not the product's; the other three failures in that column
(`a-n1e6`, `c-nested`, `c-dense`, `c-arrays`) are the lease and pointer-read defects below. The spill rows were
run again after the spill cap changed.

| Cell | The run | Before: result, wall / CPU s | Before: RSS / cgroup MiB | After 512 MiB: result, wall / CPU s | After: RSS / cgroup MiB | After 1 GiB: result, wall s | After: RSS / cgroup MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `a-n1e3` | 1,000 x 200 B flat, jsonstatic, page 1000, offset, append, parquet, runnel | ok 0.4 s / 0.1 CPU | 30.3 / 48.2 | ok 0.4 s / 0.1 CPU | 29.9 / 48.4 | ok 0.4 s | 29.9 / 48.4 |
| `a-n1e4` | 10,000 x 200 B flat, jsonstatic, page 1000, offset, append, parquet, runnel | ok 0.8 s / 0.2 CPU | 35.7 / 55.0 | ok 0.3 s / 0.1 CPU | 35.8 / 57.0 | ok 0.5 s | 36.2 / 56.6 |
| `a-n1e5` | 100,000 x 200 B flat, jsonstatic, page 1000, offset, append, parquet, runnel | ok 16.9 s / 2.1 CPU | 47.5 / 94.3 | ok 11.5 s / 1.2 CPU | 48.7 / 92.7 | ok 11.5 s | 48.6 / 92.6 |
| `a-n1e6` | 1,000,000 x 200 B flat, jsonstatic, page 1000, offset, append, parquet, runnel | refused 60.3 s | 49.5 / 266.7 | ok 14.9 s / 12.0 CPU | 50.3 / 288.8 | ok 24.4 s | 48.9 / 274.4 |
| `a-n1e5-avro` | 100,000 x 200 B flat, jsonstatic, page 1000, offset, append, avro, runnel | ok 16.3 s / 1.8 CPU | 33.4 / 93.3 | ok 1.9 s / 1.5 CPU | 33.0 / 92.0 | ok 11.2 s | 33.4 / 92.2 |
| `a-n5e6-ceiling` | 5,000,000 x 200 B flat, jsonstatic, page 1000, offset, append, parquet, runnel | not run | - | refused 11.7 s | 50.5 / 272.6 | refused 8.6 s | 49.9 / 259.3 |
| `b-w2k-n1e5` | 100,000 x 2000 B flat, jsonstatic, page 1000, offset, append, parquet, runnel | ok 22.8 s / 7.7 CPU | 66.0 / 297.1 | ok 8.6 s / 6.0 CPU | 65.3 / 294.2 | ok 17.7 s | 66.9 / 295.3 |
| `b-w20k-n1e4` | 10,000 x 20000 B flat, jsonstatic, page 838, offset, append, parquet, runnel | ok 26.6 s / 6.8 CPU | 71.0 / 337.9 | ok 7.8 s / 5.3 CPU | 69.5 / 313.5 | ok 17.7 s | 69.2 / 310.2 |
| `b-w20k-n1e3` | 1,000 x 20000 B flat, jsonstatic, page 838, offset, append, parquet, runnel | ok 1.8 s / 0.5 CPU | 64.8 / 110.3 | ok 1.1 s / 0.7 CPU | 65.3 / 112.9 | ok 1.1 s | 64.1 / 113.7 |
| `b-w1m-flat-n200` | 200 x 1000000 B flat, jsonstatic, page 16, offset, append, parquet, runnel | ok 10.6 s / 5.0 CPU | 93.6 / 360.8 | ok 8.3 s / 5.5 CPU | 93.4 / 331.1 | ok 6.8 s | 97.5 / 339.4 |
| `c-flat` | 50,000 x 2000 B flat, jsonstatic, page 1000, offset, append, parquet, runnel | ok 20.4 s / 3.2 CPU | 67.1 / 203.8 | ok 3.3 s / 2.2 CPU | 66.0 / 200.7 | ok 3.9 s | 65.1 / 200.0 |
| `c-nested` | 50,000 x 2000 B nested, jsonstatic, page 1000, offset, append, parquet, runnel | refused 30.5 s | 40.8 / 73.7 | ok 2.1 s / 1.6 CPU | 40.8 / 77.4 | ok 2.8 s | 40.6 / 79.3 |
| `c-dense` | 50,000 x 2000 B dense, jsonstatic, page 1000, offset, append, parquet, runnel | refused 31.5 s | 36.0 / 56.6 | ok 3.2 s / 2.6 CPU | 39.8 / 67.4 | ok 15.1 s | 39.9 / 68.9 |
| `c-arrays` | 50,000 x 2000 B arrays, jsonstatic, page 1000, offset, append, parquet, runnel | refused 30.3 s | 38.7 / 61.9 | ok 1.8 s / 1.5 CPU | 38.9 / 68.3 | ok 12.6 s | 39.2 / 69.3 |
| `c-nested-1m` | 100 x 1000000 B nested, jsonstatic, page 16, offset, append, parquet, runnel | ok 6.8 s / 3.9 CPU | 89.4 / 255.1 | ok 12.8 s / 2.0 CPU | 90.2 / 236.8 | ok 2.3 s | 86.9 / 236.7 |
| `c-dense-1m` | 100 x 1000000 B dense, jsonstatic, page 16, offset, append, parquet, runnel | refused 0.4 s | 31.2 / 64.9 | refused 0.3 s | 31.2 / 65.5 | refused 0.2 s | 31.2 / 65.9 |
| `d-json-dynamic` | 100,000 x 200 B flat, jsondynamic, page 1000, offset, append, parquet, runnel | ok 16.7 s / 2.0 CPU | 48.8 / 96.2 | ok 1.3 s / 0.9 CPU | 50.2 / 93.0 | ok 0.9 s | 49.8 / 93.2 |
| `d-jsonl` | 100,000 x 200 B flat, jsonl, page 1000, offset, append, parquet, runnel | ok 16.6 s / 2.0 CPU | 47.6 / 94.1 | ok 1.2 s / 0.8 CPU | 47.2 / 90.9 | ok 0.9 s | 47.4 / 90.5 |
| `d-csv` | 100,000 x 200 B flat, csv, page 1000, offset, append, parquet, runnel | refused 0.5 s | 27.7 / 44.3 | ok 11.3 s / 0.9 CPU | 48.9 / 101.0 | ok 11.7 s | 50.5 / 103.2 |
| `d-gzip` | 100,000 x 200 B flat, gzip, page 1000, offset, append, parquet, runnel | ok 16.7 s / 1.8 CPU | 48.6 / 96.2 | ok 1.1 s / 0.7 CPU | 48.1 / 92.2 | ok 1.8 s | 47.7 / 92.0 |
| `e-page100` | 100,000 x 200 B flat, jsonstatic, page 100, offset, append, parquet, runnel | ok 49.5 s / 3.1 CPU | 47.6 / 95.2 | ok 11.6 s / 1.1 CPU | 47.4 / 90.4 | ok 12.7 s | 47.9 / 91.7 |
| `e-page10000` | 100,000 x 200 B flat, jsonstatic, page 10000, offset, append, parquet, runnel | ok 16.3 s / 1.8 CPU | 48.7 / 97.4 | ok 1.1 s / 0.7 CPU | 49.7 / 94.0 | ok 11.9 s | 48.2 / 92.2 |
| `e-page10000-w2k` | 100,000 x 2000 B flat, jsonstatic, page 8388, offset, append, parquet, runnel | ok 30.6 s / 7.8 CPU | 65.1 / 311.0 | ok 14.9 s / 3.6 CPU | 64.8 / 325.5 | ok 8.3 s | 64.9 / 324.6 |
| `f-cursor-body` | 100,000 x 200 B flat, jsonstatic, page 1000, cursorbody, append, parquet, runnel | ok 16.5 s / 1.9 CPU | 48.2 / 94.8 | ok 11.0 s / 0.7 CPU | 47.6 / 90.9 | ok 1.1 s | 47.4 / 90.8 |
| `f-cursor-header` | 100,000 x 200 B flat, jsonstatic, page 1000, cursorheader, append, parquet, runnel | ok 15.9 s / 1.4 CPU | 48.7 / 94.6 | ok 11.0 s / 0.7 CPU | 47.2 / 92.9 | ok 1.0 s | 48.7 / 100.9 |
| `f-substream` | 100,000 x 200 B flat, jsonstatic, page 1000, substream, append, parquet, runnel | refused 47.2 s | 48.2 / 95.1 | ok 11.4 s / 0.9 CPU | 47.4 / 90.2 | ok 1.4 s | 47.3 / 89.9 |
| `g-overwrite` | 100,000 x 200 B flat, jsonstatic, page 1000, offset, overwrite, parquet, runnel | ok 17.3 s / 2.8 CPU | 48.8 / 98.6 | ok 11.0 s / 0.7 CPU | 48.6 / 93.2 | ok 1.0 s | 48.5 / 92.4 |
| `g-dedup-n1e4` | 10,000 x 200 B flat, jsonstatic, page 1000, offset, append_deduped, parquet, runnel | ok 1.3 s / 0.4 CPU | 67.7 / 92.0 | ok 0.7 s / 0.2 CPU | 69.0 / 92.3 | ok 0.7 s | 69.3 / 92.6 |
| `g-dedup-n1e5` | 100,000 x 200 B flat, jsonstatic, page 1000, offset, append_deduped, parquet, runnel | refused 2.5 s | 79.4 / 96.4 | refused 0.8 s | 85.7 / 241.4 | refused 1.0 s | 144.8 / 260.0 |
| `g-dedup-spill-n1e5` | 100,000 x 200 B flat, jsonstatic, page 1000, offset, append_deduped+spill, parquet, runnel | ok 18.0 s / 3.0 CPU | 79.4 / 242.9 | refused 1.3 s | 52.1 / 249.8 | ok 13.3 s | 110.3 / 428.9 |
| `h-parquet-runnel` | 100,000 x 200 B flat, jsonstatic, page 1000, offset, append, parquet, runnel | ok 17.2 s / 2.3 CPU | 47.7 / 95.4 | ok 1.8 s / 1.3 CPU | 47.7 / 91.5 | ok 1.0 s | 48.6 / 91.3 |
| `h-avro-runnel` | 100,000 x 200 B flat, jsonstatic, page 1000, offset, append, avro, runnel | ok 17.2 s / 2.4 CPU | 33.0 / 91.1 | ok 1.9 s / 1.4 CPU | 33.0 / 92.2 | ok 1.1 s | 33.0 / 90.7 |
| `g-dedup-spill-n4e4` | 40,000 x 200 B flat, jsonstatic, page 1000, offset, append_deduped+spill, parquet, runnel | not run | - | ok 1.9 s / 1.3 CPU | 78.6 / 237.8 | ok 1.8 s | 117.4 / 234.7 |

### Cells at a 256 MiB instance (2026-11-19)

The question: the product target is a 256 MiB container, yet every cell was refused at startup under a
256 MiB profile while the 512 MiB profile ran them at 43 to 54 MiB of RSS. The refusal was the writer buffer
reservation (see [Resource controls](#resource-controls)): 64 MiB plus 18 MiB kept free is 82 MiB, over the
72 MiB budget. The run ended `execution_failed` with no event, before its first request. With the writer
limit following the budget (36 MiB at 72 MiB) the same cells run. The shipped `runnel run` (release,
`http,gcs`) with `RUNNEL_INSTANCE_MEMORY_BYTES` set to 256 MiB, default settings, one process per cell
(`dev/benchmarks/memory/matrix-cells.tsv`, cells `i-256-*`); the peak is `/usr/bin/time -l` on macOS ARM64 with
`MallocLargeCache=0`:

| Cell | Records | Result | Peak RSS |
| --- | --- | --- | --- |
| 200 B flat, 1,000 a page | 100,000 | committed | 50.1 MiB |
| 200 B flat, 1,000 a page | 1,000,000 | committed | 50.7 MiB |
| 8,000 B flat, 100 a page | 50,000 | committed | 62.5 MiB |
| 8,000 B nested (20 deep), 100 a page | 50,000 | committed | 45.5 MiB |
| The same with a body cursor | 50,000 | committed | 45.1 MiB |
| 1 MB flat | 200 | committed | 70.4 MiB |
| 1 MB nested | 100 | committed | 53.6 MiB |
| 1 MB dense (tiny nested objects) | 100 | refused: `limit: "record"`, `resources.record_bytes` 8 MiB | 35.5 MiB |

The in-process cell (counting allocator) holds 6.6 MiB of heap for 5,000 nested 8,000 B records, and the run's
own estimate peaks at 37.1 MiB: the 36 MiB writer reservation plus 1.1 MiB of batches.

**Read the RSS column with its method.** macOS keeps a freed large block (the 16 MiB part buffers) in a cache,
`Malloc Large (empty)` in `vmmap`, and counts it in the peak. Without `MallocLargeCache=0` the 1,000,000-record cell
reads 167 MiB and the 8,000 B flat cell 282 MiB, and the same cells read 151 and 291 MiB under the 512 MiB profile
with its 64 MiB writer limit, so the figure follows the bytes written, not the profile. It is the allocator's cache, not
the run's memory (the heap peak of that cell is 15.2 MiB). Linux's allocator returns those blocks. Neither
figure is a cgroup measurement: a run in a 256 MiB container on the hosted gate is still to be done, and the
256 MiB row of the table above is derived by formula until it is.

### In-process cells (heap, wall, pointer reads)

| Cell | Before: outcome, heap MiB, wall s, pointer reads | After: outcome, heap MiB, wall s, pointer reads |
| --- | --- | --- |
| `a-n1e3` | committed, 2.8, 0.0, 7 | committed, 2.6, 0.0, 7 |
| `a-n1e4` | committed, 2.8, 0.2, 16 | committed, 2.6, 0.1, 7 |
| `a-n1e5` | committed, 2.8, 2.8, 106 | committed, 2.7, 0.9, 7 |
| `a-n1e6` | committed, 3.3, 24.8, 1006 | committed, 3.1, 9.2, 7 |
| `a-n1e5-avro` | committed, 2.5, 1.7, 106 | committed, 2.4, 1.0, 7 |
| `a-n5e6-ceiling` | not run | Execution(Budget), 3.1, 8.9, 7 |
| `b-w2k-n1e5` | committed, 9.1, 9.3, 306 | committed, 9.1, 3.6, 7 |
| `b-w20k-n1e4` | committed, 37.3, 9.6, 209 | committed, 37.3, 3.8, 7 |
| `b-w20k-n1e3` | committed, 35.5, 0.7, 27 | committed, 35.5, 0.4, 7 |
| `b-w1m-flat-n200` | committed, 44.3, 8.3, 106 | committed, 44.3, 4.3, 7 |
| `c-flat` | committed, 9.1, 3.9, 156 | committed, 9.1, 2.4, 7 |
| `c-nested` | committed, 8.2, 4.5, 806 | committed, 8.3, 2.2, 7 |
| `c-dense` | committed, 7.0, 16.2, 7156 | committed, 7.0, 4.6, 7 |
| `c-arrays` | committed, 6.0, 6.1, 1256 | committed, 6.0, 2.3, 7 |
| `c-nested-1m` | committed, 59.4, 3.4, 56 | committed, 59.4, 1.8, 7 |
| `c-dense-1m` | Execution(Budget), 28.8, 0.1, 6 | Execution(Budget), 28.8, 0.0, 6 |
| `d-json-dynamic` | committed, 4.2, 1.6, 107 | committed, 4.0, 0.9, 7 |
| `d-jsonl` | committed, 2.8, 1.9, 106 | committed, 2.7, 0.9, 7 |
| `d-csv` | committed, 2.6, 2.3, 206 | committed, 2.4, 0.9, 7 |
| `d-gzip` | committed, 2.9, 2.0, 106 | committed, 2.7, 0.8, 7 |
| `e-page100` | committed, 1.1, 1.7, 1006 | committed, 1.1, 0.7, 7 |
| `e-page10000` | committed, 4.5, 2.1, 106 | committed, 4.4, 0.8, 7 |
| `e-page10000-w2k` | committed, 36.1, 10.7, 280 | committed, 36.1, 3.8, 7 |
| `f-cursor-body` | committed, 2.8, 1.3, 106 | committed, 2.7, 1.0, 7 |
| `f-cursor-header` | committed, 2.8, 1.2, 106 | committed, 2.7, 0.8, 7 |
| `f-substream` | committed, 1.8, 1.3, 1006 | committed, 1.8, 0.7, 7 |
| `g-overwrite` | committed, 2.8, 1.2, 106 | committed, 2.7, 0.7, 7 |
| `g-dedup-n1e4` | committed, 14.8, 0.1, 17 | committed, 14.8, 0.1, 8 |
| `g-dedup-n1e5` | Execution(DedupBufferExceeded), 44.4, 0.3, 43 | Execution(DedupBufferExceeded), 48.0, 0.2, 8 |
| `g-dedup-spill-n1e5` | Execution(DedupBufferExceeded), 44.4, 0.3, 43 | Execution(DedupBufferExceeded), 48.0, 0.2, 8 |
| `h-parquet-runnel` | committed, 2.8, 1.1, 106 | committed, 2.7, 0.7, 7 |
| `h-avro-runnel` | committed, 2.5, 1.2, 106 | committed, 2.4, 0.9, 7 |

The pointer reads of a run go from one for each batch to a constant 7 whatever the number of batches. The heap is unchanged: the fixes below are about time and diagnosis.

### Causes, in the order of the cells each explains

1. **A read of the commit pointer for every batch** (`runnel/core/src/execution/runner/read_window.rs`,
   `map_judged_records`, through `LeaseSupervisor::record_context`, `execution/lease.rs`, to
   `commit/metadata.rs::read_record_context`). A batch is 1,000 records or 1 MiB of estimated heap, so wide records
   and tiny nested objects make thousands of reads: 7,156 for 50,000 dense records of 2 KB. It explains every slow
   cell of the table (`c-nested`, `c-dense`, `c-arrays`, `e-page100`, `f-substream`, the `b-` and `e-page10000-w2k`
   cells) and a third of the in-process time of the others. Fixed in `9543012b`.
2. **A renewal-point race in the lease** (`execution/lease.rs`, `bound_timeout`). `before_effect` renews a due lease
   and `bound_timeout` read the clock again for the same effect; when the renewal point (a third of the lease: 30 s)
   fell between the two readings, the effect was refused as `Lease`. Four cells failed at their first renewal point.
   Fixed in `2e354c2b`.
3. **A refusal leaves only `execution_failed`** (`execution/execute_commit.rs` lines 511 and 707 write the closed
   outcome code set that `commit/recovery.rs` accepts). A record over `resources.record_bytes`, a quota, the memory budget and the
   dedup buffer all looked alike; the registered `RNL-EXECUTION-DEDUP-BUFFER-EXCEEDED` reached no output. Changing the
   outcome set changes what a run records, so the cause goes to an event. Fixed in `2a842876`, `99cf58ca`, `0aaa55bb`.
4. **A spill cap above what the instance can hold** (`common/runtime/src/resources.rs`). The spill cap
   defaulted to 1 GiB while Cloud Run's local filesystem is memory. Fixed in `8896086c`.
5. **Copies in the mapper** (`mapping.rs`, `map_record_leniently`): about 17 percent of the in-process time of the
   flat cells. Fixed in `6d5b7450`.
6. **A ten-second wait at the commit** of about two runs in five: not found (see above).

### Not proven

- Cloud Run: nothing here is a Cloud Run measurement, and the Linux cells run against a fake store, with a provider
  that shares the container's one CPU.
- A real Cloud Storage's latency. The pointer-read fix is shown by counting reads (7,156 to 7) and by the time against
  a fake that answers in microseconds; against a store at 30 ms the saving is larger, not measured.
- Parallel streams (`concurrency_level` above 1), many streams, BigQuery and DuckDB destinations, and the Iceberg
  writer were not in the matrix. Substreams were measured with 1,000 parents and 100 records each.
- Skipped cells: 5,000,000 records (the quota stops a run at 1,000,000: `a-n5e6-ceiling` measures the stop);
  1,000,000 records at 2 KB and above (200 MB to 2 GB of response each, the fake store would hold the output);
  page 100 at 1,000,000 records (10,001 requests, above the 10,000 ceiling); every width with every shape
  and format (the table varies one dimension around the base cell); the 1 GiB run of the *before* code.
- The `RecordSink::budget_refused` event is not reported by streams read through parallel windows.

### Dedup spill on Cloud Run: options

The in-memory merge is bounded (an eighth of the instance) and refuses with
`RNL-EXECUTION-DEDUP-BUFFER-EXCEEDED`. The spill merge is flat in memory but writes sorted runs to a directory, which
on Cloud Run is memory: `g-dedup-spill-n1e5` held about 270 MiB of spill, 79 MiB of RSS and a 433 MiB cgroup peak at
512 MiB before the cap; it is now refused at the 128 MiB cap with `RNL-EXECUTION-DEDUP-SPILL-CAP-EXCEEDED`. Spill
therefore only moves the ceiling from an eighth of the instance to a quarter of it. Options for a spill that does not
use the container's memory:

1. **A mounted volume** (Cloud Run volume mount on Filestore or GCS FUSE): no code change, `RUNNEL_DEDUP_SPILL_DIR` on the
   mount and a cap set explicitly. GCS FUSE is slow for the many small sequential files of a merge, and Filestore is
   infrastructure per pipeline.
2. **Sorted runs in the object store.** Write each sorted run as an object under the attempt's staging path (the commit
   protocol already accepts only attempt-scoped objects, and garbage collection removes an abandoned attempt), and merge
   them by reading blocks back with ranged reads. This needs a ranged read on `ObjectPort` (today `read_output` returns a
   whole object up to a byte limit) and costs a write and a read of every spilled row, at the store's latency per block
   (4 MiB blocks keep it to tens of requests for a 100 MiB run). Memory stays a sort buffer plus one block for each run in
   the merge. No commit-protocol change.
3. **Stream the committed side.** The committed view is already in key order within each object; merging it
   straight from the store with ranged reads, with only the new run's rows spilled (option 2), halves the volume
   spilled and bounds the read of the view by the merge's blocks instead of the buffer.
4. **Push the merge out of the run**: append and deduplicate in the warehouse (BigQuery `MERGE`), as the doc already
   recommends for large loads; no spill at all.

Options 2 with 3 fit the architecture best; option 4 is what a large stream wants anyway.

## Test thresholds

These are named constants in `dev/benchmarks/memory/tests/memory.rs`. The allocator
count is deterministic, so the margins leave room for future changes, not for
noise. If a threshold fails on CI, raise it with a recorded reason in this section.
Never delete the assertion.

| Constant | Value | Measured |
| --- | --- | --- |
| `N` / `SCALE` | 10,000 / 4 | 10,000 keeps each debug-build scenario manageable; streaming modes also run at 40,000 |
| `STREAMING_PEAK_RATIO` | 1.25 | 1.003. It catches any streaming path that keeps more than about 64 bytes per record. |
| `STREAMING_PEAK_CEILING_BYTES` | 16 MiB | 8.27 MiB |
| `DEDUP_HEAP_PER_BUDGET_BYTE` | 16 | 7.54 at most. A regression assertion in the test; no allocator or runtime check enforces it. |
| `DEDUP_FIXED_OVERHEAD_BYTES` | 16 MiB | about 8 MiB for one page and one writer batch |

The regression guard runs `overwrite_deduped`, a path that buffers by design,
through the streaming comparison. It checks that the ratio assertion would fail.

## Cloud Run sizing

**Rule of thumb, not a guarantee:** set the memory limit to at least 1.5 x the
predicted peak heap, plus 128 MiB for the process and fragmentation, then round up
to the next Cloud Run size. Cloud Run needs at least 2 vCPU above 4 GiB and at least
4 vCPU above 8 GiB. The predictions below are estimates from the measurements above;
none is a runtime limit, and none has been certified on Cloud Run.

The dedup budget is the smaller of two limits: `Limits::total_bytes` of merged row
JSON (at most `MAX_DEDUP_BYTES`, 256 MiB, however high the run's
`max_total_bytes`, for the in-memory merge; the spill merge is bound by `max_total_bytes` and the spill cap), and `Limits::records` rows. The defaults are 64 MiB and
100,000; the maximums are 256 MiB and 1,000,000 (`MAX_DEDUP_BUFFER_RECORDS`).
`max_total_bytes` itself (up to 16 GiB) only counts what a run reads; streaming
modes do not hold it in memory. An async job's report (an Ads or Bing export) is
one file, held whole while it is decoded. Its cap is 128 MiB (or
`max_response_bytes`, if larger), but never more than the bytes the run's
`max_total_bytes` has left: with the default 64 MiB total, a report cannot reach
128 MiB. A pipeline that downloads large reports must raise `max_total_bytes`
as well, and then needs headroom for the report downloaded and again decoded, about
512 MiB above the table below at the full 128 MiB. That figure is an estimate; no
128 MiB report has been measured.

| Mode | Predicted peak heap | Smallest size with headroom |
| --- | --- | --- |
| `append`, `overwrite` (either format) | about 8 MiB at 1,000-row pages of the measured shape. It scales with page size and JSON shape, not run length. A page the runtime reads as it arrives (static `PathExtractor` over ordinary JSON, JSON lines, CSV) adds only its batches; a page it must hold whole (a cursor that reads an index or the whole response, ZIP, XML, an async report) costs about its decoded tree, up to the 256 MiB budget (see [One response, many bytes](#one-response-many-bytes)). | **512 MiB** for streamed pages (gate: 27 to 49 MiB of cgroup memory); a pipeline that buffers up to the default budget reaches 280 MiB of cgroup memory before it is refused, so give it 1 GiB or lower `--memory-limit-bytes` |
| Dedup modes, default 64 MiB byte budget | Planning estimate with the test's 16x factor: 16 x 64 MiB + 16 MiB fixed overhead = 1.02 GiB, plus committed input bytes for `append_deduped`. Measured ratios are 6.6 to 7.5x. | **2 GiB** |
| Same, rows capped by 100,000 records at 380 B or less of JSON per row | Same estimate: 16 x 36.2 MiB + 16 MiB ≈ 596 MiB | 1 GiB |
| Dedup modes at the validated maximum byte budget (256 MiB) | Same estimate: 16 x 256 MiB + 16 MiB ≈ 4.02 GiB, plus committed input bytes | **8 GiB** (2 vCPU) |

The Terraform candidates default to 1 GiB (`job_memory`, `service_memory`). That is
enough for the streaming modes and for dedup pipelines whose row-count budget
keeps predicted heap near 596 MiB. A dedup pipeline that can use the full
default 64 MiB byte budget should be configured at 2 GiB or more.

The dedup sizes are extrapolated; they were not measured at those volumes. The
formula uses the test's regression factor of 16 heap bytes per budget byte plus
16 MiB fixed overhead, rather than assuming the smaller ratios in these 10,000-row
measurements persist. Nothing at run time enforces that factor, so a run whose
rows cost more per byte can exceed the estimate. Wider rows, deep nesting, and
many short strings cost more heap per JSON byte.
Confirm the size with the Cloud Run memory metric in the
[benchmark runbook](cloud-run-benchmark.md) before choosing a production size.

## Dedup ceiling: product decision

The dedup modes hold the budgeted run, and for `append_deduped` the committed
view being merged, in memory. At the validated maximum byte budget, the estimate
above calls for an 8 GiB instance. For a large load, prefer append (or overwrite)
objects and deduplicate in the warehouse; the in-memory modes are explicitly
bounded and are not a path to arbitrary volumes on a small instance. The maintainers
decide the ceiling. This analysis supplies the numbers and changes no
runtime limit or default. The options are:

1. **Lower the default dedup budget.** Cap `MAX_DEDUP_BUFFER_BYTES` and the default
   `Limits::total_bytes` for dedup runs so the worst case fits a chosen size. For
   example, a 32 MiB budget is about 420 MiB of heap and fits 1 GiB. Pipelines
   that need more then fail with a budget error rather than running out of memory.
2. **Spill the merge to disk.** Sort buffered and committed rows into bounded runs
   on local storage, then merge by primary key. This makes dedup memory flat like
   the streaming modes. Cloud Run's local filesystem is in memory unless a volume
   is mounted, so this needs a mounted volume to help. **Implemented and enabled by default:**
   see Dedup spill under GCS deduplication. Runs spill under `RUNNEL_DEDUP_SPILL_DIR` when set,
   or under the system's temporary directory when unset and writable (except `incremental_merge: true`,
   which stays in memory unless `RUNNEL_DEDUP_SPILL_DIR` is set). Options 1 and 3 apply when a run
   uses the in-memory merge.
3. **Keep the current ceiling and size instances for it.** Use 8 GiB and 2 vCPU for
   dedup pipelines that can reach the maximum budget.

The removed input clones lower peak memory during compaction. The choices above
remain relevant because dedup still buffers the bounded input and winner rows.

**Decision (spill mode):** option 2 is enabled by default, spilling under
`RUNNEL_DEDUP_SPILL_DIR` when set or the system's temporary directory otherwise (except
`incremental_merge: true`, which stays in memory unless the variable is set). The allocator benchmark (`dev/benchmarks/memory`, debug build, 2026-11-13) measured the golden
`append_deduped` input (10,000 committed rows, 10,000 new rows, a tenth overlapping): with a 4 MiB
buffer the in-memory mode refuses it, and spill mode publishes the same 19,000 rows (the pinned
digest) at a heap peak of 6.2 MiB, against 48 MiB for the in-memory merge with its 64 MiB default
buffer; with a view four times larger the spill peak stays at 6.2 MiB. These are heap figures from
the counting allocator, not RSS, cgroup or Cloud Run figures. Choosing a disk-backed volume for
`RUNNEL_DEDUP_SPILL_DIR` on Cloud Run (where `/tmp` is memory-backed) remains a deployment decision.

**Decision (dedup budget):** the committed-view read is now bounded by the sink's remaining
budget, and the dedup buffer defaults to an eighth of the instance memory for instances up to
1 GiB (64 MiB at 512 MiB, 128 MiB at 1 GiB). That implements option 1 for those sizes.
The later admission fix caps the buffer at three quarters of the run budget: 192 MiB from 2 GiB
with default budgets. Confirm that the eighth is
the ceiling for instances up to 1 GiB. The decision text above is unchanged, and its sentence that
this analysis changes no runtime limit describes the original note, not this change.


The cgroup entrypoint is now hosted-only and refuses on this local host before any Docker call, including daemon discovery or cleanup. The GitHub memory workflow supplies the managed-runner context to the shared `dev/scripts/ci-environment.sh` guard. Use `dev/scripts/check-host.sh` locally for deterministic evidence-judge regressions; those fixtures do not measure cgroups or certify the current runtime. The hosted job still runs both original limits independently and retains failed evidence. The resumed no-VM constraint changes where the measurement runs, not any workload, margin, scaling threshold or expected-refusal classification.
