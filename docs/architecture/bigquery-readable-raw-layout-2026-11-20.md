# BigQuery-readable raw data with a plain external table (2026-11-20)

Status: implemented as the opt-in GCS destination option `layout: flat_parts`, off by default, with
`runnel-ops flat-parts` for publication, pruning and the compaction of closed days. Live proof in a
development project: see "Evidence" below. Direct writes for append modes are analysed below and
not implemented.

## The problem

A Runnel run stages its files under the run's own attempt directory and makes them visible by
moving the commit pointer. Only the pointer knows which staged files are committed. A BigQuery
external table cannot read the pointer: a wildcard over the staging area also reads the files of
runs that never committed (a run killed after its upload, a run that failed its commit), and the
run and attempt directories change with every run, so there is no stable prefix to point a table at.

The earlier extractor that this layout replaces lands Avro chunks directly at
`<prefix>/stream=<stream>/dt=<day>/<run>.<chunk>.avro`, one immutable, create-only object per
chunk, and a Terraform `google_bigquery_table` reads them as a BigLake table with
`source_uris = ["gs://<bucket>/<prefix>/stream=*"]`, `autodetect = true` and Hive partitioning
`AUTO` with a required partition filter. It has no commit protocol: a chunk is visible as soon as
it is written, so a failed run's chunks are visible too, and its `keep_latest` retention deletes
the previous run's chunks after a successful one. That reader shape (one stable prefix, Hive
`dt=`, autodetected self-describing files) is what this design keeps; its visibility rule is what it
fixes.

## Layout

Two areas, nothing else: what the engine needs lives under `_runnel/`, what was extracted lives
under `raw/`.

```text
gs://<bucket>/[<prefix>/]
  raw/<raw_path>/<raw_name>/[dt=YYYY-MM-DD/]part-<number>.<avro|parquet>   committed data (layout: flat_parts)
  raw/<raw_path>/_files/<raw_name>/<name>                                     landed files (a stream's files block)
  _runnel/staging/<connection>/<run>/<attempt>/stream=<stream>/...            staged parts
  _runnel/{connections,manifests,commits,outcomes,maintenance}/...            control records
  _runnel/raw-owners/<raw_path>/<raw_name>.json                               owner of each raw folder
```

- `raw_path` is an optional destination field (default: the connection ID); `raw_name` an optional
  field of a connection stream entry (default: the stream's name, or `<namespace>.<name>`,
  percent-encoded outside `[A-Za-z0-9_-]`). The manifest's own stream names never change; the Herbarium
  example publishes its `survey_details_query` stream as `raw/herbarium/surveys/`. Both are
  1 to 128 letters, digits, `.`, `_` or `-`, starting with a letter or a digit
  (`RNL-DESTINATION-RAW-PATH-INVALID`, `RNL-CONNECTION-RAW-NAME-INVALID`), so neither can be
  `_runnel`, `_files` or a dot segment. Two selected streams of one connection with the same raw name
  are refused at validation (`RNL-CONNECTION-RAW-NAME-DUPLICATE`).
- One raw folder has one owner. Before a run that publishes to `raw/` (flat parts or landed files)
  writes anything, it claims each folder with a create-only marker,
  `_runnel/raw-owners/<raw_path>/<raw_name>.json`, naming its connection and stream. A folder whose
  marker names another connection or stream refuses the run (`raw_folder_owned`); two connections
  may share a `raw_path` as long as their raw names differ (the Herbarium short-interval and dimension
  groups both publish under `raw/herbarium/`).
- `dt=` appears only for a stream with `date_partitioning`: the day of the staged
  `partition_date=` directory. The files also carry the `_runnel_partition_date` column; the key is
  named `dt` so the Hive key never collides with a column of the file.
- `<number>` is eight digits, zero-padded, and counts within its folder: the stream's root, or one
  `dt=` day. A day's first part is `part-00000000`, its second `part-00000001`, whatever the other days
  hold (see [Numbering within a folder](#numbering-within-a-folder)). A larger number is written in
  full, so names stay unique. A compacted file is `dt=D/compacted-<sha256 prefix>.parquet` (see
  [compaction](#compaction-of-closed-days)).
- The core names control records with logical paths (`connections/...`, `manifests/...`,
  `commits/...`, `outcomes/...`, `maintenance/...`, `raw-owners/...`); the GCS store maps each to
  `[<prefix>/]_runnel/<path>` (`runnel_core::commit::hidden_area`). The destination prefix is part of
  where a connection lives, so every tool takes it from the connection documents (`run`, `serve`,
  `state import`, `runnel-ops gc`, `repartition`, `flat-parts`) or from an explicit `--prefix`
  (`status`, `state reset`, `runnel-ops history`, `attachments`), and a derived origin names it as
  `origin.prefix`. A tool that reads an existing connection refuses with `connection_not_found`,
  naming the location it looked at, when no commit pointer is under that prefix; it never treats the
  connection as new. Only `run` (and `state import`) may start a connection, and they take the
  prefix from the documents.
- A configured control bucket (the BigQuery destination's) has no prefix: its records are under
  `_runnel/` at that bucket's root.
- A prefix whose first segment is `_runnel` or a control root is refused
  (`RNL-DESTINATION-PREFIX-RESERVED`): its data would read as control records.
- Landed files sit beside the stream folders and never inside one, so a stream's table wildcard
  (`raw/<raw_path>/<raw_name>/*`) never reaches them; a BigQuery object table points at
  `raw/<raw_path>/_files/<raw_name>/*`. A raw-path-wide wildcard (`raw/<raw_path>/*`) would reach
  them; point tables at a stream.

This is fix forward: there is no migration. A connection that committed before the change keeps
its pointer at the old names, which the new binary does not read; start it again under a new
connection ID, or copy its control objects under `<prefix>/_runnel/` by hand.

## Mechanism: publish after the commit

The commit protocol is unchanged. After a successful commit, the run copies each selected stream's
newly committed objects into `raw/`, server side (`rewriteObject`, no bytes through the runner),
pinned to the committed generation, create-only (`ifGenerationMatch=0`). The pointer stays the one
source of truth; `raw/` mirrors each stream's committed view, in view order.

Names are deterministic. A view is a list of objects, oldest first. An append adds to its end;
every other change (an overwrite, an `append_deduped` merge, a repartition) replaces the list with
new objects. Each new object takes the next number of its own folder (the stream's root, or one
`dt=` day), so a new day starts at 0 and the second part of a day takes 1; see
[Numbering within a folder](#numbering-within-a-folder). A control record per stream,
`connections/<connection>/flat-parts/<raw_name>.json` (compare-and-swap), keeps each folder's next
number, the number each folder's part of the current list starts at, how many positions are named
(`count`) and copied (`verified`), the identity of the object at position `count - 1`, and whether old
names are still to be deleted. That identity is how a replaced list is told from a longer one, without
reading the older objects.

- Only the view's new positions are read (`view_objects_range` reads only the segments that hold
  them), so a long-lived append stream does not re-read its whole view per run.
- A copy that finds its name taken checks the object holds exactly the committed bytes (size and
  SHA-256) and moves on; other bytes stop the stream (`published_name_taken`), never overwritten.
- When the list is replaced, the new list's numbers are written before any copy, so a crash leaves the
  new names reproducible. Old names (those below the list's first number in their folder) are deleted
  only after the new list is complete: a reader can briefly see both, never neither.
- A crash between the commit and the publication, or a failed copy, leaves the stream pending. The
  next run of the connection finishes it under the same names; an idle run checks one control
  record per stream and publishes only when one is pending. `runnel-ops flat-parts` does the same
  without a run, and `--prune` deletes names outside each stream's current list.
- One writer per connection holds the run lease, but the publication runs after the lease is
  released, so two publications can overlap. Within one list they copy the same names, and each
  accepts the other's copies. A publisher holding an older pointer than the record stops (`Stale`).
  A publisher that loses its final compare-and-swap to one that moved to a new list deletes the
  objects it created; if it dies before, `--prune` removes them.
- The publication never changes the run's outcome. A stream left pending logs
  `runnel_flat_parts_publication_pending` with its reason class.
- `table: iceberg` is refused with `layout: flat_parts` (`RNL-DESTINATION-LAYOUT-WITH-ICEBERG`).

## Numbering within a folder

A part's number counts inside its folder, so a day's parts are `dt=D/part-00000000.parquet`,
`part-00000001.parquet` and so on, whatever the other days hold. The publisher decides each number and
records it before anything is copied. A listing decides a number only once per stream, when an earlier
record is adopted (see "Earlier names" below).

- A new part takes the next number of its folder. A folder the stream has never used starts at 0, and
  two folders written by one commit both start at 0.
- Each folder keeps a counter, `next`, in the control record: one above the highest number the folder
  ever took. The counter is never lowered. A replaced list starts each folder it holds at that counter,
  so its names never equal a name an earlier list may still hold.
- `first` records where the current list starts in each folder. A name of the current list lies in
  `first..next`. A name of a folder below `first`, or below the counter of a folder the list does not
  hold, belongs to an earlier list and is deleted when the list is replaced.
- `cursor` is the counter at the copy's resume point. A copy cut short numbers the rest from `cursor`,
  so a replay gives every object the name the first attempt gave it.

Why a counter in the record, not a listing. A listing per commit would grow with the number of parts,
and it cannot see a name that a concurrent publisher has numbered but not yet copied: two publishers
could then give one number to two different objects. The record is written before any copy, and every
publisher reads it with compare-and-swap, so every publisher and every replay gets the same numbers. The
listing the publisher already makes when it retires a replaced list is not used for numbering.

A deliberate difference from "one above the highest part present". When a replacement or a compaction
removes every part of a folder, the folder's counter still holds. Its next part continues above the old
numbers instead of restarting at 0, so a late part of a compacted day takes the next free number. The
reason is safety: a copy an earlier publisher left in flight can name only numbers below the counter, so
it can never take the name of a current object. The numbers stay unique and readable; they do not restart.

Earlier names: a record written by the earlier numbering (`schema_version` 1, where each part took the
global sequence `base + position`) is adopted by the first publication after the upgrade, before anything
is copied. Its names stay where they are, and nothing is renamed. When the list continues, its positions
keep their sequence names and the new positions take per-folder numbers. Each folder's counter starts one
above the highest number the folder holds: the larger of the highest name the stream lists in that folder
and the highest sequence the list's own positions name there. When the list was replaced, the listing
alone decides. A stream whose listing passes one million names starts every folder above the whole earlier
sequence instead, so no earlier name is taken. An adopted record is never read for the earlier numbering
again.

Rolling back to the earlier build after this build has published a stream is not supported: the earlier
build would number new parts from the global sequence, and the names this build wrote may already hold
those numbers.

## What each write mode publishes

The publication mirrors the committed view, so `raw/<raw_path>/<raw_name>/` holds exactly the rows a
reader of the pointer sees, in every mode the GCS destination supports:

| Mode | What the commit does to the view | What lands in `raw/` |
| --- | --- | --- |
| full refresh `append` | adds the run's objects | the run's objects, as new numbers in their folders; every run's rows stay |
| incremental `append` | adds the run's objects | the same |
| full refresh `overwrite` | replaces the view with the run's objects | the new objects under new numbers, then every older name is deleted |
| full refresh `overwrite_deduped` | replaces the view with the run's deduplicated objects | the same; the rows are the deduplicated refresh |
| incremental `append_deduped` | replaces the view with the merged, deduplicated table (`compact_every_runs: 1`) | the merged objects under new numbers, then every older name is deleted; with `compact_every_runs: N`, the runs between merges append their own deduplicated rows, exactly as the view does |

No mode is refused. A replaced view's old names are deleted only after every new name exists, so
for the time between the last copy and the last deletion (one listing and one deletion per old
object, well under a second for a few objects) a wildcard reader sees the old and the new rows
together; it never sees fewer than the new committed view.

## Empty views (`empty_part: true`)

By default, a stream whose committed view holds zero objects publishes nothing under `raw/`: an
initial empty run leaves no folder, and an empty `overwrite` retires the old parts and empties
`raw/`. That breaks BigQuery external tables over streams that legitimately return HTTP 200 with zero
rows (such as Herbarium `observer_edges` and `observer_edges_trunks`): a flat
table query fails with `matched no files`, and a Hive-partitioned table cannot be created over an
empty prefix.

Setting `empty_part: true` (default `false`) on a GCS destination with `layout: flat_parts` and
`format: parquet` (any other combination or non-boolean value is refused with
`RNL-DESTINATION-EMPTY-PART-INVALID`; enabled in the Herbarium example destinations) instructs
`publish_flat_parts` to materialize a deterministic **zero-row Parquet part** whenever a stream has
a committed empty view (`pointer.streams` holds the stream with zero objects):

- **Unpartitioned stream:** `[<prefix>/]raw/<raw_path>/<raw_name>/part-<sequence>.parquet`.
- **Date-partitioned stream:**
  `[<prefix>/]raw/<raw_path>/<raw_name>/dt=1970-01-01/part-<sequence>.parquet`.
- **Why `dt=1970-01-01/` instead of the folder root:** BigQuery Hive-partitioned external tables
  (`WITH PARTITION COLUMNS (dt DATE)` and `hive_partition_uri_prefix`) and DuckDB
  (`hive_partitioning=true`) require every matched file to sit under a `dt=YYYY-MM-DD/` directory.
  Placing a file at the folder root fails Hive partition parsing (DuckDB rejects mixed root and
  partitioned files with `Binder Error: Hive partition mismatch ... key "dt" not found`, and
  BigQuery rejects URIs missing the partition segment). Using `dt=1970-01-01/` is deterministic
  across retries, maintenance passes and `runnel-ops flat-parts` (no clock dependency), strictly
  closed before today (`--closed-before`), and never collides with real event dates.
- **Schema and readability:** the file holds zero rows (`num_rows = 0`, zero row groups) and the
  stream's exact output Parquet schema: the runtime control columns, `_runnel_partition_date` when
  date-partitioned, typed columns from `schema` / `stream_schemas`, `_runnel_file_*` columns when
  the stream lands files, and `_runnel_data_json`. `CREATE EXTERNAL TABLE` succeeds with both explicit
  schemas and `autodetect`, and queries return zero rows.
- **Commit protocol invariants:** the commit pointer and `StreamView` stay unchanged (`objects: []`);
  an uncommitted stream (missing from `pointer.streams`) or a failed run never publishes an empty
  part; `reject_empty_overwrite: true` still refuses before commit (`empty_overwrite_rejected`); raw
  owner markers are claimed before any run; the file is written via the same create-only rule
  (`ifGenerationMatch=0`, failing with `published_name_taken` if foreign bytes hold the name) and
  recorded in `flat-parts/<stream>.json` (`empty_part: true`, `count: 1`, `last: null`).
- **Transitions, pruning and compaction:** when a later run commits rows (in either `overwrite` or
  `append` mode), the new objects publish at `base + 1..`, and the zero-row part is retired after
  the new objects exist. A later empty `overwrite` publishes a new zero-row part and retires the
  previous parts; an empty `append` on a stream that already holds rows is an idle run and leaves
  existing parts untouched. `runnel-ops flat-parts --prune` keeps the active zero-row part
  (`base..base + 1`) and removes superseded ones; `runnel-ops flat-parts --compact` leaves the
  single-file `dt=1970-01-01/` folder untouched.

## The Herbarium short-interval example

Both Herbarium example destinations take `layout: flat_parts` and `raw_path: herbarium` in the same
bucket, so the short-interval and the dimension groups publish side by side under `raw/herbarium/`, each
stream under its own raw name. The short-interval connection publishes `survey_details_query` as
`raw_name: surveys` and partitions all four of its streams through `stream_overrides`:
`survey_details_query` by the original `surveyStart` (rows land at
`raw/herbarium/surveys/dt=YYYY-MM-DD/`), and `survey_memos` by the child record's `startTime`.
`user_details` and `survey_aggregates` add the request window to each row, but their
partition selector reads the original API record before that transformation. When its configured
field is absent, the durable ingestion day routes the row; the reserved run clock keeps that day
stable across retries. A supplied null or invalid field still fails under the default strict policy.
The scoped composition binds its source and configuration identity and requires pinned secrets.
The survey_memos' audio files land at `raw/herbarium/_files/survey_memos/<survey>/<id>.webm`.
An object already at a file's key is reused without a download. The `files` block's `reuse_existing`
says which objects qualify: `size_match` (the default) adopts an object with no recorded digest only
when it is within `max_file_bytes`, and `any` adopts every existing object as stored, with its stored
size in the `_runnel_file_bytes` column. Neither compares the object with the media link, so no
request goes to Herbarium for an object that exists; a refusal names the key with a registered code
(`RNL-FILES-EXISTING-SIZE-MISMATCH`, `RNL-FILES-EXISTING-UNREADABLE`, `RNL-FILES-WRITE-FAILED`).
A run that dies after landing a file and before its commit leaves an object no row names; `runnel-ops gc
--files` and the maintenance tick collect it after seven days without an update (see
[Commit pointer archive](../operations/commit-pointer-archive.md)).

## What is not atomic

BigQuery reads whatever objects match the wildcard when the query starts; there is no way to make a
set of objects appear at once. So:

- While a run's objects are being copied, a query can see some of that committed run's objects and
  not the rest. Copies go in view order, so what a query sees is always a prefix of the committed list:
  every earlier commit in full, and the first objects of the newest one. Names do not sort in that
  order across folders, so the prefix cannot be read from the names. Nothing uncommitted is ever
  visible. For an append-only raw table read through the deduplicating view below, this is a brief
  lag, not wrong data.
- A replaced list (overwrite) is briefly visible together with the list it replaces, which shows
  duplicates until the old names are deleted.
- A reader that needs a consistent cut reads the stream's control record: when `verified` equals
  `count`, every object of the list is copied. Names no longer say which prefix of the list they
  belong to, so BigQuery's `_FILE_NAME` pseudo-column cannot select the copied part of a list.

## Compaction of closed days

`runnel-ops flat-parts --compact` merges the Parquet files of each closed `dt=` folder of each stream
into one file, `dt=D/compacted-<first 32 hex digits of its SHA-256>.parquet`. A day is closed when it
is strictly before `--closed-before` (default: today in UTC), so the open day is never rewritten.

- Names are read only for their `.parquet` suffix. A file another writer named (`backfill-part-…`, or
  `part-<discriminator>-<n>.parquet` from a future writer) is merged like the rest. A file of another
  extension, a file below a deeper folder, and a file outside any `dt=` folder are left alone.
- Files merge in name order. A day with one file is already compact and is skipped, so a re-run
  finds nothing to do and writes nothing. Files compacted by an earlier build (`part-<first>-<last>`)
  are merged and retired like the rest.
- Only the raw area changes. The pointer, the views, the staged objects and the publication record
  stay byte for byte the same, so `runnel-view` and Runnel Transform, which read through the pointer, see the
  same rows before and after, and the staging collector has nothing new to consider.
- Safety, in order. The merged file is written create-only and read back: its bytes must hash as the
  merge produced them, and its rows must equal the sum of the rows of the files it merges. Only then
  are those files deleted, each at the generation that was listed. A file that fails the check keeps
  every source; the merged file is removed. Schemas must match (`schema_mismatch`).
- Crash safety. Before the merged file is written, the compaction is named in a control record,
  `connections/<connection>/flat-parts-compaction/<stream>.json`. A crash leaves that record. The next
  `--compact` finishes it (deletes the sources the record still names, once the merged file is
  verified) or undoes it (removes the merged file when the view has moved on or the file is missing).
  Until then the merged file and the sources it holds can both be listed: a wildcard reader counts those
  rows twice, never fewer.
- The compaction runs only while the publication of the stream is complete, and only if the view's list
  is unchanged while the day is compacted. Otherwise the day is left and the next run compacts it
  (`publication_pending`, `publication_changed`).
- A replaced view (overwrite, `append_deduped` merge, repartition) retires every compacted file the
  record names, together with the old list's own names. A row merged from a file the view never named
  (a backfill file, for instance) leaves with the compacted file that holds it.
- One day's files are read into memory: `--max-day-bytes` (default 512 MiB, 1 MiB to 4 GiB). A larger
  day is refused (`day_too_large`) and kept.
- The record names every compacted file until the view is replaced: about one entry a day per stream.

### Operating it

The exact invocation, with placeholders:

```text
GOOGLE_APPLICATION_CREDENTIALS=<service-account-key.json> \
runnel-ops flat-parts --connection <connection.yaml> --prune --compact --closed-before <YYYY-MM-DD> --json
```

- `--connection <connection.yaml>` names a Connection document alone. Its `source` and `destination`
  resolve from its own folder, and this is the form that loads a registered source such as the Herbarium
  group (`examples/herbarium-cloud/surveys-connection.yaml`). Give the three direct documents
  (`--source`, `--connection`, `--destination`) only for an Airbyte declarative source: the Herbarium
  documents there are refused with `configuration_invalid` and their diagnostics (`RNL-MANIFEST-SCHEMA-INVALID`
  and others). `--project` takes a project manifest; a connection document given to it is refused.
- Environment: Application Default Credentials for Cloud Storage. Either set
  `GOOGLE_APPLICATION_CREDENTIALS` to a key file of the operator's identity, or run
  `gcloud auth application-default login`. The bucket and the prefix come from the destination document,
  so no project variable is read. The identity needs read, create and delete on the objects under
  `raw/<raw_path>/` and on the connection's control records under `_runnel/`.
- `--prune` runs before `--compact` for each stream in the same run, so stray layout names go first.
  Pass the closed day explicitly. `--closed-before` defaults to today in UTC, which is also the open day
  of a run that starts after midnight.
- Exit codes: 0, every stream succeeded; 1, a stream failed (the `compacted` or `outcome` of that stream
  names the class); 2, the inputs were refused before any storage access, with the diagnostics printed.
- `--json` prints one object, `{"streams": [...]}`, with each stream's publication, pruned count and
  compacted days (`day`, `name`, `merged`, `rows`, `deleted`).
- Schedule it once a day, after midnight UTC, with `--closed-before` set to that day. It is not part of
  `runnel serve`'s maintenance tick.

## The collector

The staging collector (`runnel-ops gc`) lists only `_runnel/staging/<connection>/` and deletes
only staged objects no view or history references; it never lists `raw/`. Published objects are
copies, not references, so the collector deleting a staged object never removes a published one.
Published names are deleted by the publication (after the pointer replaced the list that named
them) and by the compaction (after the compacted file exists). Plain `append` never compacts its
view: every committed object stays a staged object, referenced by the view, for the life of the
connection.

## Direct writes instead of a copy: evaluated

A reviewer asked why there is a staging area at all: for append modes, a run could write its parts
straight to their final raw names and let the commit decide only what the pointer's view holds.

What it would take. The core binds every output object to its connection, run and attempt by its
path (`staging/<connection>/<run>/<attempt>/...`): the prepared-commit check
(`validation.rs`), the view namespace check (`view.rs`), the stream ownership and run counting at
commit (`execute_commit.rs`), the continuation scope (`continuation.rs`), the collector
(`gc.rs`) and the repartition provenance. Direct names must keep that binding, so they cannot be a
global counter: something like `raw/<raw_path>/<raw_name>/[dt=D/]part-<run>.<attempt>.<NNNNN>.parquet`
(the run and attempt are path-safe segments, so `.` separates them unambiguously). A retry of the
same invocation key gets a new attempt and so new names; a retried upload of the same part is
create-only with identical bytes. BigQuery needs nothing more than unique names under the
wildcard; the names would no longer sort in commit order.

Correctness. No case was found where direct writes lose or corrupt committed data, provided that
(1) the names carry the attempt, (2) the collector keeps its rules (never a referenced object, never
the pointer's active attempt, never an object a live continuation names) and (3) its safety age
exceeds its own operation budget plus clock skew (the collector reads the pointer once and deletes
later; an attempt that claims after that read writes objects younger than the age). With the
default 900-second budget, 30 minutes is a safe age; the lease (90 s) is not the bound.

What changes for a reader. Parts appear in `raw/` as they are uploaded, before the commit: a query
during a run sees part of an uncommitted run, and a run that dies before its commit leaves its parts
visible until the collector deletes them (at least the safety age). Those rows are real source rows
that the next run extracts again, because the cursor did not advance, so they are duplicates that
the mandatory deduplicating view absorbs; nothing is lost. Overwrite and `append_deduped` keep
staging, because a dirty orphan there would be wrong data, and repartition keeps it.

Why the copy shipped first. The copy needs no change to the commit protocol's ownership checks
above, keeps `raw/` committed-only, covers every write mode with one mechanism (overwrite included),
and makes compaction a change to the raw area alone. Its costs are the second copy of every
committed object and one Class A operation per object. Direct writes remove both and the publication
record, at the price of the six ownership checks above moving to a second name shape and of
uncommitted rows becoming visible. That change is a follow-up, contained to the core's path checks,
the part writer and the collector, and this document is its analysis.

## Duplicates and the deduplicating view

`append` keeps every version a run extracted, including a lookback window's repeats. Readers use a
view that keeps the newest version per key:

```sql
CREATE OR REPLACE VIEW `example-project.raw.pokemon_latest` AS
SELECT * EXCEPT (version)
FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY name
    ORDER BY _runnel_extracted_at DESC, _runnel_generation_id DESC, _runnel_raw_id DESC
  ) AS version
  FROM `example-project.raw.pokemon`
)
WHERE version = 1;
```

`_runnel_extracted_at`, `_runnel_generation_id` and `_runnel_raw_id` are the `runnel` column
profile's control columns; with a source cursor, order by the cursor field first.

## Schema and the external table

Parquet and Avro carry their own schema; the table uses `autodetect`. A plain table:

```sql
CREATE OR REPLACE EXTERNAL TABLE `example-project.raw.pokemon`
OPTIONS (format = 'PARQUET',
         uris = ['gs://example-bucket/<prefix>/raw/<raw_path>/pokemon/*']);
```

With `date_partitioning`, a Hive-partitioned table prunes by day:

```sql
CREATE OR REPLACE EXTERNAL TABLE `example-project.raw.pokemon_by_day`
WITH PARTITION COLUMNS (dt DATE)
OPTIONS (format = 'PARQUET',
         uris = ['gs://example-bucket/<prefix>/raw/<raw_path>/pokemon/*'],
         hive_partition_uri_prefix = 'gs://example-bucket/<prefix>/raw/<raw_path>/pokemon',
         require_hive_partition_filter = true);
```

An additive schema change of the stream (a new optional column) produces files with more columns;
Parquet autodetect reads the schema of one file, so recreate the table (or declare the schema) after
such a change.

## Cost and file count

Every committed object is stored twice: staged under `_runnel/` (the pointer needs it) and
published under `raw/`. Server-side copies in the same bucket and location have no network cost;
each is one Class A operation. Staged objects of committed runs stay as long as the view references
them, so the doubling is permanent for `append`. A lifecycle rule must never delete
`_runnel/staging/` objects a view references. Compaction shrinks the raw side (four 55 KiB parts
became one 160 KiB file in the live run below), not the staged side.

With a one-minute schedule, 1,440 runs a day: an idle run commits nothing and publishes nothing
(one control read per stream to check). Each run that extracts commits at least one part per stream
(one more per 64 MiB of encoded output or per day of date partitioning), so a stream that changes
every minute gets about 1,440 copies a day, and as many published files until the daily compaction.
BigQuery lists every object of the wildcard on each query.

## Evidence

Tests, all on in-memory stores:

- `runnel-gcs` `flat_parts::tests` (30): sequential deterministic names, committed-only, a rerun
  writes nothing, a publication cut after its first copy is finished by the next one under the same
  names, a replaced view and an empty overwrite, Hive days, a foreign object at a name, a stale
  publisher, prune, the validation rules; compaction of a closed day with the open day and the
  pointer untouched, a compaction cut after its write, a late file, an incomplete publication. For the
  per-folder numbering: a new part starts at 0 and the next one in its folder takes 1, two folders of
  one commit both start at 0, a replay of a cut publication (appended or replaced, with a commit after
  it) names what an uncut one names, a record of the earlier numbering is adopted with its names kept
  and new parts numbered above them, a replaced earlier list retires its names, a stray earlier name is
  pruned, a listing past its bound starts every folder above the earlier sequence, and compaction merges
  earlier and per-folder names of one day into one file.
- `runnel-runtime` `tests/flat_parts_run.rs`: three runs through the real object run path (one
  committed with its publication skipped, one failed at the source, one committed and published).
- `runnel-formats` `parquet_concat`: rows in order, same codec, deterministic bytes, schema
  mismatch refused.
- `runnel-gcs-client`: the create-only, generation-pinned copy request, its error mapping, and the
  rewrite token loop against a stub.
- `runnel-core`: `view_objects_range` reads only the segments it needs; the hidden-area names.

The live runs below were made before the per-folder numbering. Their names are the earlier global
sequence (`part-00000001` under a day, for instance). A stream publishes the per-folder numbers
described under [Numbering within a folder](#numbering-within-a-folder) from this change on, and an
earlier record is adopted without renaming anything.

Live, 2026-11-20, a development project, one shared test bucket, prefix `raw-layout`, the PokeAPI
example (1,351 records a run) with `write_mode: append`, `date_partitioning` falling back to the
ingestion day, `layout: flat_parts`, a debug build on a laptop:

| Step | Runs committed | Raw files | Plain table rows | Hive table rows | Deduplicated rows |
| --- | --- | --- | --- | --- | --- |
| A ran | 1 | 1 | | | |
| B killed after its upload, before its commit (`RUNNEL_TEST_ABORT_AT=after_upload`) | 1 | 1 | | | |
| C ran (after the lease expired) | 2 | 2 | | | |
| D committed, killed before its publication (`before_flat_parts`) | 3 | 2 | 2,702 | 2,702 | 1,351 |
| E ran; it published D's part and its own | 4 | 4 | 5,404 | 5,404 | 1,351 |
| `runnel-ops flat-parts --prune` | 4 | 4 (already published, 0 pruned) | | | |
| `--compact --closed-before 2026-11-21` (today treated as closed): 4 files merged in 6.2 s | 4 | 1 | 5,404 | 5,404 | 1,351 |
| F ran | 5 | 2 | 6,755 | 6,755 | 1,351 |
| compacted again: the late part joined the range `part-00000000-00000004` | 5 | 1 | 6,755 | 6,755 | 1,351 |

- The counts are exactly the committed runs times 1,351. B's staged part stayed in
  `_runnel/staging/` and never reached `raw/`; D's committed part was absent until E published it.
- After the compaction the view still listed the four staged objects; the pointer was untouched.
- `--compact` without `--closed-before` compacted nothing (today is open).
- Query time, `COUNT(*)` with no cache, start to end of the job: 198 to 321 ms across 1 to 4 files
  for every table; the scale is too small to show the file-count effect. Runs took 12 to 16 s each
  (debug build, about 7 API pages).
- Everything created was deleted afterwards: the `raw-layout/` folder, the connection's control

Live, every write mode, 2026-11-20, the same bucket under `raw-layout/modes`, a local fixture source
(run 1: ids 1 to 5 on 2026-11-18; run 2: ids 4 to 8 on 2026-11-19 plus a newer version of id 6),
`date_partitioning` on `updated_at`, two runs per connection. "View" is the sum of the committed
view's record counts read from the pointer; BigQuery read the prefix with a plain and a
Hive-partitioned external table, DuckDB 1.5.6 read a local copy of the same prefix with
`read_parquet('.../items/**/*.parquet', hive_partitioning=true)` (DuckDB reads `gs://` only with HMAC
keys, which this test did not create):

| Mode | View rows (objects) | Raw objects | BigQuery plain | BigQuery Hive: rows, ids, days | DuckDB Hive: rows, ids, days |
| --- | --- | --- | --- | --- | --- |
| full refresh `append` | 11 (2) | 2 | 11 | 11, 8, 18 and 19 | 11, 8, 18 and 19 |
| full refresh `overwrite` | 6 (1) | 1 | 6 | 6, 5, 19 | 6, 5, 19 |
| full refresh `overwrite_deduped` | 5 (1) | 1 | 5 | 5, 5, 19 | 5, 5, 19 |
| incremental `append` | 11 (2) | 2 | 11 | 11, 8, 18 and 19 | 11, 8, 18 and 19 |
| incremental `append_deduped` | 8 (2) | 2 | 8 | 8, 8, 18 and 19 | 8, 8, 18 and 19 |

After the overwrite, `raw/` held only `dt=2026-11-19/part-00000001.parquet` (run 1's name was
retired). The deduplicated modes kept the newer versions (`id 6` is `b6-later`, `id 4` is `b4`).
Everything was deleted afterwards.
  objects under `_runnel/`, and the BigQuery dataset.

Live, raw paths and the hidden area under the prefix, 2026-11-20, the same bucket under the prefix
`raw-layout`, the local fixture source, one destination with `layout: flat_parts` and
`raw_path: herbarium`:

- Connection `raw-layout-surveys` publishes its stream `items` as `raw_name: surveys`,
  partitioned by `updated_at`; connection `raw-layout-dimensions` first asked for the same raw name
  and was refused before any effect (`raw_folder_owned: raw/herbarium/surveys/ belongs to
  connection raw-layout-surveys, stream [null,"items"]`), then published as `raw_name: users`.
- `runnel status` without `--prefix` refused (`connection_not_found ... under
  gs://<bucket>/_runnel/`, exit 2), and so did `runnel-ops history audit`; with `--prefix
  raw-layout` it read the run and printed the manifest under `raw-layout/_runnel/manifests/`.
- A BigQuery Hive external table over `raw/herbarium/surveys` (`dt DATE`, partition filter
  required) counted 5 rows on 2026-11-18 and 8 rows (7 ids) in 2 files on 2026-11-19 after three runs;
  `runnel-ops flat-parts --compact --closed-before 2026-11-20` merged that day into
  `part-00000001-00000002.parquet` (8 rows), and the counts stayed 5 and 8. A one-day count took
  1.6 s of wall time from the laptop.
- The whole tree after the runs, with run and attempt IDs and digests elided; nothing was written
  outside the prefix:

```text
raw-layout/_runnel/commits/raw-layout-surveys/<run>/<attempt>.json            (3)
raw-layout/_runnel/commits/raw-layout-dimensions/<run>/<attempt>.json               (2)
raw-layout/_runnel/connections/raw-layout-surveys/commit-pointer.json
raw-layout/_runnel/connections/raw-layout-surveys/flat-parts/surveys.json
raw-layout/_runnel/connections/raw-layout-surveys/record-metadata/<run>.json  (3)
raw-layout/_runnel/connections/raw-layout-surveys/schemas/<sha256>.json
raw-layout/_runnel/connections/raw-layout-dimensions/commit-pointer.json
raw-layout/_runnel/connections/raw-layout-dimensions/flat-parts/users.json
raw-layout/_runnel/connections/raw-layout-dimensions/record-metadata/<run>.json     (2)
raw-layout/_runnel/connections/raw-layout-dimensions/schemas/<sha256>.json
raw-layout/_runnel/manifests/raw-layout-surveys/<run>.json                    (3)
raw-layout/_runnel/manifests/raw-layout-dimensions/<run>.json                       (2)
raw-layout/_runnel/raw-owners/herbarium/surveys.json
raw-layout/_runnel/raw-owners/herbarium/users.json
raw-layout/_runnel/staging/raw-layout-surveys/<run>/<attempt>/stream=items/partition_date=2026-11-18/part-00000.parquet
raw-layout/_runnel/staging/raw-layout-surveys/<run>/<attempt>/stream=items/partition_date=2026-11-19/part-00000.parquet  (2)
raw-layout/_runnel/staging/raw-layout-dimensions/<run>/<attempt>/stream=items/partition_date=2026-11-18/part-00000.parquet
raw-layout/_runnel/staging/raw-layout-dimensions/<run>/<attempt>/stream=items/partition_date=2026-11-19/part-00000.parquet
raw-layout/raw/herbarium/surveys/dt=2026-11-18/part-00000000.parquet
raw-layout/raw/herbarium/surveys/dt=2026-11-19/part-00000001-00000002.parquet
raw-layout/raw/herbarium/users/dt=2026-11-18/part-00000000.parquet
raw-layout/raw/herbarium/users/dt=2026-11-19/part-00000001.parquet
```

Everything was deleted afterwards.
