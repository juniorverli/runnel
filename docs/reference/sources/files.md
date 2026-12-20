# files source

## At a glance

| Fact | files |
|---|---|
| Status | Tested. |
| Cargo feature | `files` |
| Sync modes | `full_refresh`, `incremental` (the cursor is the family's own token over the objects it has read). |
| Change capture | No. |
| What a stream is | The objects under one prefix of a bucket, a container or a local directory: `parquet`, `csv`, `json`, `jsonl`, `avro`, `orc` or `xlsx`. |
| Required settings | `format` and a list of `streams`, each with a `name` and a `path` (a `gs://`, `s3://` or `az://` prefix, or a `file:///` directory). An `az://` path also needs `account` in the pipeline's source `config`. Read by `runnel run` in a build with the `files` feature, and by `runnel-transform run`. |
| Against a real server | Tested in the tests of this repository; no live cloud store is involved. The `s3://` and `az://` stores are written against the floci and floci-az emulators (`dev/scripts/test-s3-emulator.sh`, `dev/scripts/test-azure-emulator.sh`) and have never run against Amazon S3 or Azure Blob Storage. The sections below describe Parquet objects; the rules for the other formats are in `adapters/files/src/format.rs`. |


The `files` source family reads Parquet objects that any writer put under an object-storage prefix: a
Spark or DuckDB export, a vendor drop, another tool's output. No Runnel commit has to exist, and the
rows need no Runnel control column. Both executables read it. `runnel run`, `read`, `discover` and
`validate` read it in a build with the `files` feature (`gs://` also needs `gcs`, `s3://` needs `s3` and
`az://` needs `azure`; see [Object stores](#object-stores)), and write the rows to the Pipeline's destination
as they do for any source. `runnel-transform run` reads it for a pipeline with a `transform` stage; see
[Runnel Transform](../../operations/transform.md). The crate is `adapters/files`.

## The files document

The document is saved as `manifests/<id>/manifest.yaml`, and the `source.manifest` of a Pipeline names `<id>`:

```yaml
api_version: runnel/v1
kind: files
format: parquet
streams:
  - name: orders
    path: gs://raw-bucket/exports/orders/
    primary_key: [order_id]
    columns:
      - {name: order_id, type: integer, nullable: false}
      - {name: customer, type: string}
      - {name: amount, type: number}
      - {name: updated_at, type: timestamp}
  - name: customers
    path: gs://raw-bucket/exports/customers/
    primary_key: [customer_id]
```

- `kind` is `files`.
- `format` is one of `parquet`, `csv`, `json`, `jsonl`, `avro`, `orc` and `xlsx`. Any other value, or none, is
  refused with `RNL-FILES-FORMAT-UNSUPPORTED`.
- `streams` lists 1 to 256 streams, each an object with:
  - `name`: the stream, and the relation its SQL reads. 1 to 512 characters, no duplicate
    (`RNL-FILES-STREAM-DUPLICATE`). A transform stage also requires a lower-case identifier.
  - `path`: the prefix of the stream's objects, `<scheme>://<bucket>/<prefix>/`, with a scheme of `gs`, `s3`
    or `az`, or a local `file:///` directory. A build reads a scheme only when the feature of its store is
    compiled in, and refuses the others with `RNL-FILES-SCHEME-UNSUPPORTED` (see [Object stores](#object-stores)).
    The prefix is empty (the whole bucket) or ends
    with `/`, so `exports/orders/` never reaches `exports/orders_old/`, and has no empty, `.` or `..`
    segment (`RNL-FILES-PATH-INVALID`). The bucket name follows the rules of its store: for `s3://` 3 to 63
    lower-case letters, digits, dots or hyphens; for `az://` (where it is the container) 3 to 63
    lower-case letters, digits or hyphens with no two hyphens in a row. A path carries no credential: user
    information, a query (where a signed URL keeps its signature) or a fragment is refused with
    `RNL-FILES-PATH-CREDENTIALS`; the store's own credentials are used (see
    [Credentials](#credentials)). Two streams whose prefixes in one bucket start one another would
    read the same objects, and are refused with `RNL-FILES-PATH-OVERLAP`.
  - `primary_key` (optional): 1 to 16 distinct columns that identify an input row. A destination
    that deduplicates (`append_deduped`, the mode a transform pipeline uses so its stage runs under
    the run's lease) requires it (`RNL-PRIMARY-KEY-REQUIRED`). The input stream is never written: the
    output tables are deduplicated on their own `primary_key`.
  - `columns` (optional): the columns the stream reads, 1 to 1,024 entries; see
    [Declared columns](#declared-columns). Without it the stream reads the objects' own columns.

Unknown fields are refused with `RNL-FILES-FIELD-UNKNOWN`. Every check above is offline: no store is
opened before the document is valid.

## Object stores

| Scheme | Store | Cargo feature of the build |
|---|---|---|
| `file:///dir/` | A local directory | none |
| `gs://bucket/prefix/` | Google Cloud Storage | `gcs` |
| `s3://bucket/prefix/` | Amazon S3, or an S3-compatible service (Cloudflare R2, MinIO) through `endpoint` | `s3` |
| `az://container/prefix/` | Azure Blob Storage; the path names the container, and the storage account is `account` in the pipeline's source `config` | `azure` |

Together with the `files` feature itself. A build without the feature of a store refuses the scheme when the
document is loaded, before any store is opened or any object listed, with `RNL-FILES-SCHEME-UNSUPPORTED`
whose message names the feature (`An s3:// stream path needs a build with the s3 feature, and this build was
compiled without it.`) and whose hint names the schemes. Rebuild with the feature, or point the stream at a
store the build reads.

Every store is read the same way. A stream lists its prefix through the store's own listing, reads
the objects in the order below, one at a time, and keeps the cursor of consumed objects described below. An
object's generation is the store's own: the Cloud Storage generation, or the ETag of an S3 or Azure
Blob object. A read asks the store for exactly the generation that was listed, and an object that was
deleted or rewritten since the listing is skipped by this run (the next run lists the rewrite). The bytes of an
object are read through a bounded read that stops at the object's byte budget (see [Budget](#budget)): the
run holds one object at a time, never the whole prefix and never an object over its cap. The listing is
bounded at 100,000 objects (`RNL-FILES-PREFIX-TOO-LARGE`).

### Credentials

A path holds no credential. The credentials of a store are the ones its destination of the same store uses,
and a pipeline sets them with the `config` and `secrets` of its `source` block, which take the same names as
the destination document of that store. There is no other mechanism: a `source` block with no `config` reads
`gs://` and `file:///` as before.

| Scheme | `source.config` | `source.secrets` | Credentials |
|---|---|---|---|
| `s3://` | `region` (default: `AWS_REGION`, then `AWS_DEFAULT_REGION`, else `us-east-1`), `endpoint` (an `https` origin, or plain `http` on a loopback address with `allow_insecure_loopback: true`), `allow_insecure_loopback` | none | The AWS credential chain, as the S3 destination: environment variables, shared config file, web identity token, instance metadata |
| `az://` | `account` (required), `auth` (`shared_key`, the default, `sas`, `workload_identity` or `managed_identity`), `client_id` (`managed_identity` only), `endpoint`, `allow_insecure_loopback` | `secret`: the account key (`shared_key`) or the shared access signature (`sas`), as a secret reference; none for the identities | As the Azure Blob Storage destination: the account key or signature from the secret, or a Microsoft Entra ID identity |

```yaml
# The source block of a Pipeline that reads s3://raw-bucket/exports/orders/
source:
  manifest: raw-orders
  config:
    region: eu-west-1
```

```yaml
# The source block of a Pipeline that reads az://raw-container/exports/orders/
source:
  manifest: raw-orders
  config:
    account: rawaccount
    auth: shared_key
  secrets:
    secret: env:AZURE_STORAGE_KEY
```

The settings are checked by the destination's own rules when the store is opened, so the same value is
accepted or refused as it is in a destination document. A setting that belongs to another store than the one
a stream names is accepted by the pipeline and not read for that stream. An `az://` stream with no `account` is refused when the document is loaded, with
`RNL-FILES-STORE-CONFIG-INVALID`. The requests of a store go through the same egress policy as its
destination's.

The version of the secret is recorded with the run, as every source's is. A secret that cannot be read
stops the run at the step `secret`; a store that cannot be opened (settings its destination would refuse, a
client that cannot be built) stops it at the step `store_open`. Both are printed with the failure of the run
as `Failure: files step=<step> code=<code>`, and a `store_open` failure is also the event
`runnel_step_failed` of the files source with `step: store_open`. No bucket, container, account, endpoint,
secret reference or provider text is in either.

## Which objects a stream reads

A stream lists every object under its prefix and reads the Parquet files among them: names whose last
segment ends with `.parquet` (any case) and does not start with `_` or `.`. Markers and hidden files
such as `_SUCCESS`, `_committed_*` or `.part-0.parquet.crc` are skipped, and so are folder placeholders.

New objects are read in the order `(update time, name, generation)` the store reports, one at a time.
That order is the order of the stream's rows in the run: later object, later rows, and within an object
the rows as written. A transform output keeps that order through a projection, a filter or an unnest.

## Columns

Each object is decoded to Arrow. A column is normalized to its plain type: a dictionary to its values,
any string (`LargeUtf8`, a string view) to `Utf8`, any binary to `Binary`; field metadata is dropped.
The first object a run reads sets the stream's columns and whether each may be null. Every other object
of the stream in that run must have the same column names with the same normalized types, in any order,
and no null in a column the first object declares required. Otherwise the run stops with
`RNL-FILES-SCHEMA-MISMATCH`, whose line on standard error names the object, its generation and the
column. Nothing is committed and the cursor does not advance. Runs do not compare their columns with
each other's: each run's relation has the columns of the objects it read.

### Declared columns

A stream may declare its columns instead:

```yaml
streams:
  - name: orders
    path: gs://raw-bucket/exports/orders/
    columns:
      - {name: order_id, type: integer, nullable: false}
      - {name: customer, type: string}
```

Each entry has a `name` (1 to 256 bytes, no control character, exact letter case), a `type` and an optional
`nullable` (default `true`). The relation the SQL reads is then exactly these columns, in this order, whatever
the objects hold besides them (a projection): extra columns in an object are ignored and cost no decoding, and
the order of the columns in an object does not matter. Every object must hold each declared column with a
compatible Parquet type. The declared type is the type of the relation's column; the accepted Parquet types are
its natural one and the widenings that lose no value:

| `type` | Relation type | An object's column may be |
| --- | --- | --- |
| `string` | `Utf8` | `Utf8`, `LargeUtf8`, a string view, or a dictionary of strings |
| `integer` | `Int64` | `Int64`, `Int32` |
| `number` | `Float64` | `Float64`, `Float32`, any signed or unsigned integer (`Int8` to `Int64`, `UInt8` to `UInt64`) |
| `boolean` | `Boolean` | `Boolean` |
| `timestamp` | `Timestamp(Microsecond, "UTC")` | a timestamp of any unit and any time zone (none is read as UTC) |
| `date` | `Date32` | `Date32` |
| `binary` | `Binary` | `Binary`, `LargeBinary`, a binary view, or a dictionary of binaries |

Anything else is a mismatch, for example an `Int16` or an unsigned integer where an `integer` is declared, a
`Float16`, a float where an `integer` is declared, a string where a number is declared, a `Date64` or a timestamp where a `date` is
declared. A column that is missing, or of another type, stops the run with `RNL-FILES-SCHEMA-MISMATCH`, whose
line names the object, its generation, the column, the declared type and the type found, for example
`column amount is Utf8 where the declared type is number`. Nothing is committed and the cursor does not
advance. An integer read as a `number` must be exact: a value beyond 2^53 in magnitude, which a `Float64` would
round, is refused the same way, naming the column. A null in a column declared `nullable: false` is refused the same way. Every object is checked
against the declaration, not against the first one.

Declaring `columns` is checked offline: a name that is empty or unusable is refused with
`RNL-FILES-COLUMN-NAME-INVALID`, a name declared twice with `RNL-FILES-COLUMN-DUPLICATE`, an unknown type with
`RNL-FILES-COLUMN-TYPE-UNKNOWN`, and a `columns` that is not a list of 1 to 1,024 column objects (or a
`nullable` that is not a boolean) with `RNL-FILES-COLUMNS-INVALID`.

The stream's stored column schema (the digest in the cursor's token, below) is the declared projection, and an
idle run types its empty relation with the declared columns even when it never read an object. `runnel-transform validate`
plans the SQL over empty tables with these columns, so an unknown column, a type error and the key and order
columns are found before a run; see [Runnel Transform](../../operations/transform.md#what-the-sql-is-planned-against).

**Adding or changing `columns` on a stream that has a cursor.** The cursor is bound to the files document, as
it is for every source: any change to the document, `columns` included, makes the next run refuse to start
from that cursor, before it reads an object. Reset the stream with `runnel state reset`; the next run reads
every object under the prefix again under the new declaration, and the deduplicated outputs converge. Putting
the document back as it was lets the cursor work again. Declare `columns` before the first run to avoid it.

### Worksheet columns

An `xlsx` worksheet takes its columns from its first row that holds a value. A later row that holds
a value to the right of the last header cell has no column to go to, so the object is refused with
`RNL-FILES-SCHEMA-MISMATCH` and the run commits nothing. Cells there that are empty or hold only
white space are ignored. Add the missing header cell, or remove the stray values.

## Budget

Each object is read and decoded under its own budget, so the run holds one object's bytes and batches at
a time besides the rows the transform buffers:

- its bytes are at most the pipeline's `limits.max_total_bytes`, and at most 64 MiB;
- its rows are at most `limits.max_records`, and at most 1 000 000;
- its decoded batches are at most the run's memory share, and at most 512 MiB.

An object over one of them stops the run with `RNL-FILES-OBJECT-TOO-LARGE`, naming the object. An
object that is not Parquet stops it with `RNL-FILES-OBJECT-UNREADABLE`. The transform then holds the
batches of every stream against its own memory budget (`RNL-TRANSFORM-LIMIT-EXCEEDED`).

## Cursor

An object store has no order in which an object can only appear later. A writer can put an object whose
update time is older than objects already consumed (a copy that keeps its time, a slow upload, a clock
that runs behind), and it can rewrite a name. A high-water mark on `(update time, name)` would skip the
first and could not tell the second. So the cursor is the set of consumed objects: each object as a
128-bit identity, the first 16 bytes of the SHA-256 of its name and generation. A rewrite of a name has
another generation, so another identity. A run reads every listed object whose identity is not in the
set, whatever its update time or name.

The set does not fit the 16 KiB `sync_token` of a cursor. It is kept in source-job records: the bounded
(64 KiB), pipeline-scoped control records the commit protocol gives a source, read and written by
compare-and-swap under the run's lease. Each record access renews the lease first and is bounded by it,
so an instance whose lease ran out cannot write after another took over. The set is split into shards by
identity, one record each; the shard count is a power of two that keeps about 1,024 identities in a
shard, at most 128 shards. The token names the SHA-256 of each shard's bytes, and of the stream's columns
(kept so that an idle run can type an empty relation), and nothing else.

A record holds at most two versions of its shard, each under the SHA-256 of its bytes: the version the
committed token names, and the one the current run writes. The run writes its version before its
commit, and its token is the run's cursor candidate, which the core commits with the run itself, after
every output table has committed. A run that fails or is cancelled commits no token: the committed
token still names the versions it named, which the records still hold, so the run consumed nothing, and
the next run reads the same objects again. The next run that writes drops the stale version.

Only objects still listed are kept in the set: an object that left the prefix leaves the set, and a name
written again has a new generation anyway. The set never holds more identities than the prefix holds
objects.

**Bound.** A stream's prefix lists at most 100,000 objects. A listing past it stops the run with
`RNL-FILES-PREFIX-TOO-LARGE` before any object is read, and so does a shard that would not fit its
record (it would take about 1,500 identities in one shard, far past the average of 1,024 or fewer the
shard count keeps). The token of the largest set is about 8.7 KiB. A prefix that grows without end must
be split into several streams, or have consumed objects moved out of it; the run's listing also holds
every listed name in memory.

## Rewritten and deleted objects

- **Rewritten object.** The same name with a new generation is read again in full, and all its rows
  come back. Transform outputs are always written `append_deduped` on their `primary_key`, so the
  output converges: a key keeps one row, the newest by the rule below. This is the rule `runnel-view`
  applies when its origin rewrites a view.
- **Local directory.** A `file:///` prefix has no store generation, so one is derived from the
  file's length, its modification time and, where the platform reports them, its status-change time
  and file identity. A rewrite that keeps length and modification time therefore still counts as a
  rewrite. A change of permissions or a rename also counts as one, so such a file is read again
  (at-least-once). A file that changes while a run reads it is skipped by that run and read by the
  next. A file reached through several names (a symbolic link to a file or directory inside the
  prefix) is listed once, under its resolved path.
- **Deleted object.** Not detected. Rows an earlier run read from it stay in every output table. Delete
  or correct them in the output by writing the keys again from new objects.
- **Half-written object.** An object store makes an object visible only once its upload completes, so a
  run never reads a partial object. A writer that publishes a dataset as several objects can be read
  between two of them: a run reads what is listed, and the next run reads the rest.

Which row of a key wins in an output: with the output's `order_by` column, the greatest value, in the
run and against committed rows. Without it, a row of a later run wins over the committed one, and within
a run the row the output gives last: the later object in the order above, then the later row within the
object.

## Identity of output rows

Input rows carry no Runnel control column, and none is required. Output tables written by Runnel Transform carry
Runnel's control columns as every output does. For a `files` source, an output row's `_runnel_raw_id`
is a UUID derived from the output pipeline, the table and the row's content, not from the run and the
row's position, so the same row has the same raw ID in every run that writes it, whatever window it
came in, and a changed row has another one. Domain events use the raw ID as their version, so an
event's ID is stable across reruns and changes when the row changes.

## When a run refuses

- `RNL-FILES-PREFIX-TOO-LARGE`, `RNL-FILES-OBJECT-TOO-LARGE`, `RNL-FILES-OBJECT-UNREADABLE`,
  `RNL-FILES-SCHEMA-MISMATCH`: printed on standard error as `files source: <code> at /streams/<index>:
  <message> (<object> generation <generation>...)`. The run fails, nothing is committed, and the cursor
  does not advance.
- `RNL-FILES-SCHEME-UNSUPPORTED`, `RNL-FILES-PATH-INVALID`, `RNL-FILES-PATH-CREDENTIALS`,
  `RNL-FILES-STORE-CONFIG-INVALID`: found when the document is loaded; no store is opened.
- `RNL-EXECUTION-SOURCE-CURSOR-INVALID`: the committed token or a record it names is missing or altered.
  Reset the stream with `runnel state reset`; the next run reads every object under the prefix again.
