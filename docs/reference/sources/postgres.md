# PostgreSQL source

## At a glance

| Fact | postgres |
|---|---|
| Status | Tested. Change capture is Experimental. |
| Cargo feature | `postgres` |
| Sync modes | `full_refresh`; `incremental` when the stream declares a `cursor_field` (an integer cursor by default, or `cursor_kind: datetime`), or with change capture. |
| Change capture | Yes. `replication_method: cdc`, by logical replication. Experimental: one test runs against a real server. |
| What a stream is | One table. |
| Required settings | `host`, `database`, `username`. |
| Against a real server | Run against disposable PostgreSQL 17 servers in this repository's tests. Change capture has one live test. Not run against a managed service. |


> [!NOTE]
> **Experimental (`replication_method: cdc`).** Change capture on the PostgreSQL source is experimental in this release candidate: implemented and tested against stand-ins, not yet proven against the live service beyond a single live capture test; behaviour and settings may change before 0.1.0.

The `postgres` source type reads relational tables. It is a built-in source type beside `api`
(HTTP APIs described by a manifest), with its own document (`kind: postgres`); it does not
reinterpret SQL sources as HTTP components.
Its support boundary and conformance evidence are tracked in the
[source type inventory](../../compatibility/native-source-families.md).

```yaml
kind: postgres
streams:
  - name: orders
    schema: public
    table: orders
    primary_key: [id]
    cursor_field: updated_id
    json_schema:
      type: object
      properties:
        id: { type: integer }
        updated_id: { type: integer }
        total: { type: number }
```

A manifest of this type is saved as `manifests/<id>/manifest.yaml` of the bundle, with `api_version: runnel/v1`
above its `kind: postgres`. The `source` block of the Pipeline names it by id and supplies non-secret `config`,
its secret reference and its host policy, and the `destination` block names where the rows go:

```yaml
# pipelines/orders-prod/pipeline.yaml
api_version: runnel/v1
kind: pipeline
id: orders-prod
source:
  manifest: orders-db
  config:
    host: db.example.internal
    port: 5432
    database: commerce
    username: runnel_reader
    ssl_mode: verify-full
  secrets:
    password: projects/example/secrets/postgres-reader/versions/latest
destination:
  manifest: local
  config:
    path: data
    format: parquet
output:
  write_mode: append
streams:
  - name: orders
    sync_mode: incremental
```

`verify-full` is the default. TLS is required and the system TLS verifier checks
the certificate chain and server name; `disable` is an explicit option for
isolated local development. Set `auth: gcp_iam` (in a build with the
`gcp-iam` feature) to authenticate with a short-lived Application Default
Credentials token instead of a password; the username is the IAM principal. Credentials are resolved only when an operation
connects. Mutual TLS is available: add `client_certificate` and `client_key`
to `secrets`, each a Secret Manager version path or `env:` name
holding the PEM certificate and private key. Both are required together, and
neither is compatible with `ssl_mode: disable`. The database user should have read-only access to selected tables.

The adapter supports full refresh and two cursor kinds. An integer
incrementing cursor (`cursor_kind: incrementing`, the default) reads an
`int2`, `int4` or `int8` column. A datetime cursor (`cursor_kind: datetime`)
reads a `timestamp` or `timestamptz` column; the committed state is an RFC
3339 UTC string, and the page predicate uses the column's own type. A
datetime stream declares it next to the cursor:

```yaml
streams:
  - name: orders
    schema: public
    table: orders
    primary_key: [id]
    cursor_field: updated_at
    cursor_kind: datetime
    json_schema:
      type: object
      properties:
        id: { type: integer }
        updated_at: { type: string, format: date-time }
```
 Each query streams rows into batches of at most 512 records and
enforces the run's response-byte limit per serialized record together with the
shared total-byte, record, page, and deadline limits. PostgreSQL computes the
serialized row size, and oversized row contents are rejected before transfer to
Runnel. Supported scalar output types
are boolean, 16/32/64-bit integers, finite float, exact `numeric` (rendered
as a JSON number with every digit preserved), OID, text, UUID, date,
timestamp, time, interval, money, network, bit string, XML, JSONPath and
geometric values; enum, range and multirange values are their text form. JSON/JSONB columns also support structured payload values as
described below. PostgreSQL arrays, bytea and composite values are accepted: arrays as JSON
arrays, bytea as its `\x` hex string, and composite values as JSON objects.
Domain types and any other PostgreSQL type not listed fail the run, including
nullable unsupported columns, and do not advance the shared committed cursor. Server-side
filters, composite and other non-scalar cursors, and connection pooling remain
unsupported.

Offline loading rejects unknown document fields and unsafe identifiers before
opening a connection. Check performs a bounded connection probe; discover uses
the declared schemas and does not connect; read/run stream from PostgreSQL and
publish through the existing shared fenced commit path.

## Column selection

A stream of the Pipeline can list the columns to read, with `columns: [id, updated_at, email]` in
its `streams` entry (1 to 1000 distinct names). The list is validated before any connection is
opened, against the schema the source document declares for the stream:

- a name the schema does not hold is refused with `RNL-COLUMNS-UNKNOWN`;
- a list that leaves out a primary-key column or the cursor column is refused with
  `RNL-COLUMNS-KEY-OMITTED` (with change capture the key is always needed, because a delete is known
  only by its key);
- an empty list, a repeated name, a name that is not a plain identifier or a list over 1000 names is
  refused with `RNL-COLUMNS-INVALID`.

Without `columns` the stream reads every column, as before. With it, snapshot and cursor reads
select only the listed columns, the declared output schema carries only them, and the record JSON
lacks the others; the output contract (the `_runnel_*` control columns) is unchanged. In change
capture the database still sends the whole row image of a change (PostgreSQL logical decoding, the
MySQL binlog, SQL Server change tracking joins the listed columns only, BigQuery `CHANGES()`), and
Runnel drops the unlisted columns once it has decoded them; this narrows the output, not the work
the server does for a change.

Selecting is not erasing. A table that already exists in the destination keeps a column that is no
longer listed: new rows carry null there, under the destination's schema-drift `removal` policy
(default `keep`; see [schema drift](../schema-drift.md)). Adding a column to the list later is a
column addition under the same policy.

When the source document omits `streams` (dynamic catalog), there is no declared schema, so the
offline check cannot see an unknown column or a missing key: the live `check` and the run find it and
refuse with a configuration error, which has no registered code of its own.

## JSON and JSONB values

JSON/JSONB columns can contain objects, arrays, strings, booleans, numbers and
null at their root. Nested JSON values are supported; PostgreSQL array and
composite column types are separate and remain unsupported. SQL NULL and JSON
null both appear as JSON null in a source record; this contract does not retain
their SQL provenance. Strings remain strings, rather than being parsed a second
time as documents.

The adapter preserves numeric values and decimal scale, including integers
outside signed/unsigned 64-bit ranges, exact decimals with trailing zeros and
large exponents, without converting through binary floating point. JSON number
spelling can normalize (`1E3` becomes `1e+3`, integer `-0` becomes `0`); exact
source text is not the payload contract. This applies
inside JSON/JSONB payloads; it does not enable SQL `numeric` columns. PostgreSQL
normalizes JSONB before extraction, so original whitespace, key order, duplicate
keys and exponent spelling are not retained by that type. JSON objects with
duplicate keys (including escaped spellings of the same key, at any depth)
reject the run rather than silently losing a value. JSONB's own last-key-wins
normalization has already occurred before Runnel receives it. These differences
follow the [PostgreSQL 17 JSON type contract](https://www.postgresql.org/docs/17/datatype-json.html).

Malformed JSON, invalid Unicode surrogate escapes and nesting that reaches the
adapter's 128-level decoding limit fail safely. No raw record content is added
to errors. PostgreSQL also validates JSON on insertion. Conversion uses its
[`row_to_json` function](https://www.postgresql.org/docs/17/functions-json.html),
which emits JSON/JSONB fields as values, not escaped document strings.

The existing shared mapper writes undeclared fields into `_runnel_record_json` and
declared object/array/union properties into lossless JSON string columns. It
continues to govern output schema validation and evolution. Lossless numeric
payload preservation applies to these JSON string projections; choosing a
typed numeric destination column retains that column's existing representation
and precision limits. It does not create an arbitrary-precision physical column.
Changing a
destination schema can require the existing identity/evolution checks; enabling
a source type does not change those policies. PostgreSQL column types are
inspected on every read. Supported additions are included in the next read;
unsupported type changes reject. Concurrent DDL is not a supported migration
protocol. Timestamp payloads retain server formatting and timezone behavior;
JSON timestamp strings receive no implicit timezone conversion.

## Integer cursor boundaries and resource limits

An incremental cursor must be an int2/int4/int8 column with non-null values. Its
values must increase across new source changes. Resumed reads use `cursor >
committed_cursor`; comparisons support the entire signed 64-bit state range,
also for smaller integer columns. Imported decimal-string states retain the
same int64 bounds. Existing ties above a boundary are read together, but a
record arriving later at or below the committed boundary is excluded. Updates
must advance the cursor, deletes are not detected, and neither a timestamp
tie policy nor CDC is implied. A full-refresh snapshot does not advance an
incremental cursor.

The response-byte limit caps each server-encoded record and the sum of encoded
record bytes in a batch. The total-byte budget spans all selected streams.
An oversized record is replaced with SQL NULL plus its size before transfer,
so its content is not downloaded or decoded. PostgreSQL still computes the
encoded row on the server; this is not a server-memory limit. Runnel holds a
bounded current record alongside a bounded batch and driver buffers. Decoded
JSON allocation overhead is not equal to serialized bytes. Row-count scaling
and batch measurements are recorded separately from destination writer memory.

Disposable PostgreSQL 17 tests cover JSON precision/null/scalar roots, rejected
values and schema changes, signed cursor boundaries, persisted shared cursor
reads, real Avro/Parquet payload round trips and source/sink failure followed by
retry. The A4 report
records exact commands, image digest, counts, measured memory and review status.
No named consumer was identified during this extension; the use case is mixed
relational/document tables rather than a claim of demonstrated customer demand.

## Change capture

With `replication_method: cdc` the source reads row changes from a logical replication slot
of the `test_decoding` output plugin. The server needs `wal_level = logical`, and the role
must be allowed to create and read replication slots; `check` verifies the first and that each selected table
is readable.

Each pipeline owns one slot. `replication_slot` is a prefix (default `runnel_cdc`, lower-case
letters, digits and underscores), and the pipeline completes it with a digest of its id, so two
pipelines of the same database never advance each other's slot. A slot holds write-ahead log
until it is advanced: drop the slot of a pipeline you remove.

The first read of a table is a snapshot. It waits, for up to 60 seconds, until every transaction
that was open when the read started has ended, and the token records which transactions the
snapshot contained. Later runs read whole transactions from the slot and publish one only when
its commit record lies after the committed position and the snapshot did not contain it.
`_runnel_cdc_cursor` is the commit position of the transaction (the slot position for snapshot
rows), so every row of one transaction carries the same value. The slot is advanced only to
positions a destination already committed, and only when every selected stream has one.

A run is refused with `RNL-EXECUTION-SOURCE-CURSOR-INVALID` when the slot is missing, when it
was advanced past a committed position, or when the committed token belongs to another slot or
was written before positions were commit positions. The changes in between cannot be read
again; reset the stream's state to take a new snapshot.

Delivery is at-least-once: a run that fails after the destination published and before the
position was committed reads the same transactions again.

A `TRUNCATE` of a captured table is emitted as a marker row with `_runnel_cdc_op` set to `t`. A
statement that truncates several tables yields one marker for each captured table it names, and
a table that is not captured yields none. The marker carries the commit position in
`_runnel_cdc_cursor`, keeps its place among the other rows of its transaction, and has null in
every other column. The flags of the statement (`RESTART IDENTITY`, `CASCADE`) are not recorded. A
destination in append mode appends the marker like any row and deletes nothing, so the rows
written before it stay in the table. See the
[output contract](../output-contract.md#change-capture-fields). Schema changes are not
emitted as records.

## Verification environments

A later integration pass corrected the test fixture's durable secret-version
pin and ran all five exact PostgreSQL checks successfully. That
recorded PostgreSQL 17 result
belongs to the previous server/test snapshot; it is separate from resumed
verification. The original A4 report retains its earlier failed attempts.

The database tests execute fixture SQL, so they require both
`RUNNEL_TEST_POSTGRES_DISPOSABLE=1` and an explicit nonzero u16
`RUNNEL_TEST_POSTGRES_PORT`. Pipelines stay on `127.0.0.1`; missing or malformed
selection refuses before opening the connection. The marker acknowledges that
the selected database is an owned disposable fixture. It does not discover or
authorize an ambient database. The shared hosted gate uses the same five exact
test names and checks that every selected test actually executed.

No PostgreSQL server on the host was available during resumed verification, and
local Docker/Linux VMs remained off. Database checks therefore require the
hosted disposable PostgreSQL 17 environment. The ordinary host-only
`decoded_json_values_roundtrip_payload_and_declared_columns_in_real_formats`
test exercises the production decoder, shared mapper and real Avro/Parquet
writers/readers for both payload and declared mixed JSON columns. It verifies
numeric precision, scalar roots, Unicode and reserved-key objects without
claiming SQL, transport, managed-service or new memory evidence. Exact resumed
results and remaining hosted checks are in the
A4 resumed report.
