# Output contract

Contract version: 2

This page is the contract of what every Runnel destination delivers next to the typed columns of a
stream's schema. The definition lives in one module, `runnel_core::output_contract`. Every
destination type and every file encoder takes the column names, their order, their logical types
and the derivation of their values from it. This page, the golden file of the version
(`runnel/core/tests/golden/output_contract/v2.json`) and the changelog change in the same commit as
the definition, and a test fails when one of them does not.

## What Airbyte documents

The contract is derived from the behavior Airbyte publishes, and from nothing else of Airbyte. The
pages read were "Typing and deduping", "Upgrading to Destinations V2", "Airbyte metadata fields",
"Direct loading tables", "Schema change management", "JSON to Avro Conversion for Blob Storage
Destinations" and the connector pages of S3, GCS, Azure Blob Storage, BigQuery, Postgres, Redshift
and MS SQL Server. They say:

| Airbyte | What the pages say |
| --- | --- |
| `_airbyte_raw_id` | A random UUID per record. |
| `_airbyte_extracted_at` | The time the source read the record. |
| `_airbyte_generation_id` | A counter that rises when a stream is refreshed. |
| `_airbyte_meta` | A JSON object: `sync_id`, and `changes`, a list of `{field, change, reason}` for each change the destination made to a value. |
| `_airbyte_loaded_at` | On the raw tables only, the time the destination finished the load. |
| Column order | None documented. A reader is expected to match columns by name. |
| Undeclared fields | A final table drops every field its schema does not declare. |

Runnel keeps the idea of each column and changes four things. The names carry the `_runnel_`
prefix. The raw id is not random: a retry writes the same one (see [Derivation](#derivation)).
`_runnel_data_json` keeps the whole record, because a final table that drops a field loses it for
good. And the metadata object is smaller, closed and named by rule (see
[The metadata object](#the-metadata-object)). Runnel does not claim Airbyte protocol or file
compatibility.

## The contract in one table

The table and file destinations write the typed columns of the stream's schema, then the columns below. Google Sheets, Pub/Sub, Kafka and devnull store them differently, as the [native types](#native-types) notes say. Every
contract column is nullable in the database destinations and in BigQuery, because a reader finds a
null in the rows written before a column existed. The Parquet and Avro files declare
`_runnel_raw_id`, `_runnel_extracted_at`, `_runnel_loaded_at` and `_runnel_metadata_json` as
required, because a file is written with its rows. CSV and ORC files declare no types or nullability:
a reader takes both from the stream's schema.

| Column | Present | Logical type | Meaning |
| --- | --- | --- | --- |
| `_runnel_data_json` | always | JSON | The whole record, as the source sent it, lossless. A native JSON type in a database where that type keeps the value, text where it does not and in files. |
| `_runnel_raw_id` | always | text | The identity of the row: a UUID, derived, the same on a retry. |
| `_runnel_extracted_at` | always | timestamp | The instant the run reserved for the stream's rows, the same for every row of the stream in the run. |
| `_runnel_loaded_at` | always | timestamp | The load timestamp of the run in a database, the instant the commit unit began in an object store. See [`_runnel_loaded_at`](#_runnel_loaded_at). |
| `_runnel_generation_id` | always | integer | The generation counter of the stream. |
| `_runnel_metadata_json` | always | JSON | The object described in [The metadata object](#the-metadata-object). |
| `_runnel_file_path`, `_runnel_file_generation`, `_runnel_file_bytes`, `_runnel_file_sha256`, `_runnel_file_content_type`, `_runnel_file_status`, `_runnel_file_reason`, `_runnel_file_http_status` | file landing | text, integer | The file a record owns. Present only on a stream whose pipeline declares `files`. |
| `_runnel_files` | file landing | text | The files of a record that lists several (`list_path`): a JSON array as text, in place of the eight single-file columns. A schema column cannot take the name. |
| `_runnel_cdc_op`, `_runnel_cdc_cursor`, `_runnel_cdc_deleted_at` | change capture streams | text | The change fields of a record from a `replication_method: cdc` stream. See [Change capture fields](#change-capture-fields). |
| `_runnel_cdc_` prefix | reserved | | A schema column cannot take the prefix. |

Every contract column has the prefix `_runnel_`, with no exception. A column of a stream's own
schema that takes the prefix is refused when the document is validated. The one exception is the
row columns of [Runnel Enrich](../operations/enrich.md), named `_runnel_enrich_*`, which the output
table of an enrich stage declares itself; no contract column has that prefix. A source field named
`payload_json` or `_runnel_meta`, the names of version 1, is an ordinary field now: declared, it is
its own column; undeclared, it is inside `_runnel_data_json` like any other field. A source record
that carries a field named like a contract column (`_runnel_data_json` and the others above) is
refused with `RNL-MAPPING-PAYLOAD-COLLISION` or `RNL-MAPPING-METADATA-COLLISION`, so that a reader
cannot take source data for destination data.

### Native types

| Destination | `_runnel_raw_id` | `_runnel_extracted_at` and `_runnel_loaded_at` | `_runnel_generation_id` | `_runnel_metadata_json` | `_runnel_data_json` |
| --- | --- | --- | --- | --- | --- |
| PostgreSQL | `text` | `timestamp with time zone` | `bigint` | `jsonb` | `jsonb` |
| MySQL | `longtext` | `datetime(6)`, UTC | `bigint` | `json` | `longtext`, the record's JSON text |
| SQL Server | `nvarchar(max)` | `datetimeoffset(6)` | `bigint` | `nvarchar(max)`, JSON text | `nvarchar(max)`, JSON text |
| BigQuery | `STRING` | `TIMESTAMP` | `INT64` | `JSON` | `STRING`, the record's JSON text |
| DuckDB | `VARCHAR` | `TIMESTAMPTZ` | `BIGINT` | `JSON` | `JSON`, the record's JSON text |
| Databricks | `STRING` | `TIMESTAMP` | `BIGINT` | `STRING`, JSON text | `STRING`, JSON text |
| Parquet files | `string` | timestamp, microseconds, UTC | `int64` | `string`, JSON text | `string`, JSON text |
| Avro files | `string` | `long`, `timestamp-micros` | `long` | `string`, JSON text | `string`, JSON text |
| CSV files | text | RFC 3339 text in UTC with a `Z` suffix | decimal text | JSON text in a quoted field | JSON text in a quoted field |
| ORC files | `string` | `timestamp`, microseconds, UTC | `bigint` | `string`, JSON text | `string`, JSON text |
| Iceberg tables | `string` | `timestamptz` | `long` | `string`, JSON text | `string`, JSON text |
| Snowflake | `VARCHAR` | `TIMESTAMP_TZ` | `NUMBER(38, 0)` | `VARIANT` | `VARCHAR`, the record's JSON text |
| Redshift | `VARCHAR(65535)` | `TIMESTAMPTZ` | `BIGINT` | `VARCHAR(65535)`, JSON text | `VARCHAR(65535)`, JSON text |
| ClickHouse | `String` | `DateTime64(6, 'UTC')` | `Int64` | `String`, or `JSON` with `use_json_type` | `String`, or `JSON` with `use_json_type` |

Google Sheets writes the declared properties, then `_runnel_data_json` and the control columns, as the cells of each tab. Pub/Sub sends the record's JSON text as the message data, and its attributes carry the output contract version 2 columns. Kafka sends one JSON object as the message value, with every control column under its own name and the record in `_runnel_data_json`. devnull writes no record.

The values of the generation, the load timestamp and the attempt are not the same kind of value in every destination. Snowflake and Redshift take them from the commit pointer in their control table, as PostgreSQL, MySQL, SQL Server, DuckDB, BigQuery and Databricks do. ClickHouse takes the generation from its control table and the load timestamp from the run. Google Sheets, Pub/Sub, Kafka and devnull hold no state of a stream, and the rule for them is in [Destinations without a commit pointer](#destinations-without-a-commit-pointer).

MySQL's `json` and BigQuery's `JSON` keep a number as a double, which would change the record, so
`_runnel_data_json` is text there. PostgreSQL's `jsonb` keeps numbers exactly but not the key
order, whitespace or the spelling of an exponent: it is the same JSON value, not the same text.
Where the byte-exact text matters, take it from a file destination or from MySQL, SQL Server or
BigQuery. In files the text is the lossless form: keys in UTF-16 code unit order, number tokens as
the source wrote them.

### Column order

Database tables hold the typed columns, `_runnel_data_json`, and then the control columns in the
order of the table above. A reader matches columns by name and must not depend on the order.
Avro, Parquet, CSV and ORC files write one order: the control columns in byte order of their names, then the
declared columns in byte order of theirs (not the order the schema lists them), then
`_runnel_data_json`. The order of Avro and Parquet is pinned by
`plain_and_metadata_mappers_write_their_documented_column_order` in
`common/formats/tests/column_order.rs`; the CSV header row is read back in that order by
`json_text_timestamps_and_embedded_line_breaks_read_back_with_a_standard_reader`.

## CSV files

A CSV destination writes one object per part. Each object is RFC 4180 text: UTF-8 without a byte-order mark,
records ended by CRLF, fields separated by commas, and a header row first. The dialect is fixed in this release.
The header names the columns in the order of [Column order](#column-order).

- **Null** is an empty field with no quotes.
- **Empty string** is `""`. A reader that tells the two apart reads a null and an empty string differently, as
  PostgreSQL's `COPY ... (FORMAT csv)` does.
- **Text** is quoted when it is empty or holds a comma, a double quote, a carriage return, a line feed or a NUL.
  Each double quote inside the quotes is doubled. Every other byte is written as it is.
- **JSON columns**, `_runnel_data_json` and `_runnel_metadata_json`, and any object or array value, are JSON text.
  The text holds quotes and commas, so the field is quoted: the payload `{"a":1}` is the field `"{""a"":1}"`.
- **Timestamps** are RFC 3339 in UTC with a `Z` suffix and 0, 3 or 6 fraction digits, the microseconds Parquet
  stores: `2026-01-02T03:04:05.123Z`.
- **Embedded line breaks** are written as they are, inside quotes. A line feed, a carriage return or a CRLF inside
  a value reads back unchanged in a standard RFC 4180 reader.

Dates, times, numbers, decimals and booleans are written as their canonical text, as the
[destination page](../compatibility/destination-output-contract.md#csv-output) describes.

**Reading.** A CSV file has no schema. A reader takes each column's name and type from the stream's schema.
Runnel's reader checks that the header names the stream's columns in order, and refuses any other header. A
column added to the stream's schema appears in the header of the files written after the change, where its name
falls in byte order: not at the end. The output identity includes the schema, so a changed schema starts a new
view ([Existing data](#existing-data)) and a view does not continue across the change.

Text that starts with `=`, `+`, `-`, `@`, a tab or a carriage return is written unchanged. A spreadsheet can
evaluate such a field as a formula, so import the file as text.

The tests are `the_dialect_is_exact_for_a_small_object` and
`json_text_timestamps_and_embedded_line_breaks_read_back_with_a_standard_reader` in
`common/formats/tests/unit/csv_format/tests.rs`, and `csv_conforms_to_output_contract` in
`common/formats/tests/output_contract_conformance.rs`.

## ORC files

An ORC destination writes Apache ORC, one object per part, with the same columns in the same order as Parquet.
ORC carries no Runnel metadata. The library writes no user metadata, so the file has no
`runnel.output_contract_version` key, and `orc_conforms_to_output_contract` asserts that absence. A reader takes
names and types from the ORC footer. Runnel's own reader also needs the stream's schema, because decimal and time
values are text in the file. The library also refuses a timestamp from `1969-12-31T23:59:59.001000Z` up to the
epoch, and the write fails there. The [destination page](../compatibility/destination-output-contract.md#orc-output)
gives the type mapping and that limit.

## Derivation

One function, `ControlValues::derive`, derives every value for every destination. A destination
stores the cells it returns by logical type, never by column name, so a column added to the contract
reaches every destination without a change to it.

* `_runnel_raw_id` is a UUID version 5. Its seed is the pipeline, the run id, the stream key and
  the row's absolute position in the stream's extraction, so a retried attempt of the same run that
  reads the same rows writes the same ids. The attempt id, the generation and the clocks are not in
  the seed. A mode that identifies a row by its content seeds with the pipeline, the stream and
  the canonical record, so the same row has the same id in every run.
* `_runnel_extracted_at` is the instant the run reserved for the stream on the commit pointer,
  before the source was read. It is the same for every row of the stream in the run and for every
  attempt of the run. A run's key is terminal once the run failed: a new attempt of the same
  logical run happens only when the lease of an unfinished run expired, and it keeps the reserved
  instant, the generation and the ids. A new run key is a new run, and writes new ids and a new
  instant. Files carry the value in each row; a database stores it as a timestamp with a zone, or in
  UTC where the type has no zone.
* `_runnel_loaded_at` is the load timestamp of the run in a database destination and the instant
  the commit unit began in an object store destination; see [below](#_runnel_loaded_at).
* `_runnel_generation_id` is the generation the pointer reserved for the stream. It rises when a
  run replaces the stream's data (an overwrite or a full refresh). The column is always present and
  never null, in every destination, including a Pub/Sub attribute. A destination with no commit
  pointer takes the generation by the rule in
  [Destinations without a commit pointer](#destinations-without-a-commit-pointer).
* The attempt id and the offset of the record's checkpoint are part of the durable context of a
  run, and they are not columns. The attempt is the identifier of the invocation that writes (the
  holder of the lease on a destination with a pointer), and every destination takes the real one;
  none writes a constant. The record offset of the context is the number of rows an earlier
  checkpoint of the run already published. A destination that publishes a run as one unit reports
  0, and the position of a row in the stream's extraction is then the `record_index` that seeds its
  id.
* `_runnel_data_json` is the whole record, including the fields the schema declares and the ones it
  does not, and a value a column could not hold.

### `_runnel_loaded_at`

`_runnel_loaded_at` has one definition per destination family: the databases and the object stores
that keep a commit pointer, which this part covers, and the destinations that keep none, which
[their own part](#destinations-without-a-commit-pointer) covers. In the first two, it is fixed on the
commit pointer, never earlier than the row's `_runnel_extracted_at`, and a retry of an interrupted attempt
reads back the recorded value, so it writes the same ids and the same instant. The high-water mark
of the stream survives a refresh, so a new generation never starts earlier than the last value. A
reader keeps the highest value it has seen as its cursor and must not compare it against wall-clock
time: a reader that starts from wall-clock time can miss rows written before that time and made
visible later.

**Database destinations** with a commit pointer (PostgreSQL, MySQL, SQL Server, DuckDB, BigQuery, Databricks, Snowflake and Redshift) store
the load timestamp the sink takes when the run starts. The run reserves the stream on the commit
pointer before the source is read, with `max(clock at the reservation, _runnel_extracted_at, the
last published value of the stream + 1 microsecond)`, and the sink writes that value in every row
it loads. A destination that commits checkpoints inside a run (DuckDB) takes the next value from
the pointer write of each checkpoint, `max(clock, the value just published + 1 microsecond)`, and
writes it in the rows loaded after that checkpoint. What a reader can rely on:

* The rows one publication or checkpoint makes visible in a stream carry one value.
* Runs of one stream are serialized by the lease, so each publication or checkpoint that makes rows of a
  stream visible carries a value strictly greater than every value already visible in that stream.
* A reader that keeps the highest value it has read and next asks for rows above it misses no row.

**Object store destinations** with the staged commit (GCS, S3, Azure Blob Storage and local files,
in every layout including Iceberg tables) define it as the instant the commit unit began. A commit unit is the rows one publication makes
visible: a whole run, or the rows between two checkpoints of an incremental run. The value rises
strictly, per stream, in the order units become visible:

* The first unit of a run takes `max(clock at the reservation, _runnel_extracted_at, the last
  published value of the stream + 1 microsecond)`, written by the reservation write that exists
  anyway. A declarative API source reserves when the first record is mapped, so the value of its
  first unit does not include the time the source took to return that record; any other source
  reserves before it is read.
* The next unit of the same run is chosen inside the previous unit's publication write, from the
  clock that publication reads: `max(clock, the value just published + 1 microsecond)`.

A reader of the commit pointer or an Iceberg snapshot sees whole units. It can save the highest
value it has read and next ask for rows above it, and misses no unit.

A reader of a GCS raw prefix (`layout: flat_parts`) sees each copied part as soon as it exists, so
a part of a unit, or the success of its run, does not show that the rest of the unit is visible.
Such a reader advances its cursor only to the values of a completed flat-parts publication: the
stream's record `pipelines/<pipeline>/flat-parts/<stream>.json` whose verified count equals its
part count. Every part that record lists is in the prefix. Rows of parts outside a completed
publication do not move the cursor. If that boundary cannot be read, use the commit pointer or an
Iceberg snapshot for timestamp-based incremental reads.

### Destinations without a commit pointer

Four destinations do not reserve a stream on a commit pointer before the source is read. Each
buffers the rows of a run, takes one load of its own and gives every row the same context, built by
`runnel_core::output_contract::RunLoad`. None of them invents a constant: the table gives each
value and where it comes from.

| Destination | `_runnel_generation_id` | `_runnel_loaded_at` | `_runnel_extracted_at` |
| --- | --- | --- | --- |
| ClickHouse | One more than the number of other runs of the pipeline whose publication of the stream the control table `<table_prefix>_control` confirmed (a marker with the status `published`). A retry of the same run counts the same runs and takes the same generation. | The reading of the run's clock when the load begins: after the control table was read, before the source is read. | The reading of the run's clock when the run starts. |
| Google Sheets, Pub/Sub, Kafka, devnull | The start instant of the run in Unix milliseconds in the high bits, and 20 bits of a digest of the pipeline and run identifiers in the low bits, so runs that start in one millisecond differ. | The reading of the run's clock when the load begins: after the destination is configured, before the first record is encoded. | The reading of the run's clock when the run starts. |

What follows for a reader:

* One run writes one generation and one load timestamp for every row of every stream it writes. A
  load timestamp is never earlier than the extraction instant: a clock that stepped back raises the
  value to it.
* Each run of Google Sheets, Pub/Sub, Kafka and devnull is a full refresh of its streams, and none keeps
  state, so the generation of a later run is greater than the generation of an earlier one on a clock
  that does not step back; a clock that steps back gives a later run a lower generation, because no durable counter exists to correct it. It is not a consecutive counter and says nothing about a missing run.
* These destinations have no commit pointer, and only ClickHouse has a run lease, which is best
  effort and not fenced ([ClickHouse](destinations/clickhouse.md#guarantees-and-limits)). So the
  guarantees of the database and object store families do not hold for them: two runs can overlap,
  a retry of a run is a new load with a new generation (Google Sheets, Pub/Sub, Kafka, devnull) or a new
  load timestamp (ClickHouse), and a reader must not take the highest load timestamp as a cursor that
  misses no row. The record id does not change on a retry, so a reader drops repeats by
  `_runnel_raw_id`.
* The attempt is the attempt identifier of the invocation. It is not a column.
* The load timestamp of a run in ClickHouse is the sink's load timestamp, as for the other
  databases. Google Sheets, Pub/Sub and Kafka put the load timestamp of the run in every row or message;
  they do not stamp a batch or a request with an instant of its own.

## The metadata object

`_runnel_metadata_json` is a JSON object with exactly these keys, in this order. A new key is added
only with a new contract version. A suffix says what a value is: `_name` is an identifier taken from
the data, `_type` is a value from a closed set that the definition module defines.

| Key | Meaning |
| --- | --- |
| `field_changes` | An array, always present. `[]` when Runnel changed nothing in the row; never absent, never null. |
| `origin_type` | `run` for a row a scheduled or manual run wrote. `repair` is reserved for rows a repair writes; nothing writes it in this release, and a reader must accept it. |
| `run_id` | The id of the run that wrote the row, or null for a caller with no durable run. |

Each element of `field_changes` has exactly the keys `change_type`, `field_name` and `reason_type`.
`field_name` is the source field. The two `_type` values come from closed sets:

| `change_type` | Meaning |
| --- | --- |
| `nulled` | The value was replaced by null. |

| `reason_type` | Meaning |
| --- | --- |
| `type_mismatch` | The value's JSON type is not the type of its column. |

Example, a row whose `amount` held text in a numeric column:

```json
{"field_changes":[{"change_type":"nulled","field_name":"amount","reason_type":"type_mismatch"}],"origin_type":"run","run_id":"01JF..."}
```

Compared with `_airbyte_meta`: there is no `sync_id` (Runnel has run ids, and a synthetic integer
would mean nothing), and a source's own metadata is not carried through. The elements use
`field_name`, `change_type` and `reason_type`, and lower-case values, where Airbyte uses `field`,
`change` and `reason` with `NULLED` and `DESTINATION_SERIALIZATION_ERROR`.

Which destinations can produce a change: the object destinations (Parquet, Avro, Iceberg) and
BigQuery null a value of the wrong type in an optional column that is not the stream's primary key
or cursor, and record it. A database destination (PostgreSQL, MySQL, SQL Server) refuses the run
instead, so its `field_changes` is always `[]`. A required column, a key column, a constraint such
as an enum or a pattern, and a nested value fail the record on every destination.

## Schema drift

A change in the stream's schema between runs is classified and decided by policy before the run writes. An applied change appears in the run's status output only. It adds no column, and `_runnel_metadata_json` is unchanged: its `field_changes` still records only the values that did not fit their column. A refused change writes nothing. The classes, the policy keys and the typed-column mapping are in [Schema drift](schema-drift.md).

## Change capture fields

A stream of a `replication_method: cdc` source (PostgreSQL, MySQL, SQL Server and BigQuery) carries three fields in each record. They are fields of the record, not contract columns, and the prefix `_runnel_cdc_` is reserved for them. A destination that stores the whole record writes them in `_runnel_data_json`.

- `_runnel_cdc_op` is `r` for a row of the first snapshot, `c` for an insert, `u` for an update, `d` for a delete and `t` for a truncate. A truncate is a marker row: PostgreSQL emits one for each captured table a `TRUNCATE` statement names, and the row carries only the three change fields, so every other column is null. It sits in commit order among the other rows of its transaction. A destination in append mode appends the marker like any other row and deletes nothing; a reader that wants the table as it stood treats the rows before the marker, up to the same position, as emptied. The other change sources do not emit `t`.
- `_runnel_cdc_cursor` is the position of the change in the source: a log sequence number on PostgreSQL, the binlog file and position on MySQL (`file:position`), a Change Tracking version on SQL Server, and a change timestamp on BigQuery. A snapshot row carries the position at which the snapshot was taken.
- `_runnel_cdc_deleted_at` is the time of a delete, and every other row, a truncate marker included, carries null.

These streams deliver at least once. See [delivery guarantees](delivery-guarantees.md).

## Existing data

Version 2 renames two columns and changes the shape of the metadata object, which is a breaking
change for a reader. The changelog says so under the entry "output contract version 2". The
columns are named by the version of the file or table that holds them:

| Version 1 | Version 2 |
| --- | --- |
| `payload_json` | `_runnel_data_json` |
| `_runnel_meta` with `changes`, `origin`, `run_id` | `_runnel_metadata_json` with `field_changes`, `origin_type`, `run_id` |

Version 2 also adds `_runnel_loaded_at`. A folder or table written under version 1 is not rewritten. Database tables are not migrated: the
tables Runnel's destinations made before version 2 existed only in tests, and the destination
refuses a table whose columns it cannot fill rather than changing it. A DuckDB table written by an
earlier release (one `data` column and a row position) is refused the same way, with
`RNL-COMMIT-APPEND-IDENTITY-MISMATCH`, and is left as it was; drop the table, or use a new table
prefix. The format identity of a MySQL, PostgreSQL or Databricks
target includes the contract version, so an append onto a table an earlier release wrote is refused
with the same code before any statement changes the table. A file destination does not
continue a view written under version 1: the commit protocol compares the identity of the output
(the schema document and the format) with the view's, the identity includes the control column
names, and the check is not weakened. A stream that appended under version 1 needs a new
generation: reset the stream's state (`runnel state reset`), or use a new pipeline or destination
location. `runnel state reset` works on every destination type that has a commit control store, and
the other types refuse it. For those types, and for the DuckDB table above, use a new pipeline id,
a new destination location or a new table prefix.
Old files stay in place and readable.

### Reading old and new files together

A folder that holds files of both versions has the old columns in the old files and the new columns
in the new files. A reader that matches by name and merges schemas (DuckDB `union_by_name`, Spark
`mergeSchema`, a BigQuery external table) sees all four names, each null in the files that lack it.
This DuckDB view reads both versions as one version 2 table. The file's version is in its metadata,
under the key `runnel.output_contract_version` (absent in a version 1 file).

```sql
SELECT
  * EXCLUDE (payload_json, _runnel_meta, _runnel_data_json, _runnel_metadata_json),
  COALESCE(_runnel_data_json, payload_json) AS _runnel_data_json,
  COALESCE(
    _runnel_metadata_json,
    json_object(
      'field_changes', COALESCE(
        list_transform(
          CAST(json_extract(_runnel_meta, '$.changes') AS JSON[]),
          c -> json_object(
            'change_type', lower(json_extract_string(c, '$.change')),
            'field_name', json_extract_string(c, '$.field'),
            'reason_type', CASE json_extract_string(c, '$.reason')
              WHEN 'DESTINATION_SERIALIZATION_ERROR' THEN 'type_mismatch'
              ELSE lower(json_extract_string(c, '$.reason')) END)),
        []::JSON[]),
      'origin_type', json_extract_string(_runnel_meta, '$.origin'),
      'run_id', json_extract_string(_runnel_meta, '$.run_id'))::VARCHAR
  ) AS _runnel_metadata_json
FROM read_parquet('FOLDER/*.parquet', union_by_name = true)
```

Replace `FOLDER` with the folder. For Avro, use the same expression over `read_avro`. The
`_runnel_extracted_at`, `_runnel_raw_id` and `_runnel_generation_id` columns have the same names
and meanings in both versions. `_runnel_loaded_at` is new in version 2: it is null in a version 1
file, and a reader that keeps the highest value it has seen treats a null as no value.

### Iceberg

An Iceberg table keeps a column's field id for its life, and the catalog path of this release
evolves a schema only by appending columns. Version 1 named the metadata column `_runnel_meta` with
the reserved field id `1000000003`. Version 2 gives `_runnel_metadata_json` the id `1000000004` and
`_runnel_data_json` the id `1000000005`, `_runnel_loaded_at` the id `1000000006`, and leaves `1000000003` unused for good, because an id that
was given up is never handed out again. A rename is not an appended column, so a table made under
version 1 is refused with `RNL-ICEBERG-PUBLICATION-SCHEMA-CHANGE` rather than evolved. Publish the
stream to a new table.

## Destinations that do not conform

Each destination type either conforms or is on `EXEMPT_DESTINATIONS` in the architecture test with
its reason, and that test fails when a registered type is on neither list. This release exempts no
destination type: the list is empty. ClickHouse, Redshift, Snowflake, Google Sheets, Pub/Sub, Kafka and
devnull are registered and write their rows. The differences from this page that remain are the
ones named under [Native types](#native-types) and in
[Destinations without a commit pointer](#destinations-without-a-commit-pointer).

A destination type that is put on the list must name its reason there, in the same commit as the
change that puts it there.

## Promises across releases

Within a major version of Runnel:

* A contract column is only added, never removed, and is added nullable and after the existing
  columns of its group.
* A column's name, logical type and meaning do not change. A key of the metadata object and a value
  of a closed set are only added.
* The identity of a row does not change: the same seed gives the same id.
* The version is in the control store of every destination that has one, so a reader can tell what it
  has. A Parquet or Avro file carries it under `runnel.output_contract_version` in its metadata, and an
  ORC file carries none (see [ORC files](#orc-files)). A destination with a commit control store records
  it as one immutable object per version, `pipelines/<pipeline id>/output-contract/v<version>.json`,
  created by the first run of a build that writes the version (in a database destination, a row of its
  control table). ClickHouse, Google Sheets, Pub/Sub, Kafka and devnull have no such store and record
  no version.

A reader must:

* match columns by name, not by position;
* ignore columns and metadata keys it does not know;
* accept a null in every contract column;
* accept `origin_type` `repair` and any `change_type` and `reason_type` it does not know.

Runnel must never: write a contract column under another name in the same version; write a value of
a column in another type; reuse a name for another meaning; or change the seed of the raw id
without a new version. A change of a name, a type or a meaning is a new contract version, raises
`CONTRACT_VERSION`, adds a golden file and an entry in the changelog.

## Enforcement

* `runnel/core/tests/output_contract_version.rs`: the definition equals the golden file of its
  version, every version has a golden file, and this page states the version and names every column,
  key and closed value.
* `runnel/cli/tests/architecture.rs`: no destination crate spells a contract column name, the
  names of version 1 included. A name comes from `runnel_core::output_contract`.
* The conformance test of every destination type calls `runnel_core::output_contract::conformance::verify`
  over the rows the destination wrote: the rows read back from its storage or service, or, in an
  offline test, the rows its runtime sent to a stand-in of that storage or service. The check judges
  the columns, the values, the exact key sets of the metadata object and of a change, and the
  identity of each row, which the run and the position of the row fix. Devnull writes no rows, so
  its test runs the check over the values its sink derives for the same records. A destination type
  that does not pass is on the `EXEMPT_DESTINATIONS` list of the architecture test with its reason,
  and a test fails when a registered type is on neither list.
