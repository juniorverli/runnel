# Output contract

Contract version: 3

This page is the contract of what every Runnel destination delivers next to the typed columns of a
stream's schema. The definition lives in one module, `runnel_core::output_contract`. Every
destination type and every file encoder takes the column names, their order, their logical types
and the derivation of their values from it. This page, the golden file of the version
(`runnel/core/tests/golden/output_contract/v3.json`) and the changelog change in the same commit as
the definition, and a test fails when one of them does not.

## Principles

Every destination delivers one set of control columns next to the typed columns of the stream's schema.
The names carry the `_runnel_` prefix. The raw id is not random: a retry writes the same one (see
[Derivation](#derivation)). `_runnel_record_json` keeps the whole record, because a final table that drops a
field its schema does not declare loses that field for good. The metadata object is small, closed and
named by rule (see [The metadata object](#the-metadata-object)). The column order is fixed.

## The contract in one table

The table and file destinations write the typed columns of the stream's schema, then the columns below. Google Sheets, Pub/Sub, Kafka and devnull store them differently, as the [native types](#native-types) notes say. Every
contract column is nullable in the database destinations and in BigQuery, because a reader finds a
null in the rows written before a column existed. The Parquet and Avro files declare
`_runnel_raw_id`, `_runnel_extracted_at`, `_runnel_loaded_at` and `_runnel_metadata_json` as
required, because a file is written with its rows. CSV, ORC and JSON Lines files declare no types or nullability
(an ORC file declares its column types, and its reader needs the stream's schema for decimals and times): a reader takes both
from the stream's schema.

| Column | Present | Logical type | Meaning |
| --- | --- | --- | --- |
| `_runnel_record_json` | always | JSON | The whole record, as the source sent it, lossless: with `schema_normalization: default` too, the payload keeps the record from before the values were converted to the declared types. A native JSON type in a database where that type keeps the value, text where it does not and in files. |
| `_runnel_raw_id` | always | text | The identity of the row: a UUID, derived, the same on a retry. |
| `_runnel_extracted_at` | always | timestamp | The instant the run reserved for the stream's rows, the same for every row of the stream in the run. |
| `_runnel_loaded_at` | always | timestamp | The load timestamp of the run in a database, the instant the commit unit began in an object store. See [`_runnel_loaded_at`](#_runnel_loaded_at). |
| `_runnel_generation_id` | always | integer | The generation counter of the stream. |
| `_runnel_metadata_json` | always | JSON | The object described in [The metadata object](#the-metadata-object). |
| `_runnel_file_path`, `_runnel_file_generation`, `_runnel_file_bytes`, `_runnel_file_sha256`, `_runnel_file_content_type`, `_runnel_file_status`, `_runnel_file_reason`, `_runnel_file_http_status` | file landing | text, integer | The file a record owns. Present only on a stream whose pipeline declares `files`. |
| `_runnel_files` | file landing | text | The files of a record that lists several (`list_path`): a JSON array as text, in place of the eight single-file columns. Runnel writes it; do not declare a schema column with this name. |
| `_runnel_cdc_op`, `_runnel_cdc_cursor`, `_runnel_cdc_deleted_at` | change capture streams | text | The change fields of a record from a `replication_method: cdc` stream. See [Change capture fields](#change-capture-fields). |
| `_runnel_cdc_` prefix | reserved | | Reserved for Runnel: do not declare a schema column with this prefix. |

Every contract column has the prefix `_runnel_`, with no exception. What a stream's own schema may
declare is narrower than the prefix: the validation refuses a schema column named like `_runnel_record_json`
(`RNL-DESTINATION-PAYLOAD-RESERVED`) or like one of the five control columns `_runnel_raw_id`,
`_runnel_extracted_at`, `_runnel_loaded_at`, `_runnel_generation_id` and `_runnel_metadata_json`
(`RNL-DESTINATION-METADATA-COLLISION`). Any other name that starts with `_runnel_` is an ordinary
column of the schema, so a stream can declare the window labels `_runnel_scope_interval_start` and
`_runnel_scope_interval_end` that a transformation adds, and the row columns of
[Runnel Enrich](../operations/enrich.md), named `_runnel_enrich_*`, which the output table of an
enrich stage declares itself. The prefix stays Runnel's: a name a later contract version adds under it
is reserved then. A source record
that carries a field named like a contract column (`_runnel_record_json` and the others above) is
refused with `RNL-MAPPING-PAYLOAD-COLLISION` or `RNL-MAPPING-METADATA-COLLISION`, so that a reader
cannot take source data for destination data.

### Native types

| Destination | `_runnel_raw_id` | `_runnel_extracted_at` and `_runnel_loaded_at` | `_runnel_generation_id` | `_runnel_metadata_json` | `_runnel_record_json` |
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
| JSON Lines files | JSON string | JSON string, RFC 3339 in UTC with a `Z` suffix | JSON number | JSON string holding JSON text | JSON string holding JSON text |
| Iceberg tables | `string` | `timestamptz` | `long` | `string`, JSON text | `string`, JSON text |
| Snowflake | `VARCHAR` | `TIMESTAMP_TZ` | `NUMBER(38, 0)` | `VARIANT` | `VARCHAR`, the record's JSON text |
| Redshift | `VARCHAR(65535)` | `TIMESTAMPTZ` | `BIGINT` | `VARCHAR(65535)`, JSON text | `VARCHAR(65535)`, JSON text |
| ClickHouse | `String` | `DateTime64(6, 'UTC')` | `Int64` | `String`, or `JSON` with `use_json_type` | `String`, or `JSON` with `use_json_type` |

Google Sheets writes the declared properties, then `_runnel_record_json` and the control columns, as the cells of each tab. Pub/Sub sends the record's JSON text as the message data, and its attributes carry the output contract columns. Kafka sends one JSON object as the message value, with every control column under its own name and the record in `_runnel_record_json`. devnull writes no record.

The values of the generation, the load timestamp and the attempt are not the same kind of value in every destination. Snowflake and Redshift take them from the commit pointer in their control table, as PostgreSQL, MySQL, SQL Server, DuckDB, BigQuery and Databricks do. ClickHouse takes the generation from its control table and the load timestamp from the run. Google Sheets, Pub/Sub, Kafka and devnull hold no state of a stream, and the rule for them is in [Destinations without a commit pointer](#destinations-without-a-commit-pointer).

MySQL's `json` and BigQuery's `JSON` keep a number as a double, which would change the record, so
`_runnel_record_json` is text there. PostgreSQL's `jsonb` keeps numbers exactly but not the key
order, whitespace or the spelling of an exponent: it is the same JSON value, not the same text.
Where the byte-exact text matters, take it from a file destination or from MySQL, SQL Server or
BigQuery. In files the text is the lossless form: keys in UTF-16 code unit order, number tokens as
the source wrote them.

### Column order

Database tables hold the typed columns, `_runnel_record_json`, and then the control columns in the
order of the table above. A reader matches columns by name and must not depend on the order.
Avro, Parquet, CSV, ORC and JSON Lines files write one order: the control columns in byte order of their names, then the
declared columns in byte order of theirs (not the order the schema lists them), then
`_runnel_record_json`. The order of Avro and Parquet is pinned by
`plain_and_metadata_mappers_write_their_documented_column_order` in
`common/formats/tests/column_order.rs`; the CSV header row is read back in that order by
`json_text_timestamps_and_embedded_line_breaks_read_back_with_a_standard_reader`, and the keys of a JSON Lines
object are the same list in the same order (`the_dialect_is_exact_for_a_small_object` in
`common/formats/tests/unit/jsonl_format/tests.rs`).

## CSV files

A CSV destination writes one object per part. Each object is RFC 4180 text: UTF-8 without a byte-order mark,
records ended by CRLF, fields separated by commas, and a header row first. The dialect is fixed in this release.
The header names the columns in the order of [Column order](#column-order).

- **Null** is an empty field with no quotes.
- **Empty string** is `""`. A reader that tells the two apart reads a null and an empty string differently, as
  PostgreSQL's `COPY ... (FORMAT csv)` does.
- **Text** is quoted when it is empty or holds a comma, a double quote, a carriage return, a line feed or a NUL.
  Each double quote inside the quotes is doubled. Every other byte is written as it is.
- **JSON columns**, `_runnel_record_json` and `_runnel_metadata_json`, and any object or array value, are JSON text.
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

## JSON Lines files

A JSON Lines destination (`format: jsonl`) writes one object per part. Each object is newline-delimited JSON: UTF-8
without a byte-order mark, one JSON object per record, no whitespace between tokens, each line ended by a line feed
alone (`\n`, never CRLF), and no header. The dialect is fixed in this release. There is no compression: `compression`
is `none` or absent, and a file is `part-NNNNN.jsonl`.

The keys of every object are the columns of [Column order](#column-order), the same list as the header of a CSV file.
Every column is a key on every line, a null included, so a line never leaves a column out and a loader that reads
the first line sees every column. Control columns are keys like any other: `_runnel_raw_id`,
`_runnel_extracted_at`, `_runnel_loaded_at`, `_runnel_generation_id`, `_runnel_metadata_json` and
`_runnel_record_json` when the stream has them.

| Column type | Written as |
| --- | --- |
| boolean | `true` or `false` |
| integer | a JSON number of its decimal digits, whatever its size. A value past 2^53 keeps every digit, so a reader must parse integers exactly: a reader that reads every number as a double changes `9007199254740993` |
| number (a double) | a JSON number: the shortest text that reads back to the same double, never an exponent. NaN and infinity have no JSON form, and the write fails with `RNL-EXECUTION-SINK` before the part is stored, as for CSV |
| exact decimal | a JSON number with exactly `scale` fraction digits, `12.30` for a scale of 2: no digit is lost, and a reader that parses it as a double loses what a double cannot hold |
| string | a JSON string. `"`, `\` and the control characters below U+0020 are escaped (`\n`, `\t`, `\r`, `\b`, `\f` or `\u00xx` in lower case). Every other character is written as UTF-8, U+2028, U+2029 and DEL included |
| date | a JSON string, `YYYY-MM-DD` |
| time | a JSON string, `HH:MM:SS`, with a fraction of 3 or 6 digits only when it is not zero |
| timestamp | a JSON string, RFC 3339 in UTC with a `Z` suffix and 0, 3 or 6 fraction digits: `"2026-01-02T03:04:05.123Z"` |
| object or array value | a JSON string holding its JSON text: the column is a string column, as in every format |
| `_runnel_record_json`, `_runnel_metadata_json` | a JSON string holding the JSON text: **a string, not an embedded value** |
| null | `null`. An empty string is `""`, so the two stay apart |

**The payload is a string.** `_runnel_record_json` is the record exactly as the source sent it, with its key order and the
spelling of its number tokens. An embedded object would be parsed and written again by every JSON tool that touches the
file, and that can change it (a number past a double, an exponent, the order of keys), so the column would stop being
the record. As a string it is byte-exact, it has the same type here as in Parquet, Avro, CSV and ORC, and a loader sees
one type for the column on every line. The cost is a second parse for a reader that wants the fields inside:
parsing the string again: `JSON.parse(line._runnel_record_json)` in a script, or the JSON parse function of the loader.
The same holds for `_runnel_metadata_json`.

**Deterministic bytes.** The bytes are a function of the records: no map, clock or random value takes part, each key
comes from the column list and each value is written by one rule above. A retry, and a contract migration that rewrites
a part, write the same bytes.

**Reading.** A JSON Lines file has no schema. A reader takes each column's name and type from the stream's schema,
checks that the keys of the first line are the stream's columns in order and refuses any other first line as
unsupported, and refuses a damaged line, a blank line, a CRLF, a byte-order mark and a missing final line feed as a
damaged object. A column added to the stream's schema appears in the lines written after the change, where its name
falls in byte order. The output identity includes the schema and the format name, so a changed schema starts a new view
([Existing data](#existing-data)), and a destination that never used `jsonl` keeps the identity it has.

**Memory.** The writer streams like the CSV writer. It holds the bytes of the open part in memory, counted against the
destination's buffer limit, and stores the part when it reaches its record or size limit. A page arrives in slices of
at most 256 KiB of JSON, each converted to a batch whose lines are appended to the open part before the next slice
is read, so memory is bounded by the part limits and the buffer limit, not by the stream.

Not written: a single JSON array in one file. A reader that wants one has the lines to wrap.

The tests are `the_dialect_is_exact_for_a_small_object`, `each_logical_type_is_written_as_the_table_of_the_module_says`
and `integers_past_two_to_the_53rd_keep_every_digit_and_read_back_exactly` in
`common/formats/tests/unit/jsonl_format/tests.rs`, `jsonl_sink_output_is_pinned_and_reads_back_as_the_parquet_decode_gives_it`
in `common/formats/tests/sink_golden.rs`, and `jsonl_conforms_to_output_contract` in
`common/formats/tests/output_contract_conformance.rs`.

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
* `_runnel_record_json` is the whole record, including the fields the schema declares and the ones it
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

A source's own metadata is not carried through.

Which destinations can produce a change: the object destinations (Parquet, Avro, Iceberg) and
BigQuery null a value of the wrong type in an optional column that is not the stream's primary key
or cursor, and record it. A database destination (PostgreSQL, MySQL, SQL Server) refuses the run
instead, so its `field_changes` is always `[]`. A required column, a key column, a constraint such
as an enum or a pattern, and a nested value fail the record on every destination.

## Schema drift

A change in the stream's schema between runs is classified and decided by policy before the run writes. An applied change appears in the run's status output only. It adds no column, and `_runnel_metadata_json` is unchanged: its `field_changes` still records only the values that did not fit their column. A refused change writes nothing. The classes, the policy keys and the typed-column mapping are in [Schema drift](schema-drift.md).

## Change capture fields

A stream of a `replication_method: cdc` source (PostgreSQL, MySQL, SQL Server and BigQuery) carries three fields in each record. They are fields of the record, not contract columns, and the prefix `_runnel_cdc_` is reserved for them. A destination that stores the whole record writes them in `_runnel_record_json`.

- `_runnel_cdc_op` is `r` for a row of the first snapshot, `c` for an insert, `u` for an update, `d` for a delete and `t` for a truncate. A truncate is a marker row: PostgreSQL emits one for each captured table a `TRUNCATE` statement names, and the row carries only the three change fields, so every other column is null. It sits in commit order among the other rows of its transaction. A destination in append mode appends the marker like any other row and deletes nothing; a reader that wants the table as it stood treats the rows before the marker, up to the same position, as emptied. The other change sources do not emit `t`.
- `_runnel_cdc_cursor` is the position of the change in the source: a log sequence number on PostgreSQL, the binlog file and position on MySQL (`file:position`), a Change Tracking version on SQL Server, and a change timestamp on BigQuery. A snapshot row carries the position at which the snapshot was taken.
- `_runnel_cdc_deleted_at` is the time of a delete, and every other row, a truncate marker included, carries null.

These streams deliver at least once. See [delivery guarantees](delivery-guarantees.md).

## Existing data

The contract is version 3. Version 3 renamed one column: `_runnel_data_json`, the whole record as
lossless JSON, is now `_runnel_record_json`. Nothing else changed, so a version 2 destination holds
the same values under one old name.

A destination that holds data of version 2 is refused, not continued. A run, a repair, a
`runnel-enrich` run and a `runnel-transform` run against it stop before they write anything, with
`RNL-CONTRACT-MIGRATION-REQUIRED`. A `runnel-transform` or `runnel-enrich` run checks its stage and
every output pipeline `<stage>--<table>` first, before it reads the origin, runs a query or calls a
model, so no output commits and no model call is paid for before the refusal. Runnel never writes version 3 rows into a version 2 folder or
table. A destination that holds nothing and records no version is new, and is created as version 3.

A destination that holds data of a version above the current one, written by a newer release, is
refused as well, by a run, a repair, a `runnel-transform` or `runnel-enrich` run and `runnel-ops
migrate`, with `RNL-CONTRACT-VERSION-NEWER`. Nothing is written and nothing is migrated: upgrade
this binary and its companions to the release that wrote the destination. Releases 0.1.8 and 0.1.9
refuse the same data as `control_state_invalid`, which carries no such hint. A run that ends with
this code counts as `other` in the `error_class` label of `runnel.runs`, as
`RNL-CONTRACT-MIGRATION-REQUIRED` does.

### Migrating a destination

`runnel-ops migrate --pipeline <file>` moves a destination to the current version in place. When
the document declares stages (`transform`, `enrich`), the same command moves them too: see
[Stages](#stages). One
command does it for every destination type that can be migrated. `--dry-run` reports what it would
do and writes nothing, and `--json` prints the same report as one JSON object.

* **Object stores** (local, GCS, S3, Azure Blob, in Parquet, Avro, CSV, ORC or JSON Lines; S3 and Azure Blob write Parquet, Avro or JSON Lines). Each committed part
  is read, written again with the column renamed (same rows, same order, same compression, the
  version in the file's metadata where the format has one) under a new name, and the commit pointer
  is published once, atomically, with the new parts. The new version is recorded after that, and the
  old parts are deleted last. A crash at any point is safe: the next run of the command finds the
  parts it already wrote, finishes the pointer, the record and the deletion, and repeats nothing. A
  destination that is already migrated is reported as current and left alone. A part that cannot be
  read, or whose row count differs after the rewrite, stops the command before it publishes
  anything.
* **Tables** (DuckDB, PostgreSQL, MySQL, SQL Server, BigQuery, Snowflake, Redshift, ClickHouse,
  Databricks). The column is renamed in place with `ALTER TABLE … RENAME COLUMN` (`sp_rename` on SQL
  Server), in one transaction where the destination has transactional DDL (DuckDB, PostgreSQL, SQL
  Server and Redshift). A table that already has the new name is left as it is, and a table that has
  both names is refused without a change (`migrate_columns_conflict`). The version is recorded after
  the renames. BigQuery, Snowflake and Redshift are experimental here: no emulator or live suite
  covers their rename yet.
  * *ClickHouse* keeps no commit control store, so no version is recorded: the column names a table
    holds are its version. A run refuses a table that still has the old column
    (`RNL-CONTRACT-MIGRATION-REQUIRED`) before it creates, alters or writes anything, because it would
    add the new column beside the old one and split the stream.
  * *Databricks* renames a column only on a Delta table with column mapping
    (`delta.columnMapping.mode` of `name` or `id`). Runnel does not change the table protocol itself:
    a table without it stops the migration before any table changes
    (`databricks_column_mapping_required`), and the output gives the statement to run once you have
    checked that every reader of the table supports reader version 2:
    `ALTER TABLE <catalog>.<schema>.<table> SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name',
    'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')`.
  * *SQL Server* tables made by Runnel carry `CHECK (ISJSON(...))` on the column, and SQL Server
    refuses to rename a column that an enforced check names. The migration drops the check it finds
    in the catalog, renames the column and makes the check again over the new name, in the same
    transaction, so a table ends as one made by this version: the check is validated against the
    rows, which reads the table once, and the table is locked meanwhile. The registration of the
    table in the destination's owners table is renamed in the same transaction. A column that
    something else depends on (a view, function or procedure that reads it, a computed column or
    filtered index over it, a check that is not the JSON check) stops the migration before any table
    changes (`migrate_column_dependency`); drop that object, migrate, and create it again over
    `_runnel_record_json`.
  * *DuckDB* refuses to alter a table that an index depends on, and the deduplicating modes keep a
    unique index on the key columns. The migration drops each index of the tables it renames in one
    committed transaction (DuckDB forgets a dropped unique index only when that transaction
    commits), then renames the columns and makes each index again from its own statement in a
    second transaction; a failure of the second leaves the names as they were and makes the indexes
    again. An index that names the renamed column stops the migration the same way
    (`migrate_column_dependency`).
* **Google Sheets.** The header cell of each tab is renamed through the Sheets API (one update of the
  first row), and the version is recorded when the destination has a `control` location. A tab that
  holds both names is refused.
* **Kafka, Pub/Sub and devnull** hold no column to rename: the migration records the version in the
  `control` location when there is one. Messages already sent keep the old field name, and a consumer
  reads `_runnel_record_json` from the first message after the upgrade.
* **Iceberg-published destinations** are not migrated in place and are refused with
  `RNL-CONTRACT-MIGRATION-UNSUPPORTED`. The manifests of an Iceberg table name the data files, and
  Runnel reads those files by their column names, so neither a rewrite of the files nor a rename in
  the table keeps both readable. Publish the stream to a new table (a new pipeline id or a new table
  name), and drop the old table once its readers use `_runnel_record_json`.

#### Stages

A Runnel Transform or Runnel Enrich stage has a pipeline of its own, named by the stage id, and writes
each output table through the pipeline `<stage>--<table>`. Release 0.1.7 left each of them in an
object store or table like any other pipeline: the stage's pipeline holds the commit that advanced
the origin cursor and no rows, and an output holds its rows with the control columns, so the retired
`_runnel_data_json` among them. All of them read as version 2 and are refused. `runnel-ops migrate
--pipeline <file>` over the document that declares the stage moves them in the same command and the
same way as the Pipeline's own destination: the parts of an output are rewritten (a table is
renamed), and for the stage's own pipeline, which holds no rows, the version is recorded. The report
lists each pipeline under `stages`. A stage or output that never ran is reported as holding nothing
and is not created. A stage whose destination type no stage writes to (a stage writes to an object
store or a local directory, or reads a `view` or `files` source as it is) cannot have state and is
reported as `skipped`. State under a stage id that the document no longer declares is not found: put
the stage back in the document, run the command, and remove it afterwards.

Runs that already finished keep their history entries: an entry that names a superseded part names
the part that took its place. The records written before the migration (each run's commit record
and manifest, the entries archived out of the pointer, a repartition's record, the cursor another
pipeline keeps over the view) name the parts as they were and cannot be rewritten, so the migration
keeps, for each part it replaces, a small immutable record of where the part went:
`pipelines/<id>/contract-moved-v<N>/<sha256 of the old path>.json`. It names the old part (path,
generation, digest, size, rows), the part that took its place, the stream and the output identity
before and after. It is written before the pointer is published and is kept for good, and every
reader that meets a part that is gone asks there before it concludes the part was lost: the rebuild
of a run's manifest (a retried run id, `runnel-ops status`, a view stage's output keys), the proof
that a repartition's inputs came from the runs that wrote them, and the cursor of a pipeline that
reads the view, which therefore does not read the whole view again after the migration (a cursor
the migration cannot translate, because a part has no record, reads it again as a compacted view
and its consumers deduplicate, as before). A destination that nothing migrated reads no such
record. Because readers resolve the old parts through these records, the old parts are deleted even
when the pointer has an archive of older history. Garbage collection collects a migrated part
(`contract-<N>-part-…`) like any other part once nothing names it, and only after the migration is
recorded as complete (`output-contract/v<N>.json` exists); a part that an archived entry still names
by its old name keeps the migrated part too. If the deletion record is too large for one record,
or the store cannot delete objects, the superseded parts stay and the report says so; running the
migration again deletes what an earlier attempt left. A part is read back and verified after it is
written, before the pointer names it and before anything is deleted.

Not covered: a tool of your own that reads an archived history entry and then reads the bytes of
the part it names finds the part gone; resolve it through the record above or through the current
view.

The command refuses while a run holds the pipeline (`pipeline_active`), before it changes anything:
a table destination is checked before its first column is renamed, and an object store publishes
its one new pointer against the generation it read. It does not hold the lease while it works, so
stop every writer first (see [Mixed fleets](#mixed-fleets)). It also refuses a destination a newer
version wrote (`control_state_invalid`) before it writes, recovering no run there. It is stepwise: a destination more than one version behind moves one version at
a time, and a dry run reports the first step and how many remain. The command writes a span
`runnel.migrate`, counters for parts rewritten and tables renamed, and an event for each failure; see
[observability](../operations/observability.md).

**Downstream SQL must change.** A view, a query, a dbt model or a dashboard that selects
`_runnel_data_json` stops working after the migration. Replace the name with `_runnel_record_json`
in the same release that you migrate the destination. Parts written by version 2 keep the old name
until the command rewrites them.

A file destination does not continue a view written under another version: the commit protocol
compares the identity of the output (the schema document and the format) with the view's, and the
identity includes the control column names. The migration rewrites the identity records of every
stream with the parts, so the check is not weakened. A database table whose columns Runnel's
destination cannot fill is refused rather than changed. The format identity of a MySQL, PostgreSQL or
Databricks target includes the contract version, so a table written under another version is refused
before any statement changes it, until it is migrated.

### Mixed fleets

Run no writer of release 0.1.7 or earlier against a destination of version 3, and stop every such
writer before you migrate. Those releases never read the version record, so they cannot tell the
two versions apart; they write version 2 into what is now version 3. A release from 0.1.8 on refuses
a destination of a newer version, `control_state_invalid`, from `runnel run`, `runnel-transform`,
`runnel-enrich` and `runnel-ops migrate`, and writes nothing there.

What release 0.1.7 does on a destination of version 3, read from its source for each destination
type (a run it does not refuse still writes, and nothing marks the result):

| Destination | Append and append deduplicated | Overwrite and overwrite deduplicated |
| --- | --- | --- |
| Local, Cloud Storage, S3, Azure Blob (every format) | Refused with `RNL-COMMIT-APPEND-IDENTITY-MISMATCH` before the source is read, after the run took the lease: it leaves a failed run record and a schema document, no part and no change to the view. Right after a migration, and until the first run commits, it can fail earlier, while it recovers the newest run record, which names parts the migration replaced. | Not checked. The view is replaced by a view of version 2 (`part-NNNNN` files, `_runnel_data_json`) while the version record still says 3. The migrated parts stay in the store, and `runnel-ops migrate` does not repair it, because it moves a destination by its recorded version. |
| `runnel-transform`, `runnel-enrich` outputs | Refused as above, after the origin was read. | |
| PostgreSQL, MySQL, SQL Server, Redshift, ClickHouse | Refused (identity or column layout). | PostgreSQL, MySQL, SQL Server, Redshift refuse the missing column; ClickHouse replaces the table with one of version 2. |
| BigQuery | Refused (table schema) after staging. | Refused (table schema). |
| Snowflake, Databricks | Refused after staging. | The old column is added and the table is rewritten under the old identity. |
| DuckDB | Not refused in any mode: the old column is added next to the new one, and the rows 0.1.7 writes have no `_runnel_record_json`. | Same, and the table is replaced. |
| Kafka, Pub/Sub, Google Sheets | With a control store: refused. Without one, the messages or rows carry the old name. | Sheets: the tab is replaced with the old header. |

A reader that only reads (`runnel-ops gc`, `history audit`, `export` of raw parts) is safe on a
migrated destination. `runnel-view` sources, `repartition` and `attachments` refuse it. Release
0.1.7 collects no `contract-<N>-…` part, so a store it wrote into keeps them until a newer
`runnel-ops gc` runs.

No change of the destination itself stops release 0.1.7 on an object store without also stopping
this release: both read the same pointer, lease and view. Stop the old writers, or take their
write permission away, before `runnel-ops migrate`.

From version 2 on, a change of the contract stays compatible or ships a supported migration; see
[Promises across releases](#promises-across-releases). The migration of version 3 is the first.

### Iceberg

An Iceberg table keeps a column's field id for its life, and the catalog path of this release
evolves a schema only by appending columns. The contract gives `_runnel_metadata_json` the id
`1000000004`, `_runnel_record_json` the id `1000000005` and `_runnel_loaded_at` the id `1000000006`, and
leaves `1000000003` unused for good, because an id that was given up is never handed out again. A
table made under another contract version is refused with `RNL-ICEBERG-PUBLICATION-SCHEMA-CHANGE`
rather than evolved, and `runnel-ops migrate` does not move an Iceberg-published destination. Publish the stream to a new table.

## Transform and enrich outputs

The output tables of a [Runnel Transform](../operations/transform.md) stage and of a
[Runnel Enrich](../operations/enrich.md) stage are written by a nested run of the pipeline
`<stage>--<table>`, through the same commit protocol and the same object writers as an extractor
destination. This is what the contract guarantees for them today, and the test that holds each part.

* **The six columns.** An output part carries `_runnel_record_json` and the five control columns
  (`_runnel_raw_id`, `_runnel_extracted_at`, `_runnel_loaded_at`, `_runnel_generation_id`,
  `_runnel_metadata_json`) under the names and logical types of
  [the table above](#the-contract-in-one-table). The writer adds no other name under the prefix
  `_runnel_`: the others in a part are the columns the output's own schema declares. Held, for a
  Parquet destination, by
  `transform_outputs_carry_the_six_control_columns_and_record_the_contract_version`
  (`transform/cli/tests/transform_run.rs`) and
  `enrich_outputs_carry_the_six_control_columns_and_record_the_contract_version`
  (`enrich/cli/tests/stage_contract.rs`).
* **The version record.** The stage's own pipeline and each output pipeline record the contract
  version as an extractor destination does: `pipelines/<id>/output-contract/v<N>.json` in the control
  store, and the `runnel.output_contract_version` key in the footer of a Parquet or Avro part. The
  same two tests assert both.
* **The refusal.** A stage run against a destination whose pipelines hold data under an older
  version, or hold data and no version record, stops before it reads the input, calls a model or
  writes anything, with `RNL-CONTRACT-MIGRATION-REQUIRED`, and the destination is left as it was.
  Held by `transform_run_refuses_a_destination_on_contract_version_2_and_writes_nothing` and
  `enrich_run_refuses_a_destination_on_contract_version_2_and_writes_nothing`. When only an output
  pipeline is behind, the run starts and stops at that output's run, which commits no row to it
  (`transform_run_commits_no_row_to_an_output_pipeline_on_contract_version_2`).
* **Names beyond the contract.** The ten row columns of Runnel Enrich are `_runnel_enrich_status`,
  `_runnel_enrich_errors_json`, `_runnel_enrich_model`, `_runnel_enrich_model_version`,
  `_runnel_enrich_digest`, `_runnel_enrich_mode`, `_runnel_enrich_input_tokens`,
  `_runnel_enrich_output_tokens`, `_runnel_enrich_cost_usd` and `_runnel_enrich_enriched_at`. They are
  columns of the enrich output table's own schema, not columns of the contract, and no contract
  version lists them. The date partition column `_runnel_partition_date` and the window labels
  `_runnel_scope_interval_start` and `_runnel_scope_interval_end` are not contract columns either: a
  transform stage's output table may not declare them (`RNL-TRANSFORM-RESERVED-COLUMN`). The golden file
  `enrich/cli/tests/golden/stage_column_names.json` pins all thirteen names, and
  `stage_column_names_golden` fails when one is added, renamed or dropped.

What is not promised here: `runnel-ops migrate --pipeline <file>` moves the pipeline whose id the
document carries. It does not read the stages of the document, so it does not name the output
pipelines `<stage>--<table>`, and this page makes no promise that migrating the extraction moves the
outputs of a stage. The row columns of Runnel Enrich have no type or nullability contract beyond
the schema `runnel-enrich describe` prints.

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
  names. A name comes from `runnel_core::output_contract`.
* The conformance test of every destination type calls `runnel_core::output_contract::conformance::verify`
  over the rows the destination wrote: the rows read back from its storage or service, or, in an
  offline test, the rows its runtime sent to a stand-in of that storage or service. The check judges
  the columns, the values, the exact key sets of the metadata object and of a change, and the
  identity of each row, which the run and the position of the row fix. Devnull writes no rows, so
  its test runs the check over the values its sink derives for the same records. A destination type
  that does not pass is on the `EXEMPT_DESTINATIONS` list of the architecture test with its reason,
  and a test fails when a registered type is on neither list.
