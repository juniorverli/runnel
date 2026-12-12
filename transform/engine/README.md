# Runnel Transform

Runnel Transform turns named Arrow batches and one SQL query per output table into Arrow batches. It is the
conversion step between a raw table of raw JSON and typed derived tables. The name is final.

Runnel Transform is a library, not a service. It reads no file, writes no file, opens no network connection,
and talks to no catalog or message bus. It has no workspace dependency and no `clap` or `parquet`
dependency: third-party crates only.

`publish = false`. The `runnel-transform` binary, in `transform/cli`, is the one crate that calls the library:
`runnel-transform run` applies a connection's `transform` block to what Runnel committed to GCS, and
`runnel-transform develop` runs one SQL file over a local Parquet file. The `runnel` binary does not depend on
this crate. See [Runnel Transform operations](../../docs/operations/transform.md).

## Interface

```rust
let outputs = runnel_transform::run(&inputs, &[("survey_readings", SURVEY_READINGS_SQL), ("surveys", SURVEYS_SQL)], &limits)?;
```

- `inputs`: `BTreeMap<String, Vec<RecordBatch>>`, from relation name to Arrow batches. Each relation
  has at least one batch, and all of its batches share one schema. Relation names are lower-case
  identifiers (`[a-z_][a-z0-9_]*`).
- `outputs`: `&[(output table name, SQL)]`. Each SQL text is one `SELECT`.
- `limits`: `Limits { max_memory_bytes, max_input_rows, max_input_bytes }`. All are enforced.
- result: `BTreeMap<String, Vec<RecordBatch>>`, one entry per output. An empty result still has one
  empty batch with the declared schema.

`run` is for batches the caller already holds, and it collects each output. The run underneath it
holds neither:

```rust
runnel_transform::run_streaming(&relations, &outputs, &limits, max_query, cancel, |output, batch| write(output, batch))?;
```

- `relations`: `BTreeMap<String, Arc<dyn Relation>>`. A `Relation` gives its schema and, for each
  `scan()`, an iterator over its batches. A query asks for a batch only when it can take it, so a
  relation that makes its batches on demand (decoding a file, reading a store) is never held whole.
  A query that reads a relation twice, and each output that reads it, opens its own scan.
- the last argument receives every result batch with the name of its output, as the query makes it.
  Its error stops the run and is returned as it is. Each output gives at least one batch.
- every SQL is checked before the first query runs, but the outputs run one by one: a caller that
  needs all outputs or none keeps what it received apart until the call returns.

Errors are `TransformError`:

| Variant | When |
|---|---|
| `Sql` | The SQL does not parse or plan, runs a statement other than one `SELECT`, or fails at run time. The message of a planning error is the engine's own (it names columns, functions and SQL fragments), printable and at most 512 bytes. The message of an error raised while the query runs over the input names its class only (`cast error`, `parse error`, ...), because the engine's text can quote a cell. |
| `MissingRelation` | The SQL reads a relation that was not supplied. A file path or a URL in `FROM` is one of these. |
| `Schema` | An input relation has no batches, or its batches do not share one schema. |
| `Read` | A scan of an input relation failed. The message is the relation's own. |
| `InvalidRequest` | No outputs, a duplicate output name, an empty output name, or a relation name that is not a lower-case identifier. |
| `LimitExceeded` | The input has too many rows or too many bytes, a query needs more memory or time than allowed, or a collected output is too large. `kind` names the limit (`kind.name()` is `max_input_rows`, `max_input_bytes`, `max_memory_bytes` or `max_query_milliseconds`), `max` is its value, and `actual` is what the run reached when the library knows it. |
| `Engine` | The engine failed for a reason that is not the SQL or the input. |

### Planning without data

```rust
let planned = runnel_transform::plan(&schemas, &[("survey_readings", SURVEY_READINGS_SQL)])?;   // BTreeMap<String, SchemaRef>
runnel_transform::check_sql(&[("survey_readings", SURVEY_READINGS_SQL)], &relation_names)?;     // syntax and relation names only
```

`plan` is `run` without rows: `schemas` maps each relation name to an Arrow schema, and each output is parsed,
analyzed (names and types), optimized and planned physically over an empty table of that schema, with the same
engine, functions and checks as `run`. The result is each output's schema. `runnel-transform validate` uses it so that an
unknown column, an unknown function or a type error fails before a deploy. `check_sql` parses the SQL and checks
the relation names only, for an input whose columns are not known. Both fail with `PlanError`: `Syntax` (no parse,
or not one `SELECT`), `MissingRelation`, `Plan` (the engine's message, printable, at most 512 bytes, and no value,
because no row was read) or `Engine`.

## SQL rules

- One `SELECT` per output. `COPY`, `CREATE`, `INSERT`, `SET`, `ATTACH` and multiple statements are
  rejected before the engine runs.
- Only supplied relations can be read. Table functions such as `read_csv` do not exist.
- The dialect is DataFusion's. Unquoted identifiers fold to lower case, so write camel-case columns
  in double quotes: `"surveyId"`.
- JSON is read with `json_get_array`, `json_get_str` and `json_get_bool` (datafusion-functions-json).
  `json_get_bool` returns a value only for a JSON boolean. A JSON string `"true"` gives `NULL`.
- An unnest keeps a `NULL` row for a `NULL` list by default. The shipped `survey_readings` query drops
  those rows in its own stages.
- `SUBSTRING(x FROM a FOR b)`, `substr` and `EXTRACT(part FROM x)` work. Results come back as plain `Utf8` and
  `Binary`: a string or binary view, or a large string, that the engine computed (`substr`, `trim`, `lower`, a CASE
  over strings) is converted before the caller sees it, inside lists and structs too, so such a column fits a
  declared `string` column without a cast.
- The hashing functions `md5`, `sha224`, `sha256`, `sha384`, `sha512` and `digest` work (DataFusion's
  `crypto_expressions`). `md5` and `sha224` to `sha512` give lower-case hex text for `md5` and bytes for the SHA family:
  write `encode(sha256(x), 'hex')` for text. The dbt models build surrogate keys with `md5`.
- A bare decimal literal (`1.5`, `123456789012345.123456`) is binary64, as in BigQuery, so it holds about 15 to 17
  significant digits and a cast of it to `DECIMAL` keeps the binary64 value, not the digits written. DuckDB and PostgreSQL read
  the same literal as an exact decimal. For exact digits, cast a string: `CAST('123456789012345.123456' AS DECIMAL(38, 6))`.
  `parse_float_as_decimal` stays off on purpose.
- Time zones are as stored (UTC in the raw schema). The engine does not apply a session zone.
- `CAST(x AS VARCHAR)` gives `Utf8`, not a string view. A sum of a decimal widens its precision:
  `CAST(SUM(price) AS DECIMAL(10, 2))` gives the declared type back. A bare `CAST(x AS TIMESTAMP)` is
  nanoseconds without a zone; `arrow_cast(x, 'Timestamp(Microsecond, Some("UTC"))')` names the stored type.

The example queries in `sql/` (`survey_readings.sql`, `surveys.sql`) show the rules.

## Limits and memory

- `max_input_rows` and `max_input_bytes` (the Arrow array bytes of the input) bound the input over
  all relations. `run_streaming` counts them while a query reads, so the query stops at the batch
  that passes one; a relation that a query scans twice counts once. `run` checks them on the held
  batches before any query runs.
- `max_memory_bytes` bounds each query's working memory. An operator that needs more fails with
  `LimitExceeded` instead of spilling to disk. Each output query has its own budget. `run` also holds
  each output it collects to it.
- A streaming run holds a few batches of each relation a query is reading, that query's working
  memory and a few result batches. Its memory grows with the width of a batch and with what the SQL
  must hold (the groups of an aggregation, the build side of a join), not with the number of rows:
  `tests/memory.rs` measures a peak heap of about 6 MiB over 25 thousand rows of 365 bytes and about 6 MiB
  over 100 thousand, where a run over held batches that collects its outputs takes 15.6 and 54.2 MiB.
- A time limit per output query is reported as `LimitExceeded` of kind `Duration`. The query is told
  to stop at its next poll point. A CPU-bound operator cannot be interrupted: its thread is left to
  finish, held to the memory limit, and the caller is expected to end its process soon after.
- Held input batches are shared with the engine, not copied.

## Engine

The engine is DataFusion 52.5.0, the newest release that uses Arrow 57. It is pinned in
`Cargo.toml`, together with `datafusion-functions-json` 0.52.0 and `object_store` 0.12.5. A newer
DataFusion moves the Arrow line to 58 or later, so the pins change only with the Arrow upgrade.

The engine is internal. It lives in `src/engine.rs` and the public interface does not name it. The
safety rules are enforced in two layers:

1. `src/check.rs` accepts one `SELECT` whose table references are all supplied relations.
2. `src/engine.rs` refuses every object store, disables spilling, and does not enable URL tables.
   A `COPY` that bypasses the first layer still fails at the second.

The measurements and the reasons for this engine are in the engine spike report of 2026-11-16,
kept with the Runnel planning artifacts.

## Development CLI

`runnel-transform develop`, in the `runnel-transform-cli` crate, reads one local Parquet file (every common codec, brotli
included) and writes one local Parquet file when asked. It reads no connection and touches no cloud
storage.

```sh
cargo run -p runnel-transform-cli -- develop --input raw.parquet --sql transform/engine/sql/survey_readings.sql
cargo run -p runnel-transform-cli -- develop --input raw.parquet --sql survey_readings.sql --output survey_readings.parquet
```

- The output table is named after the SQL file: `survey_readings.sql` gives `survey_readings`.
- Without `--output`, the result is printed as a table. With `--output`, it is written as Parquet.
- `--relation` names the input relation (default `raw`).
- `--max-memory-bytes` (default 1 GiB) and `--max-input-rows` (default 10,000,000) set the limits.

## Tests

```sh
cargo test -p runnel-transform
cargo test -p runnel-transform-cli
cargo clippy -p runnel-transform --all-targets -- -D warnings
cargo clippy -p runnel-transform-cli --all-targets -- -D warnings
```

The tests use synthetic data only. The golden table `transform/cli/tests/golden/survey_readings.txt` is
checked by the `runnel-transform develop` test in `runnel-transform-cli`, which reads this crate's `sql/` and `tests/common`.
Regenerate it only after a reviewed change, with `RUNNEL_TRANSFORM_UPDATE_GOLDEN=1`.
