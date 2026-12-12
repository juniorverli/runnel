# Glossary

One term for each concept. This page is a review rule: a change to a schema, a command, a flag, a diagnostic, a file name or a document uses the term in the first column and none of the terms in the last column. [CONTRIBUTING.md](../../CONTRIBUTING.md#vocabulary) says how the rule is enforced.

| Term | Definition | Do not use |
|---|---|---|
| **manifest** | A `kind: manifest` document: the declarative description of one HTTP API. This is the only meaning of the word in the product. | native manifest, source manifest, declarative manifest, run manifest, project manifest, destination manifest |
| **source** | A `kind: source` document: a manifest, or another type of origin, with its `config`, its `secrets` and its `network` rules. | source document with any other meaning; adapter document |
| **destination** | A `kind: destination` document: where records land, and in which format. | destination configuration, destination manifest |
| **connection** | A `kind: connection` document: it links a source to a destination, selects streams, and sets how they are written, the schedule and the limits. It is identified by `id`. | project, configuration or pipeline as a name for it; `config_id` |
| **type** | The variety of a source (`api`, `view`, `sheets`, `postgres`, `files`, `derived`) or of a destination (`gcs`, `local`, `bigquery`, `duckdb`). | adapter, family, connector |
| **stream** | A collection of records of one shape that a source offers. | stream descriptor |
| **sync mode** | How a stream is read: `full_refresh` or `incremental`. | source mode |
| **write mode** | How a stream is written: `append`, `overwrite`, `append_deduped` or `overwrite_deduped`. | destination sync mode |
| **cursor field** | The record field that orders an incremental read. | |
| **state** | The saved position of each stream of a connection. | cursor state, cursor checkpoint; checkpoint as a synonym of state |
| **commit** | The atomic publication of what a run read, together with the state. The file that holds it is the commit pointer, a name used only where the storage layout is documented. | |
| **run** | One execution of a connection. | invocation |
| **attempt** | One try inside a run. | |
| **run record** | The JSON record of a run, written in the destination. | run manifest |
| **config** | The values a source gives to its manifest, validated by the manifest's `config_schema`. | spec, connection specification; `--config` as another name for `--connection` |
| **secret** | A sensitive value, always given by reference: `secrets` in the source, `secret: true` in the `config_schema`. | secret reference as the name of the field or of the concept, `secret_references` |
| **sluice block** | The `sluice` key of a `kind: connection` document: the SQL files that Sluice runs over the connection's committed rows, one output table each. | transform block |
| **ouzel block** | The `ouzel` key of a `kind: connection` document: the operations that Ouzel runs over each input row and the output tables that hold the results. | enrich block |
| **import** | To convert an external format into a manifest (`runnel manifest import`, in a build with the import feature). | lower, overlay, adaptation, `manifest_policy`, legacy |

These words are not public terms. They remain, at most, as internal names in code: lower, graph, plan, overlay, family, port.

The adjective "native" is not used. There is one manifest format, so the word distinguishes nothing; a source type that ships in the binary is "built-in".

## What the tests check

`runnel/cli/tests/support/vocabulary.rs` holds the rule as code, and the `vocabulary` test of each command-line crate (`runnel`, `sluice`, `ouzel`, `runnel-ops`) reads the help of every command of its binary. `runnel/cli/tests/vocabulary.rs` also reads every file in `schemas/` and the summary and action of every registered diagnostic, the text `runnel explain` prints. A test fails when one of them uses a term of the last column that a program can tell apart from ordinary English. The exact list is in the first file.

Left to review: words that are also everyday words (`project`, `configuration`, `spec`, `checkpoint`, `execution`), the names of diagnostic codes, the messages a command prints beside a code, and the pages under `docs/`.

The same tests fail when the name of the external format appears outside the places that describe conversion: the line of a `--from` option in the help, the diagnostics of the import and of the maintainer tool that reads the connector registry of that format, and the import section of the [README](../../README.md).
