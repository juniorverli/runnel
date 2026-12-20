# Glossary

One term for each concept. This page is a review rule: a change to a schema, a command, a flag, a diagnostic, a file name or a document uses the term in the first column and none of the terms in the last column. [CONTRIBUTING.md](../../CONTRIBUTING.md#vocabulary) says how the rule is enforced.

| Term | Definition | Do not use |
|---|---|---|
| **manifest** | A `kind: manifest` document: the declarative description of one HTTP API. This is the only meaning of the word in the product. | native manifest, source manifest, declarative manifest, run manifest, project manifest, destination manifest |
| **source** | The `source` block of a pipeline: the manifest it reads, with its `config`, its `secrets`, its `network` rules and its `budget_group`. | source document; adapter document |
| **destination** | The `destination` block of a pipeline: the type of destination that records land in, with its `config` and its `secrets`. | destination document; destination configuration, destination manifest |
| **pipeline** | A `kind: pipeline` document: it holds a source and a destination, selects streams, and sets how they are written, the schedule and the limits. It is identified by `id`. | project, configuration or connection as a name for it; `config_id` |
| **type** | The variety of a source (`api`, `postgres`, `mysql`, `files`, `view` and the others of the [source types](sources/README.md)) or of a destination (`gcs`, `local`, `bigquery`, `sheets` and the others of the [destination types](destinations/README.md)). | adapter, family, connector |
| **stream** | A collection of records of one shape that a source offers. | stream descriptor |
| **sync mode** | How a stream is read: `full_refresh` or `incremental`. | source mode |
| **write mode** | How a stream is written: `append`, `overwrite`, `append_deduped` or `overwrite_deduped`. What each promises on any destination is stated once, in [Write modes: one contract](delivery-guarantees.md#write-modes-one-contract). | destination sync mode |
| **cursor field** | The record field that orders an incremental read. | |
| **state** | The saved position of each stream of a pipeline. | cursor state, cursor checkpoint; checkpoint as a synonym of state |
| **commit** | The atomic publication of what a run read, together with the state. The file that holds it is the commit pointer, a name used only where the storage layout is documented. | |
| **run** | One execution of a pipeline. | invocation |
| **attempt** | One try inside a run. | |
| **run record** | The JSON record of a run, written in the destination. | run manifest |
| **config** | The values a source gives to its manifest, validated by the manifest's `config_schema`. | spec, connection specification; `--config` as another name for `--pipeline` |
| **secret** | A sensitive value, always given by reference: `secrets` in the source, `secret: true` in the `config_schema`. | secret reference as the name of the field or of the concept, `secret_references` |
| **transform stage** | One entry of the `transform` key of a `kind: pipeline` document, a map from stage id to stage: the streams it reads and the SQL files that Runnel Transform runs over the pipeline's committed rows, one output table each. The stage id names its state. | |
| **enrich stage** | One entry of the `enrich` key of a `kind: pipeline` document, a map from stage id to stage: the stream it reads, the operations that Runnel Enrich runs over each input row and the output tables that hold the results. The stage id names its state. | |
| **import** | To derive a draft manifest from an external description (`runnel manifest import --from openapi`). | lower, overlay, adaptation, `manifest_policy`, legacy |

"Connection" is not a name for this document. It means a network or database connection (a TCP, TLS or HTTP connection, a database session) and nothing else: a source can have a connection to its API, a destination one to its database, and neither is the pipeline. The review rule here is the reverse of the old one, so no test bans the word; a use of "connection" for the document is a defect.

These words are not public terms. They remain, at most, as internal names in code: lower, graph, plan, overlay, family, port.

The adjective "native" is not used. There is one manifest format, so the word distinguishes nothing; a source type that ships in the binary is "built-in".

## What the tests check

`runnel/cli/tests/support/vocabulary.rs` holds the rule as code, and the `vocabulary` test of each command-line crate (`runnel`, `runnel-transform`, `runnel-enrich`, `runnel-ops`) reads the help of every command of its binary. `runnel/cli/tests/vocabulary.rs` also reads every file in `schemas/` and the summary and action of every registered diagnostic, the text `runnel explain` prints. A test fails when one of them uses a term of the last column that a program can tell apart from ordinary English. The exact list is in the first file.

Left to review: words that are also everyday words (`project`, `configuration`, `spec`, `checkpoint`, `execution`), the names of diagnostic codes, the messages a command prints beside a code, and the pages under `docs/`.

The same tests fail when the name of another tool's manifest format appears in the help, in `schemas/` or in a diagnostic.
