# Airbyte-format corpus behavior coverage

This is the conformance map for the five manifests written in this repository
([`airbyte-corpus-provenance.md`](airbyte-corpus-provenance.md)). The Rust
test is `in_repository_airbyte_format_corpus_validates_and_runs_against_offline_fixtures`
in `runnel/core/tests/airbyte_corpus.rs`. It runs with the ordinary test suite,
validates the complete manifest graph with the
separate connection and destination example, then samples only the explicitly
selected stream using local HTTP, secret, and clock ports. A passing gate
exercises validation for every graph below and asserts request construction,
secret access, one extracted/schema-validated record, and bounded work for the
selected stream. It additionally executes source-shaped READ and mapped EXTRACT
passes, asserting exact records, retained payload and cursor state. These
controlled fixtures do not claim a live API contract check.

## Complete component inventory

Counts are occurrences of each typed component in the source manifest, as
`airbyte-usage report --manifests-dir dev/corpus/airbyte-format/manifests` counts them: a shared
definition counts once per use. `ABM-DEF` and `ABM-ROOT` refer
to the approved behavior and limits in
[`airbyte-cdk-v7.32.0.md`](airbyte-cdk-v7.32.0.md). JSON Schema types and
property metadata inside inline schemas are data, not executable components;
they are retained and checked under `ABM-DEF-060`. Each graph also contains
`Spec × 1`, treated as inert configuration-schema metadata under `ABM-ROOT-008/016`.

| Source | Complete typed component inventory and matrix mapping | Selected fixture run |
|---|---|---|
| `source-orrery` (1 stream) | `CheckStream ×1` (DEF-011/ROOT-002); `DeclarativeStream ×1` (DEF-037); `DpathExtractor ×1` (DEF-046); `HttpRequester ×1` (DEF-054); `InlineSchemaLoader ×1` (DEF-060); `RecordSelector ×1` (DEF-089); `SimpleRetriever ×1` (DEF-097); root `DeclarativeSource` (ROOT-001). | `bodies`, full refresh; configured path and schema-checked object; one synthetic 200 response. |
| `source-lumen-daily` (2 streams) | `CheckStream ×1`; `DatetimeBasedCursor ×2` (DEF-034); `DeclarativeStream ×2`; `DpathExtractor ×2`; `HttpRequester ×2` (one shared definition); `InlineSchemaLoader ×2`; `MinMaxDatetime ×3` (DEF-077); `RecordSelector ×2`; `RequestOption ×2` (DEF-093); `SimpleRetriever ×2`; root `DeclarativeSource`. | `daily_frames`, incremental; secret-backed query parameter, date interval, UTC `today_utc()`, `P1M` calendar step, synthetic record. |
| `source-brindle-registry` (3 streams) | `CheckStream ×1`; `DeclarativeStream ×3`; `DefaultPaginator ×3` (DEF-045); `DpathExtractor ×3`; `HttpRequester ×3` (one shared definition); `InlineSchemaLoader ×3`; `OffsetIncrement ×3` (DEF-081); `RecordSelector ×3`; `RequestOption ×6`; `SimpleRetriever ×3`; root `DeclarativeSource`. | `licence_events`, full refresh; bounded `skip`/`limit` pagination and `results` extraction, synthetic record. |
| `source-tallyman-rates` (2 streams) | `CheckStream ×1`; `DatetimeBasedCursor ×1`; `DeclarativeStream ×2`; `DpathExtractor ×2`; `HttpRequester ×2`; `InlineSchemaLoader ×2`; `MinMaxDatetime ×1`; `RecordSelector ×2`; `SimpleRetriever ×2`; root `DeclarativeSource`. | `rate_history`, incremental and full refresh; secret-backed query parameters, configured historical date path and Unix-timestamp cursor, synthetic rates record. |
| `source-fennel-air` (4 streams) | `ApiKeyAuthenticator ×4` (DEF-003, AUTH-002/019); `CheckStream ×1`; `CompositeErrorHandler ×4` (DEF-014); `ConstantBackoffStrategy ×4` (DEF-017); `DeclarativeStream ×4`; `DefaultErrorHandler ×4` (DEF-044); `DefaultPaginator ×4`; `DpathExtractor ×4`; `HttpRequester ×4`; `HttpResponseFilter ×4` (DEF-055); `InlineSchemaLoader ×4`; `ListPartitionRouter ×1` (DEF-076); `PageIncrement ×4` (DEF-082); `ParentStreamConfig ×1` (DEF-083); `RecordSelector ×4`; `RequestOption ×13`; `SimpleRetriever ×4`; `SubstreamPartitionRouter ×1` (DEF-108); root `DeclarativeSource`. | `instruments`, full refresh; secret-backed header, finite country partition and page pagination, synthetic record. The parent and child streams are compiled and validated but not selected for this bounded sample. |

Default component objects materialized by `manifest::resolve` are covered by
their parent matrix IDs: root `CheckStream`/`Spec`, default stream
retrievers/requesters/selectors/extractors, `SimpleRetriever.decoder`
(`JsonDecoder`), requester error handlers and response filters,
`DatetimeBasedCursor` `MinMaxDatetime` bounds and `RequestOption` children,
default paginator options, and substream `ParentStreamConfig` entries. These
map to the parent IDs above and in the matrix (including
DEF-011/034/044/054/062/077/089/093/097 and ROOT-002/008); explicit fields
override defaults during resolution.

## Separate negative evidence

The corpus is positive evidence only. Rejected constructs remain covered by
independently authored unit fixtures, including unknown component fields,
unsupported template calls/contexts, unsupported request methods, malformed
pagination/cursors, response-directed retry misuse, and unsafe secret
placement. The relevant Rust tests live beside the parser/executor in
`runnel/core/src/manifest.rs`, `expression.rs`, and
`runnel/core/tests/unit/execution/tests.rs`; no rejection is inferred from a public target failure.

## Running the corpus

```sh
cargo test -p runnel-core --features airbyte-import --test airbyte_corpus
dev/scripts/gate.sh corpus
```

The first command runs the content and state assertions. The second also runs
`manifest-conformance --execute` against the reviewed baseline
[`in-repository-five-strict.json`](../../dev/tools/manifest-conformance/baselines/in-repository-five-strict.json).
Both read only files in this repository; nothing is fetched. The tests assert controlled
requests, exact emitted record content and cursor state. Source-schema observations occur
before connection/destination mapping: a source field preserved in `_runnel_data_json` still counts
as a valid source record. This evidence covers the selected paths, not every stream of
every source or any live provider. The connection and GCS destination examples under
`dev/corpus/airbyte-format/examples/<source>/` are synthetic and hold secret references only.
