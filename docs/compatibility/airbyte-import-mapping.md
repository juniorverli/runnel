# Airbyte `DeclarativeSource` to Runnel `kind: manifest` mapping

This page describes `runnel manifest import --from airbyte`. The command exists only in a build with the `airbyte-import` feature. The default build reads Runnel manifests only and refuses a document in the Airbyte declarative format with `RNL-TYPE-NOT-COMPILED`. A build with the feature runs Runnel manifests only as well: the importer is the one reader of the declarative format. See [Bring your own Airbyte manifest](bring-your-own-airbyte-manifest.md). The result of the import is a Runnel manifest; its keys are in the [manifest reference](../reference/runnel-manifest.md).

```sh
runnel manifest import --from airbyte airbyte.yaml --out manifest.yaml --report-json
```

The importer derives the manifest ID from the input filename and keeps the source version.
It resolves local component references, embeds bundled JSON schemas, and checks that each stream
lowers to the same resolved definition. For a connection that keeps its existing identity and
stream selection, this preserves the cursor definition hash and the per-stream checkpoint identity.
If a field or component cannot be preserved, import exits with a diagnostic and writes no YAML.

The importer converts a file you supply and reads nothing else: it does not look a connector up by name and
fetches nothing from Airbyte. You are responsible for having the right to convert the file; Runnel ships and
fetches only MIT-licensed definitions. The command exists only in a build with the `airbyte-import` feature; a
build without it refuses it with `RNL-TYPE-NOT-COMPILED`.


| Airbyte `DeclarativeSource` | Runnel `kind: manifest` (`runnel/v1`) |
|---|---|
| `type: DeclarativeSource` + `version` | `api_version: runnel/v1`, `kind: manifest`, `version` |
| `spec.connection_specification` | `config_schema` |
| `airbyte_secret: true` on a specification field | `secret: true` on the `config_schema` field; the Connection's `source.secrets` then supplies the value, by reference |
| `requester.url_base` | Top-level `base_url` with optional stream `base_url` overrides |
| `requester.authenticator` | Stream `auth` |
| `requester.url` | Stream `url` |
| `requester.path` / `http_method` | `stream.path` / `stream.method` |
| `record_selector.extractor.field_path` | `stream.records_path` |
| `paginator` (`OffsetIncrement`, `PageIncrement`, `CursorPagination`) | `stream.pagination` (`offset`, `page_number`, `cursor`, `next_url`, `link_header`) |
| `incremental_sync` (`DatetimeBasedCursor`, `IncrementingCountCursor`, `SyncTokenCursor`) | `stream.incremental`; the last two set `incremental.type` to `incrementing_count` or `sync_token`, with `start_param` for the start value option and `token_path`, `token_param` for the token |
| `partition_router` (`ListPartitionRouter`, `GroupingPartitionRouter`) | `stream.partitions` with `values`, `param`, `partition_field`, `inject_into`, `group_size`, `deduplicate` |
| `SubstreamPartitionRouter` with one `ParentStreamConfig` | `stream.partitions.resolve`; a parent stream that is not in `streams` goes to `parent_streams` |
| `error_handler` (`DefaultErrorHandler`) | `stream.retry`: `max_retries` becomes `max_attempts`, `backoff_strategies` become `backoff`, `response_filters` become `rules` |
| `error_handler` (`CompositeErrorHandler`) | `stream.retry.handlers` |
| `authenticator` (`SessionTokenAuthenticator`, `JwtAuthenticator`, `SelectiveAuthenticator`, `OAuthAuthenticator` with the password grant) | `stream.auth` of type `session_token`, `jwt`, `selective`, `oauth2_password` |
| `dynamic_streams` (`DynamicDeclarativeStream` with `ConfigComponentsResolver`, `ParametrizedComponentsResolver` or `HttpComponentsResolver`) | `dynamic_streams[]`: `name`, `instances` (`config_path`, `values` or `request`), `template` with `{{ instance.<field> }}`; each `ComponentMappingDefinition` is a text of the template that reads the item |
| `check.dynamic_streams_check_configs` | `dynamic_streams[].check.stream_count` |
| `spec.config_normalization_rules` (`ConfigAddFields`, `ConfigRemapField`, `ConfigRemoveFields`) | `config_normalization` (`add_fields`, `remap`, `remove_fields`) |
| `api_budget` (`HTTPAPIBudget`) | `api_budget.policies`, `reset_header`, `remaining_header`, `rate_limit_statuses` |
| `concurrency_level` | `concurrency` |
| `ConditionalStreams` | `stream.when` on each stream it holds |
| `stream_groups` | `stream_groups`, a list of `name` and `streams` |
| `schema_loader.schema` or bundled `schema_loader.file_path` | Inline `stream.schema` |
| `AsyncRetriever` and its status map | `stream.job` with `poll.statuses`; the download's records in `job.download.records_path`. A record selector path with no download extractor is refused |
| `file_uploader` with a complete record URL | `stream.files` with `url_path` and `filename`, and `method: GET` when the requester names `http_method: GET` |
| `file_uploader` whose URL is a template over the record, with `request_parameters` and `request_headers` | `stream.files.request` with `url`, `params` and `headers`. A requester with a body, a file embedded in JSON, or a body-less GET with a path is refused |
| `file_uploader` with a `list_extractor` (each element of a list is one file, with its URL) | `stream.files` with `list_path` and `url_path`. A list takes no `request` |
| `file_uploader` requester `authenticator` | `stream.files.auth`: `inherit` when it is the stream's own authenticator (OAuth included), otherwise an auth of the file. A session, JWT or query-parameter key of the file itself is refused |
