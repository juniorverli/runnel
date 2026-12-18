//! The one registry of the fields each supported manifest component may carry.

/// A component type the registry does not list.
#[derive(Debug)]
pub(crate) struct UnsupportedComponent;

/// The fields a source's `spec` may carry. The graph reads `connection_specification`,
/// `advanced_auth`, `config_normalization_rules` and `documentation_url`; the rest are metadata
/// that older specs wrote and the graph drops: a changelog link, the camel-case URL, the legacy OAuth record and the old protocol flags.
pub(crate) const SPEC_FIELDS: &[&str] = &[
    "connection_specification",
    "documentation_url",
    "documentationUrl",
    "changelog_url",
    "authSpecification",
    "supportsIncremental",
    "supports_normalization",
    "supports_dbt",
    "supported_destination_sync_modes",
    "config_normalization_rules",
    "advanced_auth",
];

/// A key of the source or its spec that describes the connector and runs nothing: none of them
/// is read (`changelog_url` and the legacy `authSpecification` are not even in the schema).
pub(crate) fn inert_metadata(key: &str) -> bool {
    matches!(
        key,
        "version"
            | "description"
            | "documentation_url"
            | "documentationUrl"
            | "changelog_url"
            | "authSpecification"
            | "supportsIncremental"
            | "supports_normalization"
            | "supports_dbt"
            | "supported_destination_sync_modes"
    )
}

/// Numbers, booleans and brace-free text, in arrays and objects at most `depth` deep.
fn plain_literal(value: &serde_json::Value, depth: usize) -> bool {
    use serde_json::Value;
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => true,
        Value::String(text) => text.len() <= 256 && !text.contains(['{', '}']),
        Value::Array(items) => {
            depth > 0 && items.len() <= 8 && items.iter().all(|v| plain_literal(v, depth - 1))
        }
        Value::Object(fields) => {
            depth > 0
                && fields.len() <= 8
                && fields
                    .iter()
                    .all(|(k, v)| !k.contains(['{', '}']) && plain_literal(v, depth - 1))
        }
    }
}

/// The one registry of the fields each supported component type may carry.
/// The manifest audit and the compiler's `fields` check both read it; `None`
/// means an untyped object, which has no field list.
/// A stream definition's `name`, `primary_key`, `path` or `field_path`, a literal `page_size`, pasted into a component
/// that has no such field (authors copy a stream into a paginator or an authenticator). Nothing
/// reads them there, and Runnel does not either: only a plain literal of the shape such a field
/// has is accepted, so it cannot carry a template or a credential.
pub(crate) fn inert_stray_field(key: &str, value: &serde_json::Value) -> bool {
    let text = |v: &serde_json::Value| {
        v.as_str()
            .is_some_and(|t| t.len() <= 256 && !t.contains(['{', '}']))
    };
    match key {
        "name" => text(value),
        // A stream's `path` pasted into an authenticator or an extractor may
        // read the config or the parent record, as it does in the stream it came from; nothing evaluates it here, and a key named like a credential
        // is still refused.
        "path" => {
            text(value)
                || value.as_str().is_some_and(|t| {
                    t.len() <= 256
                        && !t.chars().any(char::is_control)
                        && crate::expression::Template::parse(t)
                            .or_else(|_| crate::expression::Template::parse_record_value(t))
                            .is_ok_and(|template| {
                                // Nothing evaluates a stray `path`: it may read the slice it was
                                // written beside (a provider's `{{ stream_partition.alert_id }}`),
                                // never a secret.
                                !template.reads_clock()
                                    && !template
                                        .config_keys()
                                        .iter()
                                        .any(|key| crate::validation::secret_key(key))
                            })
                })
        }
        // A cursor strategy's stop condition written on the paginator itself (linkrunner):
        // `DefaultPaginator` has no such field, it is dropped (`additionalProperties: true`) and
        // the paginator stops on its own strategy. Nothing evaluates it, so a text that never names the
        // config is accepted.
        "stop_condition" => value.as_str().is_some_and(|t| {
            t.len() <= 512 && !t.chars().any(char::is_control) && !t.contains("config")
        }),
        "primary_key" => {
            text(value)
                || value
                    .as_array()
                    .is_some_and(|items| items.len() <= 8 && items.iter().all(text))
        }
        "field_path" => value
            .as_array()
            .is_some_and(|items| items.len() <= 8 && items.iter().all(text)),
        // A header name pasted into a bearer authenticator (a provider's `header: apikey`) and the
        // request parameters of a requester pasted into an API-key authenticator (lemlist): neither
        // component has the field, `Authorization: Bearer ...` is sent and the rest is dropped.
        "header" => text(value),
        "request_parameters" => value.is_object() && plain_literal(value, 2),
        // A misspelt `request_parameters` (amazon-ads): the extra field is kept and never
        // read, so nothing is sent from it and its templates are never evaluated.
        "request_params" => value.is_object(),
        // A `request_options_provider` written on a requester (apify-dataset): the requester
        // reads none of it, so nothing is sent from it. A plain literal cannot carry a template.
        "request_options_provider" => value.is_object() && plain_literal(value, 3),
        // Stream-level switches that read as defaults when false (ezofficeinventory).
        "ignore_stream_slicer_parameters_on_paginated_requests" | "use_cache" => value.is_boolean(),
        // A JSON Schema keyword written on a schema loader (one provider) and a stream path
        // written on a paginator strategy (one provider): neither component has the field.
        "additionalProperties" => value.is_boolean(),
        "extractorPath" => text(value),
        // A stream's `cursor_field` written beside its `incremental_sync` (sentry).
        "cursor_field" => text(value),
        // A record selector written under an older name (`selector`, apple-search-ads) beside the
        // `retriever` that holds the real one: none of it is read.
        "selector" => value
            .as_object()
            .is_some_and(|fields| fields.len() == 1 && fields.contains_key("extractor")),
        // A page size pasted into a request option (a provider's `page_size_option`): a
        // `RequestOption` is read by its three fields and drops the rest. A plain number cannot carry a
        // template.
        "page_size" => value.as_u64().is_some(),
        // A first page token written in a cursor strategy (discord): `CursorPagination` has no
        // such field, it is dropped (`additionalProperties: true`). A plain literal only.
        "initial_token" => plain_literal(value, 0),
        // A backoff pasted into a response filter (dust, reddit-ads): `HttpResponseFilter` has no
        // backoff, it is never read there. Accepted only as plain literals, so it cannot
        // carry a template or a credential.
        "backoff_strategy" | "backoff_strategies" => plain_literal(value, 4),
        // A paginator's strategy pasted into a record selector (airtable's tables resolver).
        // A selector is built from its own fields and the rest is dropped.
        "pagination_strategy" => value
            .get("type")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|kind| {
                matches!(
                    kind,
                    "CursorPagination" | "PageIncrement" | "OffsetIncrement"
                )
            }),
        _ => false,
    }
}

pub(crate) fn component_fields(
    kind: Option<&str>,
    path: &str,
) -> Result<Option<&'static [&'static str]>, UnsupportedComponent> {
    Ok(match kind {
        Some("DeclarativeSource") => Some(&[
            "version",
            "check",
            "streams",
            // Expanded and emptied by the bounded loader before
            // execution; retained in the manifest schema meanwhile.
            "dynamic_streams",
            "definitions",
            "schemas",
            "spec",
            "metadata",
            "description",
            "api_budget",
            "concurrency_level",
            "max_concurrent_async_job_count",
            "stream_groups",
        ]),
        Some("StreamGroup") => Some(&["streams", "action"]),
        Some("BlockSimultaneousSyncsAction") => Some(&[]),
        Some("ConcurrencyLevel") => {
            Some(&["default_concurrency", "max_concurrency", "$parameters"])
        }
        Some("DeclarativeStream") => Some(&[
            "name",
            "namespace",
            "retriever",
            "schema_loader",
            "incremental_sync",
            "primary_key",
            "transformations",
            "file_uploader",
            "streaming",
        ]),
        // Validated by `files::FileUploader`; `file_extractor` is listed so that it gets its own
        // diagnostic instead of a generic unknown-field one.
        Some("FileUploader") => Some(&[
            "requester",
            "download_target_extractor",
            "list_extractor",
            "inherit_authenticator",
            "file_extractor",
            "filename_extractor",
            "$parameters",
        ]),
        Some("DynamicDeclarativeStream") => Some(&[
            "name",
            "stream_template",
            "components_resolver",
            "use_parent_parameters",
        ]),
        Some("ConditionalStreams") => Some(&["condition", "streams"]),
        Some("HttpComponentsResolver") => Some(&["retriever", "components_mapping"]),
        Some("ConfigComponentsResolver") => Some(&["stream_config", "components_mapping"]),
        Some("ParametrizedComponentsResolver") => {
            Some(&["stream_parameters", "components_mapping"])
        }
        Some("StreamConfig") => Some(&["configs_pointer", "default_values"]),
        Some("StreamParametersDefinition") => Some(&["list_of_parameters_for_stream"]),
        Some("ComponentMappingDefinition") => Some(&[
            "field_path",
            "value",
            "value_type",
            "create_or_update",
            "condition",
        ]),
        Some("DynamicSchemaLoader") => Some(&[
            "retriever",
            "schema_type_identifier",
            "schema_transformations",
            "schema_filter",
        ]),
        Some("SchemaTypeIdentifier") => Some(&[
            "schema_pointer",
            "key_pointer",
            "type_pointer",
            "types_mapping",
        ]),
        Some("SimpleRetriever") => Some(&[
            "requester",
            "record_selector",
            "paginator",
            "partition_router",
            "decoder",
            "pagination_reset",
            "request_window_splitting",
            "page_size_reduction",
            "conditional_get",
            "partition_concurrency",
        ]),
        Some("HttpRequester") => Some(&[
            "url",
            "url_base",
            "path",
            "http_method",
            "request_body",
            "request_body_json",
            "request_body_data",
            "request_parameters",
            "request_headers",
            "authenticator",
            "error_handler",
            "use_cache",
            "connect_timeout_in_seconds",
            "read_timeout_in_seconds",
            "use_tcp_keepalive",
            "total_timeout_in_seconds",
        ]),
        Some("ApiKeyAuthenticator") => Some(&["api_token", "header", "inject_into"]),
        Some("BasicHttpAuthenticator") => Some(&["username", "password"]),
        Some("BearerAuthenticator") => Some(&["api_token"]),
        Some("OAuthAuthenticator") => Some(crate::execution::OAUTH_FIELDS),
        Some("JwtAuthenticator") => Some(crate::execution::JWT_FIELDS),
        Some("SessionTokenAuthenticator") => Some(crate::execution::SESSION_FIELDS),
        Some("LegacySessionTokenAuthenticator") => Some(crate::execution::LEGACY_FIELDS),
        Some("SelectiveAuthenticator") => Some(crate::execution::SELECTIVE_FIELDS),
        Some("ApiKey") => Some(&["inject_into", "api_token"]),
        Some("Bearer") => Some(&[]),
        Some("NoAuth" | "NoPagination") => Some(&[]),
        // The schema's `JsonDecoder` has no field; a copied `encoding` (amazon-ads) is dropped.
        Some("JsonDecoder") => Some(&["encoding"]),
        Some("RecordSelector") => Some(&[
            "extractor",
            "record_filter",
            "transform_before_filtering",
            "schema_normalization",
        ]),
        Some("RecordFilter") => Some(&["condition", "$parameters"]),
        Some("DpathExtractor") => Some(&["field_path", "record_expander"]),
        // Runnel's `runnel.ext.*` extension nodes; `inspect_components` refuses any other class.
        Some("CustomRecordExtractor") => Some(&["class_name", "field_path", "inject_key_as_field"]),
        // The token pool, the SigV4 signer and the HMAC signer are the `CustomAuthenticator`s a
        // manifest carries; `inspect_components` refuses any other class, and each class's own
        // check refuses the fields it does not take.
        Some("CustomAuthenticator") => Some(&[
            "class_name",
            "credentials",
            "header",
            "prefix",
            "default_rest_seconds",
            "access_key_id",
            "secret_access_key",
            "session_token",
            "region",
            "service",
            "content_type",
            "secret",
            "algorithm",
            "encoding",
            "signature_header",
            "timestamp_header",
            "string_to_sign",
        ]),
        Some("RecordExpander") => Some(&[
            "expand_records_from_field",
            "remain_original_record",
            "merge_parent",
            "on_no_records",
            "parent_fields",
        ]),
        Some("ParentFieldPath") => Some(&["parent_path", "record_path", "$parameters"]),
        Some("InlineSchemaLoader") => Some(&["schema"]),
        Some("DefaultPaginator") => Some(&[
            "pagination_strategy",
            "page_token_option",
            "page_size_option",
        ]),
        Some("PageIncrement") => Some(&[
            "page_size",
            "start_from_page",
            "inject_on_first_request",
            "stop_condition",
        ]),
        Some("OffsetIncrement") => {
            Some(&["page_size", "inject_on_first_request", "stop_condition"])
        }
        Some("CursorPagination") => {
            Some(&["cursor_value", "stop_condition", "page_size", "$parameters"])
        }
        // `RequestPath` has no fields and ignores any it is given: short-io writes the
        // `inject_into` and `field_name` of a `RequestOption` on one. The next link is the whole
        // request path, so nothing reads them here either.
        Some("RequestPath") => Some(&["inject_into", "field_name"]),
        Some("RequestOption") => Some(&["field_name", "field_path", "inject_into"]),
        Some("RequestBodyJsonObject") => Some(&["value"]),
        Some("CheckStream") => Some(&[
            "stream_names",
            "dynamic_streams_check_configs",
            "config_overrides",
        ]),
        Some("CheckDynamicStream") => {
            Some(&["stream_count", "use_check_availability", "config_overrides"])
        }
        Some("DynamicStreamCheckConfig") => Some(&["dynamic_stream_name", "stream_count"]),
        Some("ListPartitionRouter") => Some(&["values", "cursor_field", "request_option"]),
        Some("SubstreamPartitionRouter") => Some(&["parent_stream_configs"]),
        Some("ParentStreamConfig") => Some(&[
            "stream",
            "parent_key",
            "partition_field",
            "request_option",
            "incremental_dependency",
            "extra_fields",
        ]),
        Some("DatetimeBasedCursor") => Some(&[
            "cursor_field",
            "incremental_cursor",
            "path",
            "name",
            "datetime_format",
            "cursor_datetime_formats",
            "start_datetime",
            "end_datetime",
            "step",
            "cursor_granularity",
            "lookback_window",
            "beyond",
            "start_time_option",
            "end_time_option",
            "is_client_side_incremental",
            "is_data_feed",
            "global_substream_cursor",
            "is_compare_strictly",
            "partition_field_start",
            "partition_field_end",
        ]),
        Some("MinMaxDatetime") => Some(&[
            "datetime",
            "datetime_format",
            "min_datetime",
            "max_datetime",
            "min_datetime_format",
            "max_datetime_format",
        ]),
        Some("DefaultErrorHandler") => Some(&[
            "response_filters",
            "backoff_strategies",
            "max_retries",
            "max_total_wait_seconds",
        ]),
        Some("CompositeErrorHandler") => Some(&["error_handlers"]),
        Some("HttpResponseFilter") => Some(&[
            "action",
            "http_codes",
            "error_message",
            "failure_type",
            "predicate",
            "error_message_contains",
        ]),
        Some("ConstantBackoffStrategy") => {
            Some(&["backoff_time_in_seconds", "jitter_range_in_seconds"])
        }
        // The shared backoff and budget checkers name what these
        // components may not use; the audit accepts every schema field.
        Some("ExponentialBackoffStrategy") => Some(&["factor", "jitter_range_in_seconds"]),
        Some("WaitTimeFromHeader") => Some(&["header", "regex", "max_waiting_time_in_seconds"]),
        Some("WaitTimeFromResponse") => Some(&[
            "wait_time_in_seconds",
            "max_waiting_time_in_seconds",
            "$parameters",
        ]),
        Some("WaitUntilTimeFromHeader") => {
            Some(&["header", "min_wait", "regex", "max_waiting_time_in_seconds"])
        }
        Some("HTTPAPIBudget") => Some(&[
            "policies",
            "ratelimit_reset_header",
            "ratelimit_remaining_header",
            "status_codes_for_ratelimit_hit",
        ]),
        Some("FixedWindowCallRatePolicy") => Some(&["period", "call_limit", "matchers"]),
        Some("MovingWindowCallRatePolicy") => Some(&["rates", "matchers"]),
        Some("UnlimitedCallRatePolicy") => Some(&["matchers"]),
        Some("HttpRequestRegexMatcher") => Some(&[
            "method",
            "url_base",
            "url_path_pattern",
            "params",
            "headers",
            "weight",
        ]),
        Some("QueryProperties") => Some(&[
            "property_list",
            "always_include_properties",
            "property_chunking",
            "property_selector",
        ]),
        Some("PropertiesFromEndpoint") => Some(&["property_field_path", "retriever"]),
        Some("PropertyChunking") => Some(&[
            "property_limit_type",
            "property_limit",
            "record_merge_strategy",
        ]),
        Some("GroupByKeyMergeStrategy") => Some(&["key"]),
        // Decoders, extractors, and the async job family: the compiler
        // accepts exactly these fields (`execution/decode.rs`,
        // `compile_properties.rs`, `compile_async.rs`).
        Some("JsonlDecoder" | "XmlDecoder" | "IterableDecoder") => Some(&[]),
        Some("JsonItemsDecoder") => Some(&["items_path"]),
        // Runnel's own: a response body that is one protobuf message. `descriptor_file` is the
        // path the manifest names; the loader replaces it with `descriptor`, the bytes in base64.
        Some("ProtobufDecoder") => Some(&["descriptor_file", "descriptor", "message", "carry"]),
        Some("CsvDecoder") => Some(&["encoding", "delimiter", "set_values_to_none"]),
        Some("GzipDecoder" | "ZipfileDecoder") => Some(&["decoder"]),
        Some("CombinedExtractor") => Some(&["extractors", "mode", "skip_empty_records"]),
        Some("ResponseToFileExtractor") => Some(&["preserve_na_values"]),
        Some("AsyncJobStatusMap") => {
            Some(&["running", "completed", "failed", "timeout", "skipped"])
        }
        Some("AsyncRetriever") => Some(&[
            "record_selector",
            "status_mapping",
            "status_extractor",
            "download_target_extractor",
            "download_extractor",
            "creation_requester",
            "polling_requester",
            "polling_job_timeout",
            "failed_retry_wait_time_in_seconds",
            "download_target_requester",
            "download_requester",
            "download_paginator",
            "abort_requester",
            "delete_requester",
            "partition_router",
            "decoder",
            "download_decoder",
        ]),
        Some("GroupingPartitionRouter") => {
            Some(&["group_size", "underlying_partition_router", "deduplicate"])
        }
        Some("IncrementingCountCursor") => Some(&[
            "cursor_field",
            "allow_catalog_defined_cursor_field",
            "start_value",
            "start_value_option",
            "start_offset",
        ]),
        Some("SyncTokenCursor") => Some(&[
            "token_path",
            "token_option",
            "completion_condition",
            "initial_token",
            "cursor_field",
            "$parameters",
        ]),
        Some("PageSizeReduction") => Some(&[
            "reduction_factor",
            "minimum_page_size",
            "max_attempts",
            "backoff_seconds",
            "retries_at_minimum_page_size",
            "failure_message",
            "reset_policy",
        ]),
        Some("PaginationReset") => Some(&["action", "limits"]),
        Some("PaginationResetLimits") => Some(&["number_of_records"]),
        Some("RequestWindowSplitting") => Some(&["failure_message", "min_split_window"]),
        Some("RequestBodyPlainText" | "RequestBodyUrlEncodedForm" | "RequestBodyGraphQL") => {
            Some(&["value"])
        }
        Some("StateDelegatingStream") => Some(&[
            "name",
            "full_refresh_stream",
            "incremental_stream",
            "api_retention_period",
        ]),
        Some("TypesMap") => Some(&["current_type", "target_type", "condition"]),
        Some("KeysToLower" | "KeysToSnakeCase") => Some(&[]),
        Some("KeysReplace") => Some(&["old", "new"]),
        Some("RemoveFields") => Some(&["field_pointers"]),
        Some("AddFields") => Some(&["fields", "condition"]),
        Some("FlattenFields") => Some(&["flatten_lists"]),
        Some("DpathFlattenFields") => Some(&[
            "field_path",
            "delete_origin_value",
            "replace_record",
            "key_transformation",
        ]),
        Some("KeyTransformation") => Some(&["prefix", "suffix"]),
        Some("Spec") if path == "/spec" => Some(SPEC_FIELDS),
        Some("JsonSchemaPropertySelector") => Some(&["transformations"]),
        Some("ConfigNormalizationRules") => {
            Some(&["config_migrations", "transformations", "validations"])
        }
        Some("ConfigMigration") => Some(&["description", "transformations"]),
        Some("ConfigAddFields") => Some(&["fields", "condition"]),
        Some("ConfigRemoveFields") => Some(&["field_pointers", "condition"]),
        Some("ConfigRemapField") => Some(&["map", "field_path"]),
        Some("AddedFieldDefinition") => Some(&["path", "value", "value_type"]),
        Some("DpathValidator") => Some(&["field_path", "validation_strategy"]),
        Some("ValidateAdheresToSchema") => Some(&["base_schema"]),
        // A JSON Schema property fragment kept among the definitions for a schema to `$ref`
        // (reddit-ads' `date: {type: string, format: date}`): data, not a component. Its
        // children are still audited, so a template in one is refused as anywhere else.
        Some("string" | "integer" | "number" | "boolean" | "array" | "null")
            if path.starts_with("/definitions/") =>
        {
            None
        }
        Some(_) => return Err(UnsupportedComponent),
        None => None,
    })
}

#[cfg(test)]
#[path = "../../tests/unit/manifest/registry/tests.rs"]
mod tests;
