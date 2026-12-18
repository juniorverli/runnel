//! One-time acceptance of the cursor identity that 0.1.5 and earlier wrote.
//!
//! Removed in the release after 0.1.6.
//!
//! Before 0.1.6 a stream's `cursor_definition_sha256` was the digest of its incremental
//! declaration in the internal component graph, so it depended on the names of that graph. 0.1.6
//! renamed them and builds the digest from the meaning of the stored cursor instead (see
//! `execution::cursor_meaning`). A checkpoint written by 0.1.5 or earlier carries the old digest
//! and no meaning document. This module computes the old digest of the current definition, by
//! writing the declaration back in the names it had; when it equals the stored one the state is
//! accepted, the run says so once (`runnel_state_identity_migrated`), and the run's normal commit
//! writes the identity in the new form. Every pipeline must run once on 0.1.6 to be rewritten:
//! the release after it no longer accepts the old form.
//!
//! The names in the two tables below are the only place the old names are kept.
use crate::validation::{StreamDescriptor, declared_stream};
use serde_json::{Map, Value};

const TAGS: &[(&str, &str)] = &[
    ("ApiKeyAuth", "ApiKeyAuthenticator"),
    ("BasicAuth", "BasicHttpAuthenticator"),
    ("BearerAuth", "BearerAuthenticator"),
    ("BlockParallelRuns", "BlockSimultaneousSyncsAction"),
    ("CombinedRecords", "CombinedExtractor"),
    ("ComponentMapping", "ComponentMappingDefinition"),
    ("ConfigComponents", "ConfigComponentsResolver"),
    ("ConfigFieldAdd", "ConfigAddFields"),
    ("ConfigFieldRemove", "ConfigRemoveFields"),
    ("ConfigStreams", "StreamConfig"),
    ("ConstantBackoff", "ConstantBackoffStrategy"),
    ("CountCursor", "IncrementingCountCursor"),
    ("CsvDecode", "CsvDecoder"),
    ("CursorPaging", "CursorPagination"),
    ("CustomAuth", "CustomAuthenticator"),
    ("CustomBackoff", "CustomBackoffStrategy"),
    ("CustomDecode", "CustomDecoder"),
    ("CustomErrorRules", "CustomErrorHandler"),
    ("CustomPaging", "CustomPaginationStrategy"),
    ("CustomPartitions", "CustomPartitionRouter"),
    ("CustomRecords", "CustomRecordExtractor"),
    ("CustomSchema", "CustomSchemaLoader"),
    ("CustomValidation", "CustomValidationStrategy"),
    ("DatetimeCursor", "DatetimeBasedCursor"),
    ("DatetimeLimits", "MinMaxDatetime"),
    ("DetectedPaging", "DetectedPaginator"),
    ("DynamicCheckSpec", "DynamicStreamCheckConfig"),
    ("DynamicManifestStream", "DynamicDeclarativeStream"),
    ("DynamicSchema", "DynamicSchemaLoader"),
    ("DynamicStreamCheck", "CheckDynamicStream"),
    ("ErrorRuleChain", "CompositeErrorHandler"),
    ("ErrorRules", "DefaultErrorHandler"),
    ("ExponentialBackoff", "ExponentialBackoffStrategy"),
    ("FieldAdd", "AddFields"),
    ("FieldFlatten", "FlattenFields"),
    ("FieldRemove", "RemoveFields"),
    ("FieldSpec", "AddedFieldDefinition"),
    ("FileRecords", "ResponseToFileExtractor"),
    ("FileSchema", "JsonFileSchemaLoader"),
    ("FixedWindowRate", "FixedWindowCallRatePolicy"),
    ("FormBody", "RequestBodyUrlEncodedForm"),
    ("GraphqlBody", "RequestBodyGraphQL"),
    ("GroupMerge", "GroupByKeyMergeStrategy"),
    ("GroupedPartitions", "GroupingPartitionRouter"),
    ("GzipDecode", "GzipDecoder"),
    ("HttpComponents", "HttpComponentsResolver"),
    ("InlineSchema", "InlineSchemaLoader"),
    ("IterableDecode", "IterableDecoder"),
    ("JobReader", "AsyncRetriever"),
    ("JobReaderPlan", "AsyncRetrieverPlan"),
    ("JobStatusMap", "AsyncJobStatusMap"),
    ("JsonBody", "RequestBodyJsonObject"),
    ("JsonDecode", "JsonDecoder"),
    ("JsonItemsDecode", "JsonItemsDecoder"),
    ("JsonlDecode", "JsonlDecoder"),
    ("JwtAuth", "JwtAuthenticator"),
    ("KeyTransform", "KeyTransformation"),
    ("LegacySessionTokenAuth", "LegacySessionTokenAuthenticator"),
    ("ListPartitions", "ListPartitionRouter"),
    ("LowerKeys", "KeysToLower"),
    ("ManifestSource", "DeclarativeSource"),
    ("ManifestStream", "DeclarativeStream"),
    ("MovingWindowRate", "MovingWindowCallRatePolicy"),
    ("NoPaging", "NoPagination"),
    ("NotAnAuth", "NotAnAuthenticator"),
    ("OAuth2Auth", "OAuthAuthenticator"),
    ("ObjectPathExtractor", "ObjectDpathExtractor"),
    ("OffsetPaging", "OffsetIncrement"),
    ("PageNumberPaging", "PageIncrement"),
    ("PageReader", "SimpleRetriever"),
    ("Paginator", "DefaultPaginator"),
    ("PagingReset", "PaginationReset"),
    ("PagingResetLimits", "PaginationResetLimits"),
    ("ParamComponents", "ParametrizedComponentsResolver"),
    ("ParentLink", "ParentStreamConfig"),
    ("ParentPartitions", "SubstreamPartitionRouter"),
    ("PathExtractor", "DpathExtractor"),
    ("PathFieldFlatten", "DpathFlattenFields"),
    ("PathValidator", "DpathValidator"),
    ("ProductPartitions", "CartesianProductStreamSlicer"),
    (
        "RateLimitedMultipleTokenAuth",
        "RateLimitedMultipleTokenAuthenticator",
    ),
    ("RecordSelect", "RecordSelector"),
    ("ReplaceKeys", "KeysReplace"),
    ("Request", "HttpRequester"),
    ("RequestBudget", "HTTPAPIBudget"),
    ("ResponseRule", "HttpResponseFilter"),
    ("SelectiveAuth", "SelectiveAuthenticator"),
    ("SessionTokenAuth", "SessionTokenAuthenticator"),
    (
        "SessionTokenRequestApiKeyAuth",
        "SessionTokenRequestApiKeyAuthenticator",
    ),
    ("SnakeKeys", "KeysToSnakeCase"),
    ("StateSwitchStream", "StateDelegatingStream"),
    ("StreamCheck", "CheckStream"),
    ("StreamParams", "StreamParametersDefinition"),
    ("TextBody", "RequestBodyPlainText"),
    ("TokenCursor", "SyncTokenCursor"),
    ("UnionPartitions", "UnionPartitionRouter"),
    ("UnlimitedRate", "UnlimitedCallRatePolicy"),
    ("WaitFromHeader", "WaitTimeFromHeader"),
    ("WaitFromResponse", "WaitTimeFromResponse"),
    ("WaitUntilFromHeader", "WaitUntilTimeFromHeader"),
    ("WarehouseTokenAuth", "WarehouseTokenAuthenticator"),
    ("WindowSplit", "RequestWindowSplitting"),
    ("XmlDecode", "XmlDecoder"),
    ("ZipfileDecode", "ZipfileDecoder"),
];

const KEYS: &[(&str, &str)] = &[
    ("$params", "$parameters"),
    ("abort_reader", "abort_retriever"),
    ("abort_request", "abort_requester"),
    ("auth_selection_path", "authenticator_selection_path"),
    ("backoffs", "backoff_strategies"),
    ("component_map", "components_mapping"),
    ("components_from", "components_resolver"),
    ("config_streams", "stream_config"),
    ("creation_reader", "creation_retriever"),
    ("creation_request", "creation_requester"),
    ("cursor_sync", "incremental_sync"),
    ("delete_reader", "delete_retriever"),
    ("delete_request", "delete_requester"),
    ("depot_reader", "depot_retriever"),
    ("depot_request", "depot_requester"),
    ("download_reader", "download_retriever"),
    ("download_request", "download_requester"),
    ("download_target_reader", "download_target_retriever"),
    ("download_target_request", "download_target_requester"),
    ("error_rule_chain", "error_handlers"),
    ("error_rules", "error_handler"),
    ("inherit_auth", "inherit_authenticator"),
    ("login_reader", "login_retriever"),
    ("login_request", "login_requester"),
    ("paging_mode", "pagination_strategy"),
    ("paging_reset", "pagination_reset"),
    ("paging_rule", "paginator"),
    ("paging_size", "page_size_option"),
    ("paging_token", "page_token_option"),
    ("parent_links", "parent_stream_configs"),
    ("partition_by", "partition_router"),
    ("polling_reader", "polling_retriever"),
    ("polling_request", "polling_requester"),
    ("reader", "retriever"),
    ("record_select", "record_selector"),
    ("request", "requester"),
    ("request_auth", "authenticator"),
    ("response_rules", "response_filters"),
    ("schema_source", "schema_loader"),
    ("stream_params", "stream_parameters"),
    ("stream_pattern", "stream_template"),
    ("token_rotation", "refresh_token_updater"),
    ("window_split", "request_window_splitting"),
];

/// The declaration with the names it had before 0.1.6: the `type` values and the keys, each mapped
/// back; every other value is kept.
fn old_names(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, item)| {
                    let old_key = KEYS
                        .iter()
                        .find(|(new, _)| new == key)
                        .map_or(key.as_str(), |(_, old)| *old);
                    let item = match (key.as_str(), item) {
                        ("type", Value::String(tag)) => Value::String(
                            TAGS.iter()
                                .find(|(new, _)| new == tag)
                                .map_or(tag.as_str(), |(_, old)| *old)
                                .to_owned(),
                        ),
                        _ => old_names(item),
                    };
                    (old_key.to_owned(), item)
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(old_names).collect()),
        other => other.clone(),
    }
}

/// The `cursor_definition_sha256` 0.1.5 and earlier computed for the stream, of the current
/// definition, or `None` when it cannot be computed. A stored identity equal to it is the same
/// cursor, written in the old form.
pub(crate) fn accepted_digest(
    source: &Value,
    descriptor: &StreamDescriptor,
    pipeline: &Value,
) -> Option<String> {
    let declaration = declared_stream(source, descriptor)?;
    let mut cursors = Map::new();
    if let Some(cursor) = declaration.get("cursor_sync") {
        cursors.insert(
            format!(
                "{}:{}",
                descriptor.namespace.as_deref().unwrap_or(""),
                descriptor.name
            ),
            old_names(cursor),
        );
    }
    let digest = crate::document::semantic_sha256(&Value::Object(cursors)).ok()?;
    crate::validation::bind_source_identity(pipeline, digest).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_declaration_is_written_back_in_the_old_names() {
        let current = json!({
            "type": "DatetimeCursor",
            "cursor_field": "updated_at",
            "start_datetime": {"type": "DatetimeLimits", "datetime": "{{ config.start }}"},
            "$params": {"name": "items"},
        });
        let old = old_names(&current);
        assert_eq!(old["type"], "DatetimeBasedCursor");
        assert_eq!(old["start_datetime"]["type"], "MinMaxDatetime");
        assert_eq!(old["$parameters"], json!({"name": "items"}));
        assert!(old.get("$params").is_none());
        // Values that are not a `type` stay as they are, even when they look like a name.
        let literal = json!({"cursor_field": "DatetimeCursor", "type": "DatetimeCursor"});
        assert_eq!(old_names(&literal)["cursor_field"], "DatetimeCursor");
    }

    #[test]
    fn every_name_of_a_table_maps_to_one_old_name() {
        for table in [TAGS, KEYS] {
            let mut seen = std::collections::BTreeSet::new();
            for (new, old) in table {
                assert_ne!(new, old);
                assert!(seen.insert(*new), "{new} is listed twice");
            }
        }
    }
}
