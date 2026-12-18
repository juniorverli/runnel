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
                    // A JSON Schema is the author's data, not part of the graph.
                    let is_schema = matches!(
                        (map.get("type").and_then(Value::as_str), key.as_str()),
                        (Some("InlineSchema"), "schema")
                            | (Some("ValidateAdheresToSchema"), "base_schema")
                    );
                    let item = match (key.as_str(), item) {
                        _ if is_schema => item.clone(),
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

/// A composition fragment with its transformations named as they were: only their `type` differs,
/// and the schema and the templates in it are the author's.
fn old_fragment(fragment: &Value) -> Value {
    let mut fragment = fragment.clone();
    if let Some(Value::Array(transforms)) = fragment.get_mut("transformations") {
        for transform in transforms {
            if let Some(Value::String(tag)) = transform.get_mut("type")
                && let Some((_, old)) = TAGS.iter().find(|(new, _)| *new == tag.as_str())
            {
                *tag = (*old).to_owned();
            }
        }
    }
    fragment
}

/// What the partition-scoped composition of a stream hashed in 0.1.5 and earlier.
pub(crate) struct ScopeInputs<'a> {
    /// The stream's whole resolved definition (`source_identity::stream_resolved_definition`).
    pub stream_definition: &'a Value,
    pub config: Option<&'a Value>,
    pub secrets: Option<&'a Value>,
    pub name: Option<&'a Value>,
    pub namespace: Option<&'a Value>,
    /// The composition fragment: the transformations, the record filter and the normalization.
    pub fragment: &'a Value,
}

fn composition_document(policy: &str, context: &Value) -> Option<Value> {
    let text = crate::mapping::lossless_json(context).ok()?;
    Some(serde_json::json!({
        "policy": policy,
        "declarations_sha256": crate::digest::sha256_hex(text.as_bytes()),
    }))
}

/// The composition documents of the partition-scoped output identity as 0.1.5 and earlier wrote
/// them, newest first: the whole definition and the config it used (`partition-scope-composition-v3`),
/// then the same with every config key counted, as the release before it wrote. A view committed
/// under one of them continues once under the current identity.
pub(crate) fn scope_compositions(inputs: &ScopeInputs<'_>) -> Vec<Value> {
    use crate::source_identity::{filter_object_keys, stream_referenced_config_keys};
    let scoped_keys = stream_referenced_config_keys(inputs.stream_definition, false);
    let all_keys = stream_referenced_config_keys(inputs.stream_definition, true);
    let scoped_secrets = filter_object_keys(inputs.secrets, &all_keys);
    let context = |keys: &std::collections::BTreeSet<String>| {
        composition_document(
            "partition-scope-composition-v3",
            &serde_json::json!({
                "stream": old_names(inputs.stream_definition),
                "config": filter_object_keys(inputs.config, keys),
                "secrets": scoped_secrets,
                "descriptor": inputs.name,
                "namespace": inputs.namespace,
                "composition": old_fragment(inputs.fragment),
            }),
        )
    };
    let mut found = Vec::new();
    for keys in [&scoped_keys, &all_keys] {
        if let Some(document) = context(keys)
            && !found.contains(&document)
        {
            found.push(document);
        }
    }
    found
}

/// The composition document of a partitioned stream's record composition (no scope) as 0.1.5 and
/// earlier wrote it, when it differs from `current`: its fragment named the transformations by the
/// former names.
pub(crate) fn record_composition(fragment: &Value, current: &Value) -> Option<Value> {
    let text = crate::mapping::lossless_json(&old_fragment(fragment)).ok()?;
    let document = serde_json::json!({
        "policy": "partition-record-composition-v1",
        "declarations_sha256": crate::digest::sha256_hex(text.as_bytes()),
    });
    (&document != current).then_some(document)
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

/// The key a repair entry written by 0.1.5 or earlier carries: the digest of the canonical JSON of
/// the range, the deduplication and the two identities, the cursor identity in full (version,
/// manifest digest and cursor digest). `None` for an entry written in the new form, which holds
/// the meaning document, or when the key cannot be written.
pub(crate) fn repair_key(pipeline_id: &str, entry: &crate::commit::RepairEntry) -> Option<String> {
    #[derive(serde::Serialize)]
    struct OldCursorIdentity<'a> {
        manifest_version: &'a str,
        manifest_sha256: &'a str,
        cursor_definition_sha256: &'a str,
    }
    #[derive(serde::Serialize)]
    struct OldKey<'a> {
        pipeline_id: &'a str,
        stream: &'a str,
        from: chrono::DateTime<chrono::Utc>,
        to: chrono::DateTime<chrono::Utc>,
        dedup: crate::commit::RepairDedup,
        cursor_identity: OldCursorIdentity<'a>,
        output_identity: &'a crate::mapping::OutputIdentity,
    }
    let identity = &entry.cursor_identity;
    if identity.cursor_meaning.is_some() {
        return None;
    }
    crate::digest::canonical_sha256_hex(&OldKey {
        pipeline_id,
        stream: &entry.stream,
        from: entry.from,
        to: entry.to,
        dedup: entry.dedup,
        cursor_identity: OldCursorIdentity {
            manifest_version: &identity.manifest_version,
            manifest_sha256: &identity.manifest_sha256,
            cursor_definition_sha256: &identity.cursor_definition_sha256,
        },
        output_identity: &entry.output_identity,
    })
    .ok()
}

/// The repair entry of 0.1.5's form that is this repair: same stream, range and deduplication, the
/// stored key is the one 0.1.5 computed from the entry's own fields, and the entry's cursor and
/// output identity are the current ones (the cursor through the accepted old digest). The caller
/// rewrites the entry's key and cursor identity at the claim.
pub(crate) fn repair_entry<'a>(
    pipeline_id: &str,
    repairs: &'a crate::commit::Repairs,
    wanted: &crate::commit::RepairKey<'_>,
) -> Option<&'a crate::commit::RepairEntry> {
    repairs.entries.values().find(|entry| {
        entry.stream == wanted.stream
            && entry.from == wanted.from
            && entry.to == wanted.to
            && entry.dedup == wanted.dedup
            && entry.output_identity == *wanted.output_identity
            && entry.cursor_identity.same_cursor(wanted.cursor_identity)
            && repair_key(pipeline_id, entry).is_some_and(|key| key == entry.key)
    })
}
