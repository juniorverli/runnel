//! Build a candidate child declaration for a sealed parent-inventory batch.
//!
//! This is deliberately only a declaration builder, not an inventory reader or
//! a publication protocol. The caller must first obtain the *complete* parent
//! inventory from the exact inline parent declaration under the original
//! configuration, reject duplicates across the entire inventory, and seal it.
//! Selecting another stream with the same name is not proof of equivalence.
//! Before any effects the candidate must be loaded by Runnel and `verify` must
//! succeed. In particular this rejects a changed date-composition identity.
//! A durable clock, partition progress, fencing, and atomic publication are
//! separate requirements; this module does not implement them.
// The builder has no loader test left (no loader reads the format it builds); its items are
// used by its own unit tests only.
#![allow(dead_code)]
#![cfg_attr(not(feature = "airbyte-import"), allow(unused_imports))]

use std::collections::BTreeSet;

use runnel_core::{
    CommitGranularity, ValidatedConfiguration, commit::SourceSyncMode, execution::WriteMode,
};
use serde_json::{Map, Value, json};

// Match the bounded ledger batch and the list literal limit of Runnel's template grammar.
const MAX_BATCH: usize = 256;
const MAX_EXPRESSION_BYTES: usize = 8 * 1024;
const MAX_BATCH_BYTES: usize = 2 * 1024 * 1024;
const MAX_KEY_BYTES: usize = 4096;
const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;
const MAX_SOURCE_BYTES: usize = 16 * 1024 * 1024;

/// Diagnostics deliberately omit source values, including inventory IDs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum BatchSourceError {
    UnsupportedSource,
    UnsupportedSelection,
    UnsupportedDestination,
    UnsupportedRouter,
    UnsupportedParent,
    InvalidIdentifier,
    DuplicateIdentifier,
    BatchTooLarge,
    ContractChanged,
}

/// An untrusted candidate. Loading and comparing it are mandatory before use.
pub(super) struct BatchSource {
    source: Vec<u8>,
    parent_key: String,
    parent: Value,
    original_source_sha256: String,
    original_source_semantic_sha256: String,
    original_connection_sha256: String,
    original_destination_sha256: String,
}

impl BatchSource {
    /// `source_tokens` are the original JSON scalar tokens from the sealed
    /// inventory, not tokens reconstructed from already-decoded `Value`s.
    pub(super) fn prepare(
        original: &ValidatedConfiguration,
        source_tokens: &[&str],
    ) -> Result<Self, BatchSourceError> {
        use BatchSourceError::*;
        if original.source_type != runnel_core::sources::SourceType::API.as_str()
            || original.report.dynamic_source_origin
            || original.report.applied_overlay.is_some()
            || original.commit_granularity != CommitGranularity::Run
        {
            return Err(UnsupportedSource);
        }
        let selected = original.plan.selected_stream_descriptors();
        let [selected] = selected.as_slice() else {
            return Err(UnsupportedSelection);
        };
        if selected.source_mode != SourceSyncMode::FullRefresh || selected.cursor_field.is_some() {
            return Err(UnsupportedSelection);
        }
        let destination = original.plan.destination().ok_or(UnsupportedDestination)?;
        if destination.write_mode_of(selected.source_index) != WriteMode::Append
            || original.plan.mapper_of(selected.source_index).is_none()
        {
            return Err(UnsupportedDestination);
        }
        let descriptor: (Option<String>, String) =
            serde_json::from_str(&selected.stream_key).map_err(|_| UnsupportedSelection)?;
        let source = parse_source(&original.source_bytes)?;
        let (source, parent_key, parent) = build_candidate(&source, &descriptor, source_tokens)?;
        let bytes = serde_json::to_vec(&source).map_err(|_| UnsupportedSource)?;
        if bytes.len() > MAX_SOURCE_BYTES
            || runnel_core::parse_strict_json(&bytes).map_err(|_| UnsupportedSource)? != source
        {
            return Err(UnsupportedSource);
        }
        Ok(Self {
            source: bytes,
            parent_key,
            parent,
            original_source_sha256: original.report.source_sha256.clone(),
            original_source_semantic_sha256: original.report.source_semantic_sha256.clone(),
            original_connection_sha256: original.report.connection_sha256.clone(),
            original_destination_sha256: original.report.destination_sha256.clone(),
        })
    }

    /// Bytes to give the ordinary offline loader. They may contain source
    /// configuration, so callers must not log them.
    pub(super) fn source(&self) -> &[u8] {
        &self.source
    }

    pub(super) fn parent_key(&self) -> &str {
        &self.parent_key
    }

    /// The actual inline parent declaration, before normal manifest expansion.
    /// It is evidence for the inventory reader, not evidence the reader used it.
    pub(super) fn parent(&self) -> &Value {
        &self.parent
    }

    /// Compare *loaded* configurations, including the selected stream's
    /// resolved schema and effective output identity. This check must precede
    /// any child request or destination write for every generated batch.
    pub(super) fn verify(
        &self,
        original: &ValidatedConfiguration,
        generated: &ValidatedConfiguration,
    ) -> Result<(), BatchSourceError> {
        use BatchSourceError::ContractChanged;
        if original.report.source_sha256 != self.original_source_sha256
            || original.report.source_semantic_sha256 != self.original_source_semantic_sha256
            || original.report.connection_sha256 != self.original_connection_sha256
            || original.report.destination_sha256 != self.original_destination_sha256
            || generated.source_bytes != self.source
            || original.connection_bytes != generated.connection_bytes
            || original.destination_bytes != generated.destination_bytes
            || original.connection_id != generated.connection_id
            || original.destination_type != generated.destination_type
            || original.source_type != generated.source_type
            || generated.report.dynamic_source_origin
            || generated.report.applied_overlay.is_some()
            || original.commit_granularity != generated.commit_granularity
        {
            return Err(ContractChanged);
        }
        let before = original.plan.selected_stream_descriptors();
        let after = generated.plan.selected_stream_descriptors();
        let ([before], [after]) = (before.as_slice(), after.as_slice()) else {
            return Err(ContractChanged);
        };
        if before.stream_key != after.stream_key
            || before.source_mode != after.source_mode
            || before.primary_key_paths != after.primary_key_paths
            || before.cursor_field != after.cursor_field
            || original
                .plan
                .output_identity_of(before.source_index)
                .is_none()
            || original.plan.output_identity_of(before.source_index)
                != generated.plan.output_identity_of(after.source_index)
        {
            return Err(ContractChanged);
        }
        let old_streams = original.plan.discover_streams();
        let new_streams = generated.plan.discover_streams();
        let old = old_streams
            .get(before.source_index)
            .ok_or(ContractChanged)?;
        let new = new_streams.get(after.source_index).ok_or(ContractChanged)?;
        if old.schema_is_dynamic || new.schema_is_dynamic || old.json_schema != new.json_schema {
            return Err(ContractChanged);
        }
        Ok(())
    }
}

fn parse_source(bytes: &[u8]) -> Result<Value, BatchSourceError> {
    if bytes.len() > MAX_SOURCE_BYTES {
        return Err(BatchSourceError::UnsupportedSource);
    }
    if let Ok(value) = runnel_core::parse_strict_json(bytes) {
        return Ok(value);
    }
    let mut options = serde_saphyr::Options::default();
    options.duplicate_keys = serde_saphyr::DuplicateKeyPolicy::Error;
    options.merge_keys = serde_saphyr::MergeKeyPolicy::Error;
    options.budget = serde_saphyr::budget! {
        max_events: 200_000, max_aliases: 10_000, max_anchors: 10_000,
        max_recorded_anchor_events: 200_000, max_recorded_anchor_bytes: 16 * 1024 * 1024,
    };
    options.alias_limits = serde_saphyr::alias_limits! {
        max_total_replayed_events: 100_000, max_replay_stack_depth: 32,
        max_alias_expansions_per_anchor: 1_000,
    };
    serde_saphyr::from_slice_with_options(bytes, options)
        .map_err(|_| BatchSourceError::UnsupportedSource)
}

/// Follow only pure local references. Overrides, parameters and ambiguous
/// references are left to the full manifest loader and refused here.
fn resolve_pure<'a>(source: &'a Value, mut value: &'a Value) -> Option<&'a Value> {
    let mut seen = BTreeSet::new();
    for _ in 0..32 {
        let object = value.as_object()?;
        let Some(reference) = object.get("$ref") else {
            return Some(value);
        };
        if object.len() != 1 {
            return None;
        }
        let reference = reference.as_str()?.strip_prefix('#')?;
        if !reference.starts_with('/') || !seen.insert(reference) {
            return None;
        }
        value = source.pointer(reference)?;
    }
    None
}

fn has_parameters(value: &Value) -> bool {
    value
        .get("$parameters")
        .is_some_and(|v| !v.as_object().is_some_and(Map::is_empty))
}

fn name(value: &Value, key: &str) -> Result<String, BatchSourceError> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|name| {
            !name.is_empty()
                && !name.contains(['{', '}'])
                && !matches!(
                    *name,
                    "extra_fields" | "parent_slice" | "__runnel_parent_slice"
                )
        })
        .map(str::to_owned)
        .ok_or(BatchSourceError::UnsupportedRouter)
}

fn build_candidate(
    source: &Value,
    descriptor: &(Option<String>, String),
    source_tokens: &[&str],
) -> Result<(Value, String, Value), BatchSourceError> {
    use BatchSourceError::*;
    let values = check_values(source_tokens)?;
    if has_parameters(source) {
        return Err(UnsupportedSource);
    }
    let streams = source
        .get("streams")
        .and_then(Value::as_array)
        .ok_or(UnsupportedSource)?;
    let mut matches = streams.iter().enumerate().filter_map(|(index, item)| {
        let stream = resolve_pure(source, item)?;
        let namespace = match stream.get("namespace") {
            None => None,
            Some(Value::String(s)) => Some(s.as_str()),
            _ => return None,
        };
        (stream.get("name").and_then(Value::as_str) == Some(descriptor.1.as_str())
            && namespace == descriptor.0.as_deref())
        .then_some((index, stream))
    });
    let (index, child) = matches.next().ok_or(UnsupportedSelection)?;
    if matches.next().is_some()
        || has_parameters(child)
        || child.get("type").and_then(Value::as_str) != Some("DeclarativeStream")
        || child.get("incremental_sync").is_some()
    {
        return Err(UnsupportedSelection);
    }
    let retriever = child.get("retriever").ok_or(UnsupportedRouter)?;
    if retriever.get("type").and_then(Value::as_str) != Some("SimpleRetriever")
        || has_parameters(retriever)
    {
        return Err(UnsupportedRouter);
    }
    let router = retriever.get("partition_router").ok_or(UnsupportedRouter)?;
    if router.get("type").and_then(Value::as_str) != Some("SubstreamPartitionRouter")
        || has_parameters(router)
        || router.as_object().is_none_or(|o| {
            o.keys()
                .any(|k| !matches!(k.as_str(), "type" | "parent_stream_configs"))
        })
    {
        return Err(UnsupportedRouter);
    }
    let parents = router
        .get("parent_stream_configs")
        .and_then(Value::as_array)
        .ok_or(UnsupportedRouter)?;
    let [link] = parents.as_slice() else {
        return Err(UnsupportedRouter);
    };
    if has_parameters(link)
        || link.get("type").and_then(Value::as_str) != Some("ParentStreamConfig")
        || link.as_object().is_none_or(|o| {
            o.keys().any(|k| {
                !matches!(
                    k.as_str(),
                    "type"
                        | "stream"
                        | "parent_key"
                        | "partition_field"
                        | "request_option"
                        | "incremental_dependency"
                        | "extra_fields"
                )
            })
        })
        || !matches!(
            link.get("incremental_dependency"),
            None | Some(Value::Bool(false))
        )
        || !matches!(link.get("extra_fields"), None | Some(Value::Null))
            && !link
                .get("extra_fields")
                .and_then(Value::as_array)
                .is_some_and(Vec::is_empty)
    {
        return Err(UnsupportedRouter);
    }
    let parent_key = name(link, "parent_key")?;
    let field = name(link, "partition_field")?;
    let parent = resolve_pure(source, link.get("stream").ok_or(UnsupportedParent)?)
        .ok_or(UnsupportedParent)?;
    let parent_retriever = parent.get("retriever").ok_or(UnsupportedParent)?;
    if parent.get("type").and_then(Value::as_str) != Some("DeclarativeStream")
        || parent_retriever.get("type").and_then(Value::as_str) != Some("SimpleRetriever")
        || has_parameters(parent)
        || has_parameters(parent_retriever)
        || parent.get("incremental_sync").is_some()
        || parent
            .get("transformations")
            .is_some_and(|v| !v.as_array().is_some_and(Vec::is_empty))
        || parent_retriever
            .get("partition_router")
            .is_some_and(|v| !v.as_array().is_some_and(Vec::is_empty))
    {
        return Err(UnsupportedParent);
    }
    // Resolve the selector only for admission. Keep every original reference
    // in the emitted declaration, so the ordinary loader still interprets it.
    if let Some(selector) = parent_retriever.get("record_selector") {
        let selector = resolve_pure(source, selector).ok_or(UnsupportedParent)?;
        if selector.get("record_filter").is_some()
            || selector
                .get("schema_normalization")
                .is_some_and(|v| v.as_str() != Some("None"))
        {
            return Err(UnsupportedParent);
        }
    }
    // The Airbyte schema permits literal arrays only for strings. A whole
    // literal-list expression is evaluated by Runnel to the original typed
    // integers or booleans; coercing them to strings would change slice
    // transformations and JSON body injection. Strings stay literal arrays.
    let declared_values = if values.iter().all(Value::is_string) {
        Value::Array(values)
    } else {
        let expression = serde_json::to_string(&values).map_err(|_| InvalidIdentifier)?;
        if expression.len() > MAX_EXPRESSION_BYTES {
            return Err(BatchTooLarge);
        }
        Value::String(format!("{{{{ {expression} }}}}"))
    };
    let mut list =
        json!({"type":"ListPartitionRouter", "cursor_field":field, "values":declared_values});
    if let Some(option) = link.get("request_option") {
        list["request_option"] = option.clone();
    }
    let mut child = child.clone();
    child["retriever"]["partition_router"] = list;
    let mut candidate = source.clone();
    candidate["streams"][index] = child;
    Ok((candidate, parent_key, parent.clone()))
}

/// Every input is the original JSON scalar token, captured before parsing the
/// parent response. In particular a decoded zero is insufficient evidence:
/// serde_json can already have normalized the source token `-0` to zero.
fn check_values(source_tokens: &[&str]) -> Result<Vec<Value>, BatchSourceError> {
    use BatchSourceError::*;
    if source_tokens.is_empty() || source_tokens.len() > MAX_BATCH {
        return Err(BatchTooLarge);
    }
    let mut seen = BTreeSet::new();
    let mut total = 0usize;
    let mut values = Vec::with_capacity(source_tokens.len());
    let mut kind = None;
    for token in source_tokens {
        if token.len() > MAX_KEY_BYTES * 6 {
            return Err(InvalidIdentifier);
        }
        let value =
            runnel_core::parse_strict_json(token.as_bytes()).map_err(|_| InvalidIdentifier)?;
        let current_kind = match &value {
            Value::Bool(_) => 0,
            Value::String(text)
                if !text.starts_with("#/")
                    && !["{{", "}}", "{%", "%}", "{#", "#}"]
                        .iter()
                        .any(|s| text.contains(s)) =>
            {
                1
            }
            Value::Number(number)
                if number.as_i64().is_some_and(|n| {
                    (-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&n)
                        && number.to_string() == n.to_string()
                }) =>
            {
                2
            }
            _ => return Err(InvalidIdentifier),
        };
        if kind.is_some_and(|previous| previous != current_kind) {
            return Err(InvalidIdentifier);
        }
        kind = Some(current_kind);
        let bytes = serde_json::to_vec(&value).map_err(|_| InvalidIdentifier)?;
        if bytes.len() > MAX_KEY_BYTES
            || matches!(value, Value::Number(_)) && token.as_bytes() != bytes
            || runnel_core::parse_strict_json(&bytes).map_err(|_| InvalidIdentifier)? != value
        {
            return Err(InvalidIdentifier);
        }
        total = total.checked_add(bytes.len()).ok_or(BatchTooLarge)?;
        if total > MAX_BATCH_BYTES {
            return Err(BatchTooLarge);
        }
        if !seen.insert(bytes) {
            return Err(DuplicateIdentifier);
        }
        values.push(value);
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn example() -> Value {
        let parent = json!({
            "type":"DeclarativeStream", "name":"parents",
            "retriever":{"type":"SimpleRetriever", "requester":{"type":"HttpRequester", "url_base":"https://fixture.invalid/", "path":"parents"},
                "record_selector":{"type":"RecordSelector", "extractor":{"type":"DpathExtractor", "field_path":["records"]}}},
            "schema_loader":{"type":"InlineSchemaLoader", "schema":{"type":"object", "properties":{"id":{"type":"integer"}}}}
        });
        let child = json!({
            "type":"DeclarativeStream", "name":"children", "namespace":"n",
            "retriever":{"type":"SimpleRetriever", "requester":{"type":"HttpRequester", "url_base":"https://fixture.invalid/", "path":"parents/{{ stream_partition.id }}"},
                "record_selector":{"type":"RecordSelector", "extractor":{"type":"DpathExtractor", "field_path":["records"]}},
                "partition_router":{"type":"SubstreamPartitionRouter", "parent_stream_configs":[{
                    "type":"ParentStreamConfig", "stream":parent, "parent_key":"id", "partition_field":"id",
                    "request_option":{"type":"RequestOption", "inject_into":"request_parameter", "field_name":"parent"}
                }]}},
            "transformations":[{"type":"AddFields", "fields":[{"type":"AddedFieldDefinition", "path":["parent"], "value":"{{ stream_partition.id }}"}]}],
            "schema_loader":{"type":"InlineSchemaLoader", "schema":{"type":"object", "properties":{"id":{"type":"integer"}}}}
        });
        json!({"type":"DeclarativeSource", "version":"7.32.0", "check":{"type":"CheckStream", "stream_names":["children"]}, "streams":[child]})
    }

    fn referenced_orders() -> Value {
        parse_source(
            br##"
type: DeclarativeSource
version: 7.32.0
check:
  type: CheckStream
  stream_names: [orders]
spec:
  type: Spec
  connection_specification:
    type: object
    properties:
      start_date: {type: string, format: date-time}
definitions:
  requester:
    type: HttpRequester
    url_base: https://api.example.com/
    authenticator: {type: NoAuth}
  selector:
    type: RecordSelector
    extractor: {type: DpathExtractor, field_path: [records]}
  schema_loader:
    type: InlineSchemaLoader
    schema:
      type: object
      properties:
        id: {type: integer}
        updated_at: {type: string, format: date-time}
  orders:
    type: DeclarativeStream
    name: orders
    retriever:
      type: SimpleRetriever
      requester: {$ref: '#/definitions/requester', path: orders}
      record_selector: {$ref: '#/definitions/selector'}
    schema_loader: {$ref: '#/definitions/schema_loader'}
  order_details:
    type: DeclarativeStream
    name: order_details
    primary_key: id
    retriever:
      type: SimpleRetriever
      requester:
        $ref: '#/definitions/requester'
        path: orders/{{ stream_partition['id'] }}
      record_selector:
        type: RecordSelector
        extractor: {type: DpathExtractor, field_path: []}
      partition_router:
        type: SubstreamPartitionRouter
        parent_stream_configs:
          - type: ParentStreamConfig
            stream: {$ref: '#/definitions/orders'}
            parent_key: id
            partition_field: id
    schema_loader: {$ref: '#/definitions/schema_loader'}
streams:
  - {$ref: '#/definitions/orders'}
  - {$ref: '#/definitions/order_details'}
"##,
        )
        .unwrap()
    }

    fn descriptor() -> (Option<String>, String) {
        (Some("n".into()), "children".into())
    }

    #[test]
    fn replaces_only_the_router_and_preserves_exact_values_and_request_option() {
        let source = example();
        let (candidate, key, parent) =
            build_candidate(&source, &descriptor(), &["3", "4"]).unwrap();
        assert_eq!(key, "id");
        assert_eq!(parent["name"], "parents");
        let mut restored = candidate.clone();
        let router = &candidate["streams"][0]["retriever"]["partition_router"];
        assert_eq!(router["type"], "ListPartitionRouter");
        assert_eq!(router["cursor_field"], "id");
        assert_eq!(router["values"], "{{ [3,4] }}");
        assert_eq!(
            router["request_option"],
            source["streams"][0]["retriever"]["partition_router"]["parent_stream_configs"][0]["request_option"]
        );
        restored["streams"][0]["retriever"]["partition_router"] =
            source["streams"][0]["retriever"]["partition_router"].clone();
        assert_eq!(
            restored, source,
            "transformations and all other source fields stay unchanged"
        );
        let (candidate, _, _) =
            build_candidate(&source, &descriptor(), &[r#""3""#, r#""9007199254740993""#]).unwrap();
        assert_eq!(
            candidate["streams"][0]["retriever"]["partition_router"]["values"],
            json!(["3", "9007199254740993"])
        );
    }

    #[test]
    fn refuses_unsafe_values_and_duplicates_without_printing_them() {
        for token in [
            "null",
            r#"{"id":1}"#,
            "[1]",
            r##""#/definitions/id""##,
            r#""{{ config.secret }}""#,
            "9007199254740992",
            "1.0",
            "1e0",
            "-0",
            " 1 ",
        ] {
            assert_eq!(
                check_values(&[token]),
                Err(BatchSourceError::InvalidIdentifier)
            );
        }
        assert_eq!(
            check_values(&["1", "1"]),
            Err(BatchSourceError::DuplicateIdentifier)
        );
        assert_eq!(
            check_values(&[r#""a""#, r#""\u0061""#]),
            Err(BatchSourceError::DuplicateIdentifier)
        );
        assert_eq!(
            check_values(&["1", r#""1""#]),
            Err(BatchSourceError::InvalidIdentifier)
        );
        assert_eq!(check_values(&[]), Err(BatchSourceError::BatchTooLarge));
        assert_eq!(
            check_values(&vec!["0"; MAX_BATCH + 1]),
            Err(BatchSourceError::BatchTooLarge)
        );
        assert_eq!(
            check_values(&["-9007199254740991", "9007199254740991"]),
            Ok(vec![json!(-MAX_SAFE_INTEGER), json!(MAX_SAFE_INTEGER)])
        );
    }

    #[test]
    fn unsupported_parent_context_is_refused() {
        let source = example();
        let link = "/streams/0/retriever/partition_router/parent_stream_configs/0";
        for (suffix, value) in [
            ("/extra_fields", json!([["name"]])),
            ("/incremental_dependency", json!(true)),
            (
                "/stream/retriever/partition_router",
                json!({"type":"ListPartitionRouter"}),
            ),
            (
                "/stream/incremental_sync",
                json!({"type":"DatetimeBasedCursor"}),
            ),
            ("/stream/transformations", json!([{"type":"KeysToLower"}])),
            (
                "/stream/retriever/record_selector/record_filter",
                json!({"type":"RecordFilter"}),
            ),
        ] {
            let mut altered = source.clone();
            let path = format!("{link}{suffix}");
            let (base, key) = path.rsplit_once('/').unwrap();
            altered.pointer_mut(base).unwrap()[key] = value;
            assert!(
                build_candidate(&altered, &descriptor(), &["1"]).is_err(),
                "{path}"
            );
        }
    }

    #[test]
    fn referenced_child_is_cloned_without_rewriting_shared_definitions() {
        let source = referenced_orders();
        let descriptor = (None, "order_details".into());
        let (mut candidate, key, parent) = build_candidate(&source, &descriptor, &["17"]).unwrap();
        assert_eq!(key, "id");
        assert_eq!(parent["name"], "orders");
        assert!(parent.get("incremental_sync").is_none());
        let index = candidate["streams"]
            .as_array()
            .unwrap()
            .iter()
            .position(|item| item.get("name").and_then(Value::as_str) == Some("order_details"))
            .unwrap();
        assert_eq!(
            candidate["streams"][index]["retriever"]["partition_router"]["values"],
            json!("{{ [17] }}")
        );
        assert_eq!(
            candidate["streams"][index]["retriever"]["requester"]["path"],
            "orders/{{ stream_partition['id'] }}"
        );
        candidate["streams"][index] = source["streams"][index].clone();
        assert_eq!(candidate, source);
    }
}
