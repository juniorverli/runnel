//! Bounded, provenance-preserving preprocessing of the declarative graph.
use crate::{Diagnostic, diagnostic};
use parameters::{PAGE_TEMPLATE_FIELDS, parameter_failure, propagate_parameters};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

fn failure() -> Diagnostic {
    diagnostic(
        "RNL-MANIFEST-REFERENCE-INVALID",
        "source",
        "",
        "Local reference is missing, cyclic, or exceeds graph limits.",
    )
}

pub(crate) fn resolve(source: &Value) -> Result<Value, Diagnostic> {
    let mut budget = Budget {
        nodes: 1_000_000,
        bytes: 128 * 1024 * 1024,
    };
    let mut resolved = expand(
        source,
        source,
        &mut Vec::new(),
        0,
        &mut budget,
        Expansion::Component,
    )?;
    defaults(&mut resolved, "", "");
    let mut declared = BTreeMap::new();
    let mut applied = BTreeSet::new();
    propagate_parameters(
        &mut resolved,
        &Map::new(),
        &mut budget,
        0,
        &mut declared,
        &mut applied,
        "",
    )?;
    // An unused key is refused when it could have filled a field a component fills (a component
    // beneath its bag has it) and Runnel does not apply it there. A key no component beneath
    // carries is just unused: it sets an attribute nothing reads.
    if let Some((key, (location, _))) = declared
        .iter()
        .find(|(key, (_, beneath))| !applied.contains(*key) && *beneath)
    {
        return Err(parameter_failure(
            format!("{location}/$parameters/{key}"),
            "This `$parameters` key reaches no field Runnel applies parameters to (name, namespace, url, path, http_method and a few other scalar fields).",
        ));
    }
    Ok(resolved)
}

/// What one audit pass reads.
struct Audit<'a> {
    config: &'a Map<String, Value>,
    secrets: &'a std::collections::BTreeSet<String>,
    /// Children a selective authenticator leaves out: their fields are
    /// audited, but the config keys they read need not exist.
    unselected: crate::execution::Unselected<'a>,
}

/// Audit every reusable component too, including definitions never selected.
pub(crate) fn audit(
    value: &Value,
    path: &str,
    config: &Map<String, Value>,
    secrets: &std::collections::BTreeSet<String>,
) -> Result<(), Diagnostic> {
    let context = Audit {
        config,
        secrets,
        unselected: crate::execution::unselected_authenticators(value, config),
    };
    audit_value(value, path, &context, true)
}

mod audit_data;
mod parameters;
mod registry;
mod root_type;
pub(crate) use registry::{SPEC_FIELDS, component_fields, inert_metadata, inert_stray_field};
pub(crate) use root_type::infer_root_type;

fn audit_value(
    value: &Value,
    path: &str,
    context: &Audit<'_>,
    keys: bool,
) -> Result<(), Diagnostic> {
    let (config, secrets) = (context.config, context.secrets);
    // A request matcher of the `api_budget` is text compared as written, never a template:
    // the budget's own check (`execution::budget`) reads it, as a matcher that matches nothing when
    // it names a template.
    if path.starts_with("/api_budget/") && path.contains("/matchers/") {
        return Ok(());
    }
    let keys = keys && !context.unselected.skips(value, path);
    // A request option reads an absent key: undefined, an empty text, and no
    // option at all when it is the whole value. A credential or a cursor still needs its keys.
    // So does a Basic password (`{{ config['nothing'] }}` is an empty password); whether it is a
    // credential is the secret rules' question, not the key's.
    let optional = [
        "/request_parameters/",
        "/request_headers/",
        "/request_body_json",
    ]
    .iter()
    .any(|part| path.contains(part))
        || path.ends_with("/authenticator/password")
        // The request layer renders unset keys in paths as empty text.
        || path.ends_with("/requester/path")
        // A page-size parameter named by an absent config key (for example `{{ config['absent_key'] }}`).
        || path.ends_with("/page_size_option/field_name");
    let missing = |template: &crate::expression::Template| {
        keys && !optional
            && template
                .required_config_keys()
                .iter()
                .any(|key| !config.contains_key(key) && !secrets.contains(key))
    };
    let reject = || {
        crate::diagnostic(
            "RNL-MANIFEST-COMPONENT-UNSUPPORTED",
            "source",
            path,
            "Source contains an unsupported executable field or template.",
        )
    };
    // A template outside the engine's supported set has its own code.
    let reject_for = |error: &crate::execution::ExecutionError| {
        if matches!(error, crate::execution::ExecutionError::TemplateUnsupported) {
            crate::diagnostic(
                crate::runnel_template::TEMPLATE_UNSUPPORTED,
                "source",
                path,
                crate::runnel_template::template_unsupported_message(),
            )
        } else {
            reject()
        }
    };
    match value {
        Value::Object(o) => {
            let kind = o.get("type").and_then(Value::as_str);
            // A JSON Schema kept among the definitions (`definitions.schemas.<name>`, shiftbase)
            // is data, not a component: `type: object` there is left alone.
            if kind == Some("object") && path.starts_with("/definitions/") {
                return Ok(());
            }
            if kind == Some("DeclarativeSource")
                && let Some(groups) = o.get("stream_groups").and_then(Value::as_object)
            {
                for (index, group) in groups.values().enumerate() {
                    let allowed = component_fields(Some("StreamGroup"), path)
                        .ok()
                        .flatten()
                        .unwrap_or(&[]);
                    if group.as_object().is_none_or(|group| {
                        group.keys().any(|key| !allowed.contains(&key.as_str()))
                    }) {
                        return Err(diagnostic(
                            "RNL-MANIFEST-COMPONENT-UNSUPPORTED",
                            "source",
                            format!("{path}/stream_groups/{index}"),
                            "Stream group contains an unsupported field.",
                        ));
                    }
                }
            }
            let allowed = component_fields(kind, path).map_err(|_| reject())?;
            if allowed.is_some_and(|a| {
                o.iter().any(|(k, v)| {
                    k != "type"
                        && !a.contains(&k.as_str())
                        && !inert_stray_field(k, v)
                        && !inert_metadata(k)
                })
            }) {
                return Err(reject());
            }
            if kind == Some("WaitTimeFromResponse") {
                let references = crate::execution::SecretRefs::from_reference_set(context.secrets);
                crate::execution::check_backoff(value, context.config, &|key| {
                    references.contains_key(key)
                })
                .map_err(|_| reject())?;
            }
            for (key, child) in o {
                if kind == Some("SyncTokenCursor") {
                    if key == "$parameters" {
                        // The propagated bag is bounded and retained for the same parser used by
                        // the execution compiler. It is data, not another component graph.
                        continue;
                    }
                    let parse: Option<TemplateParser> = match key.as_str() {
                        "initial_token" | "cursor_field" | "token_path" => {
                            Some(crate::expression::Template::parse_sync_token_config)
                        }
                        "completion_condition" => {
                            Some(crate::expression::Template::parse_sync_token_completion)
                        }
                        _ => None,
                    };
                    if let Some(parse) = parse {
                        let references =
                            crate::execution::SecretRefs::from_reference_set(context.secrets);
                        let audit_template = |value: &Value| -> Result<(), Diagnostic> {
                            let template = parse(value.as_str().ok_or_else(reject)?)
                                .map_err(|error| reject_for(&error))?;
                            if missing(&template)
                                || template
                                    .sync_token_reads_secret(&|key| references.contains_key(key))
                            {
                                return Err(reject());
                            }
                            Ok(())
                        };
                        if key == "token_path" {
                            for part in child.as_array().ok_or_else(reject)? {
                                audit_template(part)?;
                            }
                        } else {
                            audit_template(child)?;
                        }
                        continue;
                    }
                }
                if kind == Some("WaitTimeFromResponse")
                    && matches!(
                        key.as_str(),
                        "wait_time_in_seconds" | "max_waiting_time_in_seconds" | "$parameters"
                    )
                {
                    // The shared compiler validates this component's response context.
                    continue;
                }
                if allowed.is_some_and(|a| !a.contains(&key.as_str()))
                    && inert_stray_field(key, child)
                {
                    continue;
                }
                if metadata_field(kind, key) || inert_metadata(key) {
                    continue;
                }
                if kind == Some("RecordFilter") && key == "$parameters" {
                    continue;
                }
                if matches!(
                    kind,
                    Some("CursorPagination" | "PageIncrement" | "OffsetIncrement")
                ) {
                    if key == "$parameters" && kind == Some("CursorPagination") {
                        // Propagation already validated these scalar values.
                        continue;
                    }
                    // A count strategy takes the cursor's `stop_condition` and nothing else of it.
                    if PAGE_TEMPLATE_FIELDS.contains(&key.as_str())
                        && (kind == Some("CursorPagination") || key == "stop_condition")
                    {
                        let parse = if key == "cursor_value" {
                            crate::expression::Template::parse_page_value
                        } else {
                            crate::expression::Template::parse_page
                        };
                        let template = parse(child.as_str().ok_or_else(reject)?)
                            .map_err(|error| reject_for(&error))?;
                        if missing(&template) {
                            return Err(reject());
                        }
                        if template
                            .config_keys()
                            .iter()
                            .any(|key| context.secrets.contains(key))
                        {
                            return Err(reject());
                        }
                        continue;
                    }
                }
                // A GraphQL query may hold a literal `}}`; its other fields audit
                // as in any JSON body.
                if kind == Some("RequestBodyGraphQL") && key == "value" {
                    let object = child.as_object().ok_or_else(reject)?;
                    for (name, value) in object {
                        if name == "query" {
                            let text = value.as_str().ok_or_else(reject)?;
                            let template = crate::expression::Template::parse_graphql_query(text)
                                .map_err(|error| reject_for(&error))?;
                            // A secret in the query is allowed: the compiler lets one into a body only
                            // when the URL opens with a literal `https://host/`.
                            if missing(&template) {
                                return Err(reject());
                            }
                        } else {
                            audit_value(value, &format!("{path}/{key}/{name}"), context, keys)?;
                        }
                    }
                    continue;
                }
                // Record-context templates parse with the compiler's own parsers.
                if let Some(parse) = record_template_parser(kind, key)
                    // A worker count may be a plain number.
                    && !(kind == Some("ConcurrencyLevel") && child.is_number())
                {
                    let text = child.as_str().ok_or_else(reject)?;
                    if text.trim().is_empty() && key == "condition" {
                        continue;
                    }
                    let template = parse(text).map_err(|error| reject_for(&error))?;
                    // Config normalization runs on the literal config before any secret is
                    // resolved, so it reads no secret; a condition may name a key the
                    // pipeline supplies as a reference (`config.get('api_token') is none`),
                    // and its values run only where the condition holds.
                    // A worker count reads optional config behind its own guards (`... if config.get(k) is
                    // integer else 3`), and the compiler resolves it against the real config.
                    let normalizing = path.starts_with("/spec/config_normalization_rules/")
                        || kind == Some("ConcurrencyLevel");
                    if !normalizing
                        && (missing(&template)
                            || template
                                .config_keys()
                                .iter()
                                .any(|key| context.secrets.contains(key)))
                    {
                        return Err(reject());
                    }
                    continue;
                }
                // The requester of a file reads the record: its URL, parameters and headers are
                // record templates, which `files::FileUploader` checks for the rest.
                if kind == Some("HttpRequester") && path.ends_with("/file_uploader/requester") {
                    let record_text = |text: &str| -> Result<(), Diagnostic> {
                        let template = crate::expression::Template::parse_record_value(text)
                            .map_err(|error| reject_for(&error))?;
                        if missing(&template)
                            || template
                                .config_keys()
                                .iter()
                                .any(|key| context.secrets.contains(key))
                        {
                            return Err(reject());
                        }
                        Ok(())
                    };
                    match key.as_str() {
                        "url_base" | "url" => {
                            let text = child.as_str().ok_or_else(reject)?;
                            // A file found in a list takes its URL from the list, as the
                            // lowering writes it.
                            if text != "{{ download_target }}" {
                                record_text(text)?;
                            }
                            continue;
                        }
                        "request_parameters" | "request_headers" => {
                            for value in child.as_object().ok_or_else(reject)?.values() {
                                record_text(value.as_str().ok_or_else(reject)?)?;
                            }
                            continue;
                        }
                        _ => {}
                    }
                }
                // The text an HMAC signer signs names request placeholders, not config: its own
                // check reads it.
                if kind == Some("CustomAuthenticator") && key == "string_to_sign" {
                    child.as_str().ok_or_else(reject)?;
                    continue;
                }
                if matches!(kind, Some("CheckStream" | "CheckDynamicStream"))
                    && key == "config_overrides"
                {
                    // Check overrides are literal values; they
                    // are neither templates nor secret references.
                    continue;
                }
                // A session-token template reads only the session token.
                if kind == Some("ApiKey") && key == "api_token" {
                    child
                        .as_str()
                        .and_then(crate::execution::TokenTemplate::parse)
                        .ok_or_else(reject)?;
                    continue;
                }
                // A JSON body is data: an object in it may carry a `type` field that is a value
                // (`{"type": "CLOSE_MATCH"}`), never a component.
                if (kind == Some("HttpRequester") && key == "request_body_json")
                    || (kind == Some("RequestBodyJsonObject") && key == "value")
                {
                    audit_data::audit_data(child, &format!("{path}/{key}"), context, keys)?;
                    continue;
                }
                if (kind == Some("HttpRequester")
                    && matches!(key.as_str(), "request_parameters" | "request_headers"))
                    || (kind == Some("OAuthAuthenticator")
                        && matches!(
                            key.as_str(),
                            "refresh_request_body" | "refresh_request_headers"
                        ))
                    || (kind == Some("JwtAuthenticator")
                        && matches!(
                            key.as_str(),
                            "additional_jwt_headers" | "additional_jwt_payload"
                        ))
                {
                    let entries = child.as_object().ok_or_else(reject)?;
                    for (name, value) in entries {
                        if value.get("type").and_then(Value::as_str) == Some("QueryProperties") {
                            audit_value(value, &format!("{path}/{key}/{name}"), context, keys)?;
                            continue;
                        }
                        if !matches!(value, Value::String(_) | Value::Number(_) | Value::Bool(_)) {
                            return Err(reject());
                        }
                        audit_value(value, &format!("{path}/{key}/{name}"), context, keys)?;
                    }
                    continue;
                }
                audit_value(
                    child,
                    &format!(
                        "{path}/{}",
                        if key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                            key.as_str()
                        } else {
                            "[field]"
                        }
                    ),
                    context,
                    keys,
                )?;
            }
        }
        Value::Array(a) => {
            for (i, child) in a.iter().enumerate() {
                audit_value(child, &format!("{path}/{i}"), context, keys)?;
            }
        }
        Value::String(s) => {
            let view = crate::execution::async_audit_view(s);
            let template =
                crate::expression::Template::parse(&view).map_err(|error| reject_for(&error))?;
            if missing(&template) {
                return Err(reject());
            }
        }
        _ => {}
    }
    Ok(())
}

type TemplateParser =
    fn(&str) -> Result<crate::expression::Template, crate::execution::ExecutionError>;

fn record_template_parser(kind: Option<&str>, key: &str) -> Option<TemplateParser> {
    use crate::expression::Template;
    match (kind, key) {
        (Some("AddFields"), "condition") => Some(Template::parse_page),
        // A type mapping's condition reads the raw schema definition and the config only.
        (Some("TypesMap"), "condition") => Some(Template::parse_type_condition),
        (Some("AddedFieldDefinition"), "value") => Some(Template::parse_record_value),
        // A file name reads the record and the config; `files` checks the rest.
        (Some("FileUploader"), "filename_extractor") => Some(Template::parse_record_value),
        // A worker count is a number, or a config-only expression (the page grammar).
        (Some("ConcurrencyLevel"), "default_concurrency") => Some(|text| {
            let template = Template::parse_record_value(text)?;
            template
                .config_template_only()
                .then_some(template)
                .ok_or(crate::execution::ExecutionError::Unsupported)
        }),
        // A response filter's predicate reads only the response and its headers.
        (Some("HttpResponseFilter"), "predicate") => Some(crate::execution::response_predicate),
        // A config normalization condition reads configuration only, as the compiler checks.
        // `ConfigAddFields` also reads the `value` a field is about to take.
        (Some("ConfigAddFields" | "ConfigRemoveFields"), "condition") => {
            Some(Template::parse_config_condition)
        }
        (Some("RecordFilter"), "condition") => Some(|text| {
            let template = Template::parse_record_filter(text)?;
            template
                .record_filter_condition_ok()
                .then_some(template)
                .ok_or(crate::execution::ExecutionError::Unsupported)
        }),
        _ => None,
    }
}

struct Budget {
    nodes: usize,
    bytes: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Expansion {
    Component,
    // JSON Schema's local $ref and metadata strings are data, not
    // component references or executable templates.
    Inert,
    // A schema_loader may itself reference a reusable top-level schema.
    SchemaRoot,
}
impl Budget {
    fn charge(&mut self, bytes: usize) -> Result<(), Diagnostic> {
        self.nodes = self.nodes.checked_sub(1).ok_or_else(failure)?;
        self.bytes = self.bytes.checked_sub(bytes).ok_or_else(failure)?;
        Ok(())
    }
}

// An exact remaining key takes precedence over nested traversal. This is
// intentionally not RFC 6901 pointer decoding.
fn lookup<'a>(mut value: &'a Value, mut path: &str) -> Option<&'a Value> {
    loop {
        if let Some(found) = value.as_object().and_then(|o| o.get(path)) {
            return Some(found);
        }
        let (head, rest) = path.split_once('/').unwrap_or((path, ""));
        value = if let Some(array) = value.as_array() {
            array.get(head.parse::<usize>().ok()?)?
        } else {
            value.get(head)?
        };
        if rest.is_empty() {
            return Some(value);
        }
        path = rest;
    }
}

fn expand(
    value: &Value,
    root: &Value,
    stack: &mut Vec<String>,
    depth: usize,
    budget: &mut Budget,
    mode: Expansion,
) -> Result<Value, Diagnostic> {
    if depth > 64 {
        return Err(failure());
    }
    budget.charge(16)?;
    match value {
        Value::String(s) if s.starts_with("#/") && mode != Expansion::Inert => {
            if stack.contains(s) || stack.len() >= 32 {
                return Err(failure());
            }
            stack.push(s.clone());
            let result = expand(
                lookup(root, &s[2..]).ok_or_else(failure)?,
                root,
                stack,
                depth + 1,
                budget,
                mode,
            );
            stack.pop();
            result
        }
        Value::String(s) => {
            budget.charge(s.len())?;
            Ok(value.clone())
        }
        Value::Array(a) => a
            .iter()
            .map(|v| expand(v, root, stack, depth + 1, budget, mode))
            .collect(),
        Value::Object(o) => {
            let component_ref = mode == Expansion::Component && o.contains_key("$ref");
            let schema_ref = mode == Expansion::SchemaRoot
                && o.get("$ref")
                    .and_then(Value::as_str)
                    .is_some_and(|r| r.starts_with("#/schemas/"));
            let mut result = if (component_ref || schema_ref)
                && let Some(reference) = o.get("$ref")
            {
                if !reference.as_str().is_some_and(|s| s.starts_with("#/")) {
                    return Err(failure());
                }
                let inherited = expand(reference, root, stack, depth + 1, budget, mode)?;
                match inherited {
                    Value::Object(o) => o,
                    other => return Ok(other),
                }
            } else {
                Map::new()
            };
            // Local type overrides the inherited type, including when it is not a string.
            // Use the effective type for every child so inherited components keep their
            // data fields opaque while local overrides are still respected.
            let kind = o
                .get("type")
                .or_else(|| result.get("type"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            for (key, child) in o {
                if key == "$ref" && (component_ref || schema_ref) {
                    continue;
                }
                budget.charge(key.len())?;
                let child_mode = if mode == Expansion::Inert
                    || mode == Expansion::SchemaRoot
                    || metadata_field(kind.as_deref(), key)
                    || (kind.as_deref() == Some("Spec") && key == "config_normalization_rules")
                    || (kind.as_deref() == Some("HttpRequester")
                        && matches!(key.as_str(), "request_parameters" | "request_headers"))
                    || (key == "connection_specification"
                        && o.contains_key("connection_specification"))
                    || inert_metadata(key)
                {
                    if kind.as_deref() == Some("InlineSchemaLoader") && key == "schema" {
                        Expansion::SchemaRoot
                    } else {
                        Expansion::Inert
                    }
                } else {
                    Expansion::Component
                };
                result.insert(
                    key.clone(),
                    expand(child, root, stack, depth + 1, budget, child_mode)?,
                );
            }
            Ok(Value::Object(result))
        }
        _ => Ok(value.clone()),
    }
}

pub(crate) fn metadata_field(parent: Option<&str>, key: &str) -> bool {
    matches!(
        (parent, key),
        (Some("InlineSchemaLoader"), "schema")
            | (Some("OAuthAuthenticator"), "refresh_token_error_messages")
            | (Some("Spec"), "connection_specification")
            | (Some("Spec"), "advanced_auth")
            | (Some("ValidateAdheresToSchema"), "base_schema")
            | (Some("DeclarativeSource"), "schemas" | "metadata")
            | (
                Some("HttpResponseFilter"),
                "error_message" | "error_message_contains"
            )
    )
}

pub(crate) fn default_type(parent: &str, field: &str) -> Option<&'static str> {
    Some(match (parent, field) {
        ("DeclarativeSource", "check") => "CheckStream",
        ("DeclarativeSource", "spec") => "Spec",
        ("StreamGroup", "action") => "BlockSimultaneousSyncsAction",
        ("StreamGroup", "streams") => "DeclarativeStream",
        ("DeclarativeSource", "streams") | ("ParentStreamConfig", "stream") => "DeclarativeStream",
        ("DeclarativeStream", "retriever") => "SimpleRetriever",
        ("DeclarativeStream", "schema_loader") => "JsonFileSchemaLoader",
        ("SimpleRetriever", "requester") => "HttpRequester",
        ("SimpleRetriever", "record_selector") => "RecordSelector",
        ("SimpleRetriever", "paginator") => "NoPagination",
        ("RecordSelector", "extractor") => "DpathExtractor",
        ("DpathExtractor", "record_expander") => "RecordExpander",
        ("RecordSelector", "record_filter") => "RecordFilter",
        ("HttpRequester", "error_handler") | ("CompositeErrorHandler", "error_handlers") => {
            "DefaultErrorHandler"
        }
        ("DefaultErrorHandler", "response_filters") => "HttpResponseFilter",
        (
            "SimpleRetriever" | "DefaultPaginator" | "CursorPagination" | "DpathExtractor",
            "decoder",
        ) => "JsonDecoder",
        // The component type a field takes when none is written.
        ("AddFields", "fields") => "AddedFieldDefinition",
        ("DynamicDeclarativeStream", "stream_template") => "DeclarativeStream",
        ("DynamicDeclarativeStream", "components_resolver") => "ConfigComponentsResolver",
        ("HttpComponentsResolver" | "DynamicSchemaLoader", "retriever") => "SimpleRetriever",
        ("HttpComponentsResolver" | "ConfigComponentsResolver", "components_mapping") => {
            "ComponentMappingDefinition"
        }
        ("ConfigComponentsResolver", "stream_config") => "StreamConfig",
        ("DatetimeBasedCursor", "start_datetime" | "end_datetime") => "MinMaxDatetime",
        ("DatetimeBasedCursor", "start_time_option" | "end_time_option")
        | ("DefaultPaginator", "page_size_option")
        | ("ListPartitionRouter" | "ParentStreamConfig", "request_option") => "RequestOption",
        ("SubstreamPartitionRouter", "parent_stream_configs") => "ParentStreamConfig",
        _ => return None,
    })
}

fn defaults(value: &mut Value, parent: &str, field: &str) {
    match value {
        Value::Object(o) => {
            if !o.contains_key("type")
                && let Some(kind) = default_type(parent, field)
            {
                o.insert("type".into(), kind.into());
            }
            let kind = o
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            for (key, child) in o {
                if !metadata_field(Some(&kind), key) && !inert_metadata(key) {
                    if kind == "DeclarativeSource" && key == "stream_groups" {
                        if let Value::Object(groups) = child {
                            for group in groups.values_mut() {
                                if let Value::Object(fields) = group {
                                    for (field, value) in fields {
                                        defaults(value, "StreamGroup", field);
                                    }
                                }
                            }
                        }
                        continue;
                    }
                    defaults(child, &kind, key);
                }
            }
        }
        Value::Array(a) => {
            for child in a {
                defaults(child, parent, field);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
#[path = "../tests/unit/manifest/tests.rs"]
mod tests;
