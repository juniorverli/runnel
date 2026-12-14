//! The manifest component inventory: the pinned Airbyte schema, the runtime
//! component allowlist, recursive component inspection, and the semantic
//! rules approved components must satisfy.
use crate::diagnostics::{Diagnostic, diagnostic};
#[cfg(feature = "airbyte-import")]
use crate::document::sha256;
use crate::execution::{
    AuthIssue, BackoffIssue, BudgetIssue, api_key_in_body, auth_check, backoff_count_ok,
    check_api_budget, check_backoff, effective_authenticator, selected_authenticator,
    unselected_authenticators,
};
use crate::manifest;
use crate::validation::config_reference_path;
#[cfg(feature = "airbyte-import")]
use jsonschema::Validator;
use serde_json::{Map, Value};
use std::collections::BTreeSet;
#[cfg(feature = "airbyte-import")]
use std::sync::OnceLock;

mod oauth;

#[cfg(feature = "airbyte-import")]
const SCHEMA_YAML: &str =
    include_str!("../schema/airbyte-cdk-v7.45.0-declarative-component-schema.yaml");
#[cfg(feature = "airbyte-import")]
const SCHEMA_JSON: &str =
    include_str!("../schema/airbyte-cdk-v7.45.0-declarative-component-schema.json");
/// Airbyte CDK release used by the embedded declarative component schema.
#[cfg(feature = "airbyte-import")]
pub const PINNED_AIRBYTE_CDK_VERSION: &str = "7.45.0";
#[cfg(all(test, feature = "airbyte-import"))]
const COMPATIBILITY_MATRIX: &str =
    include_str!("../../../docs/compatibility/airbyte-cdk-v7.45.0.md");

mod table;
#[cfg(all(test, feature = "airbyte-import"))]
pub(crate) use table::REFUSED_COMPONENTS;
pub(crate) use table::{SUPPORTED_COMPONENTS, is_known_component};

/// The findings of the passes that open every load of a component graph: with `airbyte-import`, the
/// pinned schema of the Airbyte CDK first, and in every build the component table. An `Err` is a
/// resource of the build that cannot be read.
pub(crate) fn graph_findings(source: &Value) -> Result<Vec<Diagnostic>, Diagnostic> {
    #[cfg(feature = "airbyte-import")]
    let mut errors = {
        let (_, validator) = schema_validator()?;
        validate_source_schema(source, validator)
    };
    #[cfg(not(feature = "airbyte-import"))]
    let mut errors = Vec::new();
    inspect_components(source, "", &mut errors);
    Ok(errors)
}

#[cfg(feature = "airbyte-import")]
/// The immutable embedded schema and validator are shared across both validation stages.
/// Cache failures too, so a broken embedded resource has one stable diagnostic.
fn parsed_schema() -> Result<&'static Value, Diagnostic> {
    static SCHEMA: OnceLock<Result<Value, Diagnostic>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            serde_json::from_str(SCHEMA_JSON).map_err(|_| {
                diagnostic(
                    "RNL-SCHEMA-INVALID",
                    "schema",
                    "",
                    "The pinned Airbyte schema resource is invalid.",
                )
            })
        })
        .as_ref()
        .map_err(Clone::clone)
}

#[cfg(feature = "airbyte-import")]
pub(crate) fn schema_validator() -> Result<(&'static Value, &'static Validator), Diagnostic> {
    static VALIDATOR: OnceLock<Result<Validator, Diagnostic>> = OnceLock::new();
    let schema = parsed_schema()?;
    let validator = VALIDATOR
        .get_or_init(|| {
            jsonschema::validator_for(schema).map_err(|_| {
                diagnostic(
                    "RNL-SCHEMA-INVALID",
                    "schema",
                    "",
                    "The pinned Airbyte schema cannot be compiled.",
                )
            })
        })
        .as_ref()
        .map_err(Clone::clone)?;
    Ok((schema, validator))
}

#[cfg(feature = "airbyte-import")]
pub(crate) fn validate_source_schema(source: &Value, validator: &Validator) -> Vec<Diagnostic> {
    let source = &with_protobuf_decoder_stand_ins(source);
    let source = &with_download_target_extractor(source);
    validator
        .iter_errors(source)
        .take(100)
        .map(|error| {
            diagnostic(
                "RNL-MANIFEST-SCHEMA-INVALID",
                "source",
                error.instance_path().to_string(),
                "Source manifest does not conform to the pinned Airbyte declarative schema.",
            )
        })
        .collect()
}

#[cfg(feature = "airbyte-import")]
/// The pinned schema lists the decoders of the Airbyte CDK, and a `ProtobufDecoder` is not one of
/// them: it is Runnel's own, and the compiler (`execution::decode`) is what decides whether its
/// fields are right. The schema check sees a `JsonDecoder` in its place, wherever it sits (a
/// stream's decoder, or one inside a `gzip` or `zip` decoder).
fn with_protobuf_decoder_stand_ins(source: &Value) -> std::borrow::Cow<'_, Value> {
    fn holds(value: &Value) -> bool {
        match value {
            Value::Object(object) => {
                object.get("type").and_then(Value::as_str) == Some("ProtobufDecoder")
                    || object.values().any(holds)
            }
            Value::Array(items) => items.iter().any(holds),
            _ => false,
        }
    }
    fn replace(value: &mut Value) {
        match value {
            Value::Object(object) => {
                if object.get("type").and_then(Value::as_str) == Some("ProtobufDecoder") {
                    *value = serde_json::json!({"type": "JsonDecoder"});
                } else {
                    object.values_mut().for_each(replace);
                }
            }
            Value::Array(items) => items.iter_mut().for_each(replace),
            _ => {}
        }
    }
    if !holds(source) {
        return std::borrow::Cow::Borrowed(source);
    }
    let mut source = source.clone();
    replace(&mut source);
    std::borrow::Cow::Owned(source)
}

#[cfg(feature = "airbyte-import")]
/// The pinned schema requires a `download_target_extractor` of every file uploader. A requester
/// that builds the URL from the record has no download target for one to read, so the schema
/// check sees a stand-in there; `FileUploader::parse` decides whether the extractor is right.
fn with_download_target_extractor(source: &Value) -> std::borrow::Cow<'_, Value> {
    let lacks = |stream: &Value| {
        stream
            .get("file_uploader")
            .and_then(Value::as_object)
            .is_some_and(|uploader| !uploader.contains_key("download_target_extractor"))
    };
    let Some(streams) = source.get("streams").and_then(Value::as_array) else {
        return std::borrow::Cow::Borrowed(source);
    };
    if !streams.iter().any(lacks) {
        return std::borrow::Cow::Borrowed(source);
    }
    let mut source = source.clone();
    for stream in source["streams"].as_array_mut().into_iter().flatten() {
        if lacks(stream) {
            stream["file_uploader"]["download_target_extractor"] =
                serde_json::json!({"type": "DpathExtractor", "field_path": []});
        }
    }
    std::borrow::Cow::Owned(source)
}

#[cfg(feature = "airbyte-import")]
/// The embedded pinned CDK declarative schema, parsed. For maintainer
/// tooling (for example the catalog usage inventory). Runtime validation borrows
/// the same cached value; this owned API returns a copy for callers to edit.
pub fn pinned_schema() -> Value {
    parsed_schema()
        .expect("embedded pinned Airbyte schema is valid YAML")
        .clone()
}

#[cfg(feature = "airbyte-import")]
/// Number of definitions in the embedded pinned declarative component schema.
pub fn pinned_schema_definition_count() -> usize {
    pinned_schema()
        .get("definitions")
        .and_then(Value::as_object)
        .map_or(0, serde_json::Map::len)
}

#[cfg(feature = "airbyte-import")]
/// SHA-256 of the embedded pinned schema artifact bytes.
pub fn pinned_schema_sha256() -> String {
    sha256(SCHEMA_YAML.as_bytes())
}

#[cfg(feature = "airbyte-import")]
/// Every `type` value a component in the pinned schema can declare. This is the
/// same set preflight uses to recognise typed components.
pub fn schema_component_types() -> BTreeSet<String> {
    component_types(&pinned_schema())
}

/// The component type preflight assigns to an object without `type` found in
/// `field` of a `parent` component, when there is one.
pub fn default_component_type(parent: &str, field: &str) -> Option<&'static str> {
    manifest::default_type(parent, field)
}

#[cfg(feature = "airbyte-import")]
pub(crate) fn component_types(schema: &Value) -> BTreeSet<String> {
    schema
        .get("definitions")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .flat_map(|(_, definition)| {
            definition
                .pointer("/properties/type/enum")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
        })
        .collect()
}

pub(crate) fn inspect_components(value: &Value, path: &str, errors: &mut Vec<Diagnostic>) {
    match value {
        Value::Object(object) => {
            if let Some(component) = object.get("type").and_then(Value::as_str)
                && is_known_component(component)
                && !SUPPORTED_COMPONENTS.contains(&component)
                && !(path == "/spec" && component == "Spec")
                // A registered extension runs only after an explicit adaptation (see `extensions`).
                && crate::extensions::Extension::of(object).is_none()
            {
                errors.push(diagnostic(
                    "RNL-MANIFEST-COMPONENT-UNSUPPORTED",
                    "source",
                    path,
                    "Source uses a component not supported by Runnel.",
                ));
            }
            for (key, child) in object {
                if manifest::metadata_field(object.get("type").and_then(Value::as_str), key)
                    || (path == "/spec" && key == "type")
                    || request_map(object.get("type").and_then(Value::as_str), key)
                {
                    continue;
                }
                inspect_components(
                    child,
                    &format!("{path}/{}", key.replace('~', "~0").replace('/', "~1")),
                    errors,
                );
            }
        }
        Value::Array(items) => {
            for (index, child) in items.iter().enumerate() {
                inspect_components(child, &format!("{path}/{index}"), errors);
            }
        }
        _ => {}
    }
}

fn reject_component(path: &str, errors: &mut Vec<Diagnostic>) {
    errors.push(diagnostic(
        "RNL-MANIFEST-COMPONENT-UNSUPPORTED",
        "source",
        path,
        "Component uses behavior outside Runnel's approved compatibility subset.",
    ));
}

/// The source-wide facts the semantic rules read.
struct Rules<'a> {
    secret_references: &'a BTreeSet<String>,
    config: &'a Map<String, Value>,
    /// Children a selective authenticator leaves out: validated
    /// structurally only, so their credentials need not exist.
    unselected: crate::execution::Unselected<'a>,
}

pub(crate) fn validate_component_semantics(
    value: &Value,
    path: &str,
    secret_references: &BTreeSet<String>,
    config: &Map<String, Value>,
    errors: &mut Vec<Diagnostic>,
) {
    let rules = Rules {
        secret_references,
        config,
        unselected: unselected_authenticators(value, config),
    };
    semantics(value, path, &rules, errors);
}

fn push_issue(issue: AuthIssue, path: &str, errors: &mut Vec<Diagnostic>) {
    errors.push(diagnostic(issue.code(), "source", path, issue.message()));
}

fn push_backoff_issue(issue: BackoffIssue, path: &str, errors: &mut Vec<Diagnostic>) {
    errors.push(diagnostic(issue.code(), "source", path, issue.message()));
}

fn push_budget_issue(issue: BudgetIssue, path: &str, errors: &mut Vec<Diagnostic>) {
    errors.push(diagnostic(issue.code(), "source", path, issue.message()));
}

fn validate_dpath_config(
    value: &Value,
    path: &str,
    config: &Map<String, Value>,
    errors: &mut Vec<Diagnostic>,
) {
    let mut reject = || reject_component(path, errors);
    let Some(object) = value.as_object() else {
        reject();
        return;
    };
    if object
        .keys()
        .any(|key| !["type", "field_path", "validation_strategy"].contains(&key.as_str()))
    {
        reject();
        return;
    }
    let Some(path_parts) = object
        .get("field_path")
        .and_then(Value::as_array)
        .filter(|parts| !parts.is_empty() && parts.len() <= 64)
    else {
        reject();
        return;
    };
    let mut field_path = Vec::with_capacity(path_parts.len());
    for part in path_parts {
        let Some(part) = part.as_str().filter(|part| {
            !part.is_empty()
                && !part.contains(['{', '}', '?', '[', ']'])
                && (!part.contains('*') || *part == "*")
        }) else {
            reject();
            return;
        };
        field_path.push(part);
    }
    let Some(strategy) = object.get("validation_strategy").and_then(Value::as_object) else {
        reject();
        return;
    };
    if strategy
        .keys()
        .any(|key| !["type", "base_schema"].contains(&key.as_str()))
        || strategy.get("type").and_then(Value::as_str) != Some("ValidateAdheresToSchema")
    {
        reject();
        return;
    }
    let Some(schema_value) = strategy.get("base_schema") else {
        reject();
        return;
    };
    let schema = match schema_value {
        Value::Object(_) => schema_value.clone(),
        Value::String(text) if !text.contains("{{") => match serde_json::from_str::<Value>(text) {
            Ok(schema) => schema,
            Err(_) => {
                reject();
                return;
            }
        },
        _ => {
            reject();
            return;
        }
    };
    if !schema_has_only_local_refs(&schema) {
        reject();
        return;
    }
    let Ok(validator) = jsonschema::validator_for(&schema) else {
        reject();
        return;
    };
    let mut matches = Vec::new();
    let mut visited = 0;
    let config_value = Value::Object(config.clone());
    if !config_values_at_path(&config_value, &field_path, &mut matches, &mut visited) {
        errors.push(diagnostic(
            "RNL-RUN-BUDGET",
            "source",
            path,
            "Declared configuration validation exceeded its bounded match limit.",
        ));
        return;
    }
    for value in matches {
        let parsed;
        let value = if let Value::String(text) = value {
            let Ok(decoded) = serde_json::from_str::<Value>(text) else {
                config_validation_failed(errors);
                return;
            };
            parsed = decoded;
            &parsed
        } else {
            value
        };
        if validator.validate(value).is_err() {
            config_validation_failed(errors);
            return;
        }
    }
}

fn schema_has_only_local_refs(schema: &Value) -> bool {
    let mut pending = vec![schema];
    while let Some(value) = pending.pop() {
        match value {
            Value::Object(fields) => {
                if fields
                    .get("$ref")
                    .and_then(Value::as_str)
                    .is_some_and(|reference| !reference.starts_with('#'))
                {
                    return false;
                }
                pending.extend(fields.values());
            }
            Value::Array(items) => pending.extend(items),
            _ => {}
        }
    }
    true
}

fn config_validation_failed(errors: &mut Vec<Diagnostic>) {
    errors.push(diagnostic(
        "RNL-SOURCE-CONFIG-INVALID",
        "pipeline",
        "/config",
        "A source-declared configuration validation failed.",
    ));
}

/// Resolve a bounded dpath subset; missing keys skip validation, as in the
/// Airbyte CDK. A wildcard visits object values and array elements.
fn config_values_at_path<'a>(
    value: &'a Value,
    path: &[&str],
    matches: &mut Vec<&'a Value>,
    visited: &mut usize,
) -> bool {
    const MAX_DPATH_NODES: usize = 10_000;
    *visited += 1;
    if *visited > MAX_DPATH_NODES {
        return false;
    }
    if path.is_empty() {
        if matches.len() >= MAX_DPATH_NODES {
            return false;
        }
        matches.push(value);
        return true;
    }
    if path[0] == "*" {
        let children: Box<dyn Iterator<Item = &Value> + '_> = match value {
            Value::Array(items) => Box::new(items.iter()),
            Value::Object(fields) => Box::new(fields.values()),
            _ => return true,
        };
        for child in children {
            if !config_values_at_path(child, &path[1..], matches, visited) {
                return false;
            }
        }
        return true;
    }
    let next = if let Some(items) = value.as_array() {
        path[0]
            .parse::<usize>()
            .ok()
            .and_then(|index| items.get(index))
    } else {
        value.get(path[0])
    };
    next.is_none_or(|next| config_values_at_path(next, &path[1..], matches, visited))
}

fn semantics(value: &Value, path: &str, rules: &Rules<'_>, errors: &mut Vec<Diagnostic>) {
    let secret_references = rules.secret_references;
    let config = rules.config;
    // A reusable definition only an unselected child uses never runs.
    if path.starts_with("/definitions/") && rules.unselected.skips(value, path) {
        return;
    }
    match value {
        Value::Object(object) => {
            match object.get("type").and_then(Value::as_str) {
                Some("DpathValidator") => validate_dpath_config(value, path, config, errors),
                Some("FileUploader") => crate::files::check_file_uploader(value, path, errors),
                Some("HttpRequester") => {
                    if crate::execution::parse_requester_transport(object).is_err() {
                        reject_component(path, errors);
                    }
                    let method = object
                        .get("http_method")
                        .and_then(Value::as_str)
                        .unwrap_or("GET");
                    let request_body = object.get("request_body");
                    let json_body = request_body
                        .and_then(|body| body.get("value"))
                        .or_else(|| object.get("request_body_json"))
                        // An empty object sends no body, on any method.
                        .filter(|body| {
                            request_body.is_some() || !body.as_object().is_some_and(Map::is_empty)
                        });
                    let typed_body_valid = request_body.is_none_or(|body| {
                        let Some(value) = body.get("value") else {
                            return false;
                        };
                        let keys_valid = body.as_object().is_some_and(|fields| {
                            fields
                                .keys()
                                .all(|key| matches!(key.as_str(), "type" | "value"))
                        });
                        keys_valid
                            && match body.get("type").and_then(Value::as_str) {
                                Some("RequestBodyJsonObject") => value.is_object(),
                                Some("RequestBodyGraphQL") => {
                                    value.is_object()
                                        && value.get("query").is_some_and(Value::is_string)
                                }
                                Some("RequestBodyUrlEncodedForm") => value
                                    .as_object()
                                    .is_some_and(|fields| fields.values().all(Value::is_string)),
                                Some("RequestBodyPlainText") => value.is_string(),
                                _ => false,
                            }
                    });
                    if !matches!(method, "GET" | "POST")
                        // The older form body: a map of scalars, and the only body there is.
                        || object.get("request_body_data").is_some_and(|data| {
                            !data.is_string()
                                && !data.as_object().is_some_and(|fields| {
                                fields.values().all(|v| {
                                    matches!(v, Value::String(_) | Value::Number(_) | Value::Bool(_))
                                })
                            }) || request_body.is_some()
                                || object.contains_key("request_body_json")
                        })
                        || (request_body.is_some()
                            && (object.contains_key("request_body_json") || !typed_body_valid))
                        || json_body.is_some_and(|body| !body.is_object() && !body.is_string())
                    {
                        reject_component(path, errors);
                    }
                    let endpoint = object
                        .get("url")
                        .or_else(|| object.get("url_base"))
                        .and_then(Value::as_str);
                    // A literal `https://` origin, or a config-only template that renders to
                    // one (`{{ config['region']['url_base'] }}`); compilation applies the same
                    // check to the rendered URL and refuses a secret key in it.
                    // A reusable fragment under `definitions` may hold a placeholder
                    // (`url: OVERRIDE_ME`): it never runs as written, and the stream that
                    // uses it overrides the URL or fails to compile.
                    // A fragment may also name no URL at all (a provider's `base_requester` holds
                    // only an authenticator and parameters; the stream gives the `url_base`).
                    let placeholder = path.starts_with("/definitions/")
                        && endpoint.is_none_or(|url| {
                            !url.contains("://") && !url.contains("{{") && !url.contains('/')
                        });
                    let download_form = endpoint == Some("")
                        && object
                            .get("path")
                            .and_then(Value::as_str)
                            .is_some_and(crate::execution::is_download_target);
                    if !placeholder
                        && !download_form
                        && endpoint.is_none_or(|url| {
                            !url.starts_with("https://")
                            && !url.starts_with("http://")
                            // An async download requester takes its URL whole from the
                            // job's download target; the compiler applies its own checks.
                            && !crate::execution::is_download_target(url)
                            && !config_url_renders_https(url, config, secret_references)
                        })
                    {
                        reject_component(path, errors);
                    }
                    if let Some(declared) = object.get("authenticator")
                        // A failed selection has its own diagnostic.
                        && let Ok(auth) = effective_authenticator(declared, config)
                    {
                        let is_secret = |key: &str| secret_references.contains(key);
                        let requester = crate::execution::fragment_requester(object, path);
                        match auth_check(auth, &requester, config, &is_secret) {
                            Err(issue) => {
                                push_issue(issue, &format!("{path}/authenticator"), errors)
                            }
                            Ok(Some((header, name))) if option_taken(object, header, &name) => {
                                errors.push(diagnostic("RNL-AUTH-OPTION-COLLISION", "source", path, "Token authentication conflicts with a request option; remove one of the duplicate fields."));
                            }
                            Ok(_) => {}
                        }
                        match auth.get("type").and_then(Value::as_str) {
                            Some("ApiKeyAuthenticator") => {
                                let token = auth.get("api_token").and_then(Value::as_str);
                                let key = token.and_then(config_reference_path);
                                let all_mapped = crate::execution::api_key_secrets_mapped(
                                    token,
                                    secret_references,
                                );
                                if !all_mapped
                                    || key.is_none_or(|name| !secret_references.contains(&name))
                                {
                                    errors.push(diagnostic("RNL-SECRET-REFERENCE-REQUIRED", "pipeline", "/secrets", "API key authentication must map its config field to a secret reference."));
                                }
                                let inject = auth.get("inject_into");
                                let (location, field) = if let Some(inject) = inject {
                                    (
                                        inject.get("inject_into").and_then(Value::as_str),
                                        inject.get("field_name").and_then(Value::as_str),
                                    )
                                } else {
                                    (
                                        auth.get("header").map(|_| "header"),
                                        auth.get("header").and_then(Value::as_str),
                                    )
                                };
                                if api_key_in_body(auth) {
                                    // The shared check covers body injection.
                                } else if !matches!(location, Some("header" | "request_parameter"))
                                    || field.is_none_or(str::is_empty)
                                {
                                    reject_component(&format!("{path}/authenticator"), errors);
                                } else if location == Some("header")
                                    && field.is_some_and(|name| {
                                        !name.contains(['{', '}'])
                                            && !crate::execution::credential_header_ok(name)
                                    })
                                {
                                    push_issue(
                                        AuthIssue::HeaderName,
                                        &format!("{path}/authenticator"),
                                        errors,
                                    );
                                } else if let Some(field) = field {
                                    let collision = match location {
                                        Some("header") => object
                                            .get("request_headers")
                                            .and_then(Value::as_object)
                                            .is_some_and(|headers| {
                                                headers
                                                    .keys()
                                                    .any(|name| name.eq_ignore_ascii_case(field))
                                            }),
                                        Some("request_parameter") => object
                                            .get("request_parameters")
                                            .and_then(Value::as_object)
                                            .is_some_and(|parameters| {
                                                parameters.contains_key(field)
                                            }),
                                        _ => false,
                                    };
                                    if collision {
                                        errors.push(diagnostic("RNL-AUTH-OPTION-COLLISION", "source", path, "API-key injection conflicts with a request option; remove one of the duplicate fields."));
                                    }
                                }
                            }
                            Some("BasicHttpAuthenticator") => {
                                for field in ["username", "password"] {
                                    let text = auth.get(field).and_then(Value::as_str);
                                    // The compiler's rules: a user name may be a plain config
                                    // value, and a one-character password is a placeholder.
                                    let plain_username = field == "username"
                                        && text
                                            .and_then(|t| {
                                                crate::expression::Template::parse(t).ok()
                                            })
                                            .and_then(|t| t.sole_config_path())
                                            .is_some_and(|key| {
                                                crate::secret_paths::lookup(config, &key).is_some()
                                            });
                                    let placeholder = field == "password"
                                        && text.is_some_and(|text| {
                                            crate::execution::password_placeholder(text)
                                                || crate::execution::undefined_password(
                                                    text,
                                                    config,
                                                    |key| secret_references.contains(key),
                                                )
                                        });
                                    // Text in the manifest names the user when the password is a secret
                                    // reference (`api` beside the key).
                                    let literal_username = field == "username"
                                        && text.is_some_and(crate::execution::literal_user)
                                        && auth
                                            .get("password")
                                            .and_then(Value::as_str)
                                            .and_then(config_reference_path)
                                            .is_some_and(|key| secret_references.contains(&key));
                                    let required = field == "username"
                                        || text.is_some_and(|value| !value.is_empty());
                                    if required
                                        && !plain_username
                                        && !placeholder
                                        && !literal_username
                                    {
                                        require_auth_secret(
                                            auth.get(field),
                                            secret_references,
                                            errors,
                                        );
                                    }
                                }
                                if has_authorization_header(object) {
                                    errors.push(diagnostic("RNL-AUTH-OPTION-COLLISION", "source", path, "Basic authentication conflicts with an Authorization request header; remove the duplicate header."));
                                }
                            }
                            Some("BearerAuthenticator") => {
                                require_auth_secret(
                                    auth.get("api_token"),
                                    secret_references,
                                    errors,
                                );
                                if has_authorization_header(object) {
                                    errors.push(diagnostic("RNL-AUTH-OPTION-COLLISION", "source", path, "Bearer authentication conflicts with an Authorization request header; remove the duplicate header."));
                                }
                            }
                            Some("OAuthAuthenticator") if has_authorization_header(object) => {
                                errors.push(diagnostic("RNL-AUTH-OPTION-COLLISION", "source", path, "OAuth authentication conflicts with an Authorization request header; remove the duplicate header."));
                            }
                            _ => {}
                        }
                    }
                }
                Some("ApiKeyAuthenticator") => {
                    let has_header = object.get("header").is_some();
                    let has_inject = object.get("inject_into").is_some();
                    if has_header == has_inject {
                        reject_component(path, errors);
                    }
                    if let Some(inject) = object.get("inject_into")
                        && !matches!(
                            inject.get("inject_into").and_then(Value::as_str),
                            Some("header" | "request_parameter" | "body_json" | "body_data")
                        )
                    {
                        reject_component(path, errors);
                    }
                }
                Some("SelectiveAuthenticator") => {
                    if let Err(issue) = selected_authenticator(value, config) {
                        push_issue(issue, path, errors);
                    }
                }
                Some("SimpleRetriever") => {
                    // An API key and a cursor token in one body field collide.
                    fn body_field(o: Option<&Value>) -> Option<&str> {
                        o.filter(|o| {
                            o.get("inject_into").and_then(Value::as_str) == Some("body_json")
                        })
                        .and_then(|o| o.get("field_name"))
                        .and_then(Value::as_str)
                    }
                    let key_field = object
                        .get("requester")
                        .and_then(|q| q.get("authenticator"))
                        .and_then(|a| effective_authenticator(a, config).ok())
                        .filter(|a| {
                            a.get("type").and_then(Value::as_str) == Some("ApiKeyAuthenticator")
                        })
                        .and_then(|a| body_field(a.get("inject_into")));
                    let token_field = object
                        .get("paginator")
                        .and_then(|p| body_field(p.get("page_token_option")));
                    if key_field.is_some() && key_field == token_field {
                        errors.push(diagnostic("RNL-AUTH-OPTION-COLLISION", "source", path, "API-key body injection conflicts with the cursor token body field; remove one of the duplicate fields."));
                    }
                }
                Some("OAuthAuthenticator") => {
                    oauth::validate_oauth(object, path, secret_references, config, errors);
                }
                Some("RequestOption")
                    if match object.get("inject_into").and_then(Value::as_str) {
                        Some("header" | "request_parameter") => false,
                        // A JSON body field: the compiler's own reading of it decides.
                        Some("body_json") => !crate::execution::body_option_valid(value),
                        // A form field is for request options; a credential stays out of a form.
                        Some("body_data") => {
                            path.contains("authenticator")
                                || !crate::execution::body_option_valid(value)
                        }
                        _ => true,
                    } =>
                {
                    reject_component(path, errors)
                }
                Some("DpathExtractor") => {
                    if field_path_refused(object, config, secret_references) {
                        reject_component(path, errors);
                    }
                }
                Some("CustomRecordExtractor")
                    if crate::extensions::Extension::of(object).is_some()
                        && field_path_refused(object, config, secret_references) =>
                {
                    reject_component(path, errors);
                }
                Some("HttpResponseFilter") => {
                    let action_ok = matches!(
                        object.get("action").and_then(Value::as_str),
                        Some(
                            "SUCCESS"
                                | "FAIL"
                                | "RETRY"
                                | "RATE_LIMITED"
                                | "IGNORE"
                                | "RESET_PAGINATION"
                                | "REDUCE_PAGE_SIZE"
                                | "SPLIT_REQUEST_WINDOW"
                                | "REFRESH_TOKEN_THEN_RETRY"
                        )
                    );
                    // Statuses are optional now that a predicate or a message can match; when present
                    // they must be a list of numbers (empty: the filter matches on the rest).
                    let codes_ok = object.get("http_codes").is_none_or(|codes| {
                        codes
                            .as_array()
                            .is_some_and(|codes| codes.iter().all(Value::is_number))
                    });
                    let contains_ok = object.get("error_message_contains").is_none_or(|text| {
                        text.as_str().is_some_and(|t| {
                            t.is_empty() || crate::execution::message_fragment_ok(t)
                        })
                    });
                    let predicate_ok = object.get("predicate").is_none_or(|predicate| {
                        predicate.as_str().is_some_and(|text| {
                            text.trim().is_empty()
                                || crate::execution::response_predicate(text).is_ok()
                        })
                    });
                    // The same bounds `retry::rules` enforces when it compiles the filter.
                    let message_ok = object.get("error_message").is_none_or(|message| {
                        message.as_str().is_some_and(|text| {
                            text.len() <= 4096
                                && !text
                                    .chars()
                                    .any(|c| c.is_control() && !matches!(c, '\n' | '\t'))
                        })
                    });
                    let failure_type_ok = object.get("failure_type").is_none_or(|kind| {
                        matches!(
                            kind.as_str(),
                            Some("system_error" | "config_error" | "transient_error")
                        )
                    });
                    if !action_ok
                        || !codes_ok
                        || !predicate_ok
                        || !message_ok
                        || !failure_type_ok
                        || !contains_ok
                    {
                        reject_component(path, errors);
                    }
                }
                Some(
                    "ConstantBackoffStrategy"
                    | "ExponentialBackoffStrategy"
                    | "WaitTimeFromHeader"
                    | "WaitTimeFromResponse"
                    | "WaitUntilTimeFromHeader",
                ) => {
                    let references =
                        crate::execution::SecretRefs::from_reference_set(secret_references);
                    let is_secret = |key: &str| references.contains_key(key);
                    if let Err(issue) = check_backoff(value, config, &is_secret) {
                        push_backoff_issue(issue, path, errors);
                    }
                }
                Some("DefaultErrorHandler")
                    if object
                        .get("backoff_strategies")
                        .and_then(Value::as_array)
                        .is_some_and(|strategies| !backoff_count_ok(strategies.len())) =>
                {
                    push_backoff_issue(BackoffIssue::Unsupported, path, errors);
                }
                Some("HTTPAPIBudget") => {
                    let is_secret = |key: &str| secret_references.contains(key);
                    if let Err(issue) = check_api_budget(value, config, &is_secret) {
                        push_budget_issue(issue, path, errors);
                    }
                }
                Some("ConcurrencyLevel") => {
                    let secret_keys = secret_references.iter().cloned().collect();
                    if crate::execution::concurrency::resolve_concurrency_level(
                        value,
                        config,
                        &secret_keys,
                    )
                    .is_err()
                    {
                        reject_component(path, errors);
                    }
                }
                Some("DefaultPaginator") => {
                    let token = object.get("page_token_option");
                    let token_type = token
                        .and_then(|token| token.get("type"))
                        .and_then(Value::as_str);
                    match paginator_strategy(object) {
                        Some("PageIncrement" | "OffsetIncrement")
                            if token_type != Some("RequestPath") => {}
                        // The cursor token may also be a top-level body (JSON or form)
                        // field or, with `RequestPath`, the whole next-page URL.
                        // With no token option the cursor is never sent: one page, or a
                        // stop (asking for a second page fails the run).
                        Some("CursorPagination") if token.is_none() => {}
                        Some("CursorPagination")
                            if token_type == Some("RequestPath")
                                || matches!(
                                    token
                                        .and_then(|t| t.get("inject_into"))
                                        .and_then(Value::as_str),
                                    Some(
                                        "request_parameter" | "header" | "body_json" | "body_data"
                                    )
                                ) => {}
                        _ => reject_component(path, errors),
                    }
                }
                _ => {}
            }
            for (key, child) in object {
                if manifest::metadata_field(object.get("type").and_then(Value::as_str), key)
                    || request_map(object.get("type").and_then(Value::as_str), key)
                {
                    continue;
                }
                let kind = object.get("type").and_then(Value::as_str);
                // The paginator rule above already checked the cursor token option.
                if kind == Some("DefaultPaginator")
                    && key == "page_token_option"
                    && paginator_strategy(object) == Some("CursorPagination")
                {
                    continue;
                }
                // The shared authenticator check covers API-key body injection.
                if kind == Some("ApiKeyAuthenticator")
                    && key == "inject_into"
                    && api_key_in_body(value)
                {
                    continue;
                }
                let child_path = format!("{path}/{}", key.replace('~', "~0").replace('/', "~1"));
                // Only the selected child must satisfy its credential rules.
                if kind == Some("SelectiveAuthenticator") && key == "authenticators" {
                    if let Ok((name, selected)) = selected_authenticator(value, config) {
                        let name = name.replace('~', "~0").replace('/', "~1");
                        semantics(selected, &format!("{child_path}/{name}"), rules, errors);
                    }
                    continue;
                }
                semantics(child, &child_path, rules, errors);
            }
        }
        Value::Array(items) => {
            for (index, child) in items.iter().enumerate() {
                semantics(child, &format!("{path}/{index}"), rules, errors);
            }
        }
        _ => {}
    }
}

/// Whether a `field_path` holds a part the compiler refuses: one that is not text, or a template
/// that does not render from the config. The compiler's check is the authority; this keeps the
/// validation from refusing a config template the compiler accepts.
fn field_path_refused(
    object: &Map<String, Value>,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
) -> bool {
    let is_secret = |key: &str| secret_references.contains(key);
    object
        .get("field_path")
        .and_then(Value::as_array)
        .is_some_and(|parts| {
            parts.iter().any(|part| match part.as_str() {
                None => true,
                Some(text) => {
                    text.contains(['{', '}'])
                        && crate::execution::config_path_part(text, config, &is_secret).is_err()
                }
            })
        })
}

fn paginator_strategy(paginator: &Map<String, Value>) -> Option<&str> {
    paginator
        .get("pagination_strategy")
        .and_then(|strategy| strategy.get("type"))
        .and_then(Value::as_str)
}

/// Request maps hold names and values, never components.
pub(crate) fn request_map(component: Option<&str>, key: &str) -> bool {
    match component {
        Some("HttpRequester") => matches!(
            key,
            "request_parameters" | "request_headers" | "request_body_json" | "request_body"
        ),
        Some("OAuthAuthenticator") => {
            matches!(key, "refresh_request_body" | "refresh_request_headers")
        }
        Some("JwtAuthenticator") => {
            matches!(key, "additional_jwt_headers" | "additional_jwt_payload")
        }
        _ => false,
    }
}

/// Whether `url` is a template over non-secret config that renders, against `config`, to an
/// `https://` URL.
fn config_url_renders_https(
    url: &str,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
) -> bool {
    let Ok(template) = crate::expression::Template::parse(url) else {
        return false;
    };
    // Filters and `or` are the CDK's own Jinja; the rendered URL is what is checked.
    if !template.config_only() || template.reads_clock() {
        return false;
    }
    // A secret may follow the origin as one plain read (a path of its own), as the compiler allows.
    let mut config = config.clone();
    if template
        .config_keys()
        .iter()
        .any(|key| secret_references.contains(key))
    {
        let refs = crate::execution::SecretRefs::from_reference_set(secret_references);
        if template.plain_secret_reads(&refs).is_none()
            || !template
                .opening_origin_read()
                .is_some_and(|read| !secret_references.contains(&read))
        {
            return false;
        }
        for key in &secret_references.clone() {
            crate::secret_paths::insert(&mut config, key, "secret-reference".into());
        }
    }
    let config = &config;
    let empty = Map::new();
    let context = crate::expression::Context {
        config,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: chrono::DateTime::UNIX_EPOCH,
    };
    template
        .render(&context)
        .is_ok_and(|rendered| rendered.starts_with("https://") || rendered.starts_with("http://"))
}

fn require_auth_secret(
    value: Option<&Value>,
    secret_references: &BTreeSet<String>,
    errors: &mut Vec<Diagnostic>,
) {
    let key = value
        .and_then(Value::as_str)
        .and_then(config_reference_path);
    if key.is_none_or(|key| !secret_references.contains(&key)) {
        errors.push(diagnostic(
            "RNL-SECRET-REFERENCE-REQUIRED",
            "pipeline",
            "/secrets",
            "Authentication credentials must map to Runnel secret references.",
        ));
    }
}

/// Whether the requester's own headers (case-insensitively) or query
/// parameters already use a credential location.
fn option_taken(requester: &Map<String, Value>, header: bool, name: &str) -> bool {
    let map = if header {
        "request_headers"
    } else {
        "request_parameters"
    };
    requester
        .get(map)
        .and_then(Value::as_object)
        .is_some_and(|entries| {
            entries.keys().any(|key| {
                if header {
                    key.eq_ignore_ascii_case(name)
                } else {
                    key == name
                }
            })
        })
}

fn has_authorization_header(requester: &Map<String, Value>) -> bool {
    requester
        .get("request_headers")
        .and_then(Value::as_object)
        .is_some_and(|headers| {
            headers
                .keys()
                .any(|header| header.eq_ignore_ascii_case("authorization"))
        })
}

#[cfg(test)]
#[path = "../tests/unit/components/tests.rs"]
mod tests;

#[cfg(all(test, feature = "airbyte-import"))]
#[path = "../tests/unit/components/cache.rs"]
mod cache_tests;
