//! Configuration validation across the source, pipeline, and destination:
//! inline-secret scans, secret references, stream selection and descriptors,
//! schedules, destination settings, and the selected cursor identity.
use crate::diagnostics::{Diagnostic, diagnostic};
use crate::document::{reject_unknown_fields, semantic_sha256};
use crate::{dedup, destinations, execution, manifest, mapping};
use serde_json::{Map, Value};
use std::collections::BTreeSet;

/// Cloud Scheduler's five-field Unix cron subset: numeric values, `*`, lists,
/// ranges, and steps. Names and extensions are deliberately excluded so the
/// same expression has the same meaning in validation and Cloud Scheduler.
pub(crate) fn valid_schedule(schedule: &str) -> bool {
    let bounds = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 7)];
    let fields: Vec<_> = schedule.split_ascii_whitespace().collect();
    fields.len() == bounds.len()
        && fields.iter().zip(bounds).all(|(field, (min, max))| {
            !field.is_empty()
                && field.split(',').all(|item| {
                    let mut step_parts = item.split('/');
                    let base = step_parts.next().unwrap_or_default();
                    let step_ok = step_parts
                        .next()
                        .is_none_or(|step| step.parse::<u32>().is_ok_and(|n| n > 0 && n <= max));
                    if step_parts.next().is_some() || !step_ok {
                        return false;
                    }
                    if base == "*" {
                        return true;
                    }
                    if let Some((start, end)) = base.split_once('-') {
                        let (Ok(start), Ok(end)) = (start.parse::<u32>(), end.parse::<u32>())
                        else {
                            return false;
                        };
                        return start >= min
                            && start <= max
                            && end >= min
                            && end <= max
                            && start < end;
                    }
                    base.parse::<u32>().is_ok_and(|n| n >= min && n <= max)
                })
        })
}

pub(crate) fn secret_key(name: &str) -> bool {
    let key = name.to_ascii_lowercase().replace(['-', '_'], "");
    [
        "password",
        "secret",
        "token",
        "apikey",
        "clientsecret",
        "privatekey",
    ]
    .iter()
    .any(|needle| key.contains(needle))
}

/// Whether the query of a URL written in a template (`...?scope=x&grant_type=y`) names no
/// credential-like parameter. A text with no `?` has no query.
fn endpoint_query_names_safe(text: &str) -> bool {
    let Some((_, query)) = text.split_once('?') else {
        return true;
    };
    let query = query.split(['\'', '"', '}', ' ']).next().unwrap_or("");
    query
        .split('&')
        .filter_map(|pair| pair.split('=').next())
        .all(|name| !name.is_empty() && !secret_key(name))
}

/// An `https` (or, for a host `insecure_http_hosts` lists, `http`) URL with no userinfo,
/// fragment, or credential-like query parameter.
fn plain_https_address(text: &str) -> bool {
    url::Url::parse(text).is_ok_and(|url| {
        matches!(url.scheme(), "https" | "http")
            && url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none()
            && url.query_pairs().all(|(name, _)| !secret_key(&name))
    })
}

/// `has_config_interpolation`, also for a read whose default is empty
/// (`config.get('credentials', {}).get('client_secret', '')`): an empty default carries no
/// credential, and the read is the same one without it.
fn has_config_interpolation_or_empty_default(value: &str) -> bool {
    if has_config_interpolation(value) {
        return true;
    }
    let bare = value
        .replace(", ''", "")
        .replace(", \"\"", "")
        .replace(",''", "")
        .replace(", {}", "");
    if bare == value {
        return false;
    }
    if has_config_interpolation(&bare) {
        return true;
    }
    // A chain of reads (`config.get('a').get('b')`) that names exactly one path and nothing else.
    let trimmed = bare.trim();
    trimmed.starts_with("{{")
        && trimmed.ends_with("}}")
        && trimmed.matches("{{").count() == 1
        && crate::expression::Template::parse(trimmed).is_ok_and(|parsed| {
            parsed
                .whole_config_reads()
                .is_some_and(|reads| reads.len() == 1)
        })
}

fn has_config_interpolation(value: &str) -> bool {
    // `json_loads(config[...])['field']` is a read of that config field too.
    if crate::expression::Template::parse(value)
        .is_ok_and(|parsed| parsed.sole_json_field().is_some())
    {
        return true;
    }
    // A walk into an object field is still a whole-value reference: the first key is the
    // one a secret reference covers, and every check that looks at it still sees the read.
    if crate::expression::Template::parse(value).is_ok_and(|parsed| {
        parsed
            .sole_config_path()
            .is_some_and(|path| path.contains('.'))
    }) {
        return true;
    }
    // `{{ config.name }}`, the attribute form of `config['name']`.
    if crate::expression::Template::parse(value)
        .is_ok_and(|parsed| parsed.sole_config_path().is_some())
        && value.trim().starts_with("{{ config.")
    {
        return true;
    }
    // A plain read of one key, whatever its spacing or spelling. `sole_config_path` is `None`
    // for a read with a default (`config.get('k', 'literal')`) and for text around the read,
    // either of which could carry a literal credential.
    crate::expression::Template::parse(value).is_ok_and(|parsed| {
        parsed.sole_config_path().is_some()
            && value.trim().starts_with("{{")
            && value.trim().ends_with("}}")
    })
}

/// Where a value sits in a source manifest, for the inline-secret scan.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Position {
    /// A component, or a field of one.
    Component,
    /// A direct entry of the root `definitions` map: a reusable component.
    Definition,
    /// A requester's `request_auth`.
    Auth,
    /// The `token_rotation` of an authenticator-position OAuth.
    Updater,
    /// The `authenticators` map of an authenticator-position selective
    /// authenticator: names, each holding an authenticator.
    AuthMap,
    /// The `request_authentication` of an authenticator-position session
    /// token authenticator.
    SessionInjection,
    /// A request map or other data: never structure, whatever its keys say.
    Data,
}

/// `OAuth2Auth` fields that hold names, an endpoint, formats, or
/// error classifiers, never credentials. Unknown fields are scanned.
const OAUTH_STRUCTURE: &[&str] = &[
    "client_id_name",
    "client_secret_name",
    "refresh_token_name",
    "access_token_name",
    "expires_in_name",
    "grant_type_name",
    "grant_type",
    "token_refresh_endpoint",
    "token_expiry_date",
    "token_expiry_date_format",
    "refresh_token_error_status_codes",
    "refresh_token_error_key",
    "refresh_token_error_values",
    "refresh_token_error_messages",
    "token_rotation",
];

/// Token-authenticator fields whose names look like credentials but hold
/// durations, flags, paths, or response keys.
const TOKEN_AUTH_STRUCTURE: &[(&str, &str)] = &[
    ("JwtAuth", "token_duration"),
    ("JwtAuth", "base64_encode_secret_key"),
    ("SessionTokenAuth", "session_token_path"),
    ("LegacySessionTokenAuth", "session_token_response_key"),
];

/// `token_rotation` fields that hold names and config paths.
const UPDATER_STRUCTURE: &[&str] = &[
    "refresh_token_name",
    "access_token_config_path",
    "refresh_token_config_path",
    "token_expiry_date_config_path",
    "refresh_token_error_status_codes",
    "refresh_token_error_key",
    "refresh_token_error_values",
];

pub(crate) fn inspect_inline_secrets(
    value: &Value,
    document: &'static str,
    path: &str,
    errors: &mut Vec<Diagnostic>,
) {
    scan_inline_secrets(value, document, path, Position::Component, errors);
}

fn scan_inline_secrets(
    value: &Value,
    document: &'static str,
    path: &str,
    position: Position,
    errors: &mut Vec<Diagnostic>,
) {
    let source = document == "source";
    match value {
        Value::Object(object) => {
            let component = object
                .get("type")
                .and_then(Value::as_str)
                .filter(|_| source && position != Position::Data);
            // Only an OAuth object in an authenticator position has
            // structure; a look-alike in a request map is data.
            let authenticator = matches!(position, Position::Auth | Position::Definition);
            let oauth = component == Some("OAuth2Auth") && authenticator;
            for (key, child) in object {
                let child_path = format!("{path}/{}", key.replace('~', "~0").replace('/', "~1"));
                if (document == "pipeline" && key == "secrets")
                    || (component.is_some()
                        && manifest::metadata_field(component, key)
                        && !(component == Some("OAuth2Auth")
                            && key == "refresh_token_error_messages"
                            && !oauth))
                    || (document == "destination"
                        && matches!(key.as_str(), "schema" | "stream_schemas"))
                {
                    continue;
                }
                let structural = (component == Some("Paginator")
                    && key == "paging_token")
                    || (component == Some("TokenCursor")
                        && matches!(key.as_str(), "token_option" | "token_path" | "initial_token"))
                    || (oauth
                        && OAUTH_STRUCTURE.contains(&key.as_str())
                        // A query or userinfo can carry a literal credential.
                        && !(key == "token_refresh_endpoint"
                            && child.as_str().is_some_and(|url| {
                                url.contains('@') || !endpoint_query_names_safe(url)
                            })))
                    || (position == Position::Updater && UPDATER_STRUCTURE.contains(&key.as_str()))
                    // These names hold durations, flags, paths and response keys wherever the
                    // authenticator sits (a `profile_assertion` is one too).
                    || component.is_some_and(|c| TOKEN_AUTH_STRUCTURE.contains(&(c, key.as_str())))
                    // A `{{ session_token }}` template is not a credential.
                    || (position == Position::SessionInjection
                        && component == Some("ApiKey")
                        && key == "api_token"
                        && child
                            .as_str()
                            .is_some_and(crate::execution::TokenTemplate::plain))
                    // Entries of an authenticators map are names.
                    || position == Position::AuthMap
                    // A config option that is an address (`token_refresh_endpoint`, `base_url`) holds
                    // an `https` URL without userinfo or credential-like query parameters.
                    || (document == "pipeline"
                        && child.as_str().is_some_and(plain_https_address)
                        && ["endpoint", "url", "uri"]
                            .iter()
                            .any(|end| key.to_ascii_lowercase().ends_with(end)))
                    // The one-character placeholder beside an API key sent as the user name.
                    || (component == Some("BasicAuth")
                        && key == "password"
                        && child
                            .as_str()
                            .is_some_and(crate::execution::password_placeholder));
                // An API key token with literal text around the secret read is still a reference.
                let affixed_token = key == "api_token"
                    && child
                        .as_str()
                        .is_some_and(|text| crate::execution::api_key_parts(text).is_some());
                // The name of a component (`api_keys` stream, `access-token` stream,
                // `token_expired` filter) is a map key whose value is a typed component; what is
                // inside it is scanned on its own below.
                let names_a_component = source
                    && child.as_object().is_some_and(|entry| {
                        entry.get("type").and_then(Value::as_str) == Some("ManifestStream")
                            || entry.contains_key("reader")
                            // A reusable authenticator filed under its own name
                            // (`WarehouseTokenAuth`): what is inside is scanned on its own.
                            || entry
                                .get("type")
                                .and_then(Value::as_str)
                                .is_some_and(|kind| kind.ends_with("Auth"))
                            // Any other component type filed under a credential-looking name. A
                            // value in a request map is data, not a component.
                            || (position != Position::Data
                                && entry
                                    .get("type")
                                    .and_then(Value::as_str)
                                    .is_some_and(crate::components::is_known_component))
                    });
                // A pagination strategy holds no credential: a literal in it (`initial_token`,
                // `token_field`) is a page value or a response field name.
                let pagination_literal = matches!(
                    component,
                    Some("CursorPaging" | "PageNumberPaging" | "OffsetPaging")
                ) && match child {
                    Value::Number(_) | Value::Bool(_) => true,
                    Value::String(text) => text.len() <= 256 && !text.contains(['{', '}']),
                    _ => false,
                };
                // A pipeline option that describes a token without being one: where to refresh it,
                // when it expires, what kind it is (a provider's `token_refresh_endpoint`,
                // a provider's `token_expiry_date`).
                let token_metadata = document == "pipeline" && {
                    let name = key.to_ascii_lowercase().replace(['-', '_'], "");
                    [
                        "endpoint",
                        "url",
                        "uri",
                        "expirydate",
                        "expiry",
                        "expiresat",
                        "tokentype",
                        // The model-token limits of an `enrich` block (`tokens_per_minute`,
                        // `max_tokens`, `max_input_tokens_per_item`): counts, not credentials.
                        "maxtokens",
                        "tokensperminute",
                        "tokensperitem",
                        "tokensperrun",
                        "tokensperday",
                    ]
                    .iter()
                    .any(|suffix| name.ends_with(suffix))
                };
                // A destination setting that names the secret holding a credential
                // (`password_secret: projects/p/secrets/db/versions/latest`) carries a reference,
                // not the credential: only text that a registered reference syntax accepts is let
                // through, so a literal password in the same field is still refused.
                let destination_reference = document == "destination"
                    && child
                        .as_str()
                        .is_some_and(crate::secrets::reference_is_valid);
                let inline_secret = if secret_key(key)
                    && !destination_reference
                    && !token_metadata
                    && !structural
                    && !affixed_token
                    && !names_a_component
                    && !pagination_literal
                {
                    match child.as_str() {
                        Some(secret) => {
                            !secret.trim().is_empty()
                                && !has_config_interpolation_or_empty_default(secret)
                        }
                        None => !child.is_null(),
                    }
                } else {
                    false
                };
                if inline_secret {
                    errors.push(diagnostic("RNL-INLINE-SECRET", document, &child_path, "Credential-like values must be supplied through a Runnel secret reference, not embedded in configuration."));
                }
                if source && path.is_empty() && key == "definitions" {
                    // Each entry of the root map is a reusable component.
                    if let Value::Object(entries) = child {
                        for (name, entry) in entries {
                            let entry_path = format!(
                                "{child_path}/{}",
                                name.replace('~', "~0").replace('/', "~1")
                            );
                            scan_inline_secrets(
                                entry,
                                document,
                                &entry_path,
                                Position::Definition,
                                errors,
                            );
                        }
                        continue;
                    }
                }
                let child_position = if !source {
                    Position::Component
                } else if position == Position::Definition && component.is_none() {
                    // A group of reusable components (`definitions.authenticators.*`): each
                    // member is a definition of its own.
                    Position::Definition
                } else if position == Position::Data
                    || crate::components::request_map(component, key)
                {
                    Position::Data
                } else if oauth && key == "token_rotation" {
                    Position::Updater
                } else if authenticator
                    && component == Some("SelectiveAuth")
                    && key == "authenticators"
                {
                    Position::AuthMap
                } else if authenticator
                    && component == Some("SessionTokenAuth")
                    && key == "request_authentication"
                {
                    Position::SessionInjection
                } else if position == Position::AuthMap
                    || (component == Some("Request") && key == "request_auth")
                    // A reusable fragment (`definitions.linked.Request`) has no `type` of
                    // its own, but its `request_auth` is still an authenticator.
                    || (key == "request_auth"
                        && child
                            .get("type")
                            .and_then(Value::as_str)
                            .is_some_and(|kind| kind.ends_with("Auth")))
                {
                    Position::Auth
                } else {
                    Position::Component
                };
                scan_inline_secrets(child, document, &child_path, child_position, errors);
            }
        }
        Value::Array(items) => {
            for (index, child) in items.iter().enumerate() {
                scan_inline_secrets(
                    child,
                    document,
                    &format!("{path}/{index}"),
                    position,
                    errors,
                );
            }
        }
        _ => {}
    }
}

/// The reference path a credential field names: the whole value is one config read
/// (`config['api_key']`, or `config['credentials']['client_secret']` for a leaf of an
/// object field), else the first key the legacy text scan finds.
pub(crate) fn config_reference_path(template: &str) -> Option<String> {
    crate::expression::Template::parse(template)
        .ok()
        .and_then(|parsed| parsed.sole_config_path())
        .or_else(|| crate::execution::api_key_token(template).map(|(_, path, _)| path))
        .or_else(|| config_reference_key(template).map(str::to_owned))
}

pub(crate) fn config_reference_key(template: &str) -> Option<&str> {
    let start = template
        .find("config[")
        .map(|i| i + "config[".len())
        .or_else(|| {
            template
                .find("config.get(")
                .map(|i| i + "config.get(".len())
        })?;
    let quote = template[start..].chars().next()?;
    if !matches!(quote, '\'' | '"') {
        return None;
    }
    let value = &template[start + quote.len_utf8()..];
    let end = value.find(quote)?;
    let key = &value[..end];
    (!key.is_empty()
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')))
    .then_some(key)
}

pub(crate) use crate::document::resolve_local_ref;
pub use crate::document::{StreamDescriptor, stream_descriptor};

fn declared_streams(source: &Value) -> BTreeSet<StreamDescriptor> {
    source
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let resolved = resolve_local_ref(source, entry).unwrap_or(entry);
            let stream = resolved.get("stream").unwrap_or(resolved);
            stream_descriptor(stream)
        })
        .collect()
}

pub(crate) fn declared_stream<'a>(
    source: &'a Value,
    descriptor: &StreamDescriptor,
) -> Option<&'a Value> {
    source
        .get("streams")
        .and_then(Value::as_array)?
        .iter()
        .find_map(|entry| {
            let resolved = resolve_local_ref(source, entry).unwrap_or(entry);
            let stream = resolved.get("stream").unwrap_or(resolved);
            (stream_descriptor(stream).as_ref() == Some(descriptor)).then_some(stream)
        })
}

pub(crate) fn validate_secret_references(pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    if let Some(references) = pipeline.get("secrets") {
        let Some(map) = references.as_object() else {
            errors.push(diagnostic("RNL-SECRET-REFERENCE-INVALID", "pipeline", "/secrets", "Secret references must be a mapping from config field names (or dotted paths of up to four segments) to secret reference strings."));
            return;
        };
        if map.len() > crate::secret_paths::MAX_REFERENCES
            || crate::secret_paths::has_prefix_conflict(map.keys())
        {
            errors.push(diagnostic("RNL-SECRET-REFERENCE-INVALID", "pipeline", "/secrets", "Secret references must be at most 256, and none may name an object that another one names a leaf of."));
        }
        for (key, value) in map {
            if value
                .as_str()
                .is_some_and(crate::secrets::names_reserved_variable)
            {
                errors.push(diagnostic(
                    "RNL-SECRET-ENV-RESERVED",
                    "pipeline",
                    format!("/secrets/{}", key.replace('~', "~0").replace('/', "~1")),
                    "A secret given as env: may not name a serve token variable.",
                ));
                continue;
            }
            let valid_name = crate::secret_paths::valid_reference_key(key);
            let valid_resource = value
                .as_str()
                .is_some_and(crate::secret_paths::valid_secret_reference);
            if !valid_name || !valid_resource {
                errors.push(diagnostic(
                    "RNL-SECRET-REFERENCE-INVALID",
                    "pipeline",
                    "/secrets",
                    "Secret reference is not valid for any secret backend this build supports.",
                ));
            }
        }
    }
}

/// A leaf the source spec marks `secret` that the pipeline holds literally.
pub(crate) fn spec_secret_diagnostics(
    source: &Value,
    config: &Map<String, Value>,
) -> Vec<Diagnostic> {
    let Some(specification) = source.pointer("/spec/connection_specification") else {
        return Vec::new();
    };
    crate::secret_paths::literal_secret_leaves(specification, config)
        .into_iter()
        .map(|path| diagnostic("RNL-INLINE-SECRET", "pipeline", format!("/config/{}", path.replace('.', "/")), "The manifest's config_schema marks this field `secret: true`; supply it through a Runnel secret reference, not embedded in configuration."))
        .collect()
}

pub(crate) fn validate_configs(
    source: &Value,
    pipeline: &Value,
    destination: &Value,
) -> Vec<Diagnostic> {
    let mut errors = Vec::new();
    let destination_kind = destination.get("type").and_then(Value::as_str);
    // A destination this build does not compile in is reported once, with the
    // feature that provides it, instead of through its field rules.
    let not_compiled = destination_kind.and_then(destinations::not_compiled);
    let dedup_requested = not_compiled.is_none()
        && pipeline
            .get("streams")
            .and_then(Value::as_array)
            .is_some_and(|streams| {
                streams.iter().any(|stream| {
                    destinations::effective_destination(
                        destination,
                        stream.get("name").and_then(Value::as_str),
                    )
                    .get("write_mode")
                    .and_then(Value::as_str)
                    .and_then(destinations::parse_write_mode)
                    .is_some_and(destinations::is_deduplicated)
                })
            });
    let cursors = if dedup_requested {
        dedup::validate_dedup_streams(source, pipeline, destination, &mut errors)
    } else {
        std::collections::BTreeMap::new()
    };
    reject_unknown_fields(
        pipeline,
        "pipeline",
        "",
        &[
            "id",
            "source_identity",
            "streams",
            "schedule",
            "interval_seconds",
            "maintenance",
            "secrets",
            "config",
            execution::BUDGET_GROUP_FIELD,
            "commit_granularity",
            "limits",
            "resources",
            execution::ASYNC_DOWNLOAD_ORIGINS_FIELD,
            crate::egress::NETWORK_FIELD,
            "transform",
            "enrich",
        ],
        &mut errors,
    );
    crate::transform::check_pipeline(source, pipeline, &mut errors);
    let registered_destination = destination_kind.and_then(destinations::registered);
    if let Some(registration) = &registered_destination {
        reject_unknown_fields(
            destination,
            "destination",
            "",
            registration.contract.allowed_fields(),
            &mut errors,
        );
    }
    let pipeline_id = pipeline.get("id").and_then(Value::as_str).unwrap_or("");
    if pipeline_id.trim().is_empty() {
        errors.push(diagnostic(
            "RNL-PIPELINE-ID-REQUIRED",
            "pipeline",
            "/id",
            "Pipeline requires a non-empty id.",
        ));
    }
    if pipeline_id.len() > 128
        || !pipeline_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        errors.push(diagnostic(
            "RNL-PIPELINE-ID-INVALID",
            "pipeline",
            "/id",
            "Pipeline id may contain only ASCII letters, digits, hyphens, and underscores (maximum 128 bytes).",
        ));
    }
    if pipeline
        .get("schedule")
        .is_some_and(|schedule| schedule.as_str().is_none_or(|value| !valid_schedule(value)))
    {
        errors.push(diagnostic(
            "RNL-SCHEDULE-INVALID",
            "pipeline",
            "/schedule",
            "An optional schedule must be a five-field numeric Unix-cron expression (minute hour day-of-month month day-of-week).",
        ));
    }
    crate::interval::validate_interval_seconds(pipeline, &mut errors);
    crate::maintenance::validate_maintenance(pipeline, &mut errors);
    validate_secret_references(pipeline, &mut errors);
    validate_source_identity(pipeline, &mut errors);
    if let Some(config) = pipeline.get("config").and_then(Value::as_object) {
        errors.extend(spec_secret_diagnostics(source, config));
    }
    execution::validate_pipeline_limits(pipeline, &mut errors);
    execution::validate_pipeline_resources(pipeline, &mut errors);
    validate_async_download_origins(pipeline, &mut errors);
    crate::egress::validate_network(pipeline, &mut errors);
    crate::egress::validate_egress_allow_hosts(pipeline, &mut errors);
    crate::insecure_http::validate_insecure_http_hosts(pipeline, &mut errors);
    crate::insecure_http::validate_extra_ca_file(pipeline, &mut errors);
    crate::insecure_http::validate_insecure_http_urls(source, pipeline, &mut errors);
    validate_client_certificate(pipeline, &mut errors);
    execution::validate_budget_group(source, pipeline, &mut errors);
    let selections = pipeline.get("streams").and_then(Value::as_array);
    validate_commit_granularity(
        pipeline,
        selections,
        destination,
        destination_kind,
        &mut errors,
    );
    if selections.is_none_or(Vec::is_empty) {
        errors.push(diagnostic(
            "RNL-STREAM-SELECTION-REQUIRED",
            "pipeline",
            "/streams",
            "Pipeline must select at least one declared stream.",
        ));
    }
    validate_stream_selections(source, selections, &mut errors);
    crate::files::check_file_timeouts_fit_deadline(pipeline, &mut errors);
    if let Some(message) = not_compiled {
        errors.push(crate::adapters::not_compiled_diagnostic(
            "destination",
            "/type",
            message,
        ));
        return errors;
    }
    if let Some(registration) = &registered_destination {
        let streams = selections
            .into_iter()
            .flatten()
            .enumerate()
            .map(|(index, selection)| destinations::StreamSelection {
                index,
                name: selection
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                sync_mode: selection
                    .get("sync_mode")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                primary_key: stream_descriptor(selection)
                    .and_then(|descriptor| declared_stream(source, &descriptor))
                    .and_then(|stream| stream.get("primary_key"))
                    .map(mapping::parse_primary_key)
                    .transpose(),
                cursor: stream_descriptor(selection)
                    .and_then(|descriptor| cursors.get(&descriptor).cloned()),
            })
            .collect::<Vec<_>>();
        if let Some(kind) = destination_kind {
            crate::files::refuse_unsupported_destination(
                kind,
                destination,
                selections,
                &mut errors,
            );
        }
        errors.extend(registration.contract.validate(destination, &streams));
        if errors.is_empty() {
            let modes = streams
                .iter()
                .filter_map(|stream| {
                    stream
                        .sync_mode
                        .as_deref()
                        .and_then(destinations::parse_source_mode)
                })
                .collect::<Vec<_>>();
            let kind = destination_kind.expect("registered destination has a type");
            if destination.get("stream_overrides").is_none() {
                errors.extend(
                    destinations::preflight_operation(
                        kind,
                        destinations::DestinationOperation::NativeRun,
                        destination,
                        &modes,
                    )
                    .err(),
                );
            } else {
                // Check field support against one effective configuration. The
                // default mode may be unused by every selected stream, so its
                // layout compatibility must not be imposed on the selection.
                let mut field_probe = streams.first().map_or_else(
                    || destination.clone(),
                    |stream| {
                        destinations::effective_destination(destination, stream.name.as_deref())
                    },
                );
                if let (Some(probe), Some(overrides)) = (
                    field_probe.as_object_mut(),
                    destination.get("stream_overrides"),
                ) {
                    probe.insert("stream_overrides".into(), overrides.clone());
                }
                errors.extend(
                    destinations::preflight_operation(
                        kind,
                        destinations::DestinationOperation::NativeRun,
                        &field_probe,
                        &[],
                    )
                    .err(),
                );
                for stream in &streams {
                    let effective =
                        destinations::effective_destination(destination, stream.name.as_deref());
                    let mode = stream
                        .sync_mode
                        .as_deref()
                        .and_then(destinations::parse_source_mode);
                    if let Some(mode) = mode {
                        errors.extend(
                            destinations::preflight_operation(
                                kind,
                                destinations::DestinationOperation::NativeRun,
                                &effective,
                                &[mode],
                            )
                            .err(),
                        );
                    }
                }
            }
        }
        return errors;
    }
    errors.push(diagnostic(
        "RNL-DESTINATION-UNSUPPORTED",
        "destination",
        "/type",
        destinations::unsupported_message(),
    ));
    errors
}

/// The digest of the selected streams' incremental declarations, for the validation report only.
/// It follows the internal graph, so no resume is decided by it (see `stream_cursor_identity`).
fn cursor_map_digest(
    source: &Value,
    descriptors: impl IntoIterator<Item = StreamDescriptor>,
) -> Result<String, Diagnostic> {
    let mut cursors = Map::new();
    for d in descriptors {
        if let Some(c) = declared_stream(source, &d).and_then(|s| s.get("cursor_sync")) {
            cursors.insert(
                format!("{}:{}", d.namespace.as_deref().unwrap_or(""), d.name),
                c.clone(),
            );
        }
    }
    semantic_sha256(&Value::Object(cursors))
}

pub(crate) fn cursor_identity(source: &Value, selected: &[Value]) -> Result<String, Diagnostic> {
    cursor_map_digest(source, selected.iter().filter_map(stream_descriptor))
}

/// The cursor identity of one selected stream. The digest is that of `meaning`, the canonical
/// description of what the stream's stored cursor value means (see `execution::cursor_meaning`):
/// editing anything else about the stream never changes it. `manifest_sha256` is the digest of
/// the stream's whole resolved definition; it is recorded for the operator and never blocks a run.
pub(crate) fn stream_cursor_identity(
    source: &Value,
    descriptor: &StreamDescriptor,
    pipeline: &Value,
    manifest_version: &str,
    meaning: Option<Value>,
) -> Result<crate::commit::CursorIdentity, Diagnostic> {
    let declaration = declared_stream(source, descriptor).ok_or_else(|| {
        diagnostic(
            "RNL-STREAM-UNDECLARED",
            "pipeline",
            "/streams",
            "Selected stream is not declared in the source manifest.",
        )
    })?;
    let resolved = crate::source_identity::stream_resolved_definition(source, declaration);
    let meaning = meaning.unwrap_or_else(|| {
        serde_json::json!({
            "version": 1,
            "stream": descriptor.name,
        })
    });
    let cursor_digest = semantic_sha256(&meaning)?;
    Ok(crate::commit::CursorIdentity {
        manifest_version: manifest_version.to_owned(),
        manifest_sha256: semantic_sha256(&resolved)?,
        cursor_definition_sha256: bind_source_identity(pipeline, cursor_digest)?,
        cursor_meaning: Some(meaning),
        accepts: crate::state_identity_legacy::accepted_digest(source, descriptor, pipeline),
    })
}

pub(crate) use crate::source_identity::{bind_source_identity, validate_source_identity};

/// A pipeline's `async_download_origins`: up to 16 bare `https://host[:port]` origins that a
/// credentialed asynchronous download may reach besides the manifest's own download origin.
fn validate_async_download_origins(pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    let Some(entries) = pipeline.get(execution::ASYNC_DOWNLOAD_ORIGINS_FIELD) else {
        return;
    };
    let invalid = |path: String| {
        diagnostic(
            "RNL-ASYNC-DOWNLOAD-ORIGINS-INVALID",
            "pipeline",
            path,
            "async_download_origins must be a list of at most 16 origins, each written https://host or https://host:port with no path, query, fragment or credentials.",
        )
    };
    let Some(entries) = entries
        .as_array()
        .filter(|entries| entries.len() <= execution::MAX_ASYNC_DOWNLOAD_ORIGINS)
    else {
        errors.push(invalid(format!(
            "/{}",
            execution::ASYNC_DOWNLOAD_ORIGINS_FIELD
        )));
        return;
    };
    for (position, entry) in entries.iter().enumerate() {
        if !entry.as_str().and_then(execution::parse_origin).is_some() {
            errors.push(invalid(format!(
                "/{}/{position}",
                execution::ASYNC_DOWNLOAD_ORIGINS_FIELD
            )));
        }
    }
}

/// A source's `network.client_certificate`: the name of one key of its `secrets`, which
/// holds the certificate chain and its private key. The name is never the bundle itself, so a
/// literal certificate cannot sit in a document.
pub(crate) fn validate_client_certificate(pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    const MAX_BYTES: usize = 128;
    let Some(field) =
        crate::egress::network_field(pipeline, crate::egress::CLIENT_CERTIFICATE_FIELD)
    else {
        return;
    };
    let invalid = || {
        diagnostic(
            "RNL-PIPELINE-CLIENT-CERTIFICATE-INVALID",
            "pipeline",
            "/network/client_certificate",
            "network.client_certificate must be the name of one secrets key, at most 128 bytes.",
        )
    };
    let Some(name) = field.as_str().filter(|name| !name.is_empty()) else {
        errors.push(invalid());
        return;
    };
    let names_a_secret = pipeline
        .get("secrets")
        .and_then(Value::as_object)
        .is_some_and(|references| references.contains_key(name));
    if !names_a_secret {
        errors.push(diagnostic(
            "RNL-SECRET-REFERENCE-REQUIRED",
            "pipeline",
            "/network/client_certificate",
            "network.client_certificate must name a key of secrets; a certificate is never written into a document.",
        ));
    } else if name.len() > MAX_BYTES {
        errors.push(invalid());
    }
}

/// `commit_granularity: window` commits at the end of each interval, which
/// is only coherent for one incremental stream on a destination that can apply
/// a checkpoint atomically. Anything else is rejected before any source request.
fn validate_commit_granularity(
    pipeline: &Value,
    selections: Option<&Vec<Value>>,
    destination: &Value,
    destination_kind: Option<&str>,
    errors: &mut Vec<Diagnostic>,
) {
    let Some(value) = pipeline.get("commit_granularity") else {
        return;
    };
    let invalid = |message: &'static str| {
        diagnostic(
            "RNL-COMMIT-GRANULARITY-INVALID",
            "pipeline",
            "/commit_granularity",
            message,
        )
    };
    match value.as_str() {
        Some("run") => {}
        Some("window") => {
            if !destination_kind.is_some_and(|kind| {
                destinations::capabilities(kind, destinations::DestinationOperation::NativeRun)
                    .is_some_and(|declared| {
                        declared.checkpoint != destinations::CheckpointBehavior::Unsupported
                    })
            }) {
                errors.push(invalid(
                    "commit_granularity window is not supported by this destination.",
                ));
            }
            if let Some(declared) = destination_kind.and_then(|kind| {
                destinations::capabilities(kind, destinations::DestinationOperation::NativeRun)
            }) {
                let name = selections
                    .and_then(|streams| streams.first())
                    .and_then(|stream| stream.get("name"))
                    .and_then(Value::as_str);
                let effective = destinations::effective_destination(destination, name);
                let mode = effective
                    .get("write_mode")
                    .and_then(Value::as_str)
                    .and_then(destinations::parse_write_mode)
                    .or(declared.default_write_mode);
                if mode.is_none_or(|mode| !declared.checkpoint_write_modes.contains(&mode)) {
                    errors.push(invalid(
                        "commit_granularity window is not supported with this destination write mode.",
                    ));
                }
            }
            let single_incremental = selections.is_some_and(|streams| {
                streams.len() == 1
                    && streams[0].get("sync_mode").and_then(Value::as_str) == Some("incremental")
            });
            if !single_incremental {
                errors.push(invalid(
                    "commit_granularity window requires exactly one selected incremental stream.",
                ));
            }
        }
        _ => errors.push(invalid("commit_granularity must be \"run\" or \"window\".")),
    }
}

/// Validate a pipeline's stream selection against the declared streams:
/// the selection limit, descriptors, duplicates, undeclared streams, and
/// whether each sync mode fits its stream. Shared by `validate` and the
/// source-only commands (`discover`, `dry-run`, `read`) so they agree.
pub(crate) fn validate_stream_selections(
    source: &Value,
    selections: Option<&Vec<Value>>,
    errors: &mut Vec<Diagnostic>,
) {
    if selections.is_some_and(|streams| streams.len() > 256) {
        errors.push(diagnostic(
            "RNL-STREAM-LIMIT-EXCEEDED",
            "pipeline",
            "/streams",
            "A pipeline may select at most 256 streams.",
        ));
    }
    let declarations = declared_streams(source);
    let mut selected = BTreeSet::new();
    let mut raw_names = BTreeSet::new();
    if let Some(selections) = selections {
        for (index, selection) in selections.iter().enumerate() {
            let path = format!("/streams/{index}");
            reject_unknown_fields(
                selection,
                "pipeline",
                &path,
                &[
                    "name",
                    "namespace",
                    "sync_mode",
                    "configured_schema_properties",
                    crate::sources::columns::COLUMNS_FIELD,
                    crate::files::FILES_FIELD,
                    crate::raw_names::RAW_NAME_FIELD,
                    crate::partition_retry::PARTITION_RETRY_FIELD,
                    crate::quality::QUALITY_FIELD,
                ],
                errors,
            );
            if let Some(name) = selection.get(crate::raw_names::RAW_NAME_FIELD)
                && !name
                    .as_str()
                    .is_some_and(crate::raw_names::valid_raw_segment)
            {
                errors.push(diagnostic(
                    "RNL-PIPELINE-RAW-NAME-INVALID",
                    "pipeline",
                    format!("{path}/{}", crate::raw_names::RAW_NAME_FIELD),
                    "raw_name must be 1 to 128 letters, digits, dots, underscores or hyphens, starting with a letter or a digit.",
                ));
            }
            if let Some(properties) = selection.get("configured_schema_properties") {
                let properties_valid = properties.as_object().is_some_and(|properties| {
                    properties.len() <= 10_000
                        && properties.iter().all(|(name, _)| {
                            !name.is_empty() && !name.chars().any(char::is_control)
                        })
                        && serde_json::to_vec(properties)
                            .is_ok_and(|bytes| bytes.len() <= 1_048_576)
                });
                if !properties_valid {
                    errors.push(diagnostic(
                        "RNL-PIPELINE-FIELD-INVALID",
                        "pipeline",
                        format!("{path}/configured_schema_properties"),
                        "Configured schema properties must be an object within the property and byte limits.",
                    ));
                }
            }
            let stream_declaration =
                stream_descriptor(selection).and_then(|d| declared_stream(source, &d));
            crate::files::check_selection_files(
                source,
                selection,
                stream_declaration,
                &path,
                errors,
            );
            crate::partition_retry::check_selection(selection, &path, errors);
            crate::quality::check_selection(selection, &path, errors);
            let Some(descriptor) = stream_descriptor(selection) else {
                errors.push(diagnostic(
                    "RNL-STREAM-DESCRIPTOR-INVALID",
                    "pipeline",
                    path,
                    "Each selected stream requires a non-empty name and optional string namespace.",
                ));
                continue;
            };
            if descriptor.name.trim().is_empty()
                || descriptor
                    .namespace
                    .as_ref()
                    .is_some_and(|n| n.trim().is_empty())
            {
                errors.push(diagnostic(
                    "RNL-STREAM-DESCRIPTOR-INVALID",
                    "pipeline",
                    path.clone(),
                    "Stream name and any namespace must be non-empty.",
                ));
            }
            let raw_name = crate::raw_names::raw_name_of(
                Some(selection),
                descriptor.namespace.as_deref(),
                &descriptor.name,
            );
            // A stream selected twice is refused on its own; its raw name is not a second error.
            if !selected.contains(&descriptor) && !raw_names.insert(raw_name) {
                errors.push(diagnostic(
                    "RNL-PIPELINE-RAW-NAME-DUPLICATE",
                    "pipeline",
                    path.clone(),
                    "Two selected streams would publish to the same raw folder: give one of them its own raw_name.",
                ));
            }
            if !selected.insert(descriptor.clone()) {
                errors.push(diagnostic(
                    "RNL-STREAM-DUPLICATE",
                    "pipeline",
                    path.clone(),
                    "Stream is selected more than once.",
                ));
            }
            if !declarations.contains(&descriptor) {
                errors.push(diagnostic(
                    "RNL-STREAM-UNDECLARED",
                    "pipeline",
                    path.clone(),
                    "Selected stream is not declared in the source manifest.",
                ));
            }
            match selection.get("sync_mode").and_then(Value::as_str) {
                Some("full_refresh") => {
                    if declared_stream(source, &descriptor)
                        .is_some_and(|stream| stream.get("streaming").is_some())
                    {
                        errors.push(diagnostic(
                            "RNL-SYNC-MODE-INCOMPATIBLE",
                            "pipeline",
                            format!("{path}/sync_mode"),
                            "A streaming stream requires incremental sync_mode.",
                        ));
                    }
                }
                Some("incremental") => {
                    if declared_stream(source, &descriptor).is_some_and(|stream| {
                        stream
                            .get("cursor_sync")
                            .and_then(|cursor| cursor.get("type"))
                            .and_then(Value::as_str)
                            .is_none_or(|kind| {
                                !matches!(kind, "DatetimeCursor" | "CountCursor" | "TokenCursor")
                            })
                    }) {
                        errors.push(diagnostic(
                            "RNL-SYNC-MODE-INCOMPATIBLE",
                            "pipeline",
                            format!("{path}/sync_mode"),
                            "Incremental mode requires a supported cursor in the source stream.",
                        ));
                    }
                }
                _ => errors.push(diagnostic(
                    "RNL-SYNC-MODE-INVALID",
                    "pipeline",
                    format!("{path}/sync_mode"),
                    "sync_mode must be full_refresh or incremental.",
                )),
            }
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/validation/tests.rs"]
mod tests;
