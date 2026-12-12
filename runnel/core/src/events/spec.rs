//! The `events` block of an object destination: its fields, its row templates and its refusals.
//!
//! The block names a topic, a source, a key, an optional condition and optional attributes. The
//! source is the CloudEvents `source` of every event: a URI-reference the operator chooses, unique
//! to the connection across deployments. The condition is a record filter condition and each key or
//! attribute a record value: the same grammar, so a template reads the row and nothing else (no
//! clock, config, state or partition). A destination that publishes events must keep the metadata
//! columns, because the event identity reads the row version from `_runnel_raw_id` (or the Airbyte
//! name of the profile).
use super::message::{MAX_ATTRIBUTE_VALUE_BYTES, MAX_ATTRIBUTES, is_reserved_attribute};
use crate::Diagnostic;
use crate::diagnostics::diagnostic;
use crate::expression::Template;
use crate::mapping::MetadataNames;
use serde_json::Value;

/// The destination field that holds the block.
pub const EVENTS_FIELD: &str = "events";
/// The fields the block accepts. Any other field is refused.
const FIELDS: [&str; 7] = [
    "topic",
    "source",
    "condition",
    "key",
    "attributes",
    "ordering",
    "commit_notifications",
];
/// Attribute names are at most this many bytes.
const MAX_ATTRIBUTE_NAME_BYTES: usize = 256;
/// The longest topic text the core accepts. The provider adapter checks the form.
const MAX_TOPIC_BYTES: usize = 1024;
/// The longest source in bytes. The source is the value of one message attribute, which takes at most
/// [`MAX_ATTRIBUTE_VALUE_BYTES`].
const MAX_SOURCE_BYTES: usize = MAX_ATTRIBUTE_VALUE_BYTES;

/// One destination's events block, validated and parsed. Built only by [`EventSpec::from_destination`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventSpec {
    pub(super) topic: String,
    /// The CloudEvents `source` of every event, as the block states it.
    pub(super) source: String,
    pub(super) condition: Option<Template>,
    pub(super) key: Template,
    pub(super) attributes: Vec<(String, Template)>,
    /// Whether events carry the row's key as an ordering key. The parser keeps it false: a block that
    /// asks for ordering is refused, because order needs a regional endpoint this release does not use.
    pub(super) ordering: bool,
    pub(super) commit_notifications: bool,
    /// The row's version column: `_runnel_raw_id`, or the Airbyte name of the profile.
    pub(super) raw_id_column: String,
    /// The row's extraction time column.
    pub(super) extracted_at_column: String,
}

impl EventSpec {
    /// The block the destination document declares, or `None` when it declares none.
    ///
    /// # Errors
    /// Every refusal the block has, each with its JSON pointer. Nothing is read from the store.
    pub fn from_destination(destination: &Value) -> Result<Option<Self>, Vec<Diagnostic>> {
        let Some(block) = destination.get(EVENTS_FIELD) else {
            return Ok(None);
        };
        let Some(fields) = block.as_object() else {
            return Err(vec![diagnostic(
                "RNL-DESTINATION-EVENTS-INVALID",
                "destination",
                "/events",
                "events must be an object with topic and key, and optionally condition and attributes.",
            )]);
        };
        let mut errors = Vec::new();
        for name in fields
            .keys()
            .filter(|name| !FIELDS.contains(&name.as_str()))
        {
            errors.push(diagnostic(
                "RNL-DESTINATION-EVENTS-FIELD-UNKNOWN",
                "destination",
                format!("/events/{}", pointer_token(name)),
                "events has a field that the block does not accept.",
            ));
        }
        let topic = topic(fields.get("topic"), &mut errors);
        let source = source(fields.get("source"), &mut errors);
        let key = key(fields.get("key"), &mut errors);
        let condition = condition(fields.get("condition"), &mut errors);
        let attributes = attributes(fields.get("attributes"), &mut errors);
        let ordering = ordering(fields.get("ordering"), &mut errors);
        let commit_notifications = fields.get("commit_notifications").is_some_and(|value| {
            if let Some(enabled) = value.as_bool() {
                enabled
            } else {
                errors.push(diagnostic(
                    "RNL-DESTINATION-EVENTS-INVALID",
                    "destination",
                    "/events/commit_notifications",
                    "commit_notifications must be a boolean.",
                ));
                false
            }
        });
        let (raw_id_column, extracted_at_column) = row_names();
        match (topic, source, key) {
            (Some(topic), Some(source), Some(key)) if errors.is_empty() => Ok(Some(Self {
                topic,
                source,
                condition,
                key,
                attributes,
                ordering,
                commit_notifications,
                raw_id_column,
                extracted_at_column,
            })),
            _ => Err(errors),
        }
    }

    /// The topic the events go to, as the document states it. The provider adapter checks its form.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// The CloudEvents `source` every event carries, as the block states it.
    pub fn source(&self) -> &str {
        &self.source
    }

    /// The attribute names the block sets. The CloudEvents attributes are not among them.
    pub fn attribute_names(&self) -> impl Iterator<Item = &str> + '_ {
        self.attributes.iter().map(|(name, _)| name.as_str())
    }
}

fn topic(value: Option<&Value>, errors: &mut Vec<Diagnostic>) -> Option<String> {
    let text = value.and_then(Value::as_str);
    match text {
        Some(text)
            if !text.is_empty()
                && text.len() <= MAX_TOPIC_BYTES
                && !text.chars().any(|c| c.is_control() || c.is_whitespace()) =>
        {
            Some(text.to_owned())
        }
        _ => {
            errors.push(diagnostic(
                "RNL-DESTINATION-EVENTS-TOPIC-INVALID",
                "destination",
                "/events/topic",
                "events needs a topic: a non-empty name without spaces or control characters.",
            ));
            None
        }
    }
}

/// The block's `source`, the CloudEvents source of every event: a URI-reference that names the connection.
/// Refused when it is missing, and when it is empty, longer than [`MAX_SOURCE_BYTES`], not a URI-reference,
/// carries credentials, or is a secret reference. The message never repeats the value.
fn source(value: Option<&Value>, errors: &mut Vec<Diagnostic>) -> Option<String> {
    let Some(value) = value else {
        errors.push(diagnostic(
            "RNL-DESTINATION-EVENTS-SOURCE-REQUIRED",
            "destination",
            "/events/source",
            "events needs a source: a URI-reference that names this connection, such as urn:runnel:example-org:connections:example-connection.",
        ));
        return None;
    };
    match value.as_str().filter(|text| valid_source(text)) {
        Some(text) => Some(text.to_owned()),
        None => {
            errors.push(diagnostic(
                "RNL-DESTINATION-EVENTS-SOURCE-INVALID",
                "destination",
                "/events/source",
                "events source must be a URI-reference of at most 1024 bytes, with no credentials, and never a secret reference.",
            ));
            None
        }
    }
}

/// Whether `text` is a source the block accepts: a non-empty RFC 3986 URI-reference of at most
/// [`MAX_SOURCE_BYTES`], with no userinfo in its authority and no secret reference shape.
fn valid_source(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= MAX_SOURCE_BYTES
        && fluent_uri::UriRef::parse(text).is_ok_and(|reference| {
            !reference
                .authority()
                .is_some_and(|authority| authority.has_userinfo())
        })
        && !crate::source_identity::looks_like_secret_reference(text)
}

fn key(value: Option<&Value>, errors: &mut Vec<Diagnostic>) -> Option<Template> {
    let Some(value) = value else {
        errors.push(diagnostic(
            "RNL-DESTINATION-EVENTS-KEY-REQUIRED",
            "destination",
            "/events/key",
            "events needs a key: a record template that names each row, such as {{ record['id'] }}.",
        ));
        return None;
    };
    record_template(value)
        .filter(Template::reads_record)
        .or_else(|| {
            errors.push(diagnostic(
                "RNL-DESTINATION-EVENTS-KEY-INVALID",
                "destination",
                "/events/key",
                "events key must be a record template that reads only the row.",
            ));
            None
        })
}

fn condition(value: Option<&Value>, errors: &mut Vec<Diagnostic>) -> Option<Template> {
    let value = value?;
    let parsed = value
        .as_str()
        .filter(|text| !text.trim().is_empty())
        .and_then(|text| Template::parse_event_filter(text).ok())
        .filter(|template| template.record_filter_condition_ok() && template.reads_only_record());
    if parsed.is_none() {
        errors.push(diagnostic(
            "RNL-DESTINATION-EVENTS-CONDITION-INVALID",
            "destination",
            "/events/condition",
            "events condition must be a record filter condition that reads only the row.",
        ));
    }
    parsed
}

fn attributes(value: Option<&Value>, errors: &mut Vec<Diagnostic>) -> Vec<(String, Template)> {
    let Some(value) = value else {
        return Vec::new();
    };
    let invalid = |errors: &mut Vec<Diagnostic>| {
        errors.push(diagnostic(
            "RNL-DESTINATION-EVENTS-ATTRIBUTES-INVALID",
            "destination",
            "/events/attributes",
            "events attributes must map names to record templates, at most 93 of them. A name may not start with ce- or be content-type, traceparent or tracestate.",
        ));
    };
    let Some(map) = value.as_object() else {
        invalid(errors);
        return Vec::new();
    };
    if map.len() > MAX_ATTRIBUTES {
        invalid(errors);
        return Vec::new();
    }
    let mut parsed = Vec::with_capacity(map.len());
    for (name, template) in map {
        let valid_name = !name.is_empty()
            && name.len() <= MAX_ATTRIBUTE_NAME_BYTES
            && !is_reserved_attribute(name);
        match record_template(template) {
            Some(template) if valid_name => parsed.push((name.clone(), template)),
            _ => invalid(errors),
        }
    }
    parsed
}

/// The ordering flag: `false` or absent. `true` is refused: an ordering key promises order only through
/// a regional endpoint, and this release does not use one, so the block would promise what it cannot give.
fn ordering(value: Option<&Value>, errors: &mut Vec<Diagnostic>) -> bool {
    match value {
        None | Some(Value::Bool(false)) => false,
        Some(Value::Bool(true)) => {
            errors.push(diagnostic(
                "RNL-DESTINATION-EVENTS-ORDERING-UNSUPPORTED",
                "destination",
                "/events/ordering",
                "events ordering true is refused: order needs a regional endpoint, and this release does not use one.",
            ));
            false
        }
        Some(_) => {
            errors.push(diagnostic(
                "RNL-DESTINATION-EVENTS-ORDERING-INVALID",
                "destination",
                "/events/ordering",
                "events ordering must be true or false; it is false when absent.",
            ));
            false
        }
    }
}

/// The row's version and extraction-time columns: the control columns every connection writes.
fn row_names() -> (String, String) {
    let names = MetadataNames::new();
    (names.raw_id, names.extracted_at)
}

/// A record template that reads only the row, in the record value grammar.
fn record_template(value: &Value) -> Option<Template> {
    value
        .as_str()
        .and_then(|text| Template::parse_event_value(text).ok())
        .filter(Template::reads_only_record)
}

/// The rendered text of a scalar value: a string, a number or a boolean. Anything else is `None`.
pub(super) fn scalar(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        Value::Bool(flag) => Some(flag.to_string()),
        _ => None,
    }
}

/// The JSON pointer token of a member name: `~` and `/` are escaped (RFC 6901).
fn pointer_token(name: &str) -> String {
    name.replace('~', "~0").replace('/', "~1")
}
