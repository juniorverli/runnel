//! One row's event: the payload, the attributes, the ordering key and the event identity.
//!
//! The event is a CloudEvents 1.0 event in binary content mode: the payload is the event data, and
//! the context attributes travel as message attributes, named `ce-` plus the attribute name, with the
//! media type in `content-type`. The payload is a small JSON document: the event type, the table (the
//! committed stream), the key, the row's version and its extraction time. It never carries the row
//! itself. The `ce-id` is a digest of the table, the key and the version, so a repeated publication of
//! the same row carries the same identity.
use super::port::EventError;
use super::spec::{EventSpec, scalar};
use crate::digest::sha256_hex;
use crate::expression::{Context, Page};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

/// The `type` of every event this module builds, the value of `ce-type`.
pub const EVENT_TYPE: &str = "runnel.row_written";
/// The CloudEvents spec version every event declares, the value of `ce-specversion`.
pub const SPEC_VERSION: &str = "1.0";
/// The attribute that carries the CloudEvents `specversion`.
pub const SPEC_VERSION_ATTRIBUTE: &str = "ce-specversion";
/// The attribute that carries the event identity, the CloudEvents `id`. A block may not name it.
pub const EVENT_ID_ATTRIBUTE: &str = "ce-id";
/// The attribute that carries the CloudEvents `source`, which the block states.
pub const SOURCE_ATTRIBUTE: &str = "ce-source";
/// The attribute that carries the CloudEvents `type`.
pub const TYPE_ATTRIBUTE: &str = "ce-type";
/// The attribute that carries the payload's media type. In binary content mode it stands for the
/// CloudEvents `datacontenttype`, so a block may not name it.
pub const CONTENT_TYPE_ATTRIBUTE: &str = "content-type";
/// The media type of the payload.
pub const CONTENT_TYPE: &str = "application/json";
/// The prefix of every CloudEvents context attribute name in binary content mode.
pub const CLOUDEVENTS_ATTRIBUTE_PREFIX: &str = "ce-";
/// The W3C trace context attributes reserved for the publisher.
pub const TRACEPARENT_ATTRIBUTE: &str = "traceparent";
/// The W3C vendor trace state attribute reserved for the publisher.
pub const TRACESTATE_ATTRIBUTE: &str = "tracestate";
/// Slots reserved for trace context when telemetry is enabled.
pub const TRACE_CONTEXT_ATTRIBUTES: [&str; 2] = [TRACEPARENT_ATTRIBUTE, TRACESTATE_ATTRIBUTE];
/// The attributes every event carries, whatever the block configures.
pub const FIXED_ATTRIBUTES: [&str; 5] = [
    SPEC_VERSION_ATTRIBUTE,
    EVENT_ID_ATTRIBUTE,
    SOURCE_ATTRIBUTE,
    TYPE_ATTRIBUTE,
    CONTENT_TYPE_ATTRIBUTE,
];
/// The most attributes one message may carry. A message service takes 100 per message.
pub const MAX_MESSAGE_ATTRIBUTES: usize = 100;
/// The most attributes a block may configure: the message limit less the fixed attributes, which is 93, reserving two trace context slots.
pub const MAX_ATTRIBUTES: usize =
    MAX_MESSAGE_ATTRIBUTES - FIXED_ATTRIBUTES.len() - TRACE_CONTEXT_ATTRIBUTES.len();
/// The longest key in bytes. The longest ordering key any adapter accepts is 1 KiB.
pub const MAX_KEY_BYTES: usize = 1024;
/// The longest attribute value in bytes. An adapter accepts at least 1 KiB per value.
pub const MAX_ATTRIBUTE_VALUE_BYTES: usize = 1024;

/// Whether a block may not name `name`: the CloudEvents prefix, or the content type attribute, in any
/// letter case, so that no configured attribute can be read as a CloudEvents one.
pub fn is_reserved_attribute(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.starts_with(CLOUDEVENTS_ATTRIBUTE_PREFIX)
        || lower == CONTENT_TYPE_ATTRIBUTE
        || TRACE_CONTEXT_ATTRIBUTES.contains(&lower.as_str())
}

/// One event, ready for a publish port. The adapter chooses the wire encoding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventMessage {
    /// The JSON payload of the event: the event data, byte for byte.
    pub payload: Vec<u8>,
    /// The attributes in name order: the configured ones, then the CloudEvents attributes.
    pub attributes: BTreeMap<String, String>,
    /// The key the event is ordered by, when the block asks for ordering. Absent otherwise.
    pub ordering_key: Option<String>,
}

/// The identity of one row's event: the SHA-256 of the table, the key and the version, each
/// length-prefixed so that no two triples share a framing. Deterministic, so a repeat is the same.
pub fn event_id(table: &str, key: &str, version: &str) -> String {
    let mut framed = Vec::with_capacity(15 + 3 * 8 + table.len() + key.len() + version.len());
    framed.extend_from_slice(b"runnel-event-v1");
    for part in [table, key, version] {
        framed.extend_from_slice(&(part.len() as u64).to_be_bytes());
        framed.extend_from_slice(part.as_bytes());
    }
    sha256_hex(framed)
}

impl EventSpec {
    /// The event of one committed row of `table`, or `None` when the condition leaves the row out.
    ///
    /// # Errors
    /// `ConditionInvalid` when the condition cannot be evaluated on the row, `RowInvalid` when a template
    /// cannot be read from the row or the row has no version, `KeyInvalid` when the key is not a non-empty
    /// scalar of at most [`MAX_KEY_BYTES`], and `AttributeInvalid` when an attribute is not a scalar of at
    /// most [`MAX_ATTRIBUTE_VALUE_BYTES`]. The publication skips and counts such a row, and moves the
    /// cursor past it, so one row never stops the connection; the row gets no event.
    pub(in crate::events) fn message(
        &self,
        table: &str,
        row: &Value,
    ) -> Result<Option<EventMessage>, EventError> {
        with_row(row, |context, page| self.build(table, row, context, page))
    }

    /// The key of one committed row: the same value `message` copies into the payload, or `None` when the
    /// row has no usable key. The delta of a deduplicated table compares rows by this key.
    pub(in crate::events) fn row_key(&self, row: &Value) -> Option<String> {
        with_row(row, |context, page| {
            let key = self.key.record_value(context, page).ok()?;
            scalar(&key).filter(|key| !key.is_empty() && key.len() <= MAX_KEY_BYTES)
        })
    }

    fn build(
        &self,
        table: &str,
        row: &Value,
        context: &Context<'_>,
        page: &Page<'_>,
    ) -> Result<Option<EventMessage>, EventError> {
        if let Some(condition) = &self.condition {
            let value = condition
                .page_value(context, page)
                .map_err(|_| EventError::ConditionInvalid)?;
            if !crate::expression::condition_holds(&value) {
                return Ok(None);
            }
        }
        let key = self
            .key
            .record_value(context, page)
            .map_err(|_| EventError::RowInvalid)?;
        let key = scalar(&key)
            .filter(|key| !key.is_empty() && key.len() <= MAX_KEY_BYTES)
            .ok_or(EventError::KeyInvalid)?;
        let version = row
            .get(&self.raw_id_column)
            .and_then(Value::as_str)
            .filter(|version| !version.is_empty())
            .ok_or(EventError::RowInvalid)?;
        let extracted_at = match row.get(&self.extracted_at_column) {
            None | Some(Value::Null) => Value::Null,
            Some(text @ Value::String(_)) => text.clone(),
            Some(_) => return Err(EventError::RowInvalid),
        };
        let mut attributes = BTreeMap::new();
        for (name, template) in &self.attributes {
            let value = template
                .record_value(context, page)
                .map_err(|_| EventError::RowInvalid)?;
            let text = scalar(&value)
                .filter(|text| text.len() <= MAX_ATTRIBUTE_VALUE_BYTES)
                .ok_or(EventError::AttributeInvalid)?;
            attributes.insert(name.clone(), text);
        }
        attributes.insert(SPEC_VERSION_ATTRIBUTE.to_owned(), SPEC_VERSION.to_owned());
        attributes.insert(
            EVENT_ID_ATTRIBUTE.to_owned(),
            event_id(table, &key, version),
        );
        attributes.insert(SOURCE_ATTRIBUTE.to_owned(), self.source.clone());
        attributes.insert(TYPE_ATTRIBUTE.to_owned(), EVENT_TYPE.to_owned());
        attributes.insert(CONTENT_TYPE_ATTRIBUTE.to_owned(), CONTENT_TYPE.to_owned());
        let payload = json!({
            "event_type": EVENT_TYPE,
            "table": table,
            "key": key,
            "version": version,
            "extracted_at": extracted_at,
        });
        let payload = serde_json::to_vec(&payload).map_err(|_| EventError::RowInvalid)?;
        let ordering_key = self.ordering.then(|| key.clone());
        Ok(Some(EventMessage {
            payload,
            attributes,
            ordering_key,
        }))
    }
}

impl EventSpec {
    /// A domain event that is not one row's: a product announcing something it did, such as a
    /// proposed taxonomy. It travels the same way as a row's event, with the topic and the
    /// CloudEvents `source` this block states: the same fixed attributes, the JSON `data` as the
    /// payload, and an identity the caller derives (`event_id`). The block's own condition, key and
    /// attributes belong to rows, so they play no part. `event_type` is the value of `ce-type`.
    ///
    /// # Errors
    /// `RowInvalid` when `data` cannot be written as JSON.
    pub fn domain_message(
        &self,
        event_type: &str,
        id: &str,
        data: &Value,
    ) -> Result<EventMessage, EventError> {
        let payload = serde_json::to_vec(data).map_err(|_| EventError::RowInvalid)?;
        let attributes = BTreeMap::from([
            (SPEC_VERSION_ATTRIBUTE.to_owned(), SPEC_VERSION.to_owned()),
            (EVENT_ID_ATTRIBUTE.to_owned(), id.to_owned()),
            (SOURCE_ATTRIBUTE.to_owned(), self.source.clone()),
            (TYPE_ATTRIBUTE.to_owned(), event_type.to_owned()),
            (CONTENT_TYPE_ATTRIBUTE.to_owned(), CONTENT_TYPE.to_owned()),
        ]);
        Ok(EventMessage {
            payload,
            attributes,
            ordering_key: None,
        })
    }
}

/// Runs `f` with the context and page a record template reads: the row and nothing else, with no clock,
/// no `config`, no state and no partition.
fn with_row<T>(row: &Value, f: impl FnOnce(&Context<'_>, &Page<'_>) -> T) -> T {
    let config = Map::new();
    let absent = Value::Null;
    let context = Context {
        config: &config,
        partition: &config,
        interval: &config,
        state: &config,
        now: DateTime::<Utc>::UNIX_EPOCH,
    };
    let page = Page {
        response: &absent,
        headers: &absent,
        last_record: &absent,
        record: row,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
        parameters: &absent,
    };
    f(&context, &page)
}
