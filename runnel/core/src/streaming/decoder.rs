//! From one event to a [`FeedItem`]: the same rules for every wire form.
use super::feed::{FeedError, FeedItem};
use crate::commit::MAX_SYNC_TOKEN_BYTES;
use serde_json::Value;

/// One event as a wire form parsed it, before the manifest's paths are applied.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct RawEvent {
    /// The event stream's `id` (the last event id in force when the event was dispatched).
    pub id: Option<String>,
    /// The event stream's `event` field; none means the default type, `message`.
    pub event_type: Option<String>,
    /// The event's payload as text: JSON.
    pub data: Vec<u8>,
    /// What the event weighed on the wire.
    pub bytes: usize,
}

/// Where an event's resumption position comes from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PositionSource {
    /// The event's own id (event streams).
    EventId,
    /// A field of the event's JSON; a string or a number.
    Field(Vec<String>),
    /// The sender gives no position (webhook form).
    None,
}

/// Applies a stream's `records_path`, `position` and `event_types` to raw events.
#[derive(Clone, Debug)]
pub struct EventDecoder {
    records_path: Vec<String>,
    position: PositionSource,
    event_types: Vec<String>,
}

fn at<'a>(value: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter().try_fold(value, |value, key| match value {
        Value::Object(object) => object.get(key),
        Value::Array(items) => key.parse::<usize>().ok().and_then(|index| items.get(index)),
        _ => None,
    })
}

/// A position is sent in a header or a URL, so it must be one short line of printable text.
fn position_text(text: &str) -> Option<String> {
    (!text.is_empty()
        && text.len() <= MAX_SYNC_TOKEN_BYTES
        && !text
            .bytes()
            .any(|byte| (byte < 32 && byte != b'\t') || byte == 127))
    .then(|| text.to_owned())
}

impl EventDecoder {
    pub fn new(
        records_path: Vec<String>,
        position: PositionSource,
        event_types: Vec<String>,
    ) -> Self {
        Self {
            records_path,
            position,
            event_types,
        }
    }

    /// Decode an event of an event stream or a message of another form.
    ///
    /// An event of a type the manifest does not read yields no records and keeps its id as the
    /// position, so the committed position can pass it. An event without a payload (a
    /// keep-alive that names an id) does the same.
    pub fn decode(&self, event: &RawEvent) -> Result<FeedItem, FeedError> {
        let skipped = !self.event_types.is_empty()
            && !self
                .event_types
                .iter()
                .any(|name| name == event.event_type.as_deref().unwrap_or("message"));
        let id = event.id.as_deref().and_then(position_text);
        let blank = event.data.iter().all(u8::is_ascii_whitespace);
        if skipped || blank {
            return Ok(FeedItem {
                records: Vec::new(),
                position: matches!(self.position, PositionSource::EventId)
                    .then_some(id)
                    .flatten(),
                bytes: event.bytes,
            });
        }
        let payload = crate::parse_strict_json(&event.data).map_err(|_| FeedError::Malformed)?;
        self.item(&payload, id, event.bytes)
    }

    /// Whether every event has to carry its own position: the stream reads it from a field of
    /// the event. A run could not resume from an event that omits it.
    #[must_use]
    pub fn requires_position_field(&self) -> bool {
        matches!(self.position, PositionSource::Field(_))
    }

    /// Decode a payload that is already JSON, with the id its wire form gave it, if any.
    pub fn item(
        &self,
        payload: &Value,
        id: Option<String>,
        bytes: usize,
    ) -> Result<FeedItem, FeedError> {
        let records = match at(payload, &self.records_path) {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(items)) => items.clone(),
            Some(object @ Value::Object(_)) => vec![object.clone()],
            Some(_) => return Err(FeedError::Malformed),
        };
        if records.iter().any(|record| !record.is_object()) {
            return Err(FeedError::Malformed);
        }
        let position = match &self.position {
            PositionSource::EventId => id,
            PositionSource::Field(path) => match at(payload, path) {
                None | Some(Value::Null) => None,
                Some(Value::String(text)) => Some(position_text(text).ok_or(FeedError::Malformed)?),
                Some(Value::Number(number)) => Some(number.to_string()),
                Some(_) => return Err(FeedError::Malformed),
            },
            PositionSource::None => None,
        };
        Ok(FeedItem {
            records,
            position,
            bytes,
        })
    }
}
