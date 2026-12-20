//! A field path of a quality check: a column name, or a JSON Pointer for a value inside one.
use serde_json::Value;

/// The longest field path, in bytes.
pub const MAX_PATH_BYTES: usize = 256;
/// The most segments a field path has.
pub const MAX_PATH_SEGMENTS: usize = 8;

/// A path into the record a destination receives.
///
/// Written as a plain column name (`id`), or as a JSON Pointer that starts with `/`
/// (`/customer/id`, with `~1` for a slash and `~0` for a tilde inside a name). The first segment
/// names a column of the stream's output record; later segments descend into an object, and into
/// the JSON text of a column the destination stores as text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FieldPath {
    text: String,
    segments: Vec<String>,
}

/// What a path found in one record.
pub enum Found<'a> {
    /// A segment is missing, or an intermediate value is neither an object nor JSON object text.
    Absent,
    Borrowed(&'a Value),
    /// The value was read out of a column's JSON text.
    Owned(Value),
}

impl Found<'_> {
    /// The value, or `None` when the path found nothing.
    #[must_use]
    pub fn value(&self) -> Option<&Value> {
        match self {
            Self::Absent => None,
            Self::Borrowed(value) => Some(value),
            Self::Owned(value) => Some(value),
        }
    }

    /// Whether the record holds no value there: the path found nothing, or an explicit null.
    #[must_use]
    pub fn is_null(&self) -> bool {
        self.value().is_none_or(Value::is_null)
    }
}

impl FieldPath {
    /// Read a path as written, or `None` when it is empty, too long, too deep or malformed.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        if text.is_empty() || text.len() > MAX_PATH_BYTES || text.chars().any(char::is_control) {
            return None;
        }
        let segments = match text.strip_prefix('/') {
            Some(pointer) => pointer
                .split('/')
                .map(unescape)
                .collect::<Option<Vec<_>>>()?,
            None if text.contains('/') => return None,
            None => vec![text.to_owned()],
        };
        (segments.len() <= MAX_PATH_SEGMENTS && segments.iter().all(|segment| !segment.is_empty()))
            .then(|| Self {
                text: text.to_owned(),
                segments,
            })
    }

    /// The path as written.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// The value of this path in `record`. A path no column of the record answers is looked up in
    /// the record's payload column (`_runnel_record_json`), where the fields the stream's schema
    /// does not declare are kept.
    #[must_use]
    pub fn find<'a>(&self, record: &'a Value) -> Found<'a> {
        match descend(record, &self.segments) {
            Found::Absent => self.find_in_payload(record),
            found => found,
        }
    }

    fn find_in_payload<'a>(&self, record: &Value) -> Found<'a> {
        let parsed;
        let payload = match record.get(crate::output_contract::PAYLOAD_COLUMN) {
            Some(Value::String(text)) if text.starts_with('{') => {
                parsed = serde_json::from_str::<Value>(text).ok();
                parsed.as_ref()
            }
            Some(object @ Value::Object(_)) => Some(object),
            _ => None,
        };
        payload.map_or(Found::Absent, |payload| {
            match descend(payload, &self.segments) {
                Found::Absent => Found::Absent,
                found => Found::Owned(found.value().cloned().unwrap_or(Value::Null)),
            }
        })
    }
}

fn unescape(segment: &str) -> Option<String> {
    let mut out = String::with_capacity(segment.len());
    let mut chars = segment.chars();
    while let Some(c) = chars.next() {
        if c == '~' {
            match chars.next()? {
                '0' => out.push('~'),
                '1' => out.push('/'),
                _ => return None,
            }
        } else {
            out.push(c);
        }
    }
    Some(out)
}

fn descend<'a>(value: &'a Value, segments: &[String]) -> Found<'a> {
    let Some((first, rest)) = segments.split_first() else {
        return Found::Borrowed(value);
    };
    match value {
        Value::Object(map) => map
            .get(first)
            .map_or(Found::Absent, |inner| descend(inner, rest)),
        // A destination may store a nested column as JSON text: read it only when the path goes
        // deeper, and only a text that is an object.
        Value::String(text) if text.starts_with('{') => match serde_json::from_str::<Value>(text) {
            Ok(parsed @ Value::Object(_)) => match descend(&parsed, segments) {
                Found::Absent => Found::Absent,
                found => Found::Owned(found.value().cloned().unwrap_or(Value::Null)),
            },
            _ => Found::Absent,
        },
        _ => Found::Absent,
    }
}
