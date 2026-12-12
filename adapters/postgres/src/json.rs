//! Decode server JSON without rounding numbers or collapsing duplicate keys.
//!
//! Raw values distinguish actual objects from serde_json's synthetic map used
//! for arbitrary-precision numbers. Borrowing each subtree avoids copying raw
//! document text at every nesting level; the owned Value is the final record.

use runnel_core::execution::ExecutionError;
use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value, value::RawValue};

const MAX_DEPTH: usize = 128;

pub(super) fn parse_record(text: &str) -> Result<Value, ExecutionError> {
    let raw: &RawValue = serde_json::from_str(text).map_err(|_| ExecutionError::Response)?;
    parse_value(raw, 0).map_err(|_| ExecutionError::Response)
}

fn parse_value(raw: &RawValue, depth: usize) -> Result<Value, serde_json::Error> {
    use serde::Deserializer;
    if depth >= MAX_DEPTH {
        return Err(de::Error::custom("JSON nesting limit exceeded"));
    }
    let text = raw.get();
    let mut deserializer = serde_json::Deserializer::from_str(text);
    match text.as_bytes().first() {
        Some(b'{') => deserializer.deserialize_map(ObjectVisitor(depth + 1)),
        Some(b'[') => deserializer.deserialize_seq(ArrayVisitor(depth + 1)),
        _ => serde_json::from_str(text),
    }
}

struct ObjectVisitor(usize);

impl<'de> Visitor<'de> for ObjectVisitor {
    type Value = Value;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("an object with unique keys")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Value, A::Error> {
        let mut object = Map::new();
        while let Some(key) = access.next_key::<String>()? {
            if object.contains_key(&key) {
                return Err(de::Error::custom("duplicate JSON object key"));
            }
            let raw = access.next_value::<&'de RawValue>()?;
            let value = parse_value(raw, self.0).map_err(de::Error::custom)?;
            object.insert(key, value);
        }
        Ok(Value::Object(object))
    }
}

struct ArrayVisitor(usize);

impl<'de> Visitor<'de> for ArrayVisitor {
    type Value = Value;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON array")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut access: A) -> Result<Value, A::Error> {
        let mut values = Vec::new();
        while let Some(raw) = access.next_element::<&'de RawValue>()? {
            values.push(parse_value(raw, self.0).map_err(de::Error::custom)?);
        }
        Ok(Value::Array(values))
    }
}

#[cfg(test)]
#[path = "../tests/unit/json/tests.rs"]
mod tests;
