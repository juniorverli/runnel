//! Values in and out of the engine: JSON becomes engine values with the integer and number
//! rules the CDK's Python gives them, and a result becomes JSON again. A conversion failure names
//! no value, since a template may have read a credential.
use minijinja::value::{Enumerator, Object, Value, ValueKind};
use serde_json::{Map, Number, Value as Json};
use std::sync::Arc;

use super::datetime::{Day, Moment, Span};

/// The deepest JSON nesting a context or a result may carry.
const MAX_DEPTH: usize = 64;

/// A value that cannot be moved between JSON and the engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Unconvertible;

/// A JSON value as an engine value. An integer outside the signed 64-bit range is refused, never
/// turned into an approximate float.
pub(crate) fn to_value(json: &Json) -> Result<Value, Unconvertible> {
    convert(json, 0)
}

fn convert(json: &Json, depth: usize) -> Result<Value, Unconvertible> {
    if depth > MAX_DEPTH {
        return Err(Unconvertible);
    }
    Ok(match json {
        Json::Null => Value::from(()),
        Json::Bool(flag) => Value::from(*flag),
        Json::Number(number) => match number.as_i64() {
            Some(int) => Value::from(int),
            None if !number.to_string().contains(['.', 'e', 'E']) => return Err(Unconvertible),
            None => Value::from(
                number
                    .as_f64()
                    .filter(|float| float.is_finite())
                    .ok_or(Unconvertible)?,
            ),
        },
        Json::String(text) => Value::from(text.as_str()),
        Json::Array(items) => Value::from(
            items
                .iter()
                .map(|item| convert(item, depth + 1))
                .collect::<Result<Vec<_>, _>>()?,
        ),
        Json::Object(map) => Value::from_pairs(
            map.iter()
                .map(|(key, item)| Ok((key.as_str(), convert(item, depth + 1)?)))
                .collect::<Result<Vec<_>, Unconvertible>>()?,
        ),
    })
}

/// A JSON object as an engine mapping.
pub(crate) fn map_to_value(map: &Map<String, Json>) -> Result<Value, Unconvertible> {
    convert(&Json::Object(map.clone()), 0)
}

/// An engine value as JSON. A date, day or span is its Python text; "no value" is null.
pub(crate) fn to_json(value: &Value) -> Result<Json, Unconvertible> {
    back(value, 0)
}

fn back(value: &Value, depth: usize) -> Result<Json, Unconvertible> {
    if depth > MAX_DEPTH {
        return Err(Unconvertible);
    }
    Ok(match value.kind() {
        ValueKind::Undefined | ValueKind::None => Json::Null,
        ValueKind::Bool => Json::Bool(value.is_true()),
        ValueKind::Number => {
            if value.is_integer() {
                // An integer beyond the signed 64-bit range is refused, never rounded.
                Json::from(value.as_i64().ok_or(Unconvertible)?)
            } else {
                let float = f64::try_from(value.clone()).map_err(|_| Unconvertible)?;
                Json::Number(Number::from_f64(float).ok_or(Unconvertible)?)
            }
        }
        ValueKind::String => Json::String(value.as_str().ok_or(Unconvertible)?.to_owned()),
        ValueKind::Seq | ValueKind::Iterable => Json::Array(
            value
                .try_iter()
                .map_err(|_| Unconvertible)?
                .map(|item| back(&item, depth + 1))
                .collect::<Result<Vec<_>, _>>()?,
        ),
        ValueKind::Map => {
            let mut map = Map::new();
            for key in value.try_iter().map_err(|_| Unconvertible)? {
                let text = key.as_str().ok_or(Unconvertible)?.to_owned();
                let item = value.get_item(&key).map_err(|_| Unconvertible)?;
                map.insert(text, back(&item, depth + 1)?);
            }
            Json::Object(map)
        }
        ValueKind::Plain
            if value.downcast_object_ref::<Moment>().is_some()
                || value.downcast_object_ref::<Day>().is_some()
                || value.downcast_object_ref::<Span>().is_some() =>
        {
            Json::String(value.to_string())
        }
        _ => return Err(Unconvertible),
    })
}

/// A response header mapping: lookups ignore ASCII case while iteration keeps the names.
#[derive(Debug)]
pub(crate) struct Headers(Vec<(String, Value)>);

impl Headers {
    pub(crate) fn value(json: &Json) -> Result<Value, Unconvertible> {
        match json {
            Json::Object(map) => {
                let pairs = map
                    .iter()
                    .map(|(name, item)| Ok((name.clone(), convert(item, 1)?)))
                    .collect::<Result<Vec<_>, Unconvertible>>()?;
                Ok(Value::from_object(Self(pairs)))
            }
            other => convert(other, 0),
        }
    }
}

impl Object for Headers {
    fn get_value(self: &Arc<Self>, key: &Value) -> Option<Value> {
        let wanted = key.as_str()?;
        self.0
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(wanted))
            .map(|(_, item)| item.clone())
    }

    fn enumerate(self: &Arc<Self>) -> Enumerator {
        Enumerator::Values(
            self.0
                .iter()
                .map(|(name, _)| Value::from(name.as_str()))
                .collect(),
        )
    }
}

#[cfg(test)]
#[path = "../../tests/unit/template_engine/convert/tests.rs"]
mod tests;
