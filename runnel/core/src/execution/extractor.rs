//! Bounded JSON record extraction and combination.
use super::compile_common::fields_of;
use super::{ExecutionError, Result};
use chrono::{Datelike, Timelike};
use regex::Regex;
use serde_json::Value;
use std::sync::LazyLock;

#[derive(Clone)]
pub(super) enum RecordExtractor {
    Dpath {
        path: Vec<String>,
        expander: Option<RecordExpander>,
    },
    Combined {
        extractors: Vec<Self>,
        first_match: bool,
        skip_empty: bool,
    },
    /// `runnel.ext.object_values`: the upstream `ObjectDpathExtractor`, see `object_values`.
    ObjectValues {
        path: Vec<String>,
        inject_key: Option<String>,
    },
    /// `runnel.ext.jsonapi_flatten` and `runnel.ext.dotnet_dates`: `inner` reads the records,
    /// then `map` reshapes each one, see [`RecordMap`].
    Mapped { inner: Box<Self>, map: RecordMap },
}

/// How a [`RecordExtractor::Mapped`] reshapes each record its inner extractor read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RecordMap {
    /// `runnel.ext.jsonapi_flatten`: a JSON:API flattener, see `map_jsonapi`.
    JsonApi,
    /// `runnel.ext.dotnet_dates`: a .NET date converter, see `convert_dotnet_dates`.
    DotnetDates,
}

impl RecordMap {
    fn apply(self, mut record: Value) -> Result<Value> {
        match self {
            Self::JsonApi => map_jsonapi(&record),
            Self::DotnetDates => {
                convert_dotnet_dates(&mut record)?;
                Ok(record)
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct RecordExpander {
    path: Vec<String>,
    remain_original_record: bool,
    merge_parent: bool,
    emit_parent_on_empty: bool,
    /// `(parent_path, record_path)` of each `ParentFieldPath`, in declaration order.
    parent_fields: Vec<(Vec<String>, Vec<String>)>,
}

impl RecordExtractor {
    pub(super) fn combined(&self) -> bool {
        match self {
            Self::Dpath { .. } | Self::ObjectValues { .. } | Self::Mapped { .. } => false,
            Self::Combined { .. } => true,
        }
    }

    pub(super) fn has_expander(&self) -> bool {
        match self {
            Self::Dpath { expander, .. } => expander.is_some(),
            Self::Combined { extractors, .. } => extractors.iter().any(Self::has_expander),
            Self::ObjectValues { .. } | Self::Mapped { .. } => false,
        }
    }

    /// Whether the records of an incrementally decoded page are the decoded array's own items
    /// (an empty path), each possibly fanned out by an expander. Any other extractor reads a
    /// document it needs whole, or selects out of it ([`selection`](Self::selection)).
    pub(super) fn reads_items(&self) -> bool {
        matches!(self, Self::Dpath { path, .. } if path.is_empty())
    }

    /// The path an ordinary JSON document is walked at to find this extractor's records, when
    /// the records can be read selectively: a static `Dpath`. A wildcard segment fans out across
    /// the document and a combined extractor reads it several ways, so those need it whole.
    /// Whatever the extractor then does with each record (an expander) is
    /// [`extract_each`](Self::extract_each).
    pub(super) fn selection(&self) -> Option<&[String]> {
        match self {
            Self::Dpath { path, .. } if !path.iter().any(|key| key == "*") => Some(path),
            Self::Dpath { .. }
            | Self::Combined { .. }
            | Self::ObjectValues { .. }
            | Self::Mapped { .. } => None,
        }
    }

    /// The records one decoded item of an incrementally read page yields, handed to `emit` one
    /// at a time: the item itself, or the children its expander makes. `emitted` counts what
    /// the page yielded so far against `limit`. For a [`reads_items`](Self::reads_items)
    /// extractor, these are the records [`extract`](Self::extract) returns for the whole page.
    pub(super) fn extract_each(
        &self,
        item: Value,
        emitted: &mut usize,
        limit: usize,
        emit: &mut dyn FnMut(Value) -> Result<()>,
    ) -> Result<()> {
        let Self::Dpath { expander, .. } = self else {
            return Err(ExecutionError::Unsupported);
        };
        match expander {
            Some(expander) => expander.expand_each(item, emitted, limit, emit),
            None => {
                *emitted += 1;
                emit(item)
            }
        }
    }

    pub(super) fn extract(&self, response: &Value, limit: usize) -> Result<Vec<Value>> {
        self.extract_counted(response, limit)
            .map(|(records, _)| records)
    }

    /// As [`extract`](Self::extract), with the number of items the response held before an
    /// expander fanned them out: what a count-based paginator measures a page by (the API's
    /// page size and offset count its own items, not the children read out of them).
    pub(super) fn extract_counted(
        &self,
        response: &Value,
        limit: usize,
    ) -> Result<(Vec<Value>, usize)> {
        match self {
            Self::Dpath { path, expander } => {
                let matched;
                let records: &[Value] = if path.iter().any(|key| key == "*") {
                    // dpath's `values`: every match is one record; nothing matching is empty.
                    matched = wildcard_values(response, path, limit)?;
                    &matched
                } else {
                    // The path is read with an empty list as its default and yields nothing for a
                    // falsy value, so an absent path, `null`, `""`, `0` and `false` are an empty page.
                    match value_at_path(response, path) {
                        None | Some(Value::Null | Value::Bool(false)) => &[],
                        Some(Value::String(text)) if text.is_empty() => &[],
                        Some(Value::Number(number)) if number.as_f64() == Some(0.0) => &[],
                        Some(Value::Array(items)) => items.as_slice(),
                        Some(Value::Object(object)) if object.is_empty() => &[],
                        Some(value @ Value::Object(_)) if limit > 0 => std::slice::from_ref(value),
                        Some(Value::Object(_)) => return Err(ExecutionError::Budget),
                        Some(_) => return Err(ExecutionError::Response),
                    }
                };
                if records.len() > limit {
                    return Err(ExecutionError::Budget);
                }
                let mut output = Vec::new();
                for record in records {
                    if let Some(expander) = expander {
                        expander.expand(record, limit, &mut output)?;
                    } else {
                        output.push(record.clone());
                    }
                }
                Ok((output, records.len()))
            }
            Self::ObjectValues { path, inject_key } => {
                let records = object_values(value_at_path(response, path), inject_key.as_deref());
                if records.len() > limit {
                    return Err(ExecutionError::Budget);
                }
                let items = records.len();
                Ok((records, items))
            }
            Self::Mapped {
                inner,
                map: record_map,
            } => {
                let (records, items) = inner.extract_counted(response, limit)?;
                let records = records
                    .into_iter()
                    .map(|record| record_map.apply(record))
                    .collect::<Result<Vec<_>>>()?;
                Ok((records, items))
            }
            Self::Combined {
                extractors,
                first_match,
                skip_empty,
            } => {
                let mut combined = Vec::new();
                let mut combined_items = 0usize;
                for extractor in extractors {
                    let remaining = limit.saturating_sub(combined.len());
                    let (records, items) = extractor.extract_counted(response, remaining)?;
                    let (records, items) = if *skip_empty {
                        let records: Vec<Value> = records
                            .into_iter()
                            .filter(|record| !is_empty(record))
                            .collect();
                        // Without an expander an item is a record, and the empty ones are
                        // not counted, as before.
                        let items = if extractor.has_expander() {
                            items
                        } else {
                            records.len()
                        };
                        (records, items)
                    } else {
                        (records, items)
                    };
                    if *first_match && !records.is_empty() {
                        return Ok((records, items));
                    }
                    if combined.len().saturating_add(records.len()) > limit {
                        return Err(ExecutionError::Budget);
                    }
                    combined.extend(records);
                    combined_items = combined_items.saturating_add(items);
                }
                Ok((combined, combined_items))
            }
        }
    }
}

impl RecordExpander {
    pub(super) fn compile(value: &Value) -> Result<Self> {
        let object = value.as_object().ok_or(ExecutionError::Configuration)?;
        fields_of(value, "RecordExpander")?;
        if object
            .get("type")
            .is_some_and(|component_type| component_type.as_str() != Some("RecordExpander"))
        {
            return Err(ExecutionError::Unsupported);
        }
        let path = object["expand_records_from_field"]
            .as_array()
            .filter(|path| !path.is_empty() && path.len() <= 64)
            .ok_or(ExecutionError::Configuration)?
            .iter()
            .map(|part| {
                part.as_str()
                    .filter(|part| !part.is_empty() && !part.contains(['{', '}', '*']))
                    .map(str::to_owned)
                    .ok_or(ExecutionError::Unsupported)
            })
            .collect::<Result<Vec<_>>>()?;
        let boolean = |name: &str| match object.get(name) {
            None => Ok(false),
            Some(Value::Bool(value)) => Ok(*value),
            Some(_) => Err(ExecutionError::Configuration),
        };
        let emit_parent_on_empty = match object.get("on_no_records") {
            None => false,
            Some(Value::String(value)) if value == "skip" => false,
            Some(Value::String(value)) if value == "emit_parent" => true,
            _ => return Err(ExecutionError::Unsupported),
        };
        Ok(Self {
            path,
            remain_original_record: boolean("remain_original_record")?,
            merge_parent: boolean("merge_parent")?,
            emit_parent_on_empty,
            parent_fields: parent_fields(object)?,
        })
    }

    /// Copies each named parent value onto an expanded item, in declaration order. A missing
    /// parent value copies `null`, and a copied value is a deep copy of the parent's.
    fn apply_parent_fields(&self, parent: &Value, item: &mut Value) -> Result<()> {
        for (parent_path, record_path) in &self.parent_fields {
            let copied = value_at_path(parent, parent_path)
                .cloned()
                .unwrap_or(Value::Null);
            write_at_path(item, record_path, copied)?;
        }
        Ok(())
    }

    /// As [`expand`](Self::expand), one child at a time: a child is handed on and dropped
    /// before the next is built, so the page never holds all its fan-out at once.
    fn expand_each(
        &self,
        parent: Value,
        emitted: &mut usize,
        limit: usize,
        emit: &mut dyn FnMut(Value) -> Result<()>,
    ) -> Result<()> {
        let Some(Value::Array(items)) = value_at_path(&parent, &self.path) else {
            if self.emit_parent_on_empty {
                if *emitted >= limit {
                    return Err(ExecutionError::Budget);
                }
                *emitted += 1;
                emit(parent)?;
            }
            return Ok(());
        };
        if items.is_empty() && self.emit_parent_on_empty {
            if *emitted >= limit {
                return Err(ExecutionError::Budget);
            }
            *emitted += 1;
            return emit(parent);
        }
        for item in items {
            if *emitted >= limit {
                return Err(ExecutionError::Budget);
            }
            let mut expanded = if self.merge_parent {
                let mut merged = parent
                    .as_object()
                    .cloned()
                    .ok_or(ExecutionError::Response)?;
                remove_path(&mut merged, &self.path);
                let item = item.as_object().ok_or(ExecutionError::Response)?;
                merged.extend(item.clone());
                Value::Object(merged)
            } else {
                item.clone()
            };
            self.apply_parent_fields(&parent, &mut expanded)?;
            if self.remain_original_record {
                let object = expanded.as_object_mut().ok_or(ExecutionError::Response)?;
                object.insert("original_record".into(), parent.clone());
            }
            *emitted += 1;
            emit(expanded)?;
        }
        Ok(())
    }

    fn expand(&self, parent: &Value, limit: usize, output: &mut Vec<Value>) -> Result<()> {
        let Some(Value::Array(items)) = value_at_path(parent, &self.path) else {
            if self.emit_parent_on_empty {
                if output.len() >= limit {
                    return Err(ExecutionError::Budget);
                }
                output.push(parent.clone());
            }
            return Ok(());
        };
        if items.is_empty() && self.emit_parent_on_empty {
            if output.len() >= limit {
                return Err(ExecutionError::Budget);
            }
            output.push(parent.clone());
            return Ok(());
        }
        for item in items {
            if output.len() >= limit {
                return Err(ExecutionError::Budget);
            }
            let mut expanded = if self.merge_parent {
                let mut merged = parent
                    .as_object()
                    .cloned()
                    .ok_or(ExecutionError::Response)?;
                remove_path(&mut merged, &self.path);
                let item = item.as_object().ok_or(ExecutionError::Response)?;
                merged.extend(item.clone());
                Value::Object(merged)
            } else {
                item.clone()
            };
            self.apply_parent_fields(parent, &mut expanded)?;
            if self.remain_original_record {
                let object = expanded.as_object_mut().ok_or(ExecutionError::Response)?;
                object.insert("original_record".into(), parent.clone());
            }
            output.push(expanded);
        }
        Ok(())
    }
}

/// The records of `ObjectDpathExtractor` (`runnel.ext.object_values`) for the value at its path,
/// `None` when the path is absent (that reads as an empty list). A list is the records. A
/// mapping whose values are all mappings, an empty one too, gives one record per value, keyed as
/// `inject_key` when one is set. Any other truthy value is one record; a falsy one is none.
fn object_values(extracted: Option<&Value>, inject_key: Option<&str>) -> Vec<Value> {
    match extracted {
        None | Some(Value::Null | Value::Bool(false)) => Vec::new(),
        Some(Value::String(text)) if text.is_empty() => Vec::new(),
        Some(Value::Number(number)) if number.as_f64() == Some(0.0) => Vec::new(),
        Some(Value::Array(items)) => items.clone(),
        Some(Value::Object(object)) if object.values().all(Value::is_object) => object
            .iter()
            .map(|(key, value)| keyed_record(key, value, inject_key))
            .collect(),
        Some(other) => vec![other.clone()],
    }
}

/// One record of a mapping: the value, with its key injected as `inject_key` when one is set. The
/// value's own field of that name wins, as in `{inject: key, **value}`.
fn keyed_record(key: &str, value: &Value, inject_key: Option<&str>) -> Value {
    let Some(name) = inject_key else {
        return value.clone();
    };
    let mut record = serde_json::Map::new();
    record.insert(name.to_owned(), Value::String(key.to_owned()));
    if let Value::Object(fields) = value {
        record.extend(fields.clone());
    }
    Value::Object(record)
}

/// The values `path` matches when a `*` segment stands for every item of an array and every
/// value of an object. A missing key on the way matches nothing.
fn wildcard_values(response: &Value, path: &[String], limit: usize) -> Result<Vec<Value>> {
    let mut level: Vec<&Value> = vec![response];
    for key in path {
        let mut next = Vec::new();
        for value in level {
            match (key.as_str(), value) {
                ("*", Value::Array(items)) => next.extend(items),
                ("*", Value::Object(object)) => next.extend(object.values()),
                (_, Value::Array(items)) => {
                    next.extend(key.parse::<usize>().ok().and_then(|index| items.get(index)));
                }
                (_, Value::Object(object)) => next.extend(object.get(key)),
                _ => {}
            }
        }
        if next.len() > limit {
            return Err(ExecutionError::Budget);
        }
        level = next;
    }
    Ok(level.into_iter().cloned().collect())
}

fn value_at_path<'a>(mut value: &'a Value, path: &[String]) -> Option<&'a Value> {
    for key in path {
        value = if let Some(items) = value.as_array() {
            key.parse::<usize>()
                .ok()
                .and_then(|index| items.get(index))?
        } else {
            value.get(key)?
        };
    }
    Some(value)
}

fn remove_path(object: &mut serde_json::Map<String, Value>, path: &[String]) {
    let Some((last, parents)) = path.split_last() else {
        return;
    };
    let mut current = Value::Object(std::mem::take(object));
    let mut parent = &mut current;
    for key in parents {
        let next = match parent {
            Value::Array(items) => key
                .parse::<usize>()
                .ok()
                .and_then(|index| items.get_mut(index)),
            Value::Object(fields) => fields.get_mut(key),
            _ => None,
        };
        let Some(next) = next else {
            *object = current
                .as_object_mut()
                .map(std::mem::take)
                .unwrap_or_default();
            return;
        };
        parent = next;
    }
    if let Some(fields) = parent.as_object_mut() {
        fields.remove(last);
    } else if let Some(items) = parent.as_array_mut()
        && let Ok(index) = last.parse::<usize>()
        && index < items.len()
    {
        items.remove(index);
    }
    *object = current
        .as_object_mut()
        .map(std::mem::take)
        .unwrap_or_default();
}

/// The `parent_fields` of a `RecordExpander`: 1 to 16 `ParentFieldPath` entries, none of whose
/// record paths repeats or nests another. An absent field copies nothing.
fn parent_fields(
    object: &serde_json::Map<String, Value>,
) -> Result<Vec<(Vec<String>, Vec<String>)>> {
    let Some(entries) = object.get("parent_fields") else {
        return Ok(Vec::new());
    };
    let entries = entries.as_array().ok_or(ExecutionError::Configuration)?;
    if !(1..=16).contains(&entries.len()) {
        return Err(ExecutionError::Unsupported);
    }
    let mut pairs = Vec::with_capacity(entries.len());
    for entry in entries {
        let entry = entry.as_object().ok_or(ExecutionError::Configuration)?;
        if entry
            .keys()
            .any(|key| !matches!(key.as_str(), "type" | "parent_path" | "record_path"))
            || entry
                .get("type")
                .is_some_and(|component_type| component_type.as_str() != Some("ParentFieldPath"))
        {
            return Err(ExecutionError::Unsupported);
        }
        let parent_path = parent_field_path(entry.get("parent_path"))?;
        let record_path = parent_field_path(entry.get("record_path"))?;
        pairs.push((parent_path, record_path));
    }
    let overlapping = pairs.iter().enumerate().any(|(index, (_, record))| {
        pairs[index + 1..]
            .iter()
            .any(|(_, other)| record.starts_with(other) || other.starts_with(record))
    });
    if overlapping {
        return Err(ExecutionError::Unsupported);
    }
    Ok(pairs)
}

/// A `parent_path` or `record_path`: 1 to 16 non-empty strings with no glob or template character.
fn parent_field_path(value: Option<&Value>) -> Result<Vec<String>> {
    let parts = value
        .and_then(Value::as_array)
        .ok_or(ExecutionError::Configuration)?;
    if !(1..=16).contains(&parts.len()) {
        return Err(ExecutionError::Unsupported);
    }
    parts
        .iter()
        .map(|part| {
            part.as_str()
                .filter(|part| !part.is_empty() && !part.contains(['{', '}', '*', '?', '[']))
                .map(str::to_owned)
                .ok_or(ExecutionError::Unsupported)
        })
        .collect()
}

/// Writes `value` at `path` inside `container`, which `path[0]` addresses. A missing key on the
/// way gets an object, or an array when the next segment is numeric. A scalar on the way is a
/// response error, and so is a numeric index more than one past the end of an array.
fn write_at_path(container: &mut Value, path: &[String], value: Value) -> Result<()> {
    let (key, rest) = path.split_first().ok_or(ExecutionError::Configuration)?;
    let Some(next) = rest.first() else {
        *slot(container, key, || Value::Null)? = value;
        return Ok(());
    };
    let child = slot(container, key, || empty_container(next))?;
    write_at_path(child, rest, value)
}

/// The value `key` addresses in `container`, made by `fresh` when it is not there yet.
fn slot<'a>(
    container: &'a mut Value,
    key: &str,
    fresh: impl FnOnce() -> Value,
) -> Result<&'a mut Value> {
    match container {
        Value::Object(fields) => Ok(fields.entry(key.to_owned()).or_insert_with(fresh)),
        Value::Array(items) => {
            let index = key.parse::<usize>().map_err(|_| ExecutionError::Response)?;
            if index == items.len() {
                items.push(fresh());
            }
            items.get_mut(index).ok_or(ExecutionError::Response)
        }
        _ => Err(ExecutionError::Response),
    }
}

/// What a missing intermediate key holds: an array before a numeric segment, else an object.
fn empty_container(next: &str) -> Value {
    if next.parse::<usize>().is_ok() {
        Value::Array(Vec::new())
    } else {
        Value::Object(serde_json::Map::new())
    }
}

fn is_empty(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(value) => value.is_empty(),
        Value::Object(value) => value.is_empty(),
        Value::Array(value) => value.is_empty(),
        Value::Bool(_) | Value::Number(_) => false,
    }
}

/// `runnel.ext.jsonapi_flatten` over one `data` element, as a JSON:API flattener
/// reads it. The record is `attributes`, then `id`, then one entry per relationship whose `data` is
/// truthy: the list of its item ids. Later keys overwrite earlier ones.
fn map_jsonapi(element: &Value) -> Result<Value> {
    let element = element.as_object().ok_or(ExecutionError::Response)?;
    let mut record = element
        .get("attributes")
        .and_then(Value::as_object)
        .cloned()
        .ok_or(ExecutionError::Response)?;
    let id = element.get("id").cloned().ok_or(ExecutionError::Response)?;
    record.insert("id".to_owned(), id);
    if let Some(relationships) = element.get("relationships") {
        let relationships = relationships.as_object().ok_or(ExecutionError::Response)?;
        for (name, relationship) in relationships {
            let relationship = relationship.as_object().ok_or(ExecutionError::Response)?;
            if let Some(ids) = relationship_ids(relationship.get("data"))? {
                record.insert(name.clone(), ids);
            }
        }
    }
    Ok(Value::Object(record))
}

/// The ids a relationship's `data` names, as a list, or `None` when `data` is absent or falsy. A
/// single object is a list of one, and an item without `id` gives `null`.
fn relationship_ids(data: Option<&Value>) -> Result<Option<Value>> {
    let items: Vec<&Value> = match data {
        None | Some(Value::Null | Value::Bool(false)) => return Ok(None),
        Some(Value::String(text)) if text.is_empty() => return Ok(None),
        Some(Value::Number(number)) if number.as_f64() == Some(0.0) => return Ok(None),
        Some(Value::Array(items)) if items.is_empty() => return Ok(None),
        Some(Value::Object(object)) if object.is_empty() => return Ok(None),
        Some(Value::Array(items)) => items.iter().collect(),
        Some(item @ Value::Object(_)) => vec![item],
        Some(_) => return Err(ExecutionError::Response),
    };
    let ids = items
        .into_iter()
        .map(|item| -> Result<Value> {
            let item = item.as_object().ok_or(ExecutionError::Response)?;
            Ok(item.get("id").cloned().unwrap_or(Value::Null))
        })
        .collect::<Result<Vec<Value>>>()?;
    Ok(Some(Value::Array(ids)))
}

/// `runnel.ext.dotnet_dates` over one record, as a .NET date converter converts it in
/// place. Only a record that is an object is converted.
fn convert_dotnet_dates(record: &mut Value) -> Result<()> {
    match record {
        Value::Object(fields) => fields.values_mut().try_for_each(convert_dotnet_field),
        _ => Ok(()),
    }
}

/// One value inside a record. A string converts when it holds a `/Date(...)/`. The values of an
/// object convert, and so do the object items of an array. A string that is an array item stays.
fn convert_dotnet_field(value: &mut Value) -> Result<()> {
    match value {
        Value::String(text) => {
            if let Some(instant) = dotnet_instant(text)? {
                *text = instant;
            }
            Ok(())
        }
        Value::Object(fields) => fields.values_mut().try_for_each(convert_dotnet_field),
        Value::Array(items) => items
            .iter_mut()
            .filter(|item| item.is_object())
            .try_for_each(convert_dotnet_field),
        _ => Ok(()),
    }
}

/// The instant a `/Date(ms[+|-hhmm])/` in `text` names, as `YYYY-MM-DDTHH:MM:SS+00:00`, or `None`
/// when `text` holds no such pattern. The pattern is searched for anywhere in the text.
fn dotnet_instant(text: &str) -> Result<Option<String>> {
    static DOTNET_DATE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"Date\((-?[0-9]+)([-+])?([0-9]+)?\)").expect("a literal pattern compiles")
    });
    let Some(captures) = DOTNET_DATE.captures(text) else {
        return Ok(None);
    };
    let millis: i64 = captures[1].parse().map_err(|_| ExecutionError::Response)?;
    // The milliseconds are dropped, and a negative value is floored.
    let mut seconds = millis.div_euclid(1000);
    if let Some(offset) = captures.get(3) {
        let digits = offset.as_str();
        if digits.len() < 3 {
            return Err(ExecutionError::Response);
        }
        let sign: i64 = if captures.get(2).is_some_and(|sign| sign.as_str() == "+") {
            1
        } else {
            -1
        };
        let hours = sign
            * digits[..2]
                .parse::<i64>()
                .map_err(|_| ExecutionError::Response)?;
        let minutes = sign
            * digits[2..]
                .parse::<i64>()
                .map_err(|_| ExecutionError::Response)?;
        let shift = minutes
            .checked_mul(60)
            .and_then(|minutes| minutes.checked_add(hours * 3600))
            .ok_or(ExecutionError::Response)?;
        seconds = seconds.checked_add(shift).ok_or(ExecutionError::Response)?;
    }
    let instant = chrono::DateTime::from_timestamp(seconds, 0).ok_or(ExecutionError::Response)?;
    if !(1..=9999).contains(&instant.year()) {
        return Err(ExecutionError::Response);
    }
    Ok(Some(format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}+00:00",
        instant.year(),
        instant.month(),
        instant.day(),
        instant.hour(),
        instant.minute(),
        instant.second()
    )))
}

#[cfg(test)]
#[path = "../../tests/unit/execution/extractor/tests.rs"]
mod tests;
