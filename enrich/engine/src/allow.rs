//! The allow-list of input fields (`enrich.allow_input`): which columns of an input row, and which
//! paths into a JSON column, may reach the model.
//!
//! An entry is a column name (`body`) or a path of names joined by dots (`payload.customer.note`):
//! the first name is an input column, the others are keys of nested objects in it. The list is
//! applied where a prompt is rendered, before anything is counted, hashed, cached, batched or sent:
//! the `input` object that the instruction and the `metadata` template see holds the allowed
//! fields and nothing else, so a template that names another column renders it empty. The text an
//! operation reads with `from: input.<column>` must be a whole column that the list names, which
//! `parse` checks offline.
//!
//! A path reaches objects only: a name that is a key of an array element is not a path. A path that
//! a row lacks is simply absent from that row's `input`.

use serde_json::{Map, Value};

/// The most names one entry may join.
pub(crate) const MAX_DEPTH: usize = 8;
/// The most entries one list may hold.
pub(crate) const MAX_ENTRIES: usize = 64;

/// The names of `entry`, or `None` when it is not a column name or a path of at most
/// [`MAX_DEPTH`] names.
pub(crate) fn segments(entry: &str) -> Option<Vec<&str>> {
    let parts: Vec<&str> = entry.split('.').collect();
    (parts.len() <= MAX_DEPTH && parts.iter().all(|part| crate::read::is_column_name(part)))
        .then_some(parts)
}

fn value_at<'a>(columns: &'a Map<String, Value>, path: &[&str]) -> Option<&'a Value> {
    let (first, rest) = path.split_first()?;
    let mut value = columns.get(*first)?;
    for name in rest {
        value = value.as_object()?.get(*name)?;
    }
    Some(value)
}

fn insert(out: &mut Map<String, Value>, path: &[&str], value: &Value) {
    let Some((first, rest)) = path.split_first() else {
        return;
    };
    if rest.is_empty() {
        out.insert((*first).to_owned(), value.clone());
        return;
    }
    let slot = out
        .entry((*first).to_owned())
        .or_insert_with(|| Value::Object(Map::new()));
    if let Value::Object(inner) = slot {
        insert(inner, rest, value);
    }
}

/// The part of `columns` the list `allow` names. An entry that is not a valid entry, or that the row
/// lacks, adds nothing. A whole column and a path into it give the whole column.
pub(crate) fn project(columns: &Map<String, Value>, allow: &[String]) -> Map<String, Value> {
    let mut entries: Vec<Vec<&str>> = allow.iter().filter_map(|entry| segments(entry)).collect();
    // Whole columns first, so a path into one of them changes nothing.
    entries.sort_by_key(Vec::len);
    let mut out = Map::new();
    for path in entries {
        if let Some(value) = value_at(columns, &path) {
            insert(&mut out, &path, value);
        }
    }
    out
}

#[cfg(test)]
#[path = "../tests/unit/allow/tests.rs"]
mod tests;
