//! The rules that pick the endpoints worth a stream, and how each one pages.
//!
//! Only `GET` operations are read, so nothing that changes data is ever generated. An operation is
//! skipped when it is deprecated, when its path has a parameter (a detail call needs a parent; those
//! streams are written by hand), when it answers for the calling user only, when a query parameter is
//! required (or the description says one of several is), or when it answers a single object. The
//! curation's allow list admits a skipped endpoint (except a deprecated one or one with a path
//! parameter) and its deny list leaves out one the rules keep.
use crate::curation::{AllowRule, Curation, IncrementalMode, IncrementalRule};
use regex::Regex;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::LazyLock;

/// How deep a chain of `$ref` may go before the document is called malformed.
const MAX_REF_DEPTH: usize = 32;

/// The sort order a data feed asks for: the newest records first.
pub const DESCENDING: &str = "descending";

/// Text that marks an operation that answers for the calling user only.
static PER_USER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)\b(logged[- ]in user|current user|requesting user|calling user|the user's own)\b",
    )
    .expect("a valid pattern")
});

/// Text that says a parameter the document marks optional is required after all.
static CONDITIONALLY_REQUIRED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(\bis required\b|\bare required\b|must include one of|must be provided)")
        .expect("a valid pattern")
});

/// A page-size maximum written in a parameter's description.
static DOCUMENTED_MAXIMUM: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:\bmax(?:imum)?(?:\s+(?:of|is|value))?|\bbetween\s+\d+\s+and)\s*:?\s*(\d+)")
        .expect("a valid pattern")
});

/// What the response holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    /// `{"entities": [...], ...}`.
    Entities,
    /// A JSON array.
    Array,
    /// One object: one record.
    Single,
}

/// How the endpoint pages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Paging {
    /// `pageNumber` and `pageSize`, ended by the response's `pageCount`.
    PageCount,
    /// `pageNumber` and `pageSize` with no `pageCount`: a short page ends it.
    PageIncrement,
    /// The response's `nextUri` is the next request (`after`, `cursor` or `nextPage` tokens).
    NextUri,
    /// One request.
    None,
}

/// How a stream reads only what changed since the last run: the record field the cursor reads and
/// the server filters or sorts by.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Incremental {
    pub mode: IncrementalMode,
    pub cursor_field: String,
}

/// One generated stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stream {
    pub path: String,
    pub name: String,
    pub shape: Shape,
    pub paging: Paging,
    /// The query parameter that carries the page size (`pageSize` or `limit`), if any.
    pub page_size_parameter: Option<String>,
    /// The page size, when it differs from the curation's default.
    pub page_size_override: Option<u64>,
    pub primary_key: Vec<String>,
    pub request_parameters: BTreeMap<String, String>,
    /// The incremental read, when the curation names one.
    pub incremental: Option<Incremental>,
}

/// Why an operation has no stream.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Skip {
    Deprecated,
    PathParameter,
    PerUser,
    RequiredParameter(String),
    ConditionallyRequired,
    SingleObject,
    /// The listing's items are plain strings or numbers, which are not records.
    ScalarItems,
    NoResponseSchema,
    Denied(String),
}

impl Skip {
    /// The reason as a short label for the report.
    #[must_use]
    pub fn label(&self) -> &'static str {
        match self {
            Self::Deprecated => "deprecated",
            Self::PathParameter => "path parameter (a detail call without a parent)",
            Self::PerUser => "answers for the calling user only",
            Self::RequiredParameter(_) => "required query parameter",
            Self::ConditionallyRequired => "the description requires a parameter",
            Self::SingleObject => "single object",
            Self::ScalarItems => "items are plain values, not records",
            Self::NoResponseSchema => "no 200 response schema",
            Self::Denied(_) => "deny list",
        }
    }
}

/// The result of reading a document.
#[derive(Debug, Default)]
pub struct Selection {
    pub streams: Vec<Stream>,
    /// Every skipped `GET`, by path.
    pub skipped: BTreeMap<String, Skip>,
}

/// Follow `$ref` (a local JSON pointer) until a schema without one.
fn resolve<'a>(document: &'a Value, mut schema: &'a Value) -> Result<&'a Value, String> {
    for _ in 0..MAX_REF_DEPTH {
        let Some(reference) = schema.get("$ref").and_then(Value::as_str) else {
            return Ok(schema);
        };
        let pointer = reference
            .strip_prefix('#')
            .ok_or_else(|| format!("{reference} is not a local reference"))?;
        schema = document
            .pointer(pointer)
            .ok_or_else(|| format!("{reference} names nothing in the document"))?;
    }
    Err("a $ref chain is too deep".to_owned())
}

fn properties(schema: &Value) -> Option<&Map<String, Value>> {
    schema.get("properties").and_then(Value::as_object)
}

/// The query parameters of an operation, by name. A `$ref` parameter is resolved.
fn query_parameters<'a>(
    document: &'a Value,
    operation: &'a Value,
) -> Result<BTreeMap<&'a str, &'a Value>, String> {
    let mut found = BTreeMap::new();
    for parameter in operation
        .get("parameters")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let parameter = resolve(document, parameter)?;
        if parameter.get("in").and_then(Value::as_str) == Some("query")
            && let Some(name) = parameter.get("name").and_then(Value::as_str)
        {
            found.insert(name, parameter);
        }
    }
    Ok(found)
}

/// The 200 response schema (Swagger 2 `schema`, or OpenAPI 3 `content.application/json.schema`).
fn response_schema<'a>(
    document: &'a Value,
    operation: &'a Value,
) -> Result<Option<&'a Value>, String> {
    let Some(ok) = operation.pointer("/responses/200") else {
        return Ok(None);
    };
    let ok = resolve(document, ok)?;
    let schema = ok
        .get("schema")
        .or_else(|| ok.pointer("/content/application~1json/schema"));
    schema.map(|schema| resolve(document, schema)).transpose()
}

/// The stream name made from a path: the part after the prefix, every run of other characters
/// than lowercase letters and digits turned into one `_`.
#[must_use]
pub fn stream_name(path: &str, prefix: &str) -> String {
    let rest = path
        .strip_prefix(prefix)
        .unwrap_or(path)
        .to_ascii_lowercase();
    let mut name = String::with_capacity(rest.len());
    for character in rest.chars() {
        if character.is_ascii_alphanumeric() {
            name.push(character);
        } else if !name.ends_with('_') && !name.is_empty() {
            name.push('_');
        }
    }
    name.trim_end_matches('_').to_owned()
}

/// The page-size maximum the document gives a parameter: `maximum`, or a number in its text.
fn documented_maximum(parameter: &Value) -> Option<u64> {
    parameter
        .get("maximum")
        .and_then(Value::as_u64)
        .or_else(|| {
            let text = parameter.get("description").and_then(Value::as_str)?;
            DOCUMENTED_MAXIMUM
                .captures(text)
                .and_then(|captures| captures[1].parse().ok())
        })
}

fn text_of(operation: &Value) -> String {
    ["summary", "description"]
        .iter()
        .filter_map(|key| operation.get(*key).and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Why the rules skip an operation that the allow list does not name, if they do.
fn rule_skip(path: &str, operation: &Value, query: &BTreeMap<&str, &Value>) -> Option<Skip> {
    if path.split('/').any(|segment| segment == "me") || PER_USER.is_match(&text_of(operation)) {
        return Some(Skip::PerUser);
    }
    if let Some((name, _)) = query
        .iter()
        .find(|(_, parameter)| parameter.get("required").and_then(Value::as_bool) == Some(true))
    {
        return Some(Skip::RequiredParameter((*name).to_owned()));
    }
    if operation
        .get("description")
        .and_then(Value::as_str)
        .is_some_and(|text| CONDITIONALLY_REQUIRED.is_match(text))
    {
        return Some(Skip::ConditionallyRequired);
    }
    None
}

/// The response shape and the schema of one record.
fn shape_of<'a>(
    document: &'a Value,
    schema: &'a Value,
) -> Result<(Shape, Option<&'a Value>), String> {
    if schema.get("type").and_then(Value::as_str) == Some("array") {
        let item = schema
            .get("items")
            .map(|item| resolve(document, item))
            .transpose()?;
        return Ok((Shape::Array, item));
    }
    if let Some(entities) = properties(schema).and_then(|props| props.get("entities")) {
        let entities = resolve(document, entities)?;
        let item = entities
            .get("items")
            .map(|item| resolve(document, item))
            .transpose()?;
        return Ok((Shape::Entities, item));
    }
    Ok((Shape::Single, Some(schema)))
}

fn paging_of(shape: Shape, schema: &Value, query: &BTreeMap<&str, &Value>) -> Paging {
    if shape != Shape::Entities {
        return Paging::None;
    }
    let response = properties(schema);
    let has = |key: &str| response.is_some_and(|props| props.contains_key(key));
    if query.contains_key("pageNumber") {
        if has("pageCount") {
            Paging::PageCount
        } else {
            Paging::PageIncrement
        }
    } else if has("nextUri") {
        Paging::NextUri
    } else {
        Paging::None
    }
}

/// Read every `GET` of the document under the curation's prefix.
///
/// # Errors
/// A malformed reference, an allow entry that names no `GET` or names a deprecated one or one with
/// a path parameter, a deny entry that leaves out nothing, or two streams with one name.
pub fn select(document: &Value, curation: &Curation) -> Result<Selection, Vec<String>> {
    let mut selection = Selection::default();
    let mut errors = Vec::new();
    let paths = document
        .get("paths")
        .and_then(Value::as_object)
        .ok_or_else(|| vec!["the document has no paths".to_owned()])?;
    let mut denied_used = vec![false; curation.deny.len()];
    for (path, operations) in paths {
        if !path.starts_with(&curation.path_prefix) {
            continue;
        }
        let Some(operation) = operations.get("get") else {
            continue;
        };
        match stream_of(document, curation, path, operation) {
            Ok(Ok(stream)) => selection.streams.push(stream),
            Ok(Err(skip)) => {
                if let Skip::Denied(_) = skip
                    && let Some(index) = curation.deny.iter().position(|rule| rule.matches(path))
                {
                    denied_used[index] = true;
                }
                selection.skipped.insert(path.clone(), skip);
            }
            Err(error) => errors.push(format!("{path}: {error}")),
        }
    }
    for rule in &curation.incremental {
        let generated = selection
            .streams
            .iter()
            .any(|stream| stream.path == rule.path);
        let refused = errors
            .iter()
            .any(|error| error.starts_with(&format!("{}: ", rule.path)));
        if !generated && !refused {
            errors.push(format!(
                "incremental: {} is not a generated stream",
                rule.path
            ));
        }
    }
    for rule in &curation.allow {
        let operation = paths.get(&rule.path).and_then(|ops| ops.get("get"));
        match (operation, selection.skipped.get(&rule.path)) {
            (None, _) => errors.push(format!("allow: {} names no GET operation", rule.path)),
            (Some(_), Some(skip @ (Skip::Deprecated | Skip::PathParameter))) => errors.push(
                format!("allow: {} cannot be admitted ({})", rule.path, skip.label()),
            ),
            (Some(_), Some(Skip::Denied(_))) => {
                errors.push(format!("allow: {} is also on the deny list", rule.path));
            }
            _ => {}
        }
    }
    for (rule, used) in curation.deny.iter().zip(denied_used) {
        if !used {
            errors.push(format!(
                "deny: {} leaves out no generated stream",
                rule.label()
            ));
        }
    }
    let mut names = BTreeMap::new();
    for stream in &selection.streams {
        if let Some(other) = names.insert(stream.name.clone(), stream.path.clone()) {
            errors.push(format!(
                "{} and {} both make the stream name {}",
                other, stream.path, stream.name
            ));
        }
    }
    selection.streams.sort_by(|a, b| a.path.cmp(&b.path));
    if errors.is_empty() {
        Ok(selection)
    } else {
        Err(errors)
    }
}

/// The stream of one `GET`, or why it has none. The outer error is a malformed document.
fn stream_of(
    document: &Value,
    curation: &Curation,
    path: &str,
    operation: &Value,
) -> Result<Result<Stream, Skip>, String> {
    if operation.get("deprecated").and_then(Value::as_bool) == Some(true) {
        return Ok(Err(Skip::Deprecated));
    }
    if path.contains('{') {
        return Ok(Err(Skip::PathParameter));
    }
    let query = query_parameters(document, operation)?;
    let allowed = curation.allowed(path);
    if allowed.is_none()
        && let Some(skip) = rule_skip(path, operation, &query)
    {
        return Ok(Err(skip));
    }
    let Some(schema) = response_schema(document, operation)? else {
        return Ok(Err(Skip::NoResponseSchema));
    };
    let (shape, item) = shape_of(document, schema)?;
    if shape == Shape::Single && !allowed.is_some_and(|rule| rule.single) {
        return Ok(Err(Skip::SingleObject));
    }
    if item.is_some_and(has_scalar_type) {
        return Ok(Err(Skip::ScalarItems));
    }
    if allowed.is_none()
        && let Some(rule) = curation.denied(path)
    {
        return Ok(Err(Skip::Denied(rule.reason.clone())));
    }
    if let Some(rule) = curation.incremental_for(path) {
        check_incremental(rule, &query, item)?;
    }
    Ok(Ok(build(
        curation, allowed, path, shape, schema, item, &query,
    )))
}

/// The checks an incremental entry must pass against the document: the record has the cursor field,
/// and a data feed sorts by it, newest first.
fn check_incremental(
    rule: &IncrementalRule,
    query: &BTreeMap<&str, &Value>,
    item: Option<&Value>,
) -> Result<(), String> {
    if let Some(props) = item.and_then(properties)
        && !props.contains_key(&rule.cursor_field)
    {
        return Err(format!(
            "incremental: the record has no field {}",
            rule.cursor_field
        ));
    }
    if rule.mode == IncrementalMode::DataFeed {
        takes_value(query, "sortBy", &rule.cursor_field)?;
        takes_value(query, "sortOrder", DESCENDING)?;
    }
    Ok(())
}

/// Whether the query parameter `name` exists and, when the document lists its values, takes `value`.
fn takes_value(query: &BTreeMap<&str, &Value>, name: &str, value: &str) -> Result<(), String> {
    let parameter = query
        .get(name)
        .ok_or_else(|| format!("incremental: no {name} parameter takes {value}"))?;
    let listed = parameter.get("enum").and_then(Value::as_array);
    match listed {
        Some(values) if !values.iter().any(|v| v.as_str() == Some(value)) => {
            Err(format!("incremental: {name} does not take {value}"))
        }
        _ => Ok(()),
    }
}

/// Whether a record schema is a plain value (a string, number, integer or boolean): a listing of
/// those has no object to emit as a record.
fn has_scalar_type(item: &Value) -> bool {
    matches!(
        item.get("type").and_then(Value::as_str),
        Some("string" | "number" | "integer" | "boolean")
    )
}

fn build(
    curation: &Curation,
    allowed: Option<&AllowRule>,
    path: &str,
    shape: Shape,
    schema: &Value,
    item: Option<&Value>,
    query: &BTreeMap<&str, &Value>,
) -> Stream {
    let paging = paging_of(shape, schema, query);
    let size_parameter = (paging != Paging::None)
        .then(|| {
            ["pageSize", "limit"]
                .into_iter()
                .find(|name| query.contains_key(name))
        })
        .flatten();
    let documented = size_parameter
        .and_then(|name| query.get(name))
        .and_then(|parameter| documented_maximum(parameter));
    let size = allowed
        .and_then(|rule| rule.page_size)
        .or(documented.map(|max| max.min(curation.default_page_size)))
        .filter(|size| *size != curation.default_page_size && size_parameter.is_some());
    let primary_key = allowed
        .and_then(|rule| rule.primary_key.clone())
        .unwrap_or_else(|| {
            item.and_then(properties)
                .filter(|props| props.contains_key("id"))
                .map(|_| vec!["id".to_owned()])
                .unwrap_or_default()
        });
    Stream {
        path: path.to_owned(),
        name: allowed
            .and_then(|rule| rule.name.clone())
            .unwrap_or_else(|| stream_name(path, &curation.path_prefix)),
        shape,
        paging,
        page_size_parameter: size_parameter.map(str::to_owned),
        page_size_override: size,
        primary_key,
        request_parameters: allowed
            .map(|rule| rule.request_parameters.clone())
            .unwrap_or_default(),
        incremental: curation.incremental_for(path).map(|rule| Incremental {
            mode: rule.mode,
            cursor_field: rule.cursor_field.clone(),
        }),
    }
}

#[cfg(test)]
#[path = "../tests/unit/select/tests.rs"]
mod tests;
