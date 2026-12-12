//! `$parameters`: inherited bags propagated down the component graph, the fields they fill,
//! and the references to them that are fixed when the manifest is resolved.
use super::{Budget, component_fields, failure, inert_metadata, metadata_field};
use crate::{Diagnostic, diagnostic};
use serde_json::{Map, Value};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

/// Whether any component in `value` (not following a nested `$parameters`) has `field` among its
/// registry fields.
fn subtree_has_field(value: &Map<String, Value>, field: &str, depth: usize) -> bool {
    if depth > 64 {
        return true;
    }
    let kind = value.get("type").and_then(Value::as_str);
    if kind.is_some_and(|kind| {
        component_fields(Some(kind), "")
            .is_ok_and(|fields| fields.is_some_and(|fields| fields.contains(&field)))
    }) {
        return true;
    }
    value
        .iter()
        .filter(|(key, _)| {
            !(kind == Some("OAuthAuthenticator") && key.as_str() == "refresh_token_error_messages")
        })
        .any(|(_, child)| match child {
            Value::Object(object) => subtree_has_field(object, field, depth + 1),
            Value::Array(items) => items.iter().any(|item| match item {
                Value::Object(object) => subtree_has_field(object, field, depth + 1),
                Value::String(text) => reads_parameter(text, field),
                _ => false,
            }),
            // A template that reads `parameters.<field>` counts: leaving the reference unfilled
            // would only fail later, so say so now.
            Value::String(text) => reads_parameter(text, field),
            _ => false,
        })
}

fn reads_parameter(text: &str, key: &str) -> bool {
    text.contains(&format!("parameters.{key}"))
        || text.contains(&format!("parameters['{key}']"))
        || text.contains(&format!("parameters[\"{key}\"]"))
}

pub(super) fn parameter_failure(path: impl Into<String>, reason: &'static str) -> Diagnostic {
    diagnostic("RNL-MANIFEST-COMPONENT-UNSUPPORTED", "source", path, reason)
}

// Narrow, explicit field substitution is the approved $parameters use. The
// pinned CDK merges inherited bags (local wins), then fills falsey component
// fields. Parameters do not authorize arbitrary template/field execution.
fn parameter_target(kind: &str, key: &str) -> bool {
    // Any field a component declares: the CDK sets each key on each component below as an
    // attribute, and a component that declares that field takes it when it has none.
    scalar_target(kind, key)
        || (key != "type"
            && component_fields(Some(kind), "")
                .is_ok_and(|fields| fields.is_some_and(|fields| fields.contains(&key))))
}

/// The fields a bag has always filled with a plain value.
fn scalar_target(kind: &str, key: &str) -> bool {
    match kind {
        "DeclarativeStream" | "StateDelegatingStream" => matches!(key, "name" | "namespace"),
        "HttpRequester" => matches!(
            key,
            "url" | "url_base" | "path" | "http_method" | "request_parameters" | "request_headers"
        ),
        "ApiKeyAuthenticator" => matches!(key, "api_token" | "header"),
        "BasicHttpAuthenticator" => matches!(key, "username" | "password"),
        "BearerAuthenticator" => key == "api_token",
        "RecordSelector" => key == "record_filter",
        "ListPartitionRouter" => matches!(key, "values" | "cursor_field"),
        "MinMaxDatetime" => matches!(key, "datetime" | "datetime_format"),
        "PageIncrement" => matches!(
            key,
            "page_size" | "start_from_page" | "inject_on_first_request"
        ),
        "OffsetIncrement" => matches!(key, "page_size" | "inject_on_first_request"),
        _ => false,
    }
}

/// A `$parameters` value that is only a name: a plain identifier-like string.
fn plain_name(value: &Value) -> Option<&str> {
    value.as_str().filter(|name| {
        !name.is_empty()
            && name.len() <= 128
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    })
}

/// A list of plain values as one list expression, `{{ ['a', 'b'] }}`: texts without quotes,
/// backslashes, template marks or control characters, and numbers. At most 64 items, the most a
/// request option sends. `None` for anything else, which stays unapplied.
fn list_template(items: &[Value]) -> Option<String> {
    if items.is_empty() || items.len() > 64 {
        return None;
    }
    let rendered = items
        .iter()
        .map(|item| match item {
            Value::String(text) => (!text.is_empty()
                && text.len() <= 256
                && !text.contains(['\'', '\\', '{', '}', '%', '#'])
                && !text.chars().any(char::is_control))
            .then(|| format!("'{text}'")),
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    Some(format!("{{{{ [{}] }}}}", rendered.join(", ")))
}

/// The key of `parameters.get('key', [])` (either quote), the one `get` with a default that
/// stands for an optional list.
fn get_with_empty_list(inner: &str) -> Option<&str> {
    let (key, default) = inner
        .strip_prefix("parameters.get(")?
        .strip_suffix(')')?
        .split_once(',')?;
    let key = key.trim();
    let key = key
        .strip_prefix('\'')
        .and_then(|key| key.strip_suffix('\''))
        .or_else(|| key.strip_prefix('"').and_then(|key| key.strip_suffix('"')))?;
    (default.trim() == "[]" && !key.is_empty() && !key.contains(['\'', '"', ','])).then_some(key)
}

/// The CDK lets a parameter choose a record key (`record[parameters.k]`) and
/// fill a request parameter or header (`{{ parameters.k }}`). Both are fixed
/// when the manifest is resolved, so the runtime keeps no new grammar: the
/// reference is replaced by the parameter's plain name or scalar value.
fn inline_named_parameters(
    object: &mut Map<String, Value>,
    kind: &str,
    parameters: &Map<String, Value>,
    applied: &mut BTreeSet<String>,
) {
    let spellings = |key: &str| {
        [
            format!("parameters.{key}"),
            format!("parameters['{key}']"),
            format!("parameters[\"{key}\"]"),
            format!("parameters.get('{key}')"),
            format!("parameters.get(\"{key}\")"),
        ]
    };
    if kind == "RecordFilter"
        && let Some(Value::String(condition)) = object.get_mut("condition")
    {
        for (key, value) in parameters {
            let Some(name) = plain_name(value) else {
                continue;
            };
            for spelling in spellings(key) {
                let reference = format!("record[{spelling}]");
                if condition.contains(&reference) {
                    *condition = condition.replace(&reference, &format!("record['{name}']"));
                    applied.insert(key.clone());
                }
            }
        }
    }
    if kind == "HttpRequester" {
        for field in ["request_parameters", "request_headers"] {
            let Some(Value::Object(entries)) = object.get_mut(field) else {
                continue;
            };
            for (name, entry) in entries.iter_mut() {
                // A list fills only a parameter named as a list (`fields[]`): one value per item.
                let list_ok = field == "request_parameters" && name.ends_with("[]");
                let Some(inner) = entry
                    .as_str()
                    .and_then(|text| text.trim().strip_prefix("{{"))
                    .and_then(|text| text.strip_suffix("}}"))
                    .map(str::trim)
                    .filter(|inner| !inner.contains("{{") && !inner.contains("}}"))
                else {
                    if let Some(spliced) = entry
                        .as_str()
                        .and_then(|current| splice_parameter_blocks(current, parameters, applied))
                    {
                        *entry = Value::String(spliced);
                    }
                    continue;
                };
                // `parameters.get('k', [])`: the bag's list, or no value at all when the bag has
                // no such key (the CDK's default is an empty list, which sends nothing).
                if list_ok && let Some(key) = get_with_empty_list(inner).map(str::to_owned) {
                    match parameters.get(&key) {
                        Some(Value::Array(items)) => {
                            if let Some(listed) = list_template(items) {
                                *entry = Value::String(listed);
                                applied.insert(key);
                            }
                        }
                        None => *entry = Value::String(String::new()),
                        Some(_) => {}
                    }
                    continue;
                }
                for (key, value) in parameters {
                    if !spellings(key).iter().any(|spelling| spelling == inner) {
                        continue;
                    }
                    // Plain text only: no template, no control character. A boolean
                    // reads as Jinja prints it.
                    let replacement = match value {
                        Value::String(text) => (!text.is_empty()
                            && text.len() <= 1024
                            && !text.contains("{{")
                            && !text.contains("{%")
                            && !text.contains("}}")
                            && !text.contains("{#")
                            && !text
                                .chars()
                                .any(|c| c.is_control() || (c.is_whitespace() && c != ' ')))
                        .then(|| text.clone()),
                        Value::Number(n) => Some(n.to_string()),
                        Value::Bool(b) => Some(if *b { "True" } else { "False" }.to_owned()),
                        // A request parameter given a whole list sends one value per item
                        // (`fields[]=a&fields[]=b`): the entry becomes that list as a template.
                        Value::Array(items) if list_ok => list_template(items),
                        _ => None,
                    };
                    if let Some(replacement) = replacement {
                        *entry = Value::String(replacement);
                        applied.insert(key.clone());
                        break;
                    }
                }
            }
        }
    }
    inline_whole_references(object, parameters, applied);
    if let Some(body) = object.get_mut("request_body_json") {
        inline_body_references(body, parameters, applied, 0);
    }
}

/// A JSON body field whose whole text is `{{ parameters.k }}` takes the bag's value as it is:
/// the CDK reads the rendered text as a Python literal, so a list or a number stays one.
fn inline_body_references(
    value: &mut Value,
    parameters: &Map<String, Value>,
    applied: &mut BTreeSet<String>,
    depth: usize,
) {
    if depth > 16 {
        return;
    }
    match value {
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|field| inline_body_references(field, parameters, applied, depth + 1)),
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| inline_body_references(item, parameters, applied, depth + 1)),
        Value::String(text) => {
            let Some(inner) = text
                .trim()
                .strip_prefix("{{")
                .and_then(|text| text.strip_suffix("}}"))
                .map(str::trim)
            else {
                return;
            };
            for (key, bag) in parameters {
                let spelled = [
                    format!("parameters.{key}"),
                    format!("parameters['{key}']"),
                    format!("parameters[\"{key}\"]"),
                    format!("parameters.get('{key}')"),
                    format!("parameters.get(\"{key}\")"),
                ];
                let plain = match bag {
                    Value::Array(items) => {
                        items.len() <= 256
                            && items.iter().all(|item| match item {
                                Value::String(text) => {
                                    text.len() <= 256
                                        && !text.contains("{{")
                                        && !text.contains("{%")
                                }
                                other => other.is_number() || other.is_boolean(),
                            })
                    }
                    _ => false,
                };
                if plain && spelled.iter().any(|spelling| spelling == inner) {
                    *value = bag.clone();
                    applied.insert(key.clone());
                    return;
                }
            }
        }
        _ => {}
    }
}

/// The text a plain `$parameters` value reads as in a template: a text without template
/// marks or control characters, a number, or a boolean as Jinja prints it.
fn plain_parameter_text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => (!text.is_empty()
            && text.len() <= 1024
            && !["{{", "{%", "}}", "{#"]
                .iter()
                .any(|mark| text.contains(mark))
            && !text
                .chars()
                .any(|c| c.is_control() || (c.is_whitespace() && c != ' ')))
        .then(|| text.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(if *b { "True" } else { "False" }.to_owned()),
        _ => None,
    }
}

/// Replace each `{{ parameters.k }}` block (any spelling) inside a larger text with the bag's
/// plain value, as the CDK renders it: `"/{{ parameters.resource }}/items"` becomes
/// `"/campaigns/items"`. Other blocks stay as they are. `None` when nothing was replaced.
fn splice_parameter_blocks(
    text: &str,
    parameters: &Map<String, Value>,
    applied: &mut BTreeSet<String>,
) -> Option<String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    let mut replaced = false;
    while let Some(open) = rest.find("{{") {
        let Some(close) = rest[open..].find("}}").map(|close| open + close) else {
            break;
        };
        let inner = rest[open + 2..close].trim();
        let value = parameters.iter().find_map(|(key, value)| {
            [
                format!("parameters.{key}"),
                format!("parameters['{key}']"),
                format!("parameters[\"{key}\"]"),
                format!("parameters.get('{key}')"),
                format!("parameters.get(\"{key}\")"),
            ]
            .iter()
            .any(|spelling| spelling == inner)
            .then(|| plain_parameter_text(value).map(|text| (key, text)))
            .flatten()
        });
        out.push_str(&rest[..open]);
        match value {
            Some((key, text)) => {
                out.push_str(&text);
                applied.insert(key.clone());
                replaced = true;
            }
            None => out.push_str(&rest[open..close + 2]),
        }
        rest = &rest[close + 2..];
    }
    out.push_str(rest);
    replaced.then_some(out)
}

/// A field whose whole text is `{{ parameters.k }}` (or `parameters['k']`), or a text in a list
/// field such as `field_path`, takes the bag's plain value: a bag is fixed when the manifest is
/// resolved, and the CDK reads it from every template below.
fn inline_whole_references(
    object: &mut Map<String, Value>,
    parameters: &Map<String, Value>,
    applied: &mut BTreeSet<String>,
) {
    let plain = plain_parameter_text;
    let replace = |text: &mut Value, applied: &mut BTreeSet<String>| {
        let Some(inner) = text
            .as_str()
            .and_then(|text| text.trim().strip_prefix("{{"))
            .and_then(|text| text.strip_suffix("}}"))
            .map(str::trim)
            .filter(|inner| !inner.contains("{{") && !inner.contains("}}"))
        else {
            // A reference inside a larger text is replaced where it stands.
            if let Some(spliced) = text
                .as_str()
                .and_then(|current| splice_parameter_blocks(current, parameters, applied))
            {
                *text = Value::String(spliced);
            }
            return;
        };
        for (key, value) in parameters {
            let spelled = [
                format!("parameters.{key}"),
                format!("parameters['{key}']"),
                format!("parameters[\"{key}\"]"),
                format!("parameters.get('{key}')"),
                format!("parameters.get(\"{key}\")"),
            ];
            if spelled.iter().any(|spelling| spelling == inner)
                && let Some(replacement) = plain(value)
            {
                *text = Value::String(replacement);
                applied.insert(key.clone());
                return;
            }
        }
    };
    for (field, child) in object.iter_mut() {
        if matches!(
            field.as_str(),
            "condition" | "request_parameters" | "request_headers"
        ) {
            continue;
        }
        match child {
            Value::String(_) => {
                // A whole reference to a list of plain values fills the field with the list.
                let mut listed = child.clone();
                inline_body_references(&mut listed, parameters, applied, 0);
                if listed.is_array() {
                    *child = listed;
                } else {
                    replace(child, applied);
                }
            }
            Value::Array(items) => items.iter_mut().for_each(|item| replace(item, applied)),
            _ => {}
        }
    }
}

fn falsey(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::Bool(b) => !*b,
        Value::String(s) => s.is_empty(),
        Value::Number(n) => n.as_f64() == Some(0.0),
        Value::Array(a) => a.is_empty(),
        Value::Object(o) => o.is_empty(),
    }
}

pub(super) fn propagate_parameters(
    value: &mut Value,
    inherited: &Map<String, Value>,
    budget: &mut Budget,
    depth: usize,
    declared: &mut BTreeMap<String, (String, bool)>,
    applied: &mut BTreeSet<String>,
    path: &str,
) -> Result<(), Diagnostic> {
    if depth > 64 {
        return Err(failure());
    }
    match value {
        Value::Array(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                propagate_parameters(
                    item,
                    inherited,
                    budget,
                    depth + 1,
                    declared,
                    applied,
                    &format!("{path}/{index}"),
                )?;
            }
        }
        Value::Object(object) => {
            // A Custom component runs Python Runnel does not run, so its bag and what lies beneath
            // it are not applied. The partition leaves out every stream that reaches it.
            if crate::partial::is_custom(object) {
                object.remove("$parameters");
                return Ok(());
            }
            let own = object.remove("$parameters");
            let mut parameters = Cow::Borrowed(inherited);
            if let Some(own) = own {
                let kind = object.get("type").and_then(Value::as_str).unwrap_or("");
                // An untyped object (a reusable definition) only carries its parameters down to
                // the components beneath it, as in the CDK.
                if !kind.is_empty() && !crate::SUPPORTED_COMPONENTS.contains(&kind) {
                    return Err(parameter_failure(
                        path,
                        "`$parameters` is declared on a component Runnel does not support.",
                    ));
                }
                let own = own
                    .as_object()
                    .ok_or_else(|| parameter_failure(path, "`$parameters` must be an object"))?;
                if own.len() > 64 {
                    return Err(parameter_failure(path, "more than 64 `$parameters` keys"));
                }
                for (key, value) in own {
                    if key.is_empty()
                        || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                        || key == "type"
                    {
                        return Err(parameter_failure(
                            format!("{path}/$parameters/{key}"),
                            "A `$parameters` key must be a plain identifier.",
                        ));
                    }
                    match value {
                        Value::String(s) if s.len() <= 16_384 => {
                            crate::expression::Template::parse(s).map_err(|_| {
                                parameter_failure(
                                    format!("{path}/$parameters/{key}"),
                                    "This `$parameters` value uses an expression outside the supported template grammar.",
                                )
                            })?;
                        }
                        Value::Number(_) | Value::Bool(_) => {}
                        // The request options of a requester below, written once for a group of streams.
                        Value::Object(options)
                            if matches!(key.as_str(), "request_parameters" | "request_headers")
                                && options.len() <= 32
                                && options.values().all(|option| match option {
                                    Value::String(text) => {
                                        text.len() <= 1024
                                            && crate::expression::Template::parse(text).is_ok()
                                    }
                                    other => other.is_number() || other.is_boolean(),
                                }) => {}
                        // A schema written once for the streams below (one provider's `boards`).
                        Value::Object(loader)
                            if key == "schema_loader"
                                && loader.get("type").and_then(Value::as_str)
                                    == Some("InlineSchemaLoader") => {}
                        // A record filter written once for the selectors below.
                        Value::Object(filter)
                            if key == "record_filter"
                                && filter.len() == 1
                                && filter.get("condition").and_then(Value::as_str).is_some_and(
                                    |text| {
                                        text.len() <= 4096
                                            && crate::expression::Template::parse_page(text).is_ok()
                                    },
                                ) => {}
                        // A list of plain values, read as `parameters.key` in a
                        // membership test such as `record.x in parameters.key`.
                        Value::Array(items)
                            if items.len() <= 256
                                && items.iter().all(|item| match item {
                                    Value::String(s) => {
                                        s.len() <= 256 && !s.contains("{{") && !s.contains("{%")
                                    }
                                    Value::Number(_) | Value::Bool(_) => true,
                                    _ => false,
                                }) => {}
                        // A Custom component written once for the streams below: the streams that
                        // receive it are left out by the partition.
                        Value::Object(node) if crate::partial::is_custom(node) => {}
                        _ => {
                            return Err(parameter_failure(
                                format!("{path}/$parameters/{key}"),
                                "A `$parameters` value must be a string, number, boolean or a list of plain values.",
                            ));
                        }
                    }
                    // Remember whether a component beneath this bag has a field of that name:
                    // the CDK would fill it, so a key Runnel cannot apply there is refused.
                    let beneath = subtree_has_field(object, key, 0);
                    declared
                        .entry(key.clone())
                        .and_modify(|(_, seen)| *seen |= beneath)
                        .or_insert_with(|| (path.to_owned(), beneath));
                    parameters.to_mut().insert(key.clone(), value.clone());
                }
                if parameters.len() > 64
                    || parameters
                        .iter()
                        .map(|(key, value)| key.len() + value.to_string().len())
                        .sum::<usize>()
                        > 16_384
                {
                    return Err(parameter_failure(
                        path,
                        "The inherited `$parameters` exceed their size limit.",
                    ));
                }
            }
            let kind = object
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            for (key, parameter) in parameters.iter() {
                if parameter_target(&kind, key) {
                    if parameter.is_array()
                        && scalar_target(&kind, key)
                        && !(kind == "ListPartitionRouter" && key == "values")
                    {
                        return Err(parameter_failure(
                            format!("{path}/$parameters/{key}"),
                            "A list `$parameters` value can only fill `values` or be read as `parameters.key`.",
                        ));
                    }
                    applied.insert(key.to_owned());
                    if object.get(key).is_none_or(falsey) {
                        budget.charge(key.len() + parameter.to_string().len())?;
                        let mut filled = parameter.clone();
                        // `defaults` has run: a record filter written in a bag gets its type here.
                        if key == "record_filter"
                            && let Some(filter) = filled.as_object_mut()
                        {
                            filter.insert("type".into(), "RecordFilter".into());
                        }
                        object.insert(key.to_owned(), filled);
                    }
                }
            }
            inline_named_parameters(object, &kind, &parameters, applied);
            if matches!(kind.as_str(), "WaitTimeFromResponse" | "SyncTokenCursor") {
                // A wait or sync-token expression may alias `parameters` or choose a key
                // dynamically. Keep the entire already-bounded inherited bag.
                if !parameters.is_empty() {
                    let bytes = parameters
                        .iter()
                        .map(|(key, value)| key.len() + value.to_string().len())
                        .sum();
                    budget.charge(bytes)?;
                    object.insert(
                        "$parameters".into(),
                        Value::Object(parameters.as_ref().clone()),
                    );
                }
                let used = if kind == "SyncTokenCursor" {
                    sync_token_parameter_keys(object)
                } else {
                    page_parameter_keys(object, &kind)
                };
                for key in used {
                    if parameters.contains_key(&key) {
                        applied.insert(key);
                    }
                }
            }
            if matches!(kind.as_str(), "CursorPagination" | "RecordFilter") {
                // Cursor and filter expressions read `parameters` at run time.
                // Keep only the inherited keys they reference, for the compiler.
                let mut bag = Map::new();
                for key in page_parameter_keys(object, &kind) {
                    if let Some(parameter) = parameters.get(&key) {
                        applied.insert(key.clone());
                        bag.insert(key, parameter.clone());
                    }
                }
                if !bag.is_empty() {
                    object.insert("$parameters".into(), Value::Object(bag));
                }
            }
            for (key, child) in object {
                if metadata_field(Some(&kind), key)
                    || inert_metadata(key)
                    || (kind == "HttpRequester"
                        && matches!(key.as_str(), "request_parameters" | "request_headers"))
                    || (kind == "OAuthAuthenticator"
                        && matches!(
                            key.as_str(),
                            "refresh_request_body" | "refresh_request_headers"
                        ))
                    || (kind == "JwtAuthenticator"
                        && matches!(
                            key.as_str(),
                            "additional_jwt_headers" | "additional_jwt_payload"
                        ))
                {
                    continue;
                }
                propagate_parameters(
                    child,
                    parameters.as_ref(),
                    budget,
                    depth + 1,
                    declared,
                    applied,
                    &format!("{path}/{key}"),
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Parameter reads in the exact grammars used by the sync-token compiler.
fn sync_token_parameter_keys(object: &Map<String, Value>) -> BTreeSet<String> {
    use crate::expression::Template;
    let completion = object
        .get("completion_condition")
        .and_then(Value::as_str)
        .and_then(|text| Template::parse_sync_token_completion(text).ok());
    let scalars = ["initial_token", "cursor_field"]
        .into_iter()
        .filter_map(|key| object.get(key).and_then(Value::as_str))
        .chain(
            object
                .get("token_path")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str),
        )
        .filter_map(|text| Template::parse_sync_token_config(text).ok());
    completion
        .into_iter()
        .chain(scalars)
        .flat_map(|template| template.parameter_keys())
        .collect()
}

/// The cursor pagination fields that use the page expression grammar.
pub(super) const PAGE_TEMPLATE_FIELDS: [&str; 2] = ["cursor_value", "stop_condition"];

fn page_parameter_keys(object: &Map<String, Value>, kind: &str) -> BTreeSet<String> {
    let fields: &[&str] = match kind {
        "RecordFilter" => &["condition"],
        "WaitTimeFromResponse" => &["wait_time_in_seconds", "max_waiting_time_in_seconds"],
        _ => &PAGE_TEMPLATE_FIELDS,
    };
    fields
        .iter()
        .filter_map(|field| object.get(*field).and_then(Value::as_str))
        .filter_map(|s| {
            if kind == "WaitTimeFromResponse" {
                crate::expression::Template::parse_response_backoff(s).ok()
            } else {
                crate::expression::Template::parse_page(s).ok()
            }
        })
        .flat_map(|template| template.parameter_keys())
        .collect()
}

#[cfg(test)]
#[path = "../../tests/unit/manifest/parameters/tests.rs"]
mod tests;
