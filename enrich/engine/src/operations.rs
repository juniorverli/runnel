//! Parses the operations of one output: the kind-specific settings, `from`, and the checks that span
//! operations (names, columns, cycles). Every refusal is collected with its JSON pointer.

use std::collections::{BTreeMap, BTreeSet};

use chrono::NaiveDate;
use serde_json::{Map, Value};

use crate::block::{
    Classification, Drift, Operation, OperationKind, Propose, Source, TaxonomyRef, VersionChange,
};
use crate::columns::operation_column_names;
use crate::enrich::{Inputs, MAX_NAME_BYTES, MAX_OPERATIONS, is_model_name, sorted};
use crate::read::{Reader, is_column_name, is_identifier, is_relative_path, segment};
use crate::taxonomy::{is_taxonomy_name, read_labels};

const MAX_OPERATION_NAME_BYTES: usize = 32;
const MAX_PATH_BYTES: usize = 256;

/// What one operation said about `from`, before it is resolved against the others.
struct RawOperation {
    name: String,
    at: String,
    kind: OperationKind,
    from: Option<String>,
    prompt: Option<String>,
    model: Option<String>,
    metadata: Option<String>,
}

pub(crate) fn read_operations(
    reader: &mut Reader,
    value: &Value,
    at: &str,
    inputs: &Inputs,
) -> Option<(Vec<Operation>, Vec<String>)> {
    let map = reader.object(value, at)?;
    if map.is_empty() || map.len() > MAX_OPERATIONS {
        reader.invalid(at, "1 to 32 operations");
        return None;
    }
    let before = reader.errors.len();
    let all_names: BTreeSet<&str> = map.keys().map(String::as_str).collect();
    let mut raws: Vec<RawOperation> = Vec::new();
    for (name, operation) in sorted(map) {
        let op_at = format!("{at}/{}", segment(name));
        if !is_identifier(name, MAX_OPERATION_NAME_BYTES) {
            reader.push_detail(
                "ENR-OPERATION-NAME-INVALID",
                &op_at,
                "An operation name is a lower-case identifier of letters, digits and underscores, at most 32 bytes.",
                format!("operation `{name}`"),
            );
        }
        if let Some(raw) = read_operation(reader, name, operation, &op_at) {
            raws.push(raw);
        }
    }
    check_columns(reader, &raws, inputs);
    let resolved = resolve_sources(reader, &raws, &all_names, inputs);
    if reader.errors.len() > before {
        return None;
    }
    let operations = resolved?;
    let order = execution_order(&operations);
    Some((operations, order))
}

/// Names and columns: an operation may not take the name or a column of an input, and no two
/// operations may produce the same column.
fn check_columns(reader: &mut Reader, raws: &[RawOperation], inputs: &Inputs) {
    let mut claimed: BTreeMap<String, String> = BTreeMap::new();
    for raw in raws {
        let columns = operation_column_names(&placeholder(raw));
        if columns.iter().any(|c| inputs.names.contains(c)) {
            reader.push_detail(
                "ENR-OPERATION-NAME-COLLIDES",
                &raw.at,
                "An operation's name or one of its columns is the name of an input column.",
                format!("operation `{}`", raw.name),
            );
            continue;
        }
        if let Some(other) = columns.iter().find_map(|c| claimed.get(c)) {
            reader.push_detail(
                "ENR-OPERATION-COLUMN-COLLISION",
                &raw.at,
                "Two operations produce a column of the same name.",
                format!("operation `{}` and operation `{other}`", raw.name),
            );
            continue;
        }
        for column in columns {
            claimed.insert(column, raw.name.clone());
        }
    }
}

/// An [`Operation`] with the fields column naming needs.
fn placeholder(raw: &RawOperation) -> Operation {
    Operation {
        name: raw.name.clone(),
        kind: raw.kind.clone(),
        from: Source::Audio,
        prompt: None,
        model: None,
        metadata: None,
    }
}

fn read_operation(
    reader: &mut Reader,
    name: &str,
    value: &Value,
    at: &str,
) -> Option<RawOperation> {
    let map = reader.object(value, at)?;
    let kind_name = match map.get("kind") {
        None => {
            reader.required(&format!("{at}/kind"));
            None
        }
        Some(kind) => match kind.as_str().filter(|k| {
            matches!(
                *k,
                "transcription"
                    | "summary"
                    | "sentiment"
                    | "classification"
                    | "structured"
                    | "analysis"
            )
        }) {
            Some(kind) => Some(kind),
            None => {
                reader.push(
                    "ENR-OPERATION-KIND-INVALID",
                    &format!("{at}/kind"),
                    "The kind is not one of transcription, summary, sentiment, classification, structured or analysis.",
                );
                None
            }
        },
    };
    let common = ["kind", "from", "prompt", "model", "metadata"];
    let specific: &[&str] = match kind_name {
        Some("transcription") => &["diarization", "language_hint"],
        Some("classification") => &[
            "taxonomy",
            "labels",
            "multi_label",
            "propose",
            "drift",
            "on_version_change",
        ],
        Some("structured") => &["instructions", "response_schema", "version_field"],
        Some("analysis") => &["automatic", "fields", "groups"],
        Some(_) => &[],
        // An unknown kind: every key of any kind is tolerated, so only the kind is reported.
        None => &[
            "diarization",
            "language_hint",
            "taxonomy",
            "labels",
            "multi_label",
            "propose",
            "drift",
            "on_version_change",
            "instructions",
            "response_schema",
            "version_field",
            "automatic",
            "fields",
            "groups",
        ],
    };
    // An analysis takes its instructions from its fields: a `prompt` file does not apply to it.
    let allowed: Vec<&str> = common
        .iter()
        .chain(specific)
        .copied()
        .filter(|key| !(kind_name == Some("analysis") && *key == "prompt"))
        .collect();
    reader.only(map, &allowed, at);
    let from = match map.get("from") {
        None => None,
        Some(Value::String(text)) if !text.is_empty() && text.len() <= 96 => Some(text.clone()),
        Some(_) => {
            reader.invalid(
                &format!("{at}/from"),
                "`audio`, an operation name or `input.<column>`",
            );
            None
        }
    };
    let prompt = reader.string(
        map,
        "prompt",
        at,
        MAX_PATH_BYTES,
        |p| is_relative_path(p, ".j2"),
        "a relative path to a .j2 file",
    );
    let model = reader.string(map, "model", at, 128, is_model_name, "a model name");
    let metadata = reader.string(
        map,
        "metadata",
        at,
        MAX_METADATA_BYTES,
        |text| crate::check_prompt_template(text).is_ok(),
        "a MiniJinja template over input columns",
    );
    let kind = match kind_name? {
        "transcription" => {
            let diarization = reader.boolean(map, "diarization", at).unwrap_or(false);
            let language_hint = reader.string(
                map,
                "language_hint",
                at,
                16,
                |l| l.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'),
                "a language tag such as `en-US`",
            );
            OperationKind::Transcription {
                diarization,
                language_hint,
            }
        }
        "summary" => OperationKind::Summary,
        "sentiment" => OperationKind::Sentiment,
        "structured" => read_structured(reader, map, at)?,
        "analysis" => OperationKind::Analysis(crate::analysis::read(reader, map, at)?),
        _ => OperationKind::Classification(read_classification(reader, map, at)?),
    };
    Some(RawOperation {
        name: name.to_owned(),
        at: at.to_owned(),
        kind,
        from,
        prompt,
        model,
        metadata,
    })
}

/// The most properties a structured schema may have, and the longest instruction list.
const MAX_STRUCTURED_FIELDS: usize = 64;
const MAX_INSTRUCTION_FILES: usize = 16;
const MAX_FIELD_NAME_BYTES: usize = 40;
const MAX_METADATA_BYTES: usize = 2048;
/// The JSON types a structured property may have. Arrays and objects become JSON text columns.
const FIELD_TYPES: [&str; 6] = ["string", "number", "integer", "boolean", "array", "object"];

fn read_structured(
    reader: &mut Reader,
    map: &Map<String, Value>,
    at: &str,
) -> Option<OperationKind> {
    let before = reader.errors.len();
    let instructions = read_instructions(reader, map.get("instructions"), at);
    let schema = match map.get("response_schema") {
        Some(schema) => read_response_schema(reader, schema, &format!("{at}/response_schema")),
        None => {
            reader.required(&format!("{at}/response_schema"));
            None
        }
    };
    let version_field = reader.string(
        map,
        "version_field",
        at,
        MAX_FIELD_NAME_BYTES,
        |name| is_identifier(name, MAX_FIELD_NAME_BYTES),
        "a lower-case identifier",
    );
    if let (Some(field), Some(schema)) = (&version_field, &schema)
        && schema["properties"].get(field).is_some()
    {
        reader.invalid(
            &format!("{at}/version_field"),
            "a name that the response schema does not use: Runnel Enrich fills this column itself",
        );
    }
    if reader.errors.len() > before {
        return None;
    }
    Some(OperationKind::Structured {
        instructions: instructions?,
        response_schema: schema?,
        version_field,
    })
}

fn read_instructions(reader: &mut Reader, value: Option<&Value>, at: &str) -> Option<Vec<String>> {
    let at = format!("{at}/instructions");
    let Some(value) = value else {
        reader.required(&at);
        return None;
    };
    let Some(items) = value
        .as_array()
        .filter(|a| !a.is_empty() && a.len() <= MAX_INSTRUCTION_FILES)
    else {
        reader.invalid(&at, "a list of 1 to 16 relative paths to .md or .txt files");
        return None;
    };
    let mut files = Vec::new();
    for (index, item) in items.iter().enumerate() {
        match item.as_str().filter(|path| {
            path.len() <= MAX_PATH_BYTES
                && (is_relative_path(path, ".md") || is_relative_path(path, ".txt"))
        }) {
            Some(path) => files.push(path.to_owned()),
            None => reader.invalid(
                &format!("{at}/{index}"),
                "a relative path to a .md or .txt file",
            ),
        }
    }
    (files.len() == items.len()).then_some(files)
}

/// The answer's schema: an object whose properties each have one scalar, array or object type.
fn read_response_schema(reader: &mut Reader, value: &Value, at: &str) -> Option<Value> {
    let map = reader.object(value, at)?;
    if map.get("type").and_then(Value::as_str) != Some("object") {
        reader.invalid(&format!("{at}/type"), "`object`");
        return None;
    }
    let properties_at = format!("{at}/properties");
    let Some(properties) = map
        .get("properties")
        .and_then(Value::as_object)
        .filter(|p| !p.is_empty() && p.len() <= MAX_STRUCTURED_FIELDS)
    else {
        reader.invalid(&properties_at, "an object of 1 to 64 properties");
        return None;
    };
    let before = reader.errors.len();
    for (name, property) in sorted(properties) {
        let property_at = format!("{properties_at}/{}", segment(name));
        if !is_identifier(name, MAX_FIELD_NAME_BYTES) {
            reader.invalid(
                &property_at,
                "a property name of lower-case letters, digits and underscores",
            );
        }
        if property_type(property).is_none() {
            reader.invalid(
                &format!("{property_at}/type"),
                "string, number, integer, boolean, array or object, alone or with null",
            );
        }
    }
    if let Some(required) = map.get("required")
        && !required.as_array().is_some_and(|names| {
            names
                .iter()
                .all(|n| n.as_str().is_some_and(|n| properties.contains_key(n)))
        })
    {
        reader.invalid(
            &format!("{at}/required"),
            "a list of property names the schema declares",
        );
    }
    (reader.errors.len() == before).then(|| value.clone())
}

/// The type of a structured property: its one non-null JSON type, when it is one of
/// [`FIELD_TYPES`].
pub(crate) fn property_type(property: &Value) -> Option<&str> {
    let declared = property.get("type")?;
    let names: Vec<&str> = match declared {
        Value::String(name) => vec![name.as_str()],
        Value::Array(items) => items.iter().filter_map(Value::as_str).collect(),
        _ => return None,
    };
    let mut concrete = names.iter().copied().filter(|name| *name != "null");
    let kind = concrete.next()?;
    (concrete.next().is_none() && FIELD_TYPES.contains(&kind)).then_some(kind)
}

fn read_classification(
    reader: &mut Reader,
    map: &Map<String, Value>,
    at: &str,
) -> Option<Classification> {
    let multi_label = reader.boolean(map, "multi_label", at).unwrap_or(false);
    let on_version_change = read_version_change(reader, map.get("on_version_change"), at);
    let taxonomy_at = format!("{at}/taxonomy");
    let Some(taxonomy) = map.get("taxonomy") else {
        reader.required(&taxonomy_at);
        return None;
    };
    let tmap = reader.object(taxonomy, &taxonomy_at)?;
    reader.only(tmap, &["name", "version", "file"], &taxonomy_at);
    let manual = tmap.contains_key("name") || tmap.contains_key("version");
    let smart = tmap.contains_key("file");
    let mode = |reader: &mut Reader| {
        reader.push(
            "ENR-CLASSIFICATION-MODE-INVALID",
            &taxonomy_at,
            "A classification is manual (`taxonomy: {name, version}` with `labels`) or smart (`taxonomy: {file}`), not both and not neither.",
        );
    };
    if manual == smart {
        mode(reader);
        return None;
    }
    let (taxonomy, propose, drift) = if manual {
        let name = reader.required_string(
            tmap,
            "name",
            &taxonomy_at,
            MAX_NAME_BYTES,
            is_taxonomy_name,
            "a taxonomy name of lower-case letters, digits, hyphens and underscores",
        );
        let version = if tmap.contains_key("version") {
            reader.integer(tmap, "version", &taxonomy_at, 1, u64::from(u32::MAX))
        } else {
            reader.required(&format!("{taxonomy_at}/version"));
            None
        };
        let labels = match map.get("labels") {
            Some(labels) => read_labels(reader, labels, &format!("{at}/labels")),
            None => {
                reader.push(
                    "ENR-CLASSIFICATION-MODE-INVALID",
                    &format!("{at}/labels"),
                    "A manual classification lists its labels.",
                );
                Vec::new()
            }
        };
        for key in ["propose", "drift"] {
            if map.contains_key(key) {
                reader.push(
                    "ENR-CLASSIFICATION-MODE-INVALID",
                    &format!("{at}/{key}"),
                    "Proposing and drift checking belong to a smart classification, whose taxonomy is a file.",
                );
            }
        }
        (
            Some(TaxonomyRef::Manual {
                name: name?,
                version: u32::try_from(version?).ok()?,
                labels,
            }),
            None,
            None,
        )
    } else {
        let path = reader.string(
            tmap,
            "file",
            &taxonomy_at,
            MAX_PATH_BYTES,
            |p| is_relative_path(p, ".yaml") || is_relative_path(p, ".yml"),
            "a relative path to a .yaml file",
        );
        if map.contains_key("labels") {
            reader.push(
                "ENR-CLASSIFICATION-MODE-INVALID",
                &format!("{at}/labels"),
                "A smart classification takes its labels from the taxonomy file, not from the connection.",
            );
        }
        let propose = map.get("propose").and_then(|v| read_propose(reader, v, at));
        let drift = map.get("drift").and_then(|v| read_drift(reader, v, at));
        (path.map(|path| TaxonomyRef::File { path }), propose, drift)
    };
    Some(Classification {
        taxonomy: taxonomy?,
        multi_label,
        on_version_change,
        propose,
        drift,
    })
}

fn read_propose(reader: &mut Reader, value: &Value, at: &str) -> Option<Propose> {
    let at = format!("{at}/propose");
    let map = reader.object(value, &at)?;
    reader.only(map, &["sample_size", "max_labels", "seed"], &at);
    let sample_size = if map.contains_key("sample_size") {
        reader.integer(map, "sample_size", &at, 1, 100_000)
    } else {
        reader.required(&format!("{at}/sample_size"));
        None
    };
    let max_labels = reader.integer(map, "max_labels", &at, 2, 128).unwrap_or(20);
    let seed = reader.integer(map, "seed", &at, 0, u64::MAX).unwrap_or(0);
    Some(Propose {
        sample_size: sample_size? as u32,
        max_labels: max_labels as u32,
        seed,
    })
}

fn read_drift(reader: &mut Reader, value: &Value, at: &str) -> Option<Drift> {
    let at = format!("{at}/drift");
    let map = reader.object(value, &at)?;
    reader.only(map, &["other_threshold", "window_days", "min_items"], &at);
    let need = |reader: &mut Reader, key: &str| {
        if map.contains_key(key) {
            true
        } else {
            reader.required(&format!("{at}/{key}"));
            false
        }
    };
    let threshold = need(reader, "other_threshold")
        .then(|| reader.number(map, "other_threshold", &at, f64::MIN_POSITIVE, Some(1.0)))
        .flatten();
    let window = need(reader, "window_days")
        .then(|| reader.integer(map, "window_days", &at, 1, 365))
        .flatten();
    let min_items = need(reader, "min_items")
        .then(|| reader.integer(map, "min_items", &at, 1, 10_000_000))
        .flatten();
    Some(Drift {
        other_threshold: threshold?,
        window_days: window? as u32,
        min_items: min_items? as u32,
    })
}

fn read_version_change(reader: &mut Reader, value: Option<&Value>, at: &str) -> VersionChange {
    let at = format!("{at}/on_version_change");
    let expected = "`new_items_only`, `reclassify`, or {reclassify: all} or {reclassify: since, since: YYYY-MM-DD}";
    match value {
        None => VersionChange::NewItemsOnly,
        Some(Value::String(text)) => match text.as_str() {
            "new_items_only" => VersionChange::NewItemsOnly,
            "reclassify" => VersionChange::ReclassifyAll,
            _ => {
                reader.invalid(&at, expected);
                VersionChange::NewItemsOnly
            }
        },
        Some(Value::Object(map)) => {
            reader.only(map, &["reclassify", "since"], &at);
            match map.get("reclassify").and_then(Value::as_str) {
                Some("all") => {
                    if map.contains_key("since") {
                        reader.invalid(&format!("{at}/since"), "no `since` with `reclassify: all`");
                    }
                    VersionChange::ReclassifyAll
                }
                Some("since") => {
                    let since = map.get("since").and_then(Value::as_str);
                    match since.filter(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok()) {
                        Some(date) => VersionChange::ReclassifySince(date.to_owned()),
                        None => {
                            reader.invalid(&format!("{at}/since"), "a date as YYYY-MM-DD");
                            VersionChange::NewItemsOnly
                        }
                    }
                }
                _ => {
                    reader.invalid(&format!("{at}/reclassify"), "`all` or `since`");
                    VersionChange::NewItemsOnly
                }
            }
        }
        Some(_) => {
            reader.invalid(&at, expected);
            VersionChange::NewItemsOnly
        }
    }
}

/// Resolves each operation's `from` and returns the operations, or `None` after reporting.
fn resolve_sources(
    reader: &mut Reader,
    raws: &[RawOperation],
    all_names: &BTreeSet<&str>,
    inputs: &Inputs,
) -> Option<Vec<Operation>> {
    let by_name: BTreeMap<&str, &RawOperation> =
        raws.iter().map(|raw| (raw.name.as_str(), raw)).collect();
    let transcriptions: Vec<&str> = raws
        .iter()
        .filter(|r| matches!(r.kind, OperationKind::Transcription { .. }))
        .map(|r| r.name.as_str())
        .collect();
    let mut sources: BTreeMap<&str, Source> = BTreeMap::new();
    for raw in raws {
        let at = format!("{}/from", raw.at);
        let is_transcription = matches!(raw.kind, OperationKind::Transcription { .. });
        let may_hear = !matches!(raw.kind, OperationKind::Summary);
        let source = match raw.from.as_deref() {
            None if is_transcription => Some(Source::Audio),
            None => match transcriptions.as_slice() {
                [only] => Some(Source::Operation((*only).to_owned())),
                // An operation that failed to parse is reported already: do not add a cascade.
                _ if raws.len() != all_names.len() => None,
                _ => {
                    reader.push(
                        "ENR-FROM-REQUIRED",
                        &at,
                        "This operation reads the text of another operation or an input column: name it in `from`.",
                    );
                    None
                }
            },
            Some("audio") if may_hear => Some(Source::Audio),
            Some(_) if is_transcription => {
                reader.push(
                    "ENR-FROM-INVALID",
                    &at,
                    "A transcription reads the audio: it takes no other `from`.",
                );
                None
            }
            Some("audio") => {
                reader.push(
                    "ENR-FROM-INVALID",
                    &at,
                    "A summary reads text: name an operation or an input column, not the audio.",
                );
                None
            }
            Some(text) if text.starts_with("input.") => {
                let column = &text["input.".len()..];
                if !is_column_name(column) {
                    reader.push(
                        "ENR-FROM-INVALID",
                        &at,
                        "`input.` must be followed by a column name of letters, digits and underscores.",
                    );
                    None
                } else if inputs.declared.is_some_and(|d| !d.contains(column)) {
                    reader.push_detail(
                        "ENR-FROM-UNKNOWN-INPUT",
                        &at,
                        "The input stream has no column of this name.",
                        format!("column `{column}`"),
                    );
                    None
                } else {
                    Some(Source::Input(column.to_owned()))
                }
            }
            Some(name) => match by_name.get(name) {
                None if all_names.contains(name) => None,
                None => {
                    reader.push_detail(
                        "ENR-FROM-UNKNOWN-OPERATION",
                        &at,
                        "`from` names an operation that this output does not have.",
                        format!("operation `{name}`"),
                    );
                    None
                }
                Some(target) if !target.kind.produces_text() => {
                    reader.push_detail(
                        "ENR-FROM-NOT-TEXT",
                        &at,
                        "`from` names an operation whose result is not text: only a transcription or a summary is.",
                        format!("operation `{name}` is a {}", target.kind.name()),
                    );
                    None
                }
                Some(_) => Some(Source::Operation(name.to_owned())),
            },
        };
        if let Some(source) = source {
            sources.insert(raw.name.as_str(), source);
        }
    }
    // Each operation reads one source, so a cycle is a chain that leads back to its start.
    let mut cyclic = false;
    for raw in raws {
        let mut current = raw.name.as_str();
        let mut steps = 0;
        let in_cycle = loop {
            match sources.get(current) {
                Some(Source::Operation(next)) => {
                    if next == &raw.name {
                        break true;
                    }
                    current = next.as_str();
                    steps += 1;
                    if steps > raws.len() {
                        break false;
                    }
                }
                _ => break false,
            }
        };
        if in_cycle {
            cyclic = true;
            reader.push(
                "ENR-FROM-CYCLE",
                &format!("{}/from", raw.at),
                "The operations read each other's results in a cycle.",
            );
        }
    }
    if cyclic || sources.len() != raws.len() {
        return None;
    }
    Some(
        raws.iter()
            .map(|raw| Operation {
                name: raw.name.clone(),
                kind: raw.kind.clone(),
                from: sources.remove(raw.name.as_str()).unwrap_or(Source::Audio),
                prompt: raw.prompt.clone(),
                model: raw.model.clone(),
                metadata: raw.metadata.clone(),
            })
            .collect(),
    )
}

/// The operation names in an order that runs each after the one it reads; ties by name.
fn execution_order(operations: &[Operation]) -> Vec<String> {
    let mut order: Vec<String> = Vec::new();
    let mut remaining: Vec<&Operation> = operations.iter().collect();
    while !remaining.is_empty() {
        let ready = remaining.iter().position(|op| match &op.from {
            Source::Operation(from) => order.contains(from),
            _ => true,
        });
        // An acyclic graph always has a ready operation.
        let index = ready.unwrap_or(0);
        order.push(remaining.remove(index).name.clone());
    }
    order
}
