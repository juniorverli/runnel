//! Stages: the `runnel-transform` and `enrich` keys of a Connection as maps from a stage id to a stage (unit
//! Connection stage definitions).
//!
//! A stage names the streams it reads, and holds the tool's own keys. The core checks the part
//! every stage shares (its id, its inputs, the placement of its outputs and each output's schema)
//! and rebuilds, from the stage and the Connection that holds it, the Connection a companion
//! reads: the id of the stage, a `runnel-view` source over the Connection's own committed rows,
//! and the destination the Connection writes. That rebuilt value is what the separate companion
//! Connection of the old form held, so every key a companion derives its state from (the commit
//! pointer, the output ids, the run keys, the ownership markers, the family digest) is computed
//! from the same strings.
//!
//! A block that holds one of the tool's own keys (`outputs`, `stream`, ...) is the old form: one
//! block, whose stage id is the Connection's id. It still loads until the old form is removed, and
//! its own checks (`check_block`) apply. Any other key of the block is a stage id, so those names
//! are not stage ids.

use crate::diagnostics::{Diagnostic, diagnostic};
use crate::documents::{pointer_segment, valid_document_id};
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

/// The tool a stage is run by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tool {
    Transform,
    Enrich,
}

impl Tool {
    /// Both tools.
    pub const ALL: [Self; 2] = [Self::Transform, Self::Enrich];

    /// The Connection key that holds the tool's stages.
    #[must_use]
    pub const fn key(self) -> &'static str {
        match self {
            Self::Transform => "transform",
            Self::Enrich => "enrich",
        }
    }

    /// The id a stage takes when the person names none: `<connection>-transform` or `<connection>-enrich`.
    #[must_use]
    pub fn default_stage_id(self, connection_id: &str) -> String {
        format!("{connection_id}-{}", self.key())
    }

    /// The keys of the old single block: a block that holds one is the old form.
    const fn legacy_keys(self) -> &'static [&'static str] {
        match self {
            Self::Transform => &["outputs"],
            Self::Enrich => &[
                "stream", "skip", "only", "recency", "mode", "batch", "audio", "model", "rate",
                "budget", "limits", "outputs",
            ],
        }
    }

    /// The key of the streams the stage reads: a list for Runnel Transform, one object for Runnel Enrich.
    const fn input_key(self) -> &'static str {
        match self {
            Self::Transform => "inputs",
            Self::Enrich => "input",
        }
    }

    /// The stage keys the core reads and the tool's own block does not hold.
    fn envelope_keys(self) -> &'static [&'static str] {
        match self {
            Self::Transform => &["inputs", "output", "limits"],
            Self::Enrich => &["input", "output"],
        }
    }
}

/// Which shape a tool's key has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Form {
    /// One block with the tool's own keys; the stage id is the Connection's id.
    Legacy,
    /// A map from stage id to stage.
    Mapped,
}

/// One stage found in a Connection.
#[derive(Clone, Copy, Debug)]
pub struct Entry<'a> {
    pub form: Form,
    /// The stage id; `None` for the old form, whose stage is named by the Connection's id.
    pub id: Option<&'a str>,
    pub value: &'a Value,
}

/// The stages of `tool` in `connection`: none when the key is absent, one for the old form, one
/// for each key of a map.
#[must_use]
pub fn stages(connection: &Value, tool: Tool) -> Vec<Entry<'_>> {
    let Some(block) = connection.get(tool.key()) else {
        return Vec::new();
    };
    match form_of(block, tool) {
        Form::Legacy => vec![Entry {
            form: Form::Legacy,
            id: None,
            value: block,
        }],
        Form::Mapped => block
            .as_object()
            .into_iter()
            .flatten()
            .map(|(id, value)| Entry {
                form: Form::Mapped,
                id: Some(id.as_str()),
                value,
            })
            .collect(),
    }
}

fn form_of(block: &Value, tool: Tool) -> Form {
    match block.as_object() {
        Some(map)
            if map.is_empty()
                || map
                    .keys()
                    .all(|key| !tool.legacy_keys().contains(&key.as_str())) =>
        {
            if map.is_empty() {
                Form::Legacy
            } else {
                Form::Mapped
            }
        }
        _ => Form::Legacy,
    }
}

/// Removes each tool's key from `connection` when it is a map of stages. The Connection a run of
/// the extraction reads holds no stage, so editing a stage cannot change what identifies the
/// extraction. The old form stays: its Connection is the companion itself.
pub fn strip_mapped(connection: &mut Value) {
    for tool in Tool::ALL {
        if connection
            .get(tool.key())
            .is_some_and(|block| form_of(block, tool) == Form::Mapped)
            && let Some(map) = connection.as_object_mut()
        {
            map.remove(tool.key());
        }
    }
}

/// The stage a command runs: `wanted` when named, else the only stage of the tool. The error is a
/// registered code: `RNL-STAGE-NOT-FOUND` when the Connection holds no such stage, and
/// `RNL-STAGE-REQUIRED` when it holds several and none is named.
pub fn select<'a>(
    connection: &'a Value,
    tool: Tool,
    wanted: Option<&str>,
) -> Result<Entry<'a>, &'static str> {
    let mut found = stages(connection, tool);
    match wanted {
        Some(wanted) => found
            .into_iter()
            .find(|entry| entry.id == Some(wanted))
            .ok_or("RNL-STAGE-NOT-FOUND"),
        None if found.len() > 1 => Err("RNL-STAGE-REQUIRED"),
        None => found.pop().ok_or("RNL-STAGE-NOT-FOUND"),
    }
}

/// The Connection and the documents a companion reads, as the old form wrote them in four files.
#[derive(Clone, Debug, PartialEq)]
pub struct Companion {
    /// The Connection document: `source` and `destination` name the two documents below.
    pub connection: Value,
    /// The Source document: type `view`, over [`Companion::origin`].
    pub source: Value,
    /// The `runnel-view` document that says where the extraction wrote.
    pub origin: Value,
    /// The Destination document: the one the extraction writes, without its Connection-owned fields.
    pub destination: Value,
}

/// The fields a stage's `output` may hold: placement, and the schema drift policy of its tables.
const OUTPUT_PLACEMENT: &[&str] = &[
    "prefix",
    "table_prefix",
    "raw_path",
    "date_partitioning",
    "events",
    crate::schema_drift::POLICY_FIELD,
];

/// What the checks and the rebuild take from one stage.
struct Flat {
    /// The tool's own block, as the old form wrote it: the stage without the keys of the envelope.
    block: Value,
    /// `output` of the companion: the stage's placement and the schema of each output table.
    output: Map<String, Value>,
    limits: Option<Value>,
    /// The streams the stage reads.
    inputs: Vec<Input>,
}

/// One stream a stage reads.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Input {
    /// The stream's name where it was committed.
    stream: String,
    /// The Connection, or the output `<stage>--<table>`, that committed it, when that is not the
    /// stage's own Connection.
    connection: Option<String>,
    /// The name the stage reads it under: `as`, else the stream's name.
    relation: String,
}

impl Input {
    /// Whether the input is a stream of the stage's own Connection under its own name.
    fn is_plain(&self) -> bool {
        self.connection.is_none() && self.relation == self.stream
    }

    /// The stream of the view document the stage's input run reads.
    fn view_stream(&self) -> Value {
        if self.is_plain() {
            return json!({"name": self.stream});
        }
        let mut origin = Map::new();
        if let Some(connection) = &self.connection {
            origin.insert("connection_id".to_owned(), json!(connection));
        }
        if self.relation != self.stream || origin.is_empty() {
            origin.insert("stream".to_owned(), json!(self.stream));
        }
        json!({"name": self.relation, "origin": origin})
    }
}

impl Flat {
    /// The streams of the Connection a companion reads: one for each input, under its relation.
    fn streams(&self) -> Value {
        self.inputs
            .iter()
            .map(|input| json!({"name": input.relation, "sync_mode": "incremental"}))
            .collect()
    }
}

fn at(tool: Tool, id: &str, rest: &str) -> String {
    format!("/{}/{}{rest}", tool.key(), pointer_segment(id))
}

fn problem(code: &'static str, path: String, message: &'static str) -> Diagnostic {
    diagnostic(code, "connection", path, message)
}

/// Splits one stage into the tool's block and the keys of the envelope.
fn flatten(tool: Tool, id: &str, stage: &Value, errors: &mut Vec<Diagnostic>) -> Option<Flat> {
    let Some(map) = stage.as_object() else {
        errors.push(problem(
            "RNL-STAGE-INVALID",
            at(tool, id, ""),
            "A stage is a mapping of the tool's keys, with the streams it reads.",
        ));
        return None;
    };
    let before = errors.len();
    let inputs = inputs(tool, id, map, errors);
    let mut output = Map::new();
    match map.get("output") {
        None => {}
        Some(Value::Object(placement)) => {
            for (key, value) in placement {
                if OUTPUT_PLACEMENT.contains(&key.as_str()) {
                    output.insert(key.clone(), value.clone());
                } else {
                    errors.push(problem(
                        "RNL-STAGE-OUTPUT-INVALID",
                        at(tool, id, &format!("/output/{}", pointer_segment(key))),
                        "A stage's output holds placement and a drift policy only: prefix, table_prefix, raw_path, date_partitioning, events and schema_drift. Its outputs are always written append_deduped.",
                    ));
                }
            }
        }
        Some(_) => errors.push(problem(
            "RNL-STAGE-OUTPUT-INVALID",
            at(tool, id, "/output"),
            "A stage's output holds placement and a drift policy only: prefix, table_prefix, raw_path, date_partitioning, events and schema_drift. Its outputs are always written append_deduped.",
        )),
    }
    let mut block = Map::new();
    let mut schemas = Map::new();
    for (key, value) in map {
        if tool.envelope_keys().contains(&key.as_str()) {
            continue;
        }
        if key == "outputs" {
            block.insert(
                key.clone(),
                without_schemas(tool, id, value, &mut schemas, errors),
            );
        } else {
            block.insert(key.clone(), value.clone());
        }
    }
    if tool == Tool::Enrich
        && let Some(input) = inputs.first()
    {
        block.insert("stream".to_owned(), json!(input.relation));
    }
    output.insert("stream_schemas".to_owned(), Value::Object(schemas));
    if errors.len() > before {
        return None;
    }
    Some(Flat {
        block: Value::Object(block),
        output,
        limits: if tool == Tool::Transform {
            map.get("limits").cloned()
        } else {
            None
        },
        inputs,
    })
}

/// The stage's `outputs` without each table's `schema`, which is collected by table.
fn without_schemas(
    tool: Tool,
    id: &str,
    outputs: &Value,
    schemas: &mut Map<String, Value>,
    errors: &mut Vec<Diagnostic>,
) -> Value {
    let Some(tables) = outputs.as_object() else {
        return outputs.clone();
    };
    let mut kept = Map::new();
    for (table, output) in tables {
        let mut output = output.clone();
        if let Some(fields) = output.as_object_mut() {
            match fields.remove("schema") {
                Some(schema) if schema.is_object() => {
                    schemas.insert(table.clone(), schema);
                }
                _ => errors.push(problem(
                    "RNL-STAGE-OUTPUT-INVALID",
                    at(
                        tool,
                        id,
                        &format!("/outputs/{}/schema", pointer_segment(table)),
                    ),
                    "Every output names the JSON schema of its table in schema.",
                )),
            }
        }
        kept.insert(table.clone(), output);
    }
    Value::Object(kept)
}

/// Whether `name` can be read as a relation: a lower-case identifier of at most 64 bytes.
fn is_relation_name(name: &str) -> bool {
    let mut chars = name.chars();
    name.len() <= 64
        && chars
            .next()
            .is_some_and(|first| first.is_ascii_lowercase() || first == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// The streams a stage reads: `inputs` for Runnel Transform, `input` for Runnel Enrich.
fn inputs(
    tool: Tool,
    id: &str,
    stage: &Map<String, Value>,
    errors: &mut Vec<Diagnostic>,
) -> Vec<Input> {
    let key = tool.input_key();
    let path = at(tool, id, &format!("/{key}"));
    let Some(value) = stage.get(key) else {
        errors.push(problem(
            "RNL-STAGE-INPUT-REQUIRED",
            path,
            "A stage names the streams it reads: Runnel Transform in inputs, Runnel Enrich in input. The loader never fills them from streams.",
        ));
        return Vec::new();
    };
    let items: Vec<(&Value, String)> = match (tool, value) {
        (Tool::Transform, Value::Array(list)) if !list.is_empty() => list
            .iter()
            .enumerate()
            .map(|(index, item)| (item, format!("{path}/{index}")))
            .collect(),
        (Tool::Enrich, Value::Object(_)) => vec![(value, path.clone())],
        _ => {
            errors.push(problem(
                "RNL-STAGE-INPUT-INVALID",
                path,
                "inputs of a Runnel Transform stage is a non-empty list, and input of a Runnel Enrich stage one mapping, each naming a stream.",
            ));
            return Vec::new();
        }
    };
    let allowed: &[&str] = match tool {
        Tool::Transform => &["stream", "connection", "as"],
        Tool::Enrich => &["stream", "connection"],
    };
    let mut found = Vec::new();
    let mut relations = BTreeSet::new();
    for (item, here) in items {
        let Some(fields) = item.as_object() else {
            errors.push(problem(
                "RNL-STAGE-INPUT-INVALID",
                here,
                "An input is a mapping with a stream.",
            ));
            continue;
        };
        let before = errors.len();
        for field in fields
            .keys()
            .filter(|field| !allowed.contains(&field.as_str()))
        {
            errors.push(problem(
                "RNL-STAGE-INPUT-INVALID",
                format!("{here}/{}", pointer_segment(field)),
                "An input holds stream, connection for a stream of another Connection, and, in a Runnel Transform stage, as for the relation's name.",
            ));
        }
        let text = |field: &str| fields.get(field).map(Value::as_str);
        let Some(Some(stream)) = text("stream").map(|stream| stream.filter(|s| !s.is_empty()))
        else {
            errors.push(problem(
                "RNL-STAGE-INPUT-INVALID",
                format!("{here}/stream"),
                "An input names a stream.",
            ));
            continue;
        };
        let connection = match text("connection") {
            None => None,
            Some(Some(connection)) if valid_document_id(connection) => Some(connection),
            Some(_) => {
                errors.push(problem(
                    "RNL-STAGE-INPUT-INVALID",
                    format!("{here}/connection"),
                    "connection names another Connection of the bundle, or an output <stage>--<table>, by its id.",
                ));
                None
            }
        };
        let relation = match text("as") {
            None => stream,
            Some(Some(name)) if is_relation_name(name) => name,
            Some(_) => {
                errors.push(problem(
                    "RNL-TRANSFORM-INPUT-NAME-INVALID",
                    format!("{here}/as"),
                    "as names the relation: a lower-case identifier of letters, digits and underscores.",
                ));
                stream
            }
        };
        if !relations.insert(relation.to_owned()) {
            errors.push(problem(
                "RNL-TRANSFORM-INPUT-NAME-TAKEN",
                here.clone(),
                "Two inputs give the same relation name: name one of them with as.",
            ));
        }
        if errors.len() == before {
            found.push(Input {
                stream: stream.to_owned(),
                connection: connection.map(str::to_owned),
                relation: relation.to_owned(),
            });
        }
    }
    found
}

/// The pointer of the input `index` of the stage `id`.
fn input_at(tool: Tool, id: &str, index: usize, rest: &str) -> String {
    match tool {
        Tool::Transform => at(tool, id, &format!("/inputs/{index}{rest}")),
        Tool::Enrich => at(tool, id, &format!("/input{rest}")),
    }
}

/// The names of the streams a Connection selects.
fn selected(connection: &Value) -> Vec<&str> {
    connection
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|stream| stream.get("name").and_then(Value::as_str))
        .collect()
}

/// The Connection value the Runnel Transform block is parsed against: the stage's streams and output schemas.
fn parse_context(flat: &Flat) -> Value {
    json!({
        "streams": flat.streams(),
        "output": {"stream_schemas": flat.output.get("stream_schemas").cloned().unwrap_or(Value::Null)},
    })
}

/// Checks every mapped stage of `connection`. The checks that need the stage's source type take
/// `source_type`, the type the Connection's source resolves to when it is known.
pub fn check(connection: &Value, source_type: Option<&str>, errors: &mut Vec<Diagnostic>) {
    let own_streams = selected(connection);
    let connection_id = connection.get("id").and_then(Value::as_str);
    let own_id_allowed = matches!(source_type, Some("view" | "files"));
    let mut seen: Vec<(Tool, &str, Vec<String>)> = Vec::new();
    for tool in Tool::ALL {
        let Some(block) = connection.get(tool.key()) else {
            continue;
        };
        if form_of(block, tool) != Form::Mapped {
            continue;
        }
        for entry in stages(connection, tool) {
            let id = entry.id.unwrap_or_default();
            if !valid_document_id(id) || tool.legacy_keys().contains(&id) {
                errors.push(problem(
                    "RNL-STAGE-ID-INVALID",
                    at(tool, id, ""),
                    "A stage id has the rules of a connection id, and is not a key of the tool's own block.",
                ));
                continue;
            }
            let Some(flat) = flatten(tool, id, entry.value, errors) else {
                continue;
            };
            let tables: Vec<String> = flat
                .block
                .get("outputs")
                .and_then(Value::as_object)
                .map(|outputs| {
                    outputs
                        .keys()
                        .map(|table| format!("{id}--{table}"))
                        .collect()
                })
                .unwrap_or_default();
            let taken = (!own_id_allowed && connection_id == Some(id))
                || seen.iter().any(|(_, other, outputs)| {
                    *other == id || outputs.iter().any(|output| output == id)
                })
                || tables.iter().any(|output| {
                    connection_id == Some(output.as_str())
                        || seen.iter().any(|(_, other, _)| other == output)
                });
            if taken {
                errors.push(problem(
                    "RNL-STAGE-ID-TAKEN",
                    at(tool, id, ""),
                    "A stage id is taken: it may not be the Connection's id, another stage's id or an output id <stage>--<table>.",
                ));
            }
            for (index, input) in flat.inputs.iter().enumerate() {
                if input.connection.is_some() {
                    // A source that is read as it is holds no committed view to read beside it.
                    if own_id_allowed {
                        errors.push(problem(
                            "RNL-STAGE-INPUT-ELSEWHERE",
                            input_at(tool, id, index, "/connection"),
                            "A stage over a view or files source reads that source as it is: it cannot also read another Connection.",
                        ));
                    }
                } else if !own_streams.contains(&input.stream.as_str()) {
                    errors.push(problem(
                        "RNL-STAGE-INPUT-INVALID",
                        input_at(tool, id, index, "/stream"),
                        "An input names a stream the Connection selects in streams.",
                    ));
                }
            }
            if let Some(limits) = &flat.limits {
                let mut found = Vec::new();
                crate::execution::validate_connection_limits(
                    &json!({"limits": limits}),
                    &mut found,
                );
                errors.extend(found.into_iter().map(|mut error| {
                    if let Some(rest) = error.path.strip_prefix("/limits") {
                        error.path = at(tool, id, &format!("/limits{rest}"));
                    }
                    error
                }));
            }
            if tool == Tool::Transform {
                let parsed = super::block::parse(&flat.block, &parse_context(&flat));
                if let Err(found) = parsed {
                    errors.extend(
                        found
                            .into_iter()
                            .filter(|error| {
                                // The stream names of the context are the stage's own; the Connection's
                                // streams are checked once, by the Connection.
                                !error.path.starts_with("/streams/")
                            })
                            .map(|error| remap(tool, id, error)),
                    );
                }
            }
            seen.push((tool, id, tables));
        }
    }
}

/// The ids a Connection file takes in its bundle: its own id, the id of each stage it holds, and
/// each output id `<stage>--<table>`.
fn names_taken(connection: &Value) -> Vec<String> {
    let mut names: Vec<String> = connection
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .into_iter()
        .collect();
    for tool in Tool::ALL {
        for entry in stages(connection, tool) {
            let Some(id) = entry.id else { continue };
            names.push(id.to_owned());
            for table in entry
                .value
                .get("outputs")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .map(|(table, _)| table)
            {
                names.push(format!("{id}--{table}"));
            }
        }
    }
    names
}

/// The store a Connection with blocks writes to: its destination's `bucket` or `path`.
fn store_of(connection: &Value) -> Option<&Value> {
    let config = connection.pointer("/destination/config")?;
    config.get("bucket").or_else(|| config.get("path"))
}

/// The prefix a Connection's extraction writes under.
fn prefix_of(connection: &Value) -> Option<&Value> {
    connection.pointer("/output/prefix")
}

/// Whether `named`, a Connection of the bundle or an output `<stage>--<table>` of one, commits
/// `stream` where the committed view of `connection` is read: the same store and the same prefix.
fn reads_same_store(
    connection: &Value,
    siblings: &[&(String, Value)],
    named: &str,
    stream: &str,
) -> bool {
    let same_place = |other: &Value, prefix: Option<&Value>| {
        (std::ptr::eq(other, connection)
            || (store_of(other).is_some() && store_of(other) == store_of(connection)))
            && prefix == prefix_of(connection)
    };
    let files = || std::iter::once(connection).chain(siblings.iter().map(|(_, sibling)| sibling));
    let extraction = files().find(|file| file.get("id").and_then(Value::as_str) == Some(named));
    if let Some(file) = extraction {
        return selected(file).contains(&stream) && same_place(file, prefix_of(file));
    }
    // An output is a table of a stage: it is committed as the stream of its table's name.
    let Some((stage, table)) = named.split_once("--") else {
        return false;
    };
    table == stream
        && files().any(|file| {
            Tool::ALL.into_iter().any(|tool| {
                stages(file, tool).into_iter().any(|entry| {
                    entry.id == Some(stage)
                        && entry
                            .value
                            .pointer(&format!("/outputs/{}", pointer_segment(table)))
                            .is_some()
                        && same_place(file, entry.value.pointer("/output/prefix"))
                })
            })
        })
}

/// The checks of a Connection's stages against the other Connection files of its bundle.
///
/// `siblings` are the other files, each with the name it is shown by. `origin` is the `origin` of
/// the view document when the Connection's source is a `view`. A stage id, or an output id
/// `<stage>--<table>`, that another file already takes is refused (`RNL-STAGE-ID-TAKEN`), because
/// the id names the stage's state. A view Connection whose origin is a Connection of the bundle on
/// the same store is refused (`RNL-STAGE-BELONGS-IN-ORIGIN`): its stages belong in that file, so a
/// pipeline in one bundle has one way to be written.
pub fn check_bundle(
    connection: &Value,
    origin: Option<&Value>,
    siblings: &[(String, Value)],
    errors: &mut Vec<Diagnostic>,
) {
    let mapped: Vec<(Tool, &str, &Value)> = Tool::ALL
        .into_iter()
        .flat_map(|tool| {
            stages(connection, tool)
                .into_iter()
                .filter_map(move |entry| Some((tool, entry.id?, entry.value)))
        })
        .collect();
    if mapped.is_empty() {
        return;
    }
    let own_id = connection.get("id").and_then(Value::as_str);
    // A file with this Connection's own id is a copy of it (the temporary file `connection add`
    // checks before it replaces the Connection), not another Connection.
    let siblings: Vec<&(String, Value)> = siblings
        .iter()
        .filter(|(_, sibling)| sibling.get("id").and_then(Value::as_str) != own_id)
        .collect();
    for (tool, id, stage) in &mapped {
        let mut wanted = vec![(*id).to_owned()];
        wanted.extend(
            stage
                .get("outputs")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .map(|(table, _)| format!("{id}--{table}")),
        );
        let holder = siblings.iter().find(|(_, sibling)| {
            let taken = names_taken(sibling);
            wanted.iter().any(|name| taken.contains(name))
        });
        if let Some((file, _)) = holder {
            errors.push(problem(
                "RNL-STAGE-ID-TAKEN",
                at(*tool, id, ""),
                crate::diagnostics::dynamic_message(
                    format!(
                        "The stage id, or one of its output ids <stage>--<table>, is taken by {file} in this bundle: a stage id names its state, so it is used once."
                    ),
                    "The stage id, or one of its output ids <stage>--<table>, is taken by another Connection file of this bundle.",
                ),
            ));
        }
    }
    for (tool, id, stage) in &mapped {
        let Some(map) = stage.as_object() else {
            continue;
        };
        // The shape of the inputs is reported by the stage's own check.
        for (index, input) in inputs(*tool, id, map, &mut Vec::new()).iter().enumerate() {
            let Some(named) = &input.connection else {
                continue;
            };
            if !reads_same_store(connection, &siblings, named, &input.stream) {
                errors.push(problem(
                    "RNL-STAGE-INPUT-ELSEWHERE",
                    input_at(*tool, id, index, "/connection"),
                    "An input of another Connection names a Connection of this bundle that selects the stream, or an output <stage>--<table>, written to this Connection's destination store and prefix.",
                ));
            }
        }
    }
    let Some(origin) = origin else { return };
    let origin_id = origin.get("connection_id").and_then(Value::as_str);
    let origin_store = origin.get("bucket").or_else(|| origin.get("path"));
    let belongs = siblings.iter().find(|(_, sibling)| {
        let id = sibling.get("id").and_then(Value::as_str);
        id.is_some()
            && id == origin_id
            && id != own_id
            && store_of(sibling) == origin_store
            && origin_store.is_some()
    });
    if let Some((file, _)) = belongs {
        let (tool, id, _) = mapped[0];
        errors.push(problem(
            "RNL-STAGE-BELONGS-IN-ORIGIN",
            at(tool, id, ""),
            crate::diagnostics::dynamic_message(
                format!(
                    "This Connection reads the committed view of a Connection of the same bundle, on the same store: write the stage in {file}, the Connection it reads."
                ),
                "This Connection reads the committed view of a Connection of the same bundle, on the same store: write the stage in the Connection it reads.",
            ),
        ));
    }
}

std::thread_local! {
    static NOTED: std::cell::RefCell<Option<(Tool, String)>> = const { std::cell::RefCell::new(None) };
}

/// Notes, for this thread, the stage a companion command loaded, or `None` when it loaded the old
/// block. A diagnostic that names `/transform/...` or `/enrich/...` is then shown at the stage's own
/// pointer by [`retarget`], so every refusal of a stage names the stage.
pub fn note_stage(tool: Tool, id: Option<&str>) {
    NOTED.with(|noted| *noted.borrow_mut() = id.map(|id| (tool, id.to_owned())));
}

/// `path` at the pointer of the noted stage: `/enrich/outputs/t` becomes `/enrich/<stage>/outputs/t`.
/// A path that names no block, or no stage noted, is returned as it is.
#[must_use]
pub fn retarget(path: &str) -> String {
    NOTED.with(|noted| match noted.borrow().as_ref() {
        Some((tool, id)) => {
            let old = format!("/{}", tool.key());
            let own = at(*tool, id, "");
            let already = path == own || path.starts_with(&format!("{own}/"));
            if !already && (path == old || path.starts_with(&format!("{old}/"))) {
                format!("{}{}", at(*tool, id, ""), &path[old.len()..])
            } else {
                path.to_owned()
            }
        }
        None => path.to_owned(),
    })
}

/// Moves the pointer of a diagnostic of the old block (`/transform/...`) to the stage's.
fn remap(tool: Tool, id: &str, mut error: Diagnostic) -> Diagnostic {
    let old = format!("/{}", tool.key());
    if error.path == old || error.path.starts_with(&format!("{old}/")) {
        error.path = format!("{}{}", at(tool, id, ""), &error.path[old.len()..]);
    }
    error
}

/// Moves the pointers of a failure of the rebuilt companion to the stage's.
#[must_use]
pub fn remap_all(tool: Tool, id: &str, errors: Vec<Diagnostic>) -> Vec<Diagnostic> {
    errors
        .into_iter()
        .map(|error| remap(tool, id, error))
        .collect()
}

/// Destination types a companion writes today.
const COMPANION_DESTINATIONS: &[&str] = &["gcs", "local"];

/// Rebuilds the companion of the stage `id` of `tool` in `connection`, whose merged destination
/// is `destination`: the values the extraction writes with. The Connection's own `output` carries
/// the extraction's placement and does not apply to the stage.
pub fn companion(
    connection: &Value,
    destination: &Value,
    tool: Tool,
    id: &str,
) -> Result<Companion, Vec<Diagnostic>> {
    let mut errors = Vec::new();
    let Some(entry) = stages(connection, tool)
        .into_iter()
        .find(|entry| entry.id == Some(id))
    else {
        return Err(vec![problem(
            "RNL-STAGE-NOT-FOUND",
            format!("/{}", tool.key()),
            "The Connection holds no such stage.",
        )]);
    };
    let flat = flatten(tool, id, entry.value, &mut errors).ok_or_else(|| errors.clone())?;
    let companion_streams = flat.streams();
    let destination_type = destination
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !COMPANION_DESTINATIONS.contains(&destination_type) {
        return Err(vec![problem(
            "RNL-STAGE-DESTINATION-UNSUPPORTED",
            at(tool, id, ""),
            "A stage writes its outputs to an object store or a local destination; this Connection's destination is another type.",
        )]);
    }
    let connection_id = connection
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let mut location = Map::new();
    location.insert("connection_id".to_owned(), json!(connection_id));
    for key in ["bucket", "path"] {
        if let Some(value) = destination.get(key) {
            location.insert(key.to_owned(), value.clone());
        }
    }
    if let Some(prefix) = connection.pointer("/output/prefix") {
        location.insert("prefix".to_owned(), prefix.clone());
    }
    location.insert(
        "format".to_owned(),
        destination
            .get("format")
            .cloned()
            .unwrap_or_else(|| json!("parquet")),
    );
    let origin = json!({
        "api_version": "runnel/v1",
        "kind": "runnel-view",
        "origin": location,
        "streams": flat.inputs.iter().map(Input::view_stream).collect::<Vec<_>>(),
    });
    let mut owned = Map::new();
    for (key, value) in destination.as_object().into_iter().flatten() {
        if !crate::documents::CONNECTION_OWNED_DESTINATION_FIELDS.contains(&key.as_str()) {
            owned.insert(key.clone(), value.clone());
        }
    }
    owned.insert("api_version".to_owned(), json!("runnel/v1"));
    owned.insert("kind".to_owned(), json!("destination"));
    owned.insert("id".to_owned(), json!(destination_type));
    let mut output = flat.output;
    output.insert("schema".to_owned(), json!({"type": "object"}));
    output.insert("write_mode".to_owned(), json!("append_deduped"));
    let mut companion = Map::new();
    companion.insert("api_version".to_owned(), json!("runnel/v1"));
    companion.insert("kind".to_owned(), json!("connection"));
    companion.insert("id".to_owned(), json!(id));
    companion.insert("source".to_owned(), json!("source.yaml"));
    companion.insert("destination".to_owned(), json!("destination.yaml"));
    companion.insert("output".to_owned(), Value::Object(output));
    companion.insert(tool.key().to_owned(), flat.block);
    companion.insert("streams".to_owned(), companion_streams);
    if let Some(limits) = flat.limits {
        companion.insert("limits".to_owned(), limits);
    }
    Ok(Companion {
        connection: Value::Object(companion),
        source: json!({
            "api_version": "runnel/v1",
            "kind": "source",
            "id": id,
            "manifest": "origin.yaml",
            "type": "view",
        }),
        origin,
        destination: Value::Object(owned),
    })
}

/// The Connection value a companion reads when the Connection's source is a `view` or `files`
/// source, which the stage reads as it is: the Connection with its id replaced by the stage's, its
/// stream selection and `output` replaced by the stage's, and the stage written as the old block.
pub fn in_place(connection: &Value, tool: Tool, id: &str) -> Result<Value, Vec<Diagnostic>> {
    let mut errors = Vec::new();
    let Some(entry) = stages(connection, tool)
        .into_iter()
        .find(|entry| entry.id == Some(id))
    else {
        return Err(vec![problem(
            "RNL-STAGE-NOT-FOUND",
            format!("/{}", tool.key()),
            "The Connection holds no such stage.",
        )]);
    };
    let flat = flatten(tool, id, entry.value, &mut errors).ok_or_else(|| errors.clone())?;
    let relations = flat.streams();
    let mut value = connection.clone();
    strip_mapped(&mut value);
    let map = value.as_object_mut().expect("a Connection is an object");
    map.insert("id".to_owned(), json!(id));
    let mut output = flat.output;
    output.insert("schema".to_owned(), json!({"type": "object"}));
    output.insert("write_mode".to_owned(), json!("append_deduped"));
    map.insert("output".to_owned(), Value::Object(output));
    // The streams the stage reads, as the Connection writes them: its inputs, and the streams an
    // Runnel Enrich stage reads a list of rows from (`skip.stream`, `only.stream`).
    if flat.inputs.iter().any(|input| input.connection.is_some()) {
        return Err(vec![problem(
            "RNL-STAGE-INPUT-ELSEWHERE",
            at(tool, id, &format!("/{}", tool.input_key())),
            "A stage over a view or files source reads that source as it is: it cannot also read another Connection.",
        )]);
    }
    let mut wanted: Vec<String> = flat
        .inputs
        .iter()
        .map(|input| input.stream.clone())
        .collect();
    for list in ["skip", "only"] {
        if let Some(stream) = flat
            .block
            .get(list)
            .and_then(|list| list.get("stream"))
            .and_then(Value::as_str)
        {
            wanted.push(stream.to_owned());
        }
    }
    let written = connection.get("streams").and_then(Value::as_array);
    let mut streams: Vec<Value> = written
        .into_iter()
        .flatten()
        .filter(|stream| {
            stream
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| wanted.iter().any(|wanted| wanted == name))
        })
        .cloned()
        .collect();
    if streams.is_empty() {
        streams = relations.as_array().cloned().unwrap_or_default();
    }
    map.insert("streams".to_owned(), Value::Array(streams));
    map.insert(tool.key().to_owned(), flat.block);
    match flat.limits {
        Some(limits) => map.insert("limits".to_owned(), limits),
        None => map.remove("limits"),
    };
    Ok(value)
}

#[cfg(test)]
#[path = "../../tests/unit/transform/stage/tests.rs"]
mod tests;
