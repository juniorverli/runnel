//! The `analysis` kind: the fields of one answer, each cached on its own.
//!
//! A row asks the model once, in one call, for the units whose cache entry is missing. A unit is a
//! field: a built-in one (`summary`, `sentiment`) or a manual one written in the document. Each unit
//! is stored under its own key, which is the unit's digest (its properties, required flags, instruction
//! text, model and group) and the input (the audio's SHA-256 or the input text's SHA-256). So a
//! change of one unit re-asks that unit only, a group is asked as one unit, a removed unit keeps its
//! entries, and a backfill asks the named units once per row.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Duration, Utc};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::block::{
    Analysis, Builtin, EnrichBlock, Group, Instructions, ModelConfig, Operation, OperationKind,
    Unit,
};
use crate::cache::{CacheKey, CachedResult};
use crate::digest::{GENERATION_SEED, GENERATION_TEMPERATURE, canonical_json};
use crate::model::{ModelPart, ModelRequest, ModelResponse};
use crate::operations::property_type;
use crate::prompt::{CODE_INVALID_OUTPUT, ItemError, to_provider_schema};
use crate::read::{Reader, is_identifier, is_relative_path, segment};

/// The cache scope of every field entry. The cache directory is named after it.
pub const FIELD_SCOPE: &str = "analysis-field";
/// The most bytes an inline instruction may take.
pub const MAX_INLINE_INSTRUCTION_BYTES: usize = 4096;
/// The version of the built-in texts and of the field digest. A change of either raises it.
const BASE_VERSION: u32 = 2;
/// The instruction every call starts with, whatever fields it asks.
pub const BASE_INSTRUCTION: &str = "Answer every field of the schema from the input. Use each field's description. Answer null for a nullable field that the input does not support.";
const SUMMARY_TEXT: &str = "Summarize the input in a short paragraph. State the topic, what was asked and how it ended. Use only what the input says.";
const SENTIMENT_TEXT: &str = "Judge the sentiment of the speaker in the input as positive, neutral, negative or mixed. Give a score from -1 (most negative) to 1 (most positive).";
const SENTIMENT_LABELS: [&str; 4] = ["positive", "neutral", "negative", "mixed"];

impl Builtin {
    /// The name the document selects the built-in unit with.
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "summary" => Some(Self::Summary),
            "sentiment" => Some(Self::Sentiment),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Summary => "summary",
            Self::Sentiment => "sentiment",
        }
    }

    /// The default instruction, used when the connection gives none.
    pub fn text(self) -> &'static str {
        match self {
            Self::Summary => SUMMARY_TEXT,
            Self::Sentiment => SENTIMENT_TEXT,
        }
    }

    /// The properties the unit answers, by name, with their JSON schemas.
    pub fn properties(self) -> Map<String, Value> {
        let mut map = Map::new();
        match self {
            Self::Summary => {
                map.insert("summary".to_owned(), json!({"type": "string"}));
            }
            Self::Sentiment => {
                map.insert(
                    "sentiment".to_owned(),
                    json!({"type": "string", "enum": SENTIMENT_LABELS}),
                );
                map.insert(
                    "score".to_owned(),
                    json!({"type": "number", "minimum": -1, "maximum": 1}),
                );
            }
        }
        map
    }
}

/// A unit ready to ask: its properties, the text of its instruction, its digest and the units of
/// its group (itself included, empty when it has none).
#[derive(Clone, Debug, PartialEq)]
pub struct PlannedUnit {
    pub name: String,
    pub properties: Map<String, Value>,
    /// The properties a call must answer: the ones whose type does not allow null.
    pub required: Vec<String>,
    pub text: String,
    pub digest: String,
    /// The indices of the units of this unit's group, in unit order.
    pub group: Vec<usize>,
}

fn text_digest(text: &str) -> String {
    hex::encode(Sha256::digest(text.as_bytes()))
}

fn hashed(value: &Value) -> String {
    text_digest(&canonical_json(value))
}

/// Whether a property's schema allows null.
fn nullable(schema: &Value) -> bool {
    schema
        .get("type")
        .and_then(Value::as_array)
        .is_some_and(|kinds| kinds.iter().any(|k| k.as_str() == Some("null")))
        || schema.get("nullable") == Some(&Value::Bool(true))
}

/// The instruction text of a unit. An unread file is an error: the file is read before the block
/// is used.
fn unit_text(unit: &Unit) -> Result<String, String> {
    match (&unit.instructions, unit.builtin) {
        (Some(Instructions::Inline(text)), _) => Ok(text.clone()),
        (Some(Instructions::File(path)), _) => Err(path.clone()),
        (None, Some(builtin)) => Ok(builtin.text().to_owned()),
        (None, None) => Ok(String::new()),
    }
}

/// The units of an analysis operation, planned for `model`: texts, required properties, digests
/// and groups. A file instruction that has not been read is an error naming the file.
pub fn analysis_units(
    model: &ModelConfig,
    operation: &Operation,
) -> Result<Vec<PlannedUnit>, String> {
    plan(model, operation, true)
}

fn analysis_of(operation: &Operation) -> Option<&Analysis> {
    match &operation.kind {
        OperationKind::Analysis(analysis) => Some(analysis),
        _ => None,
    }
}

fn plan(
    model: &ModelConfig,
    operation: &Operation,
    strict: bool,
) -> Result<Vec<PlannedUnit>, String> {
    let Some(analysis) = analysis_of(operation) else {
        return Ok(Vec::new());
    };
    let model_name = operation.model_name(model);
    let texts: Vec<String> = analysis
        .units
        .iter()
        .map(|unit| match unit_text(unit) {
            Ok(text) => Ok(text),
            Err(path) if strict => Err(path),
            Err(path) => Ok(format!("file:{path}")),
        })
        .collect::<Result<_, _>>()?;
    let index_of = |name: &str| analysis.units.iter().position(|u| u.name == name);
    let groups_of = |unit: usize| -> Vec<usize> {
        analysis
            .groups
            .iter()
            .find(|g: &&Group| g.members.iter().any(|m| m == &analysis.units[unit].name))
            .map(|g| g.members.iter().filter_map(|m| index_of(m)).collect())
            .unwrap_or_default()
    };
    let mut planned = Vec::with_capacity(analysis.units.len());
    for (index, unit) in analysis.units.iter().enumerate() {
        let members = groups_of(index);
        let required: Vec<String> = unit
            .properties
            .iter()
            .filter(|(_, schema)| !nullable(schema))
            .map(|(name, _)| name.clone())
            .collect();
        planned.push(PlannedUnit {
            name: unit.name.clone(),
            properties: unit.properties.clone(),
            required,
            text: texts[index].clone(),
            digest: String::new(),
            group: members,
        });
    }
    // A group's digest covers every member, so a change of one member changes all of them.
    let group_digests: Vec<Option<String>> = (0..planned.len())
        .map(|index| {
            let members = &planned[index].group;
            (!members.is_empty()).then(|| {
                let parts: Vec<Value> = members
                    .iter()
                    .map(|&m| {
                        json!([
                            planned[m].name,
                            planned[m].properties,
                            planned[m].required,
                            planned[m].text,
                        ])
                    })
                    .collect();
                hashed(&json!({"group": planned[index].group.iter().map(|&m| planned[m].name.clone()).collect::<Vec<_>>(), "members": parts}))
            })
        })
        .collect();
    for (index, unit) in analysis.units.iter().enumerate() {
        let planned_unit = &planned[index];
        let digest = hashed(&json!({
            "analysis_digest_version": BASE_VERSION,
            "field": planned_unit.name,
            "properties": planned_unit.properties,
            "required": planned_unit.required,
            "instructions": planned_unit.text,
            "builtin": unit.builtin.map(Builtin::name),
            "group": group_digests[index],
            "model": {"name": model_name, "thinking_budget": model.thinking_budget},
            "generation": {"temperature": GENERATION_TEMPERATURE, "seed": GENERATION_SEED},
        }));
        planned[index].digest = digest;
    }
    Ok(planned)
}

/// The digest of an analysis operation: the digests of its units, by name. A file instruction not
/// read yet is named by its path, so the digest is stable before the files are read.
pub fn operation_digest(model: &ModelConfig, operation: &Operation) -> String {
    let units = plan(model, operation, false).unwrap_or_default();
    let mut pairs: Vec<Value> = units.iter().map(|u| json!([u.name, u.digest])).collect();
    pairs.sort_by_key(|pair| pair[0].as_str().unwrap_or_default().to_owned());
    hashed(&json!({"kind": "analysis", "units": pairs}))
}

/// Reads every instruction file of the blocks analysis operations into the block, so that the
/// block holds the text. `read` returns the text of a relative path. The error is the first path
/// that cannot be read.
pub fn resolve_instructions(
    block: &mut EnrichBlock,
    read: &dyn Fn(&str) -> Option<String>,
) -> Result<(), String> {
    for output in &mut block.outputs {
        for operation in &mut output.operations {
            if let OperationKind::Analysis(analysis) = &mut operation.kind {
                for unit in &mut analysis.units {
                    if let Some(Instructions::File(path)) = &unit.instructions {
                        let text = read(path).ok_or_else(|| path.clone())?;
                        unit.instructions = Some(Instructions::Inline(text));
                    }
                }
            }
        }
    }
    Ok(())
}

/// The key of a unit's entry for one input: the input is the audio's SHA-256 or the text's.
pub fn input_key(audio_sha256: Option<&str>, text: Option<&str>) -> Option<String> {
    match (audio_sha256, text) {
        (Some(sha), _) => Some(format!("audio:{sha}")),
        (None, Some(text)) => Some(format!("text:{}", text_digest(text))),
        (None, None) => None,
    }
}

/// Where a unit's entry for one input is kept.
pub fn field_key(digest: &str, input: &str) -> CacheKey {
    CacheKey {
        operation: FIELD_SCOPE.to_owned(),
        result_id: hashed(&json!({"digest": digest, "input": input})),
    }
}

/// The units a call asks for: the missing ones (filtered to `backfill` when it is given), and every
/// member of their groups. Indices in unit order.
pub fn requested_units(
    units: &[PlannedUnit],
    missing: &[usize],
    backfill: Option<&[String]>,
) -> Vec<usize> {
    let mut wanted: BTreeSet<usize> = missing
        .iter()
        .copied()
        .filter(|&i| backfill.is_none_or(|names| names.contains(&units[i].name)))
        .collect();
    let direct: Vec<usize> = wanted.iter().copied().collect();
    for index in direct {
        wanted.extend(units[index].group.iter().copied());
    }
    wanted.into_iter().collect()
}

/// The values of a unit's entry, when the entry is this unit's, digest and all, and holds each
/// property.
pub fn values_of(unit: &PlannedUnit, entry: &CachedResult) -> Option<Map<String, Value>> {
    if entry.output.get("digest").and_then(Value::as_str) != Some(unit.digest.as_str()) {
        return None;
    }
    let values = entry.output.get("values")?.as_object()?;
    unit.properties
        .keys()
        .all(|name| values.contains_key(name))
        .then(|| values.clone())
}

/// The output of a unit's entry: its digest, when it was stored, and its values.
pub fn entry_output(unit: &PlannedUnit, values: &Map<String, Value>, stored_at: &str) -> Value {
    json!({
        "digest": unit.digest,
        "stored_at": stored_at,
        "values": values,
    })
}

fn fits(schema: &Value, value: &Value) -> bool {
    let kind = property_type(schema);
    let typed = match kind {
        Some("string") => value.is_string(),
        Some("boolean") => value.is_boolean(),
        Some("integer") => value.is_i64() || value.is_u64(),
        Some("number") => value.is_number(),
        Some("array") => value.is_array(),
        Some("object") => value.is_object(),
        _ => false,
    };
    if !typed {
        return false;
    }
    if let Some(options) = schema.get("enum").and_then(Value::as_array)
        && !options.contains(value)
    {
        return false;
    }
    if let Some(number) = value.as_f64() {
        let low = schema
            .get("minimum")
            .and_then(Value::as_f64)
            .unwrap_or(f64::MIN);
        let high = schema
            .get("maximum")
            .and_then(Value::as_f64)
            .unwrap_or(f64::MAX);
        if !(low..=high).contains(&number) {
            return false;
        }
    }
    true
}

/// The values of the answer for the asked units: each asked property, checked against its schema.
/// A missing or null property is null when its type allows it, and invalid otherwise.
pub fn check(
    units: &[PlannedUnit],
    asked: &[usize],
    output: &Value,
) -> Result<Map<String, Value>, ItemError> {
    let invalid = || ItemError::permanent(CODE_INVALID_OUTPUT);
    let object = output.as_object().ok_or_else(invalid)?;
    let mut values = Map::new();
    for &index in asked {
        let unit = &units[index];
        for (name, schema) in &unit.properties {
            let answer = object.get(name).filter(|v| !v.is_null());
            match answer {
                None if nullable(schema) || !unit.required.contains(name) => {
                    values.insert(name.clone(), Value::Null);
                }
                None => return Err(invalid()),
                Some(value) if fits(schema, value) => {
                    values.insert(name.clone(), value.clone());
                }
                Some(_) => return Err(invalid()),
            }
        }
    }
    Ok(values)
}

/// The column of a property: its name prefixed by the operation, with `_json` for arrays and objects.
pub fn column_of(operation: &str, property: &str, schema: &Value) -> String {
    match property_type(schema) {
        Some("array" | "object") => format!("{operation}_{property}_json"),
        _ => format!("{operation}_{property}"),
    }
}

/// The columns of the values of every unit, in unit order. A property without a value is null.
pub fn columns(
    operation: &str,
    units: &[PlannedUnit],
    values: &Map<String, Value>,
) -> BTreeMap<String, Value> {
    let mut columns = BTreeMap::new();
    for unit in units {
        for (name, schema) in &unit.properties {
            let column = column_of(operation, name, schema);
            let value = match values.get(name) {
                None | Some(Value::Null) => Value::Null,
                Some(value @ (Value::Array(_) | Value::Object(_))) => {
                    json!(canonical_json(value))
                }
                Some(value) => value.clone(),
            };
            columns.insert(column, value);
        }
    }
    columns
}

/// The call's request: the base instruction, the text of each asked unit in unit order, and a schema
/// with the asked properties.
pub fn request(
    units: &[PlannedUnit],
    asked: &[usize],
    parts: Vec<ModelPart>,
    connection: &str,
    operation: &Operation,
    model: &ModelConfig,
    max_output_tokens: u32,
) -> ModelRequest {
    let mut system_instruction = BASE_INSTRUCTION.to_owned();
    let mut properties = Map::new();
    let mut required = Vec::new();
    for &index in asked {
        let unit = &units[index];
        if !unit.text.is_empty() {
            system_instruction.push_str(&format!("\n\nField `{}`:\n{}", unit.name, unit.text));
        }
        for (name, schema) in &unit.properties {
            properties.insert(name.clone(), schema.clone());
        }
        required.extend(unit.required.iter().cloned());
    }
    let mut schema = json!({"type": "object", "properties": properties});
    if !required.is_empty() {
        schema["required"] = json!(required);
    }
    ModelRequest {
        model: operation.model_name(model).to_owned(),
        parts,
        system_instruction,
        response_schema: to_provider_schema(&schema),
        seed: GENERATION_SEED,
        max_output_tokens,
        thinking_budget: model.thinking_budget.unwrap_or(0),
        connection: connection.to_owned(),
        operation: operation.name.clone(),
    }
}

/// The stored entry of one unit for an answer.
pub fn stored(
    unit: &PlannedUnit,
    values: &Map<String, Value>,
    response: &ModelResponse,
    stored_at: &str,
) -> CachedResult {
    let own: Map<String, Value> = unit
        .properties
        .keys()
        .filter_map(|name| values.get(name).map(|v| (name.clone(), v.clone())))
        .collect();
    CachedResult {
        output: entry_output(unit, &own, stored_at),
        model_version: response.model_version.clone(),
        usage: response.usage,
        cost_usd: response.cost_usd,
    }
}

/// One unit of a call that is still to be sent: what its entry needs once the answer arrives.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingUnit {
    pub name: String,
    /// Where the unit's entry is kept.
    pub key: CacheKey,
    pub digest: String,
    pub stored_at: String,
    pub properties: Map<String, Value>,
    pub required: Vec<String>,
}

impl PendingUnit {
    fn planned(&self) -> PlannedUnit {
        PlannedUnit {
            name: self.name.clone(),
            properties: self.properties.clone(),
            required: self.required.clone(),
            text: String::new(),
            digest: self.digest.clone(),
            group: Vec::new(),
        }
    }
}

/// The entries of a call's answer, one per unit: each unit's values, checked against every unit the
/// call asked. The error is the answer that does not fit.
pub fn answer_entries(
    units: &[PendingUnit],
    response: &ModelResponse,
) -> Result<Vec<(CacheKey, CachedResult)>, ItemError> {
    let planned: Vec<PlannedUnit> = units.iter().map(PendingUnit::planned).collect();
    let all: Vec<usize> = (0..planned.len()).collect();
    let values = check(&planned, &all, &response.output)?;
    Ok(units
        .iter()
        .zip(&planned)
        .map(|(pending, unit)| {
            (
                pending.key.clone(),
                stored(unit, &values, response, &pending.stored_at),
            )
        })
        .collect())
}

/// The pending units of a call that asks `asked` of `units`, each with its key for `input`.
pub fn pending_units(
    units: &[PlannedUnit],
    asked: &[usize],
    input: &str,
    stored_at: &str,
) -> Vec<PendingUnit> {
    asked
        .iter()
        .map(|&index| {
            let unit = &units[index];
            PendingUnit {
                name: unit.name.clone(),
                key: field_key(&unit.digest, input),
                digest: unit.digest.clone(),
                stored_at: stored_at.to_owned(),
                properties: unit.properties.clone(),
                required: unit.required.clone(),
            }
        })
        .collect()
}

/// An entry the cache holds that the prune plan judges: its key, the digest of its unit, when it was
/// stored and its size.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PruneEntry {
    pub key: String,
    pub digest: String,
    pub stored_at: String,
    pub bytes: u64,
}

/// What a prune would remove: the entries no connection references, and of those the ones stored
/// before the retention.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PrunePlan {
    pub unreferenced: u64,
    pub unreferenced_bytes: u64,
    pub deletable: Vec<String>,
}

/// The prune plan of `entries` against the digests that connections reference now. Nothing is
/// deleted here: the caller decides, and only entries older than `retention_days` may go.
pub fn prune_plan(
    entries: &[PruneEntry],
    live: &BTreeSet<String>,
    now: DateTime<Utc>,
    retention_days: u32,
) -> PrunePlan {
    let cutoff = now - Duration::days(i64::from(retention_days));
    let mut plan = PrunePlan::default();
    for entry in entries.iter().filter(|e| !live.contains(&e.digest)) {
        plan.unreferenced += 1;
        plan.unreferenced_bytes += entry.bytes;
        let stored = DateTime::parse_from_rfc3339(&entry.stored_at).map(|t| t.with_timezone(&Utc));
        if stored.is_ok_and(|stored| stored <= cutoff) {
            plan.deletable.push(entry.key.clone());
        }
    }
    plan
}

/// The most properties one analysis may answer in one call, and the most groups it may name.
const MAX_PROPERTIES: usize = 64;
const MAX_GROUPS: usize = 16;
const MAX_FIELD_NAME_BYTES: usize = 40;
const MAX_INSTRUCTION_PATH_BYTES: usize = 256;

/// The instruction a unit or a field gives: inline text, or a file the document names.
fn read_instructions(reader: &mut Reader, value: Option<&Value>, at: &str) -> Option<Instructions> {
    let value = value?;
    let at = format!("{at}/instructions");
    match value {
        Value::String(text)
            if !text.trim().is_empty() && text.len() <= MAX_INLINE_INSTRUCTION_BYTES =>
        {
            Some(Instructions::Inline(text.clone()))
        }
        Value::Object(map) => {
            reader.only(map, &["file"], &at);
            match map.get("file").and_then(Value::as_str) {
                Some(path)
                    if path.len() <= MAX_INSTRUCTION_PATH_BYTES
                        && (is_relative_path(path, ".md") || is_relative_path(path, ".txt")) =>
                {
                    Some(Instructions::File(path.to_owned()))
                }
                _ => {
                    reader.invalid(&at, "a relative path to a .md or .txt file");
                    None
                }
            }
        }
        _ => {
            reader.invalid(
                &at,
                "inline text of at most 4096 bytes, or {file: relative path to a .md or .txt file}",
            );
            None
        }
    }
}

/// Reads the keys of an `analysis` operation: `automatic`, `fields` and `groups`. Every refusal is
/// reported with its JSON pointer; `None` when the operation cannot run.
pub(crate) fn read(reader: &mut Reader, map: &Map<String, Value>, at: &str) -> Option<Analysis> {
    let before = reader.errors.len();
    let mut units: Vec<Unit> = Vec::new();

    if let Some(value) = map.get("automatic") {
        match value.as_array() {
            Some(items) => {
                for (index, item) in items.iter().enumerate() {
                    let item_at = format!("{at}/automatic/{index}");
                    let (name, instructions) = match item {
                        Value::String(name) => (name.clone(), None),
                        Value::Object(object) => {
                            reader.only(object, &["name", "instructions"], &item_at);
                            let Some(name) = object.get("name").and_then(Value::as_str) else {
                                reader.required(&format!("{item_at}/name"));
                                continue;
                            };
                            let instructions =
                                read_instructions(reader, object.get("instructions"), &item_at);
                            (name.to_owned(), instructions)
                        }
                        _ => {
                            reader.invalid(
                                &item_at,
                                "a built-in field name, or {name, instructions}",
                            );
                            continue;
                        }
                    };
                    let Some(builtin) = Builtin::from_name(&name) else {
                        reader.push_detail(
                            "ENR-ANALYSIS-AUTOMATIC-UNKNOWN",
                            &item_at,
                            "The automatic field is not one Runnel Enrich has: use summary or sentiment, or write a manual field.",
                            format!("field `{name}`"),
                        );
                        continue;
                    };
                    if units.iter().any(|u| u.name == name) {
                        reader.push_detail(
                            "ENR-ANALYSIS-AUTOMATIC-DUPLICATE",
                            &item_at,
                            "An automatic field is listed twice.",
                            format!("field `{name}`"),
                        );
                        continue;
                    }
                    units.push(Unit {
                        name,
                        builtin: Some(builtin),
                        properties: builtin.properties(),
                        instructions,
                    });
                }
            }
            None => reader.invalid(&format!("{at}/automatic"), "a list of built-in field names"),
        }
    }

    if let Some(value) = map.get("fields") {
        match value.as_object() {
            Some(fields) if !fields.is_empty() => {
                for (name, schema) in crate::enrich::sorted(fields) {
                    let field_at = format!("{at}/fields/{}", segment(name));
                    if !is_identifier(name, MAX_FIELD_NAME_BYTES) {
                        reader.push_detail(
                            "ENR-ANALYSIS-FIELD-INVALID",
                            &field_at,
                            "A field name is a lower-case identifier of at most 40 bytes.",
                            format!("field `{name}`"),
                        );
                        continue;
                    }
                    let Some(object) = schema.as_object() else {
                        reader.invalid(&field_at, "an object with a JSON type");
                        continue;
                    };
                    let mut property = object.clone();
                    let instructions_value = property.remove("instructions");
                    let instructions =
                        read_instructions(reader, instructions_value.as_ref(), &field_at);
                    let property = Value::Object(property);
                    if property_type(&property).is_none() {
                        reader.push_detail(
                            "ENR-ANALYSIS-FIELD-INVALID",
                            &format!("{field_at}/type"),
                            "A field has one JSON type: string, number, integer, boolean, array or object, alone or with null.",
                            format!("field `{name}`"),
                        );
                        continue;
                    }
                    if let Some(options) = property.get("enum")
                        && !options
                            .as_array()
                            .is_some_and(|o| !o.is_empty() && o.iter().all(Value::is_string))
                    {
                        reader.push_detail(
                            "ENR-ANALYSIS-FIELD-INVALID",
                            &format!("{field_at}/enum"),
                            "An enum is a non-empty list of strings.",
                            format!("field `{name}`"),
                        );
                        continue;
                    }
                    units.push(Unit {
                        name: name.clone(),
                        builtin: None,
                        properties: Map::from_iter([(name.clone(), property)]),
                        instructions,
                    });
                }
            }
            _ => reader.push_detail(
                "ENR-ANALYSIS-FIELD-INVALID",
                &format!("{at}/fields"),
                "The fields are an object of at least one field.",
                "an object".to_owned(),
            ),
        }
    }

    if units.is_empty() && reader.errors.len() == before {
        reader.push(
            "ENR-ANALYSIS-FIELDS-EMPTY",
            at,
            "An analysis asks for at least one automatic or manual field.",
        );
    }
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    let mut total = 0usize;
    for unit in &units {
        for name in unit.properties.keys() {
            total += 1;
            if !seen.insert(name.as_str()) {
                reader.push_detail(
                    "ENR-ANALYSIS-FIELD-DUPLICATE",
                    at,
                    "Two fields of this analysis produce a column of the same name.",
                    format!("property `{name}`"),
                );
            }
        }
    }
    if total > MAX_PROPERTIES {
        reader.invalid(
            &format!("{at}/fields"),
            "at most 64 properties in all, automatic and manual",
        );
    }

    let mut groups: Vec<Group> = Vec::new();
    if let Some(value) = map.get("groups") {
        match value.as_object() {
            Some(object) if object.len() <= MAX_GROUPS => {
                for (name, members) in crate::enrich::sorted(object) {
                    let group_at = format!("{at}/groups/{}", segment(name));
                    let names: Option<Vec<String>> = members.as_array().and_then(|list| {
                        list.iter()
                            .map(|m| m.as_str().map(str::to_owned))
                            .collect::<Option<Vec<_>>>()
                            .filter(|names| !names.is_empty())
                    });
                    let Some(names) = names.filter(|_| is_identifier(name, MAX_FIELD_NAME_BYTES))
                    else {
                        reader.push_detail(
                            "ENR-ANALYSIS-GROUP-INVALID",
                            &group_at,
                            "A group is a lower-case identifier that lists at least one field name.",
                            format!("group `{name}`"),
                        );
                        continue;
                    };
                    let mut ok = true;
                    for member in &names {
                        if !units.iter().any(|u| &u.name == member) {
                            reader.push_detail(
                                "ENR-ANALYSIS-GROUP-INVALID",
                                &group_at,
                                "A group names a field that the analysis does not have.",
                                format!("field `{member}`"),
                            );
                            ok = false;
                        } else if groups.iter().any(|g| g.members.contains(member)) {
                            reader.push_detail(
                                "ENR-ANALYSIS-GROUP-INVALID",
                                &group_at,
                                "A field belongs to one group.",
                                format!("field `{member}`"),
                            );
                            ok = false;
                        }
                    }
                    if ok {
                        groups.push(Group {
                            name: name.clone(),
                            members: names,
                        });
                    }
                }
            }
            _ => reader.push_detail(
                "ENR-ANALYSIS-GROUP-INVALID",
                &format!("{at}/groups"),
                "The groups are an object of at most 16 groups.",
                "an object".to_owned(),
            ),
        }
    }

    (reader.errors.len() == before).then_some(Analysis { units, groups })
}

/// Every property of a document's units, in unit order, with its schema.
pub fn all_properties(analysis: &Analysis) -> Vec<(String, Value)> {
    analysis
        .units
        .iter()
        .flat_map(|unit| unit.properties.iter().map(|(n, s)| (n.clone(), s.clone())))
        .collect()
}
