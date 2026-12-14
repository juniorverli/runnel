//! What one operation asks the model and how its answer becomes columns: the built-in instruction
//! and response schema of each kind, the rendering of `prompt:` templates and `metadata:`, the
//! conversion of a structured schema to the provider's dialect, and the reading of an answer.

use std::collections::BTreeMap;

use serde_json::{Map, Value, json};

use crate::block::{Classification, Operation, OperationKind, Source};
use crate::digest::{GENERATION_SEED, canonical_json};
use crate::model::{ModelPart, ModelRequest};
use crate::operations::property_type;
use crate::taxonomy::Label;

/// The label every classification may answer when no label fits.
pub const OTHER_LABEL: &str = "other";
/// The characters of the digest that name an operation's version in a `version_field` column.
const VERSION_DIGEST_CHARS: usize = 12;

/// One operation ready to run: the checked operation, its digest, and the texts the library cannot
/// read for itself. `runnel-enrich-cli` reads the files and builds these.
#[derive(Clone, Debug, PartialEq)]
pub struct PlannedOperation {
    pub operation: Operation,
    /// [`crate::operation_digest`] of the operation, with the same prompt text and taxonomy.
    pub digest: String,
    /// The text of the `prompt:` file (a MiniJinja template), or for a structured operation the
    /// text of its instruction files joined in order (plain text).
    pub prompt_text: Option<String>,
    /// The labels of a classification. `None` when a smart classification has no approved taxonomy.
    pub labels: Option<Vec<Label>>,
    /// `name@version` of a classification's taxonomy, written to `<op>_taxonomy_version`.
    pub taxonomy_version: Option<String>,
}

/// A failure of one operation on one item, as `_runnel_enrich_errors_json` records it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ItemError {
    pub code: &'static str,
    pub retryable: bool,
}

impl ItemError {
    pub(crate) const fn permanent(code: &'static str) -> Self {
        Self {
            code,
            retryable: false,
        }
    }
}

pub(crate) const CODE_INVALID_REQUEST: &str = "invalid_request";
pub(crate) const CODE_INPUT_MISSING: &str = "input_missing";
pub(crate) const CODE_INVALID_OUTPUT: &str = "invalid_output";
pub(crate) const CODE_TAXONOMY_UNAVAILABLE: &str = "taxonomy_unavailable";

const TRANSCRIPTION_PROMPT: &str = "Transcribe the audio exactly as spoken. Return the full text in `transcript`, the main language as a BCP-47 tag in `language`, the length of the audio in seconds in `duration_seconds`, and the segments with their start and end times in seconds. Do not summarize, translate or add anything that was not said.";
const DIARIZATION_PROMPT: &str = " Label each segment with its speaker (`speaker_1`, `speaker_2`, and so on, in order of first appearance).";
const SUMMARY_PROMPT: &str = "Summarize the text in a short paragraph. State the topic, what was asked and how it ended. Use only what the text says.";
const SENTIMENT_PROMPT: &str = "Judge the sentiment of the speaker in the input as positive, neutral, negative or mixed. Give a score from -1 (most negative) to 1 (most positive).";
const CLASSIFICATION_PROMPT: &str = "Classify the input with the labels below. Use only a label id from the list. Answer `other` when no label fits and say in `other_suggestion` what label would. Give a confidence from 0 to 1 and a one-sentence rationale.";

/// The text an operation reads, and the row it reads it from.
pub(crate) struct Inputs<'a> {
    /// The input row's columns.
    pub columns: &'a Map<String, Value>,
    /// The stage's allow-list of input columns and paths (`enrich.allow_input`): when set, only these
    /// reach the prompt and the metadata template.
    pub allow: Option<&'a [String]>,
    /// The text of the operation it reads, or of the input column: `None` for audio.
    pub text: Option<&'a str>,
}

/// A JSON value as a template value. The workspace builds MiniJinja without its `serde` feature.
fn template_value(value: &Value) -> minijinja::Value {
    match value {
        Value::Null => minijinja::Value::from(()),
        Value::Bool(flag) => minijinja::Value::from(*flag),
        Value::Number(number) => number
            .as_i64()
            .map(minijinja::Value::from)
            .or_else(|| number.as_u64().map(minijinja::Value::from))
            .unwrap_or_else(|| minijinja::Value::from(number.as_f64().unwrap_or_default())),
        Value::String(text) => minijinja::Value::from(text.as_str()),
        Value::Array(items) => {
            minijinja::Value::from(items.iter().map(template_value).collect::<Vec<_>>())
        }
        Value::Object(map) => minijinja::Value::from(
            map.iter()
                .map(|(key, item)| (key.clone(), template_value(item)))
                .collect::<BTreeMap<_, _>>(),
        ),
    }
}

/// `template` rendered with `context`, failing on a name the context does not have.
pub(crate) fn render(template: &str, context: &Value) -> Result<String, ItemError> {
    let mut environment = minijinja::Environment::new();
    environment.set_undefined_behavior(minijinja::UndefinedBehavior::Strict);
    environment
        .render_str(template, template_value(context))
        .map_err(|_| ItemError::permanent(CODE_INVALID_REQUEST))
}

/// The user turn and instruction of one operation, before they are put in a request.
pub(crate) struct Rendered {
    pub system_instruction: String,
    pub parts: Vec<ModelPart>,
}

pub(crate) struct AudioRef<'a> {
    pub uri: &'a str,
    pub mime_type: &'a str,
}

fn instruction(plan: &PlannedOperation, context: &Value) -> Result<String, ItemError> {
    let operation = &plan.operation;
    let mut text = match (&operation.kind, &plan.prompt_text) {
        // Instruction files are plain text.
        (OperationKind::Structured { .. }, Some(text)) => text.clone(),
        (_, Some(template)) => render(template, context)?,
        (OperationKind::Transcription { diarization, .. }, None) => {
            let mut text = TRANSCRIPTION_PROMPT.to_owned();
            if *diarization {
                text.push_str(DIARIZATION_PROMPT);
            }
            text
        }
        (OperationKind::Summary, None) => SUMMARY_PROMPT.to_owned(),
        (OperationKind::Sentiment, None) => SENTIMENT_PROMPT.to_owned(),
        (OperationKind::Classification(_), None) => CLASSIFICATION_PROMPT.to_owned(),
        // `parse` demands instructions, so this is a plan built by hand without them.
        (OperationKind::Structured { .. }, None) => {
            return Err(ItemError::permanent(CODE_INVALID_REQUEST));
        }
        // An analysis builds its own instruction from its units: see `crate::analysis`.
        (OperationKind::Analysis(_), _) => String::new(),
    };
    if let OperationKind::Transcription {
        language_hint: Some(hint),
        ..
    } = &operation.kind
        && plan.prompt_text.is_none()
    {
        text.push_str(&format!(" The audio is probably in {hint}."));
    }
    if let (Some(labels), true) = (
        &plan.labels,
        matches!(operation.kind, OperationKind::Classification(_)) && plan.prompt_text.is_none(),
    ) {
        text.push_str("\n\nLabels:");
        for label in labels {
            text.push_str(&format!("\n- {}: {}", label.id, label.description));
            for example in &label.examples {
                text.push_str(&format!("\n  example: {example}"));
            }
        }
    }
    Ok(text)
}

/// Renders the instruction and the user parts of `plan` for one item.
pub(crate) fn render_operation(
    plan: &PlannedOperation,
    inputs: &Inputs<'_>,
    audio: Option<AudioRef<'_>>,
) -> Result<Rendered, ItemError> {
    let operation = &plan.operation;
    let input_row = Value::Object(match inputs.allow {
        Some(allow) => crate::allow::project(inputs.columns, allow),
        None => inputs.columns.clone(),
    });
    let metadata = match &operation.metadata {
        Some(template) => Some(render(template, &input_row)?),
        None => None,
    };
    let context = json!({
        "input": input_row,
        "text": inputs.text,
        "metadata": metadata,
    });
    let mut parts = Vec::new();
    match &operation.from {
        Source::Audio => {
            let audio = audio.ok_or(ItemError::permanent(CODE_INPUT_MISSING))?;
            parts.push(ModelPart::Audio {
                uri: audio.uri.to_owned(),
                mime_type: audio.mime_type.to_owned(),
            });
        }
        Source::Operation(_) | Source::Input(_) => {
            let text = inputs
                .text
                .ok_or(ItemError::permanent(CODE_INPUT_MISSING))?;
            parts.push(ModelPart::Text(text.to_owned()));
        }
    }
    if let Some(metadata) = metadata {
        parts.push(ModelPart::Text(format!(
            "Context about this item:\n{metadata}"
        )));
    }
    Ok(Rendered {
        system_instruction: instruction(plan, &context)?,
        parts,
    })
}

/// The request for `plan` over `rendered`.
pub(crate) fn request(
    plan: &PlannedOperation,
    rendered: Rendered,
    pipeline: &str,
    model: &crate::block::ModelConfig,
    max_output_tokens: u32,
) -> Result<ModelRequest, ItemError> {
    Ok(ModelRequest {
        model: plan.operation.model_name(model).to_owned(),
        parts: rendered.parts,
        system_instruction: rendered.system_instruction,
        response_schema: response_schema(plan)?,
        seed: GENERATION_SEED,
        max_output_tokens,
        thinking_budget: model.thinking_budget.unwrap_or(0),
        pipeline: pipeline.to_owned(),
        operation: plan.operation.name.clone(),
    })
}

/// The schema of the answer in the provider's dialect (Vertex: upper-case type names, `nullable`).
pub(crate) fn response_schema(plan: &PlannedOperation) -> Result<Value, ItemError> {
    Ok(match &plan.operation.kind {
        OperationKind::Transcription { diarization, .. } => {
            let mut segment = json!({"type": "OBJECT", "properties": {
                "start": {"type": "NUMBER"},
                "end": {"type": "NUMBER"},
                "text": {"type": "STRING"},
            }, "required": ["start", "end", "text"]});
            if *diarization {
                segment["properties"]["speaker"] = json!({"type": "STRING"});
            }
            json!({"type": "OBJECT", "properties": {
                "transcript": {"type": "STRING"},
                "language": {"type": "STRING"},
                "duration_seconds": {"type": "NUMBER"},
                "segments": {"type": "ARRAY", "items": segment},
            }, "required": ["transcript", "language", "duration_seconds"]})
        }
        OperationKind::Summary => json!({"type": "OBJECT", "properties": {
            "summary": {"type": "STRING"},
        }, "required": ["summary"]}),
        OperationKind::Sentiment => json!({"type": "OBJECT", "properties": {
            "sentiment": {"type": "STRING", "enum": ["positive", "neutral", "negative", "mixed"]},
            "score": {"type": "NUMBER"},
        }, "required": ["sentiment", "score"]}),
        OperationKind::Classification(classification) => {
            let labels = plan
                .labels
                .as_ref()
                .ok_or(ItemError::permanent(CODE_TAXONOMY_UNAVAILABLE))?;
            let mut ids: Vec<&str> = labels.iter().map(|l| l.id.as_str()).collect();
            ids.push(OTHER_LABEL);
            let label = json!({"type": "STRING", "enum": ids});
            let mut properties = json!({
                "confidence": {"type": "NUMBER"},
                "rationale": {"type": "STRING"},
                "other_suggestion": {"type": "STRING", "nullable": true},
            });
            let key = if classification.multi_label {
                properties["labels"] = json!({"type": "ARRAY", "items": label});
                "labels"
            } else {
                properties["label"] = label;
                "label"
            };
            json!({"type": "OBJECT", "properties": properties,
                "required": [key, "confidence", "rationale"]})
        }
        OperationKind::Structured {
            response_schema, ..
        } => to_provider_schema(response_schema),
        // The executor asks an analysis per its units: see `crate::analysis::request`.
        OperationKind::Analysis(_) => return Err(ItemError::permanent(CODE_INVALID_REQUEST)),
    })
}

/// The keys of a JSON schema the provider's dialect accepts.
const SCHEMA_KEYS: [&str; 10] = [
    "format",
    "description",
    "enum",
    "required",
    "minItems",
    "maxItems",
    "minimum",
    "maximum",
    "propertyOrdering",
    "title",
];

/// A JSON schema in the provider's dialect: type names in upper case, a union with `null` as
/// `nullable`, and only the keys the provider accepts. Only schema positions are converted, so a
/// property named `type` or an enum value stays as it is.
pub fn to_provider_schema(schema: &Value) -> Value {
    let Some(map) = schema.as_object() else {
        return schema.clone();
    };
    let mut out = Map::new();
    match map.get("type") {
        Some(Value::String(kind)) => {
            out.insert("type".to_owned(), json!(kind.to_ascii_uppercase()));
        }
        Some(Value::Array(kinds)) => {
            let names: Vec<&str> = kinds.iter().filter_map(Value::as_str).collect();
            if names.contains(&"null") {
                out.insert("nullable".to_owned(), json!(true));
            }
            if let Some(kind) = names.iter().find(|name| **name != "null") {
                out.insert("type".to_owned(), json!(kind.to_ascii_uppercase()));
            }
        }
        _ => {}
    }
    if map.get("nullable") == Some(&Value::Bool(true)) {
        out.insert("nullable".to_owned(), json!(true));
    }
    for key in SCHEMA_KEYS {
        if let Some(value) = map.get(key) {
            out.insert(key.to_owned(), value.clone());
        }
    }
    if let Some(properties) = map.get("properties").and_then(Value::as_object) {
        let converted: Map<String, Value> = properties
            .iter()
            .map(|(name, property)| (name.clone(), to_provider_schema(property)))
            .collect();
        out.insert("properties".to_owned(), Value::Object(converted));
    }
    if let Some(items) = map.get("items") {
        out.insert("items".to_owned(), to_provider_schema(items));
    }
    Value::Object(out)
}

/// The text another operation may read from `output`: a transcript or a summary.
pub(crate) fn text_of(plan: &PlannedOperation, output: &Value) -> Option<String> {
    let key = match plan.operation.kind {
        OperationKind::Transcription { .. } => "transcript",
        OperationKind::Summary => "summary",
        _ => return None,
    };
    output.get(key)?.as_str().map(str::to_owned)
}

fn invalid() -> ItemError {
    ItemError::permanent(CODE_INVALID_OUTPUT)
}

fn string_of(output: &Value, key: &str, required: bool) -> Result<Value, ItemError> {
    match output.get(key) {
        Some(Value::String(text)) => Ok(Value::String(text.clone())),
        Some(Value::Null) | None if !required => Ok(Value::Null),
        _ => Err(invalid()),
    }
}

fn number_of(
    output: &Value,
    key: &str,
    required: bool,
    low: f64,
    high: f64,
) -> Result<Value, ItemError> {
    match output.get(key) {
        Some(value) if value.is_number() => value
            .as_f64()
            .filter(|n| (low..=high).contains(n))
            .map(|_| value.clone())
            .ok_or_else(invalid),
        Some(Value::Null) | None if !required => Ok(Value::Null),
        _ => Err(invalid()),
    }
}

/// The columns of the operation's answer, every column of the operation present, null when the
/// answer leaves it out. An answer that does not fit its schema is `invalid_output`.
pub(crate) fn columns(
    plan: &PlannedOperation,
    output: &Value,
) -> Result<BTreeMap<String, Value>, ItemError> {
    let name = &plan.operation.name;
    let mut columns = BTreeMap::new();
    let mut put = |suffix: &str, value: Value| {
        let column = if suffix.is_empty() {
            name.clone()
        } else {
            format!("{name}_{suffix}")
        };
        columns.insert(column, value);
    };
    match &plan.operation.kind {
        OperationKind::Transcription { .. } => {
            put("", string_of(output, "transcript", true)?);
            put("language", string_of(output, "language", false)?);
            put(
                "duration_seconds",
                number_of(output, "duration_seconds", false, 0.0, f64::MAX)?,
            );
            let segments = match output.get("segments") {
                Some(Value::Array(_)) => json!(canonical_json(&output["segments"])),
                Some(Value::Null) | None => Value::Null,
                _ => return Err(invalid()),
            };
            put("segments_json", segments);
        }
        OperationKind::Summary => put("", string_of(output, "summary", true)?),
        OperationKind::Sentiment => {
            let sentiment = string_of(output, "sentiment", true)?;
            if !matches!(
                sentiment.as_str(),
                Some("positive" | "neutral" | "negative" | "mixed")
            ) {
                return Err(invalid());
            }
            put("", sentiment);
            put("score", number_of(output, "score", true, -1.0, 1.0)?);
        }
        OperationKind::Classification(classification) => {
            classification_columns(plan, classification, output, &mut put)?;
        }
        // The executor fills an analysis's columns from its units: see `crate::analysis::columns`.
        OperationKind::Analysis(_) => return Err(invalid()),
        OperationKind::Structured {
            response_schema,
            version_field,
            ..
        } => {
            let required: Vec<&str> = response_schema["required"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            let properties = response_schema["properties"].as_object();
            for (property, schema) in properties.into_iter().flatten() {
                let value = structured_value(
                    output.get(property),
                    schema,
                    required.contains(&property.as_str()),
                )?;
                match property_type(schema) {
                    Some("array" | "object") => put(
                        &format!("{property}_json"),
                        match value {
                            Value::Null => Value::Null,
                            other => json!(canonical_json(&other)),
                        },
                    ),
                    _ => put(property, value),
                }
            }
            if let Some(field) = version_field {
                let version: String = plan.digest.chars().take(VERSION_DIGEST_CHARS).collect();
                put(field, json!(version));
            }
        }
    }
    Ok(columns)
}

fn structured_value(
    value: Option<&Value>,
    schema: &Value,
    required: bool,
) -> Result<Value, ItemError> {
    let nullable = schema["type"]
        .as_array()
        .is_some_and(|kinds| kinds.iter().any(|k| k == "null"));
    let value = match value {
        None | Some(Value::Null) if nullable || !required => return Ok(Value::Null),
        None | Some(Value::Null) => return Err(invalid()),
        Some(value) => value,
    };
    let fits = match property_type(schema) {
        Some("string") => value.is_string(),
        Some("boolean") => value.is_boolean(),
        Some("integer") => value.is_i64() || value.is_u64(),
        Some("number") => value.is_number(),
        Some("array") => value.is_array(),
        Some("object") => value.is_object(),
        _ => false,
    };
    if fits {
        Ok(value.clone())
    } else {
        Err(invalid())
    }
}

fn classification_columns(
    plan: &PlannedOperation,
    classification: &Classification,
    output: &Value,
    put: &mut impl FnMut(&str, Value),
) -> Result<(), ItemError> {
    let labels = plan
        .labels
        .as_ref()
        .ok_or(ItemError::permanent(CODE_TAXONOMY_UNAVAILABLE))?;
    let known = |id: &str| id == OTHER_LABEL || labels.iter().any(|l| l.id == id);
    let chosen: Vec<String> = if classification.multi_label {
        let items = output
            .get("labels")
            .and_then(Value::as_array)
            .filter(|items| !items.is_empty())
            .ok_or_else(invalid)?;
        items
            .iter()
            .map(|item| item.as_str().map(str::to_owned).ok_or_else(invalid))
            .collect::<Result<_, _>>()?
    } else {
        vec![
            output
                .get("label")
                .and_then(Value::as_str)
                .ok_or_else(invalid)?
                .to_owned(),
        ]
    };
    if !chosen.iter().all(|id| known(id)) {
        return Err(invalid());
    }
    put("", json!(chosen[0]));
    if classification.multi_label {
        put("labels_json", json!(canonical_json(&json!(chosen))));
    }
    put(
        "confidence",
        number_of(output, "confidence", false, 0.0, 1.0)?,
    );
    put("rationale", string_of(output, "rationale", false)?);
    put(
        "other_suggestion",
        if chosen.iter().any(|id| id == OTHER_LABEL) {
            string_of(output, "other_suggestion", false)?
        } else {
            Value::Null
        },
    );
    put(
        "taxonomy_version",
        plan.taxonomy_version
            .as_ref()
            .map_or(Value::Null, |v| json!(v)),
    );
    Ok(())
}
