//! The Runnel Enrich stage `connection add --with enrich` writes: one classification operation over a text
//! column or a landed file of one stream, one output table, the model, and the token limit. The
//! output schema is the one `runnel-enrich validate --print-schema` prints for the stage, so the schema
//! `connection add` writes is the one the engine computes.
use super::{Built, Problem, StreamInfo};
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};

/// The flags of the Runnel Enrich stage.
#[derive(Default)]
pub(super) struct Flags {
    pub(super) stage: Option<String>,
    pub(super) stream: Option<String>,
    pub(super) input: Option<String>,
    pub(super) taxonomy: Option<String>,
    pub(super) operation: Option<String>,
    pub(super) table: Option<String>,
    pub(super) key: Option<String>,
    pub(super) model: Option<String>,
    pub(super) max_tokens: Option<u64>,
    pub(super) period: Option<String>,
    pub(super) max_input_tokens_per_item: Option<u64>,
    pub(super) max_output_tokens_per_item: Option<u64>,
    pub(super) pricing: Option<String>,
}

/// Whether a column's schema allows a string.
fn is_text(schema: &Value) -> bool {
    match &schema["type"] {
        Value::String(kind) => kind == "string",
        Value::Array(kinds) => kinds.iter().any(|kind| kind == "string"),
        _ => false,
    }
}

/// The taxonomy file a person supplies: it exists, is a taxonomy and is approved.
fn check_taxonomy(directory: &Path, file: &str) -> Result<(), Problem> {
    let path = directory.join(file);
    let bytes = std::fs::read(&path).map_err(|error| {
        Problem::coded(
            "ENR-TAXONOMY-DRAFT",
            format!("--enrich-taxonomy {file:?} cannot be read: {error}"),
        )
    })?;
    let value: Value = serde_saphyr::from_slice(&bytes).map_err(|_| {
        Problem::coded(
            "ENR-TAXONOMY-DRAFT",
            format!("--enrich-taxonomy {file:?} is not a taxonomy document"),
        )
    })?;
    if value["kind"] != "taxonomy" || value["status"] != "approved" {
        return Err(Problem::coded(
            "ENR-TAXONOMY-DRAFT",
            format!(
                "--enrich-taxonomy {file:?} is not an approved taxonomy (kind: taxonomy, status: approved)"
            ),
        ));
    }
    Ok(())
}

fn number(flag: &str, text: &str) -> Result<f64, Problem> {
    text.parse::<f64>()
        .ok()
        .filter(|value| value.is_finite() && *value >= 0.0)
        .ok_or_else(|| Problem::refused(format!("{flag} takes numbers, not {text:?}")))
}

pub(super) fn build(
    connection_id: &str,
    directory: &Path,
    streams: &[StreamInfo],
    selected: &[String],
    flags: &Flags,
    schema: Option<&Value>,
) -> Result<Built, Problem> {
    let id = flags
        .stage
        .clone()
        .unwrap_or_else(|| format!("{connection_id}-enrich"));
    let stream_name = match (&flags.stream, selected) {
        (Some(stream), _) if selected.contains(stream) => stream.clone(),
        (Some(stream), _) if stream.contains(':') => {
            return Err(Problem::coded(
                "RNL-STAGE-INPUT-ELSEWHERE",
                format!(
                    "--enrich-stream {stream:?}: this command checks the column and the key against this Connection's own streams; for a stream of another Connection, write the stage's input by hand"
                ),
            ));
        }
        (Some(stream), _) => {
            return Err(Problem::coded(
                "RNL-STAGE-INPUT-INVALID",
                format!("--enrich-stream {stream:?} is not a stream this Connection selects"),
            ));
        }
        (None, [only]) => only.clone(),
        (None, _) => {
            return Err(Problem::refused(
                "the Connection selects several streams: name the one the stage reads with --enrich-stream",
            ));
        }
    };
    let stream = streams
        .iter()
        .find(|stream| stream.name == stream_name)
        .ok_or_else(|| Problem::refused(format!("the source offers no stream {stream_name:?}")))?;
    let operation_name = flags
        .operation
        .clone()
        .unwrap_or_else(|| "classification".to_owned());
    let table = flags
        .table
        .clone()
        .unwrap_or_else(|| format!("{stream_name}_enriched"));
    let mut classification = Map::new();
    let mut audio: Option<Value> = None;
    let input = flags.input.as_deref().ok_or_else(|| {
        Problem::refused("--enrich-input is required: text:COLUMN, file or files:CONTENT_TYPE_PREFIX; what the model reads is your choice")
    })?;
    classification.insert("kind".to_owned(), json!("classification"));
    match input {
        "file" => {
            classification.insert("from".to_owned(), json!("audio"));
        }
        text if text.starts_with("files:") => {
            let prefix = &text["files:".len()..];
            if prefix.is_empty() {
                return Err(Problem::refused(
                    "--enrich-input files: needs a content type prefix, such as files:audio/",
                ));
            }
            audio = Some(json!({"list": "_runnel_files", "pick": {"content_type_prefix": prefix}}));
            classification.insert("from".to_owned(), json!("audio"));
        }
        text if text.starts_with("text:") => {
            let column = &text["text:".len()..];
            let declared = stream
                .schema
                .as_ref()
                .and_then(|schema| schema["properties"].get(column));
            if !declared.is_some_and(is_text) {
                return Err(Problem::refused(format!(
                    "--enrich-input {text:?}: the schema of stream {stream_name:?} does not declare {column:?} as a string"
                )));
            }
            classification.insert("from".to_owned(), json!(format!("input.{column}")));
        }
        other => {
            return Err(Problem::refused(format!(
                "--enrich-input {other:?} is not text:COLUMN, file or files:CONTENT_TYPE_PREFIX"
            )));
        }
    }
    let mut files: Vec<(PathBuf, String)> = Vec::new();
    match &flags.taxonomy {
        Some(file) => {
            check_taxonomy(directory, file)?;
            classification.insert("taxonomy".to_owned(), json!({"file": file}));
        }
        None => {
            classification.insert(
                "taxonomy".to_owned(),
                json!({"file": format!("taxonomies/{id}-{operation_name}.yaml")}),
            );
            classification.insert(
                "propose".to_owned(),
                json!({"sample_size": 300, "max_labels": 20, "seed": 0}),
            );
        }
    }
    let key = match &flags.key {
        Some(key) => json!(key.split(',').collect::<Vec<_>>()),
        None => {
            let columns: Vec<String> = stream
                .primary_key
                .iter()
                .filter_map(|path| match path.as_slice() {
                    [column] => Some(column.clone()),
                    _ => None,
                })
                .collect();
            if columns.is_empty() || columns.len() != stream.primary_key.len() {
                return Err(Problem::refused(format!(
                    "stream {stream_name:?} has no primary key: name the key with --enrich-key COLUMN"
                )));
            }
            json!(columns)
        }
    };
    let model = flags.model.as_deref().ok_or_else(|| {
        Problem::refused(
            "--enrich-model PROJECT/LOCATION/NAME is required: no default model is safe",
        )
    })?;
    let parts: Vec<&str> = model.split('/').collect();
    let [project, location, name] = parts.as_slice() else {
        return Err(Problem::refused(format!(
            "--enrich-model takes PROJECT/LOCATION/NAME, not {model:?}"
        )));
    };
    let mut model =
        json!({"provider": "vertex", "project": project, "location": location, "name": name});
    if let Some(pricing) = &flags.pricing {
        let parts: Vec<&str> = pricing.split(',').collect();
        let [input_text, input_audio, output] = parts.as_slice() else {
            return Err(Problem::refused(
                "--enrich-pricing takes INPUT_TEXT,INPUT_AUDIO,OUTPUT, USD per million tokens",
            ));
        };
        model["pricing"] = json!({
            "input_text": number("--enrich-pricing", input_text)?,
            "input_audio": number("--enrich-pricing", input_audio)?,
            "output": number("--enrich-pricing", output)?,
        });
    }
    let Some(max_tokens) = flags.max_tokens else {
        return Err(Problem::coded(
            "ENR-TOKEN-LIMIT-REQUIRED",
            "--enrich-max-tokens is required: the most tokens (input plus output) this stage may use".to_owned(),
        ));
    };
    let mut budget = json!({"max_tokens": max_tokens});
    if let Some(period) = &flags.period {
        budget["period"] = json!(period);
    }
    if let Some(limit) = flags.max_input_tokens_per_item {
        budget["max_input_tokens_per_item"] = json!(limit);
    }
    if let Some(limit) = flags.max_output_tokens_per_item {
        budget["max_output_tokens_per_item"] = json!(limit);
    }
    let output = json!({
        "primary_key": key,
        "operations": {operation_name: Value::Object(classification)},
        "schema": schema.cloned().unwrap_or_else(|| json!({"type": "object"})),
    });
    let mut fields = vec![
        ("budget".to_owned(), budget.to_string()),
        (
            "input".to_owned(),
            json!({"stream": stream_name}).to_string(),
        ),
        ("model".to_owned(), model.to_string()),
        (
            "outputs".to_owned(),
            json!({table.clone(): output}).to_string(),
        ),
    ];
    if let Some(audio) = audio {
        fields.insert(0, ("audio".to_owned(), audio.to_string()));
    }
    files.clear();
    Ok(Built {
        id,
        fields,
        files,
        table: Some(table),
    })
}
