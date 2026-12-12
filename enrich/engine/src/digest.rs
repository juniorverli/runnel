//! Digests. An operation's digest names what makes its result: change any of it and the cached
//! results stop matching, on purpose. The digests are over canonical JSON, so the order of the
//! keys in the YAML never changes one.

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::block::{
    Classification, EnrichBlock, ModelConfig, Operation, OperationKind, OutputSpec, Source,
    TaxonomyRef,
};
use crate::taxonomy::{Label, TaxonomyIdentity};

/// The temperature of every call. Fixed, so a result is as repeatable as the model allows.
pub const GENERATION_TEMPERATURE: f64 = 0.0;
/// The seed of every call.
pub const GENERATION_SEED: u32 = 20_261_120;

/// The version of the digest document. A change to what the digest covers raises it.
const DIGEST_VERSION: u32 = 2;
/// The version of the built-in prompts and response schemas. S3 and S4 raise it when either changes.
const BUILTIN_VERSION: u32 = 1;

/// `value` as compact JSON with the keys of every object in sorted order.
pub fn canonical_json(value: &Value) -> String {
    // Written by hand: a `Map` may keep insertion order when another crate turns that feature on,
    // so the keys are written in order here, not left to the map.
    fn write(value: &Value, out: &mut String) {
        match value {
            Value::Object(map) => {
                out.push('{');
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                for (index, key) in keys.into_iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    out.push_str(&Value::String(key.clone()).to_string());
                    out.push(':');
                    write(&map[key], out);
                }
                out.push('}');
            }
            Value::Array(items) => {
                out.push('[');
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    write(item, out);
                }
                out.push(']');
            }
            other => out.push_str(&other.to_string()),
        }
    }
    let mut out = String::new();
    write(value, &mut out);
    out
}

fn text_digest(text: &str) -> String {
    hex::encode(Sha256::digest(text.as_bytes()))
}

/// The digest of a label set: the labels sorted by identifier, each with its description and
/// examples. The order the labels are listed in does not change it.
pub fn label_set_digest(labels: &[Label]) -> String {
    let mut sorted: Vec<&Label> = labels.iter().collect();
    sorted.sort_by(|a, b| a.id.cmp(&b.id));
    let value = Value::Array(
        sorted
            .into_iter()
            .map(|label| {
                json!({
                    "id": label.id,
                    "description": label.description,
                    "examples": label.examples,
                })
            })
            .collect(),
    );
    text_digest(&canonical_json(&value))
}

/// The identity of a manual classification's taxonomy, from the labels the connection lists.
pub fn manual_identity(classification: &Classification) -> Option<TaxonomyIdentity> {
    match &classification.taxonomy {
        TaxonomyRef::Manual {
            name,
            version,
            labels,
        } => Some(TaxonomyIdentity {
            name: name.clone(),
            version: *version,
            labels_digest: label_set_digest(labels),
        }),
        TaxonomyRef::File { .. } => None,
    }
}

/// The digest of one operation: its kind and settings, the model, the prompt, the response schema,
/// the generation settings and the taxonomy. Prices, rates and budgets are not part of it: they do
/// not change what a model returns.
///
/// `prompt_text` is the text of the operation's `prompt:` file, when it has one. `taxonomy` is the
/// identity of a smart-mode classification's taxonomy file. A manual classification supplies its own.
pub fn operation_digest(
    model: &ModelConfig,
    operation: &Operation,
    prompt_text: Option<&str>,
    taxonomy: Option<&TaxonomyIdentity>,
) -> String {
    // An analysis digests its units, each with its own texts and schema: see [`crate::analysis`].
    if matches!(operation.kind, OperationKind::Analysis(_)) {
        return crate::analysis::operation_digest(model, operation);
    }
    let kind = operation.kind.name();
    let input = match &operation.from {
        Source::Audio => "audio",
        Source::Operation(_) | Source::Input(_) => "text",
    };
    let prompt = match prompt_text {
        Some(text) => json!({"template": text}),
        None => json!({"builtin": format!("{kind}@{BUILTIN_VERSION}")}),
    };
    let mut settings = Map::new();
    match &operation.kind {
        OperationKind::Transcription {
            diarization,
            language_hint,
        } => {
            settings.insert("diarization".to_owned(), json!(diarization));
            settings.insert("language_hint".to_owned(), json!(language_hint));
        }
        OperationKind::Summary | OperationKind::Sentiment | OperationKind::Analysis(_) => {}
        OperationKind::Structured {
            response_schema,
            version_field,
            ..
        } => {
            settings.insert("response_schema".to_owned(), response_schema.clone());
            settings.insert("version_field".to_owned(), json!(version_field));
        }
        OperationKind::Classification(classification) => {
            settings.insert("multi_label".to_owned(), json!(classification.multi_label));
            let identity = taxonomy
                .cloned()
                .or_else(|| manual_identity(classification));
            settings.insert(
                "taxonomy".to_owned(),
                match identity {
                    Some(identity) => json!({
                        "name": identity.name,
                        "version": identity.version,
                        "labels": identity.labels_digest,
                    }),
                    None => Value::Null,
                },
            );
        }
    }
    // The metadata template is in the digest only when there is one, so the digest of an operation
    // without it is the one it always had.
    if let Some(metadata) = &operation.metadata {
        settings.insert("metadata".to_owned(), json!(metadata));
    }
    let document = json!({
        "digest_version": DIGEST_VERSION,
        "kind": kind,
        "input": input,
        "model": {
            "provider": "vertex",
            "name": operation.model_name(model),
            "thinking_budget": model.thinking_budget,
        },
        "prompt": prompt,
        "response_schema": format!("{kind}@{BUILTIN_VERSION}"),
        "generation": {
            "temperature": GENERATION_TEMPERATURE,
            "seed": GENERATION_SEED,
        },
        "settings": Value::Object(settings),
    });
    text_digest(&canonical_json(&document))
}

/// The digest of an output table: its operation digests in name order. `prompt_text` and `taxonomy`
/// return what [`operation_digest`] takes for the operation of that name.
pub fn output_digest(
    block: &EnrichBlock,
    output: &OutputSpec,
    prompt_text: &dyn Fn(&str) -> Option<String>,
    taxonomy: &dyn Fn(&str) -> Option<TaxonomyIdentity>,
) -> String {
    let digests: Vec<Value> = output
        .operations
        .iter()
        .map(|operation| {
            json!([
                operation.name,
                operation_digest(
                    &block.model,
                    operation,
                    prompt_text(&operation.name).as_deref(),
                    taxonomy(&operation.name).as_ref(),
                )
            ])
        })
        .collect();
    text_digest(&canonical_json(&Value::Array(digests)))
}
