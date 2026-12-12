//! An in-memory `Model` that answers from the request's own schema, records every call and takes a
//! script for the calls a test wants to fail. Also the helpers that turn the example connection into
//! a ready executor.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use runnel_enrich::{
    AudioInput, EnrichBlock, ExecItem, Model, ModelError, ModelErrorKind, ModelPart, ModelRequest,
    ModelResponse, PlannedOperation, Pricing, TokenCount, Usage, operation_digest, parse_enrich,
    parse_taxonomy,
};
use serde_json::{Map, Value, json};

use super::{connection, enrich_of, example_dir, yaml_file};

pub const PRICING: Pricing = Pricing {
    input_text: 0.30,
    input_audio: 1.0,
    output: 2.50,
};
pub const MODEL_VERSION: &str = "fake-model-1";
pub const AUDIO_TOKENS: u64 = 800;
pub const INPUT_TOKENS: u64 = 1000;
pub const OUTPUT_TOKENS: u64 = 100;

/// What a script returns for a call: `None` leaves the call to the default answer.
pub type Behavior =
    dyn Fn(&ModelRequest, usize) -> Option<Result<ModelResponse, ModelError>> + Send + Sync;

#[derive(Clone, Debug)]
pub struct Call {
    pub operation: String,
    pub request: ModelRequest,
}

#[derive(Default)]
pub struct FakeShared {
    pub calls: Mutex<Vec<Call>>,
    pub counts: Mutex<Vec<String>>,
    pub token_counts: AtomicUsize,
    pub in_flight: AtomicUsize,
    pub max_in_flight: AtomicUsize,
    pub behavior: Mutex<Option<Arc<Behavior>>>,
    /// Operations whose calls wait, for up to a second, until two calls are in flight at once.
    pub overlap: Mutex<Vec<String>>,
    pub count_total: Mutex<Option<u64>>,
}

#[derive(Clone, Default)]
pub struct Fake(pub Arc<FakeShared>);

impl Fake {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn scripted(
        behavior: impl Fn(&ModelRequest, usize) -> Option<Result<ModelResponse, ModelError>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        let fake = Self::new();
        *fake.0.behavior.lock().unwrap() = Some(Arc::new(behavior));
        fake
    }

    pub fn model(&self) -> Box<dyn Model> {
        Box::new(FakeModel(self.0.clone()))
    }

    pub fn calls(&self) -> Vec<Call> {
        self.0.calls.lock().unwrap().clone()
    }

    pub fn call_count(&self) -> usize {
        self.0.calls.lock().unwrap().len()
    }

    pub fn calls_of(&self, operation: &str) -> Vec<Call> {
        self.calls()
            .into_iter()
            .filter(|c| c.operation == operation)
            .collect()
    }
}

pub fn error(kind: ModelErrorKind) -> ModelError {
    ModelError::new(kind)
}

pub struct FakeModel(Arc<FakeShared>);

/// A value that fits `schema` (Vertex dialect), made from the operation's name.
pub fn fabricate(schema: &Value, name: &str, operation: &str, tag: &str) -> Value {
    match schema["type"].as_str() {
        Some("OBJECT") => {
            let mut out = Map::new();
            for (property, inner) in schema["properties"].as_object().into_iter().flatten() {
                out.insert(property.clone(), fabricate(inner, property, operation, tag));
            }
            Value::Object(out)
        }
        Some("ARRAY") => match schema["items"]["enum"].as_array() {
            Some(options) => json!([options[0]]),
            None => json!([]),
        },
        Some("STRING") => match schema["enum"].as_array() {
            Some(options) => options[0].clone(),
            None => json!(format!("{operation} {name} {tag}")),
        },
        Some("NUMBER") => json!(0.5),
        Some("INTEGER") => json!(3),
        Some("BOOLEAN") => json!(true),
        _ => Value::Null,
    }
}

/// What names the item a request is about: the audio's URI, or the text it reads. The answers carry
/// it, so that two items never share a cache entry by accident.
pub fn request_tag(request: &ModelRequest) -> String {
    match &request.parts[0] {
        ModelPart::Audio { uri, .. } => uri.clone(),
        ModelPart::Text(text) => text.clone(),
    }
}

pub fn usage_for(request: &ModelRequest) -> Usage {
    let audio = request
        .parts
        .iter()
        .any(|p| matches!(p, ModelPart::Audio { .. }));
    Usage {
        input_tokens: INPUT_TOKENS,
        input_audio_tokens: if audio { AUDIO_TOKENS } else { 0 },
        output_tokens: OUTPUT_TOKENS,
        thoughts_tokens: 0,
    }
}

pub fn response_for(request: &ModelRequest, output: Value) -> ModelResponse {
    let usage = usage_for(request);
    ModelResponse {
        output,
        model_version: MODEL_VERSION.to_owned(),
        usage,
        cost_usd: usage.cost_usd(&PRICING).unwrap(),
    }
}

impl Model for FakeModel {
    fn generate(&mut self, request: &ModelRequest) -> Result<ModelResponse, ModelError> {
        let index = {
            let mut calls = self.0.calls.lock().unwrap();
            calls.push(Call {
                operation: request.operation.clone(),
                request: request.clone(),
            });
            calls.len() - 1
        };
        let now = self.0.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.0.max_in_flight.fetch_max(now, Ordering::SeqCst);
        if self.0.overlap.lock().unwrap().contains(&request.operation) {
            let start = Instant::now();
            while self.0.in_flight.load(Ordering::SeqCst) < 2
                && start.elapsed() < Duration::from_secs(1)
            {
                std::thread::sleep(Duration::from_millis(2));
            }
            self.0
                .max_in_flight
                .fetch_max(self.0.in_flight.load(Ordering::SeqCst), Ordering::SeqCst);
        }
        let behavior = self.0.behavior.lock().unwrap().clone();
        let scripted = behavior.and_then(|b| b(request, index));
        self.0.in_flight.fetch_sub(1, Ordering::SeqCst);
        scripted.unwrap_or_else(|| {
            let output = fabricate(
                &request.response_schema,
                "",
                &request.operation,
                &request_tag(request),
            );
            Ok(response_for(request, output))
        })
    }

    fn count_tokens(&mut self, request: &ModelRequest) -> Result<TokenCount, ModelError> {
        self.0.token_counts.fetch_add(1, Ordering::SeqCst);
        let total = self.0.count_total.lock().unwrap().unwrap_or(INPUT_TOKENS);
        let audio = request
            .parts
            .iter()
            .any(|p| matches!(p, ModelPart::Audio { .. }));
        Ok(TokenCount {
            total_tokens: total,
            audio_tokens: if audio { AUDIO_TOKENS.min(total) } else { 0 },
        })
    }
}

/// Seconds of audio an item has: a minute, so that its estimate is clear of the text's.
pub const AUDIO_BYTES: u64 = 16_000 * 60;

pub fn item(index: usize) -> ExecItem {
    let mut columns = Map::new();
    columns.insert("survey_id".to_owned(), json!(format!("c{index}")));
    columns.insert("memo_id".to_owned(), json!(format!("r{index}")));
    columns.insert("visitor_name".to_owned(), json!(format!("Visitor {index}")));
    ExecItem {
        key: format!("c{index}/r{index}"),
        columns,
        audio: Some(AudioInput {
            uri: format!("gs://example-bucket/audio/{index}.wav"),
            mime_type: "audio/wav".to_owned(),
            sha256: format!("{index:064x}"),
            bytes: AUDIO_BYTES,
            duration_seconds: None,
        }),
    }
}

pub fn items(count: usize) -> Vec<ExecItem> {
    (0..count).map(item).collect()
}

/// The example block after `edit` changed its Connection document.
pub fn block_with(edit: impl FnOnce(&mut Value)) -> EnrichBlock {
    let mut connection = connection();
    edit(&mut connection);
    parse_enrich(enrich_of(&connection), &connection, None).expect("valid")
}

pub fn example_block() -> EnrichBlock {
    block_with(|_| {})
}

/// A plan for every operation of the first output, with the files the example names.
pub fn plans(block: &EnrichBlock) -> Vec<PlannedOperation> {
    let taxonomy = parse_taxonomy(&yaml_file("taxonomies/growth-topic.yaml")).unwrap();
    let summary_prompt =
        std::fs::read_to_string(example_dir().join("prompts/memo_summary.j2")).unwrap();
    let mut out = Vec::new();
    for operation in &block.outputs[0].operations {
        let prompt_text = match (&operation.kind, operation.name.as_str()) {
            (_, "summary") => Some(summary_prompt.clone()),
            (runnel_enrich::OperationKind::Structured { .. }, _) => {
                Some("Analyse the call.\n\nBe precise.".to_owned())
            }
            _ => None,
        };
        let (labels, identity) = match &operation.kind {
            runnel_enrich::OperationKind::Classification(c) => match &c.taxonomy {
                runnel_enrich::TaxonomyRef::Manual {
                    name,
                    version,
                    labels,
                } => (Some(labels.clone()), Some(format!("{name}@{version}"))),
                runnel_enrich::TaxonomyRef::File { .. } => (
                    Some(taxonomy.labels.clone()),
                    Some(taxonomy.identity().to_string()),
                ),
            },
            _ => (None, None),
        };
        let taxonomy_identity =
            matches!(&operation.kind, runnel_enrich::OperationKind::Classification(c)
            if matches!(c.taxonomy, runnel_enrich::TaxonomyRef::File { .. }))
            .then(|| taxonomy.identity());
        out.push(PlannedOperation {
            digest: operation_digest(
                &block.model,
                operation,
                prompt_text.as_deref(),
                taxonomy_identity.as_ref(),
            ),
            operation: operation.clone(),
            prompt_text,
            labels,
            taxonomy_version: identity,
        });
    }
    out
}

/// The block with only the operations whose names are in `keep` (each must read an operation that
/// is kept, or the audio).
pub fn only_operations(keep: &[&str]) -> EnrichBlock {
    block_with(|c| {
        let ops = c
            .pointer_mut("/enrich/outputs/memo_enrichment/operations")
            .unwrap()
            .as_object_mut()
            .unwrap();
        ops.retain(|name, _| keep.contains(&name.as_str()));
    })
}

pub fn errors_of(row: &runnel_enrich::EnrichedRow) -> Vec<(String, String, bool)> {
    let text = row.columns["_runnel_enrich_errors_json"].as_str().unwrap();
    let list: Vec<Value> = serde_json::from_str(text).unwrap();
    list.iter()
        .map(|e| {
            (
                e["operation"].as_str().unwrap().to_owned(),
                e["code"].as_str().unwrap().to_owned(),
                e["retryable"].as_bool().unwrap(),
            )
        })
        .collect()
}

pub fn column_map(row: &runnel_enrich::EnrichedRow) -> BTreeMap<String, Value> {
    row.columns.clone()
}
