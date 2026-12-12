//! Proposing a taxonomy from a sample of texts.
//!
//! `runnel-enrich taxonomy propose` reads the texts a classification would read, takes a deterministic
//! sample, and asks the model for the labels that would cover it. The sample is split into chunks
//! that each fit the model's input limit (measured with `countTokens`), every chunk is mapped to
//! candidate labels by one call, and one reduce call merges the candidates of all chunks into the
//! final label set. The result is a draft [`Taxonomy`] with its provenance. This module reads no file
//! and opens no connection: the model is the [`Model`] port, and the caller keeps the draft.

use std::collections::BTreeSet;
use std::time::Duration;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::diagnostics::Diagnostic;
use crate::digest::{GENERATION_SEED, canonical_json};
use crate::model::{Model, ModelError, ModelPart, ModelRequest, ModelResponse};
use crate::prompt::to_provider_schema;
use crate::taxonomy::{Label, Proposed, Taxonomy, TaxonomyStatus, parse_yaml};

/// The most input tokens one proposal call may send, unless the caller sets another limit.
pub const DEFAULT_CHUNK_TOKENS: u64 = 30_000;
/// The least a caller may set: below it a chunk could not hold the instruction and one text.
pub const MIN_CHUNK_TOKENS: u64 = 500;
/// The most characters of one text that reach the model.
pub const MAX_TEXT_CHARS: usize = 8000;
/// The most output tokens of one proposal call.
const MAX_OUTPUT_TOKENS: u32 = 8192;
/// The `operation` billing label of a proposal call.
const OPERATION_LABEL: &str = "taxonomy_propose";
const CHARS_PER_TOKEN: usize = 4;
/// Tokens an item takes besides its text (its number and the blank line after it), as estimated.
const ITEM_OVERHEAD_TOKENS: u64 = 8;
/// The share of the limit an estimated chunk may take: `countTokens` then confirms or splits it.
const PACK_SHARE_PERCENT: u64 = 75;
/// A call that fails on a retryable error is made again this many times in all.
const ATTEMPTS: u32 = 3;
const RETRY_BASE: Duration = Duration::from_millis(500);
const RETRY_CAP: Duration = Duration::from_secs(30);
const MAX_LABEL_ID_BYTES: usize = 64;
const MAX_DESCRIPTION_BYTES: usize = 500;
const MAX_EXAMPLE_BYTES: usize = 300;
const MAX_EXAMPLES: usize = 10;

const MAP_INSTRUCTION: &str = "You design the label set of a classification. Read the numbered texts. Propose labels that together cover what they are about. Give each label an id (lower-case letters, digits and underscores, starting with a letter, never `other`), a one-sentence description of what belongs under it, and up to three short example texts taken from the input. Prefer few, distinct labels over many overlapping ones. Use only what the texts say.";
const REDUCE_INSTRUCTION: &str = "You merge candidate label lists into one label set. Each list comes from a different part of one sample. Merge labels that mean the same, keep the clearest id, description and examples, and drop labels that are too narrow to matter. Return one set of distinct labels. Never use the id `other`.";

/// One text that may be sampled, named by the key of the row it came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub key: String,
    pub text: String,
}

/// The texts a proposal reads, in key order, and the digest that names them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sample {
    pub items: Vec<Candidate>,
    /// `sha256:<hex>` over the keys and the SHA-256 of each text.
    pub digest: String,
}

fn rank(seed: u64, key: &str) -> [u8; 32] {
    let mut bytes = seed.to_be_bytes().to_vec();
    bytes.extend_from_slice(key.as_bytes());
    Sha256::digest(&bytes).into()
}

/// A sample of at most `size` of `candidates`: the ones whose key ranks lowest under the SHA-256 of
/// the seed and the key. The result depends on the seed and on the set of candidates, not on their
/// order, so the same cache gives the same sample. A candidate with no text is left out, and so is a
/// second candidate with a key already seen.
pub fn sample(candidates: Vec<Candidate>, seed: u64, size: usize) -> Sample {
    let mut seen = BTreeSet::new();
    let mut ranked: Vec<([u8; 32], Candidate)> = candidates
        .into_iter()
        .filter(|c| !c.text.trim().is_empty())
        .filter(|c| seen.insert(c.key.clone()))
        .map(|c| (rank(seed, &c.key), c))
        .collect();
    ranked.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.key.cmp(&b.1.key)));
    ranked.truncate(size);
    let mut items: Vec<Candidate> = ranked.into_iter().map(|(_, c)| c).collect();
    items.sort_by(|a, b| a.key.cmp(&b.key));
    let named: Vec<Value> = items
        .iter()
        .map(|c| json!([c.key, hex::encode(Sha256::digest(c.text.as_bytes()))]))
        .collect();
    let digest = hex::encode(Sha256::digest(
        canonical_json(&Value::Array(named)).as_bytes(),
    ));
    Sample {
        items,
        digest: format!("sha256:{digest}"),
    }
}

/// Where the draft of `name` at `version` lives in the store of `connection`, relative to the
/// store's root, beside the version locks.
pub fn draft_path(connection: &str, name: &str, version: u32) -> String {
    format!(
        "{}v{version}.draft.yaml",
        crate::paths::taxonomy_dir(connection, name)
    )
}

/// Why a taxonomy is proposed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// There is no taxonomy yet.
    Initial,
    /// The `other` rate of the current one passed its threshold.
    Drift,
}

impl Reason {
    fn as_str(self) -> &'static str {
        match self {
            Self::Initial => "initial",
            Self::Drift => "drift",
        }
    }
}

/// What a proposal needs besides the sample and the model.
#[derive(Clone, Debug)]
pub struct ProposeRequest<'a> {
    pub name: &'a str,
    pub version: u32,
    pub parent_version: Option<u32>,
    pub reason: Reason,
    /// The most labels the draft may hold.
    pub max_labels: u32,
    /// The most input tokens of one call, at least [`MIN_CHUNK_TOKENS`].
    pub chunk_tokens: u64,
    /// The connection, sent as a billing label.
    pub connection: &'a str,
    pub model: &'a str,
    pub thinking_budget: u32,
    /// The RFC 3339 time recorded as the time of the proposal.
    pub at: &'a str,
}

/// A proposal: the draft and what it took.
#[derive(Clone, Debug, PartialEq)]
pub struct Draft {
    pub taxonomy: Taxonomy,
    /// The chunks the sample was split into.
    pub chunks: usize,
    /// `generateContent` calls: one per chunk, and one more to merge when there are several.
    pub calls: u64,
    /// `countTokens` calls.
    pub count_calls: u64,
    pub cost_usd: f64,
}

fn failed(detail: impl Into<String>) -> Diagnostic {
    Diagnostic::new(
        "ENR-TAXONOMY-PROPOSE-FAILED",
        "taxonomy",
        "",
        "The model could not propose a taxonomy.",
    )
    .with_detail(detail)
}

fn model_failed(step: &str, error: &ModelError) -> Diagnostic {
    failed(format!("{step}: {}", error.code()))
}

fn label_schema(max_labels: u32) -> Value {
    to_provider_schema(&json!({
        "type": "object",
        "properties": {
            "labels": {
                "type": "array",
                "maxItems": max_labels,
                "items": {
                    "type": "object",
                    "properties": {
                        "id": {"type": "string"},
                        "description": {"type": "string"},
                        "examples": {"type": "array", "items": {"type": "string"}},
                    },
                    "required": ["id", "description", "examples"],
                    "propertyOrdering": ["id", "description", "examples"],
                },
            },
        },
        "required": ["labels"],
        "propertyOrdering": ["labels"],
    }))
}

/// `text` cut to at most `max_chars` characters.
fn clip(text: &str, max_chars: usize) -> String {
    text.chars().take(max_chars).collect()
}

/// `text` cut at a character boundary to at most `max_bytes` bytes.
pub(crate) fn clip_bytes(text: &str, max_bytes: usize) -> String {
    let mut out = String::new();
    for c in text.chars() {
        if out.len() + c.len_utf8() > max_bytes {
            break;
        }
        out.push(c);
    }
    out
}

fn estimated_tokens(text: &str) -> u64 {
    (text.chars().count().div_ceil(CHARS_PER_TOKEN)) as u64 + ITEM_OVERHEAD_TOKENS
}

/// One label as a model returned it, before it is made a valid label.
struct Raw {
    id: String,
    description: String,
    examples: Vec<String>,
}

fn raw_labels(output: &Value) -> Option<Vec<Raw>> {
    let items = output.get("labels")?.as_array()?;
    Some(
        items
            .iter()
            .filter_map(|item| {
                Some(Raw {
                    id: item.get("id")?.as_str()?.to_owned(),
                    description: item
                        .get("description")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                    examples: item
                        .get("examples")
                        .and_then(Value::as_array)
                        .map(|a| {
                            a.iter()
                                .filter_map(Value::as_str)
                                .map(str::to_owned)
                                .collect()
                        })
                        .unwrap_or_default(),
                })
            })
            .collect(),
    )
}

/// A label identifier from free text: lower case, runs of other characters as one underscore, a
/// letter first. Empty when nothing is left.
pub(crate) fn identifier(text: &str) -> String {
    let mut id = String::new();
    for c in text.trim().chars() {
        if c.is_ascii_alphanumeric() {
            id.push(c.to_ascii_lowercase());
        } else if !id.ends_with('_') && !id.is_empty() {
            id.push('_');
        }
    }
    let id = id.trim_end_matches('_').to_owned();
    if id.is_empty() {
        return id;
    }
    let id = if id.starts_with(|c: char| c.is_ascii_digit()) {
        format!("l_{id}")
    } else {
        id
    };
    id.chars().take(MAX_LABEL_ID_BYTES).collect()
}

/// The labels of the model's answer, made valid: identifiers normalized and unique, `other`
/// dropped, texts cut to their limits, at most `max` of them.
fn clean(raw: Vec<Raw>, max: usize) -> Vec<Label> {
    let mut labels: Vec<Label> = Vec::new();
    for item in raw {
        let base = identifier(&item.id);
        if base.is_empty() || base == "other" {
            continue;
        }
        let mut id = base.clone();
        let mut copy = 2;
        while labels.iter().any(|l| l.id == id) {
            let suffix = format!("_{copy}");
            id = format!(
                "{}{suffix}",
                clip_bytes(&base, MAX_LABEL_ID_BYTES - suffix.len())
            );
            copy += 1;
        }
        let description = clip_bytes(item.description.trim(), MAX_DESCRIPTION_BYTES);
        let description = if description.is_empty() {
            id.replace('_', " ")
        } else {
            description
        };
        let examples = item
            .examples
            .iter()
            .map(|e| clip_bytes(e.trim(), MAX_EXAMPLE_BYTES))
            .filter(|e| !e.is_empty())
            .take(MAX_EXAMPLES)
            .collect();
        labels.push(Label {
            id,
            description,
            examples,
        });
        if labels.len() == max {
            break;
        }
    }
    labels
}

struct Proposer<'a> {
    model: &'a mut dyn Model,
    request: &'a ProposeRequest<'a>,
    calls: u64,
    count_calls: u64,
    cost_usd: f64,
    model_version: String,
}

impl Proposer<'_> {
    fn model_request(&self, instruction: &str, text: String) -> ModelRequest {
        ModelRequest {
            model: self.request.model.to_owned(),
            parts: vec![ModelPart::Text(text)],
            system_instruction: format!(
                "{instruction} Return at most {} labels.",
                self.request.max_labels
            ),
            response_schema: label_schema(self.request.max_labels),
            seed: GENERATION_SEED,
            max_output_tokens: MAX_OUTPUT_TOKENS,
            thinking_budget: self.request.thinking_budget,
            connection: self.request.connection.to_owned(),
            operation: OPERATION_LABEL.to_owned(),
        }
    }

    fn map_request(&self, texts: &[String]) -> ModelRequest {
        let numbered: Vec<String> = texts
            .iter()
            .enumerate()
            .map(|(index, text)| format!("Text {}:\n{text}", index + 1))
            .collect();
        self.model_request(MAP_INSTRUCTION, numbered.join("\n\n"))
    }

    fn reduce_request(&self, lists: &[Vec<Label>]) -> ModelRequest {
        let numbered: Vec<String> = lists
            .iter()
            .enumerate()
            .map(|(index, labels)| {
                let items: Vec<Value> = labels
                    .iter()
                    .map(|l| json!({"id": l.id, "description": l.description, "examples": l.examples}))
                    .collect();
                format!("List {}:\n{}", index + 1, Value::Array(items))
            })
            .collect();
        self.model_request(REDUCE_INSTRUCTION, numbered.join("\n\n"))
    }

    fn count(&mut self, request: &ModelRequest, step: &str) -> Result<u64, Diagnostic> {
        self.count_calls += 1;
        self.model
            .count_tokens(request)
            .map(|count| count.total_tokens)
            .map_err(|error| model_failed(step, &error))
    }

    /// Splits `texts` into chunks that each fit the limit. Texts are packed by an estimate and each
    /// chunk is then measured with `countTokens`: a chunk over the limit is split in two, and a
    /// single text over it is cut.
    fn chunks(&mut self, texts: Vec<String>) -> Result<Vec<Vec<String>>, Diagnostic> {
        let target = self.request.chunk_tokens * PACK_SHARE_PERCENT / 100;
        let mut packed: Vec<Vec<String>> = Vec::new();
        let mut used = 0;
        for text in texts {
            let cost = estimated_tokens(&text);
            match packed.last_mut() {
                Some(chunk) if used + cost <= target => {
                    chunk.push(text);
                    used += cost;
                }
                _ => {
                    packed.push(vec![text]);
                    used = cost;
                }
            }
        }
        let mut fitted = Vec::with_capacity(packed.len());
        for chunk in packed {
            self.fit(chunk, &mut fitted)?;
        }
        Ok(fitted)
    }

    fn fit(
        &mut self,
        mut chunk: Vec<String>,
        out: &mut Vec<Vec<String>>,
    ) -> Result<(), Diagnostic> {
        let limit = self.request.chunk_tokens;
        let tokens = self.count(&self.map_request(&chunk), "countTokens of a chunk")?;
        if tokens <= limit {
            out.push(chunk);
            return Ok(());
        }
        if chunk.len() > 1 {
            let tail = chunk.split_off(chunk.len() / 2);
            self.fit(chunk, out)?;
            return self.fit(tail, out);
        }
        // One text alone is over the limit: keep the share of it that fits, with room to spare.
        let keep = chunk[0].chars().count() * usize::try_from(limit / 2).unwrap_or(0)
            / usize::try_from(tokens).unwrap_or(usize::MAX).max(1);
        chunk[0] = clip(&chunk[0], keep.max(1));
        let tokens = self.count(&self.map_request(&chunk), "countTokens of a cut text")?;
        if tokens > limit {
            return Err(failed("a text does not fit the chunk limit"));
        }
        out.push(chunk);
        Ok(())
    }

    fn generate(&mut self, request: &ModelRequest, step: &str) -> Result<Vec<Raw>, Diagnostic> {
        let mut attempt = 1;
        let response: ModelResponse = loop {
            self.calls += 1;
            match self.model.generate(request) {
                Ok(response) => break response,
                Err(error) if error.retryable() && attempt < ATTEMPTS => {
                    let wait = error
                        .retry_after
                        .unwrap_or(RETRY_BASE * attempt)
                        .min(RETRY_CAP);
                    std::thread::sleep(wait);
                    attempt += 1;
                }
                Err(error) => return Err(model_failed(step, &error)),
            }
        };
        self.cost_usd += response.cost_usd;
        self.model_version = response.model_version.clone();
        raw_labels(&response.output)
            .ok_or_else(|| failed(format!("{step}: the answer has no labels")))
    }
}

/// Proposes the draft of `request.name` at `request.version` from `sample`: maps each chunk to
/// candidate labels, merges them with one reduce call when there is more than one chunk, and checks
/// that the draft is a taxonomy [`parse_yaml`] accepts. Nothing is written.
pub fn propose(
    model: &mut dyn Model,
    sample: &Sample,
    request: &ProposeRequest<'_>,
) -> Result<Draft, Diagnostic> {
    if sample.items.is_empty() {
        return Err(Diagnostic::new(
            "ENR-TAXONOMY-SAMPLE-EMPTY",
            "taxonomy",
            "",
            "There is no text to sample: run the connection first so the results are cached, or read an input column.",
        ));
    }
    let max = request.max_labels.max(1) as usize;
    let mut proposer = Proposer {
        model,
        request,
        calls: 0,
        count_calls: 0,
        cost_usd: 0.0,
        model_version: String::new(),
    };
    let texts: Vec<String> = sample
        .items
        .iter()
        .map(|c| clip(c.text.trim(), MAX_TEXT_CHARS))
        .collect();
    let chunks = proposer.chunks(texts)?;
    let mut candidates: Vec<Vec<Label>> = Vec::with_capacity(chunks.len());
    for (index, chunk) in chunks.iter().enumerate() {
        let raw = proposer.generate(
            &proposer.map_request(chunk),
            &format!("chunk {} of {}", index + 1, chunks.len()),
        )?;
        candidates.push(clean(raw, max));
    }
    let labels = if candidates.len() == 1 {
        candidates.remove(0)
    } else {
        let merge = proposer.reduce_request(&candidates);
        if proposer.count(&merge, "countTokens of the merge")? > request.chunk_tokens {
            return Err(failed(
                "the candidates of the chunks do not fit one merge call: lower the sample size or max_labels",
            ));
        }
        clean(proposer.generate(&merge, "merge")?, max)
    };
    if labels.is_empty() {
        return Err(failed("the answer holds no usable label"));
    }
    let taxonomy = Taxonomy {
        name: request.name.to_owned(),
        version: request.version,
        status: TaxonomyStatus::Draft,
        parent_version: request.parent_version,
        proposed: Some(Proposed {
            reason: request.reason.as_str().to_owned(),
            other_rate: None,
            model: Some(proposer.model_version.clone()).filter(|m| !m.is_empty()),
            sample_digest: Some(sample.digest.clone()),
            cost_usd: Some(proposer.cost_usd).filter(|c| c.is_finite() && *c >= 0.0),
            at: Some(request.at.to_owned()),
        }),
        approved: None,
        labels,
    };
    parse_yaml(&taxonomy.to_yaml()).map_err(|found| {
        failed(
            found
                .first()
                .map_or_else(|| "the draft is not valid".to_owned(), ToString::to_string),
        )
    })?;
    Ok(Draft {
        taxonomy,
        chunks: chunks.len(),
        calls: proposer.calls,
        count_calls: proposer.count_calls,
        cost_usd: proposer.cost_usd,
    })
}
