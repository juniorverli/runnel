//! The `Model` port: one synchronous model call, and the types that cross it.
//!
//! The executor (slice S3) owns retries, rate limits and concurrency, and an adapter in `runnel-enrich-cli`
//! (Vertex today) owns every byte of IO. The port holds no credential and no endpoint: an error
//! carries a kind, an HTTP status and a retry hint, never a provider message.

use std::time::Duration;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::block::Pricing;
use crate::digest::canonical_json;

const TOKENS_PER_PRICE_UNIT: f64 = 1_000_000.0;

/// One synchronous call. A worker thread owns one model, so an adapter is `Send` but not `Sync`.
pub trait Model: Send {
    /// A `generateContent` call. The output is JSON that already matches the request's schema.
    fn generate(&mut self, request: &ModelRequest) -> Result<ModelResponse, ModelError>;
    /// The token count of the request's contents, without generating. For estimates and caps.
    fn count_tokens(&mut self, request: &ModelRequest) -> Result<TokenCount, ModelError>;
}

/// One part of the user turn. The engine never reads audio: it names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModelPart {
    /// An audio object by URI (`gs://` for the provider to read, `file://` for local development)
    /// and its MIME type.
    Audio {
        uri: String,
        mime_type: String,
    },
    Text(String),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ModelRequest {
    /// The model that must receive this request.
    pub model: String,
    pub parts: Vec<ModelPart>,
    pub system_instruction: String,
    /// The response schema in the provider's dialect (Vertex: uppercase type names, `nullable`).
    pub response_schema: Value,
    pub seed: u32,
    pub max_output_tokens: u32,
    pub thinking_budget: u32,
    /// Billing labels: the connection and the operation that make the call.
    pub connection: String,
    pub operation: String,
}

/// Token usage of one call, as the provider reports it.
/// The hex characters of a [`call_key`].
const CALL_KEY_CHARS: usize = 32;

/// The identity of a request: the first 32 hex characters of the SHA-256 of its content. Batch mode
/// names each request of a job by it and matches the answers by it. The same request has the same
/// key in every run, and the key is short enough for a provider label value (63 characters).
pub fn call_key(request: &ModelRequest) -> String {
    let parts: Vec<Value> = request
        .parts
        .iter()
        .map(|part| match part {
            ModelPart::Text(text) => json!({"text": text}),
            ModelPart::Audio { uri, mime_type } => json!({"uri": uri, "mime_type": mime_type}),
        })
        .collect();
    let document = json!({
        "model": request.model,
        "parts": parts,
        "system_instruction": request.system_instruction,
        "response_schema": request.response_schema,
        "seed": request.seed,
        "max_output_tokens": request.max_output_tokens,
        "thinking_budget": request.thinking_budget,
        "connection": request.connection,
        "operation": request.operation,
    });
    let mut key = hex::encode(Sha256::digest(canonical_json(&document).as_bytes()));
    key.truncate(CALL_KEY_CHARS);
    key
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    /// All prompt tokens, audio included.
    pub input_tokens: u64,
    /// The audio part of `input_tokens`.
    pub input_audio_tokens: u64,
    /// Candidate tokens, thoughts excluded.
    pub output_tokens: u64,
    pub thoughts_tokens: u64,
}

impl Usage {
    /// Prompt tokens that are not audio, or `None` when the audio count exceeds the total.
    pub fn input_text_tokens(&self) -> Option<u64> {
        self.input_tokens.checked_sub(self.input_audio_tokens)
    }

    /// Tokens billed as output: candidates plus thoughts.
    pub fn billed_output_tokens(&self) -> Option<u64> {
        self.output_tokens.checked_add(self.thoughts_tokens)
    }

    /// The cost in USD at `pricing`: text input, audio input and output (thoughts included) each at
    /// their own price. `None` when the counts are inconsistent or the result is not finite.
    pub fn cost_usd(&self, pricing: &Pricing) -> Option<f64> {
        let cost = (self.input_text_tokens()? as f64 * pricing.input_text
            + self.input_audio_tokens as f64 * pricing.input_audio
            + self.billed_output_tokens()? as f64 * pricing.output)
            / TOKENS_PER_PRICE_UNIT;
        cost.is_finite().then_some(cost)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ModelResponse {
    pub output: Value,
    pub model_version: String,
    pub usage: Usage,
    pub cost_usd: f64,
}

/// Billed usage reported by the provider, including for an answer it generated but Runnel Enrich discarded.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Charge {
    pub usage: Usage,
    pub cost_usd: f64,
}

impl ModelResponse {
    pub fn charge(&self) -> Charge {
        Charge {
            usage: self.usage,
            cost_usd: self.cost_usd,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TokenCount {
    pub total_tokens: u64,
    /// The audio part of `total_tokens`.
    pub audio_tokens: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelErrorKind {
    /// The request cannot be sent: bad part, bad schema, bad configuration.
    InvalidRequest,
    /// Credentials missing, or the provider answered 401 or 403. A run-level stop.
    Auth,
    /// Any other non-retryable provider answer, such as 400.
    Permanent,
    /// 429. Retryable, with an optional `Retry-After`.
    RateLimited,
    /// 500, 502, 503 or 504. Retryable.
    Unavailable,
    /// Timeout or connection failure. Retryable.
    Transport,
    /// A safety or prohibited-content block. Not retryable.
    Blocked,
    /// A `RECITATION` block. Not retryable like the others, but the executor asks once more: the
    /// model often answers on the second try.
    Recitation,
    /// `MAX_TOKENS`: the output was cut off.
    OutputTruncated,
    /// The answer is not JSON that matches the schema, or its metadata is inconsistent.
    InvalidOutput,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ModelError {
    pub kind: ModelErrorKind,
    /// The HTTP status, when the provider answered.
    pub status: Option<u16>,
    /// The provider's `Retry-After`, only on a retryable kind.
    pub retry_after: Option<Duration>,
    /// Usage reported with an unusable answer, when available.
    pub charge: Option<Charge>,
}

impl ModelError {
    pub fn new(kind: ModelErrorKind) -> Self {
        Self {
            kind,
            status: None,
            retry_after: None,
            charge: None,
        }
    }

    /// The stable code recorded in `_runnel_enrich_errors_json`.
    pub fn code(&self) -> &'static str {
        match self.kind {
            ModelErrorKind::InvalidRequest => "invalid_request",
            ModelErrorKind::Auth => "auth",
            ModelErrorKind::Permanent => "permanent",
            ModelErrorKind::RateLimited => "rate_limited",
            ModelErrorKind::Unavailable => "unavailable",
            ModelErrorKind::Transport => "transport",
            ModelErrorKind::Blocked => "blocked",
            ModelErrorKind::Recitation => "recitation",
            ModelErrorKind::OutputTruncated => "output_truncated",
            ModelErrorKind::InvalidOutput => "invalid_output",
        }
    }

    pub fn retryable(&self) -> bool {
        matches!(
            self.kind,
            ModelErrorKind::RateLimited | ModelErrorKind::Unavailable | ModelErrorKind::Transport
        )
    }
}

impl std::fmt::Display for ModelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code())
    }
}

impl std::error::Error for ModelError {}

#[cfg(test)]
#[path = "../tests/unit/model/tests.rs"]
mod tests;
