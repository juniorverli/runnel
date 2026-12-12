//! The result cache port. A paid result is written before the row that holds it is returned, and the
//! key is the content, so a relanded or moved audio file costs nothing and a retried window reads the
//! cache instead of paying again. `runnel-enrich-cli` implements the port over the store (a create-only write
//! under `enrich/<connection>/cache/<operation>/<result_id>.json`); [`MemoryCache`] is the fake.

use std::collections::BTreeMap;
use std::sync::Mutex;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::digest::canonical_json;
use crate::model::{ModelResponse, Usage};

/// The most a cached result may take, in bytes: the store's create-only write limit.
pub const MAX_CACHED_RESULT_BYTES: usize = 1 << 20;

/// Where a result lives: the operation's name and the id of its content.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CacheKey {
    pub operation: String,
    pub result_id: String,
}

/// What the cache holds for one paid call: the answer and what it cost.
#[derive(Clone, Debug, PartialEq)]
pub struct CachedResult {
    pub output: Value,
    pub model_version: String,
    pub usage: Usage,
    pub cost_usd: f64,
}

impl CachedResult {
    pub fn from_response(response: &ModelResponse) -> Self {
        Self {
            output: response.output.clone(),
            model_version: response.model_version.clone(),
            usage: response.usage,
            cost_usd: response.cost_usd,
        }
    }

    /// The JSON document the store keeps.
    pub fn to_json(&self) -> Value {
        json!({
            "output": self.output,
            "model_version": self.model_version,
            "usage": {
                "input_tokens": self.usage.input_tokens,
                "input_audio_tokens": self.usage.input_audio_tokens,
                "output_tokens": self.usage.output_tokens,
                "thoughts_tokens": self.usage.thoughts_tokens,
            },
            "cost_usd": self.cost_usd,
        })
    }

    /// The result a stored document holds, or `None` when it is not one.
    pub fn from_json(value: &Value) -> Option<Self> {
        let usage = value.get("usage")?;
        let count = |name: &str| usage.get(name).and_then(Value::as_u64);
        Some(Self {
            output: value.get("output")?.clone(),
            model_version: value.get("model_version")?.as_str()?.to_owned(),
            usage: Usage {
                input_tokens: count("input_tokens")?,
                input_audio_tokens: count("input_audio_tokens")?,
                output_tokens: count("output_tokens")?,
                thoughts_tokens: count("thoughts_tokens")?,
            },
            cost_usd: value
                .get("cost_usd")?
                .as_f64()
                .filter(|c| c.is_finite() && *c >= 0.0)?,
        })
    }
}

/// A failure of the store behind the cache. It stops the run: the executor never pays for a result
/// it cannot keep.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheError(pub String);

impl std::fmt::Display for CacheError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "result cache: {}", self.0)
    }
}

impl std::error::Error for CacheError {}

/// The result store. Both calls may be made from several worker threads.
pub trait ResultCache: Send + Sync {
    /// The result under `key`, if one was kept.
    fn get(&self, key: &CacheKey) -> Result<Option<CachedResult>, CacheError>;
    /// Keeps `result` under `key`. A key that is already there is left as it is and is not an error,
    /// because two writers of one key hold the same content.
    fn put(&self, key: &CacheKey, result: &CachedResult) -> Result<(), CacheError>;

    /// Keeps the entries produced by one answer before it is released to dependent work.
    fn put_many(&self, entries: &[(CacheKey, CachedResult)]) -> Result<(), CacheError> {
        for (key, result) in entries {
            self.put(key, result)?;
        }
        Ok(())
    }
}

/// The cache in memory, for tests and for a run that needs no store.
#[derive(Debug, Default)]
pub struct MemoryCache {
    entries: Mutex<BTreeMap<CacheKey, CachedResult>>,
}

impl MemoryCache {
    pub fn new() -> Self {
        Self::default()
    }

    fn entries(&self) -> std::sync::MutexGuard<'_, BTreeMap<CacheKey, CachedResult>> {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn len(&self) -> usize {
        self.entries().len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries().is_empty()
    }

    /// The keys held, in order.
    pub fn keys(&self) -> Vec<CacheKey> {
        self.entries().keys().cloned().collect()
    }

    /// A copy of the cache's content, to seed another cache.
    pub fn snapshot(&self) -> BTreeMap<CacheKey, CachedResult> {
        self.entries().clone()
    }

    pub fn from_snapshot(entries: BTreeMap<CacheKey, CachedResult>) -> Self {
        Self {
            entries: Mutex::new(entries),
        }
    }
}

impl ResultCache for MemoryCache {
    fn get(&self, key: &CacheKey) -> Result<Option<CachedResult>, CacheError> {
        Ok(self.entries().get(key).cloned())
    }

    fn put(&self, key: &CacheKey, result: &CachedResult) -> Result<(), CacheError> {
        if result.to_json().to_string().len() > MAX_CACHED_RESULT_BYTES {
            return Err(CacheError("the result is over the 1 MiB limit".to_owned()));
        }
        self.entries()
            .entry(key.clone())
            .or_insert_with(|| result.clone());
        Ok(())
    }
}

/// The id of a result: the SHA-256 of what was asked (the audio's own SHA-256, or the input text, with
/// the rendered instruction), the operation's name and its digest. The audio is named by content,
/// not by path, so a moved file hits the same entry.
pub fn result_id(
    audio_sha256: Option<&str>,
    operation: &str,
    digest: &str,
    text: &Value,
) -> String {
    let document = json!({
        "audio": audio_sha256,
        "operation": operation,
        "digest": digest,
        "text": text,
    });
    hex::encode(Sha256::digest(canonical_json(&document).as_bytes()))
}
