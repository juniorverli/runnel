//! Runnel Enrich's enrichment contract.
//!
//! Runnel Enrich is to enrichment what Runnel Transform is to transform. A Pipeline document with an `enrich` stage
//! says which operations (transcription, summary, sentiment, classification) run over each input row
//! and which columns the output tables hold. This library holds the part that needs no file, no
//! network and no store:
//!
//! - [`parse_enrich`] reads and checks the `enrich` stage the loader rebuilds, and [`check_stream_schemas`] checks the
//!   output tables the stage declares under `outputs.<table>.schema`;
//! - [`parse_taxonomy`] reads and checks a taxonomy document, [`propose()`] drafts one from a sample
//!   of texts and [`approve_taxonomy`] stamps a draft approved;
//! - [`operation_columns`], [`row_columns`] and [`output_schema`] name the output columns;
//! - [`operation_digest`] and [`output_digest`] give the digests the result cache and the version
//!   lock key on;
//! - [`Executor`] runs the operations of one output table over a list of items (slice S3): in
//!   dependency order, independent operations in parallel, with the result cache, retries, rate
//!   limits, budget caps and a circuit breaker. The model ([`Model`]), the cache ([`ResultCache`])
//!   and the clock ([`Clock`]) are ports, and [`MemoryCache`] and [`VirtualClock`] are the fakes.
//!
//! Every refusal is a [`Diagnostic`] with a registered `ENR-*` code ([`diagnostics`]) and the JSON
//! pointer of the offending value. The composition root, `runnel-enrich-cli`, reads the files and passes the
//! parsed documents in. The library depends on third-party crates only.

mod allow;
mod analysis;
mod block;
mod budget;
mod cache;
mod classify;
mod clock;
mod columns;
pub mod diagnostics;
mod digest;
pub mod drift;
mod endpoint;
mod enrich;
mod executor;
mod lock;
mod model;
mod operations;
mod paths;
mod prompt;
mod propose;
mod rate;
mod read;
mod schema;
pub mod stats;
mod taxonomy;
mod yaml;

pub use analysis::{
    FIELD_SCOPE, PendingUnit, PlannedUnit, PruneEntry, PrunePlan, analysis_units, answer_entries,
    field_key, prune_plan, requested_units, resolve_instructions, values_of,
};
pub use block::{
    Analysis, AudioConfig, AudioPick, BatchConfig, BudgetConfig, Builtin, Classification, Drift,
    EnrichBlock, Group, Instructions, LimitsConfig, Mode, ModelConfig, Operation, OperationKind,
    OutputSpec, Period, Pricing, Propose, Provider, RateConfig, Recency, SkipConfig, Source,
    TaxonomyRef, Unit, VersionChange,
};
pub use budget::{GlobalError, GlobalTokens, Level, LimitReached, Meter, MeterStop, SpendRecorder};
pub use cache::{
    CacheError, CacheKey, CachedResult, MAX_CACHED_RESULT_BYTES, MemoryCache, ResultCache,
    result_id,
};
pub use classify::{
    CLASSIFY_MAX_OUTPUT_TOKENS, Classified, Classifier, ClassifierPlan, Verdict,
    WAITING_FOR_TAXONOMY, null_classification_columns,
};
pub use clock::{Clock, SystemClock, VirtualClock};
pub use columns::{Column, RUNNEL_ENRICH_STATUSES, operation_columns, output_schema, row_columns};
pub use diagnostics::Diagnostic;
pub use digest::{
    GENERATION_SEED, GENERATION_TEMPERATURE, canonical_json, label_set_digest, manual_identity,
    operation_digest, output_digest,
};
pub use endpoint::is_acceptable as is_acceptable_model_endpoint;
pub use enrich::parse as parse_enrich;
pub use executor::{
    AudioInput, Checkpoint, DEFAULT_BREAKER_THRESHOLD, DEFAULT_MAX_OUTPUT_TOKENS, EnrichedRow,
    ExecItem, Executor, OperationEstimate, OperationStats, PendingCall, PlanEstimate, RetryReason,
    RetryReasons, RunContext, RunOptions, RunOutcome, RunSession, RunStats, StopReason,
    UnitEstimate,
};
pub use lock::{
    CreateOutcome, InMemoryLockStore, LockError, LockOutcome, LockStoreError, TaxonomyLockStore,
    ensure_lock, lock_path,
};
pub use model::{
    Charge, Model, ModelError, ModelErrorKind, ModelPart, ModelRequest, ModelResponse, TokenCount,
    Usage, call_key,
};
pub use prompt::{ItemError, OTHER_LABEL, PlannedOperation, to_provider_schema};
pub use propose::{
    Candidate, DEFAULT_CHUNK_TOKENS, Draft, MAX_TEXT_CHARS, MIN_CHUNK_TOKENS, ProposeRequest,
    Reason, Sample, draft_path, propose, sample,
};
pub use rate::{Aimd, Permit, TokenBucket};
pub use schema::check_stream_schemas;
pub use taxonomy::{
    Approved, Label, Proposed, Taxonomy, TaxonomyIdentity, TaxonomyStatus,
    approve as approve_taxonomy, is_taxonomy_name, parse as parse_taxonomy,
    parse_yaml as parse_taxonomy_yaml,
};
pub use yaml::{Node as YamlNode, string as yaml_string};

/// Checks that `text` is a MiniJinja template that parses, as a `prompt:` file must be. The prompt
/// is rendered by the library, so a syntax error is a configuration error found offline.
pub fn check_prompt_template(text: &str) -> Result<(), String> {
    minijinja::Environment::new()
        .template_from_str(text)
        .map(|_| ())
        .map_err(|error| error.kind().to_string())
}
