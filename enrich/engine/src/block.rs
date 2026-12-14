//! The checked `enrich` block.

use crate::taxonomy::Label;

/// A checked `enrich` block. Outputs are sorted by table name.
#[derive(Clone, Debug, PartialEq)]
pub struct EnrichBlock {
    /// The pipeline's stream that holds the input rows.
    pub stream: String,
    pub skip: Option<SkipConfig>,
    pub mode: Mode,
    /// The cadence of batch mode: present exactly when `mode` is [`Mode::Batch`], with the defaults
    /// for what the document leaves out.
    pub batch: Option<BatchConfig>,
    pub audio: AudioConfig,
    pub model: ModelConfig,
    pub rate: RateConfig,
    /// The token limits of the stage (`budget`). Every stage declares `max_tokens`, which
    /// `runnel-enrich validate` enforces; the parser itself accepts a block without it.
    pub budget: Option<BudgetConfig>,
    /// What sizes one run (`limits`): not a spend limit.
    pub limits: Option<LimitsConfig>,
    pub outputs: Vec<OutputSpec>,
    /// The population list: when set, only the rows whose key is in it reach the model. Rows with
    /// another key are skipped as `not_in_population`. The same source shapes as `skip`.
    pub only: Option<SkipConfig>,
    /// The recency guard: rows whose timestamp is older than `max_age_days` are skipped as `too_old`.
    pub recency: Option<Recency>,
    /// The allow-list of input fields (`allow_input`): the columns, or paths into a JSON column
    /// (`column.key.key`), that may reach the model. `None` sends every input column an operation or
    /// the metadata template reads, as before.
    pub allow_input: Option<Vec<String>>,
}

/// A list of keys read from a stream of the pipeline or from a local file: the skip list (rows
/// already enriched elsewhere, left out) or the population list (`only`, the rows that may be
/// enriched, all others left out).
#[derive(Clone, Debug, PartialEq)]
pub struct SkipConfig {
    pub path: Option<String>,
    pub stream: Option<String>,
    pub input_key: String,
    pub list_key: String,
}

/// The recency guard of the population: the input timestamp column and the age, in days, past which a
/// row is too old to enrich.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recency {
    pub column: String,
    pub max_age_days: u32,
}

/// How the model is called.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Mode {
    /// One synchronous call per item.
    #[default]
    Online,
    /// Vertex batch prediction: asynchronous, cheaper, input and output through GCS.
    Batch,
}

impl Mode {
    /// The mode as the document and the `_runnel_enrich_mode` column spell it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Online => "online",
            Self::Batch => "batch",
        }
    }
}

/// The cadence of batch mode. Submitting and collecting are independent steps of one run, each due on
/// its own interval; the state that keeps the cadence across restarts lives in the store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchConfig {
    /// How often Runnel Enrich gathers the items that are not cached and submits a job. At least 60.
    pub submit_interval_seconds: u32,
    /// How often Runnel Enrich asks for the state of the open jobs and collects finished results. At least 10.
    pub poll_interval_seconds: u32,
    /// A job is submitted only when at least this many items wait, or when `max_wait_seconds` has
    /// passed since the oldest waiting item.
    pub min_items: u32,
    pub max_wait_seconds: u32,
    /// The most jobs in flight.
    pub max_open_jobs: u32,
}

impl Default for BatchConfig {
    fn default() -> Self {
        Self {
            submit_interval_seconds: 300,
            poll_interval_seconds: 60,
            min_items: 1,
            max_wait_seconds: 3600,
            max_open_jobs: 2,
        }
    }
}

/// The input columns that hold the audio object, with their defaults: the columns Runnel puts on a
/// record row of a raw-file pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AudioConfig {
    /// The `gs://` or `file://` URI of the audio object.
    pub path: String,
    pub sha256: String,
    pub content_type: String,
    pub size: String,
    /// The column that says whether the object was stored.
    pub status: String,
    /// The statuses whose rows are enriched. Rows with another status are skipped and counted.
    pub status_in: Vec<String>,
    /// The most bytes of audio an item may have. A row over it is skipped as `media_too_large`.
    pub max_bytes: u64,
    pub max_seconds: u32,
    /// The fewest bytes of audio an item may have: a row under it is skipped as `media_too_small`.
    /// Zero, the default, keeps every size.
    pub min_bytes: u64,
    /// Send a `file://` object inline to a model endpoint that is not loopback, for development.
    pub allow_inline_audio: bool,
    /// The column that lists the files of a row (`_runnel_files`). With it the stage reads one
    /// element of the list, chosen by [`AudioConfig::pick`], and the single-file columns above are
    /// not used.
    pub list: Option<String>,
    /// Which element of [`AudioConfig::list`] the stage reads.
    pub pick: Option<AudioPick>,
}

/// The element of a list column a stage reads: the first whose content type starts with the prefix
/// and whose status is one of `status_in`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AudioPick {
    pub content_type_prefix: String,
}

impl AudioConfig {
    /// The input columns the block names, in a fixed order: the list column, or the five columns
    /// of a single file.
    pub fn columns(&self) -> Vec<&str> {
        match &self.list {
            Some(list) => vec![list],
            None => vec![
                &self.path,
                &self.sha256,
                &self.content_type,
                &self.size,
                &self.status,
            ],
        }
    }
}

/// The model provider. Vertex AI is the only one in v1.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Provider {
    Vertex,
}

/// USD per million tokens. The operator maintains the prices: Runnel Enrich hard-codes none.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Pricing {
    pub input_text: f64,
    pub input_audio: f64,
    pub output: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ModelConfig {
    pub provider: Provider,
    pub project: String,
    pub location: String,
    pub name: String,
    pub thinking_budget: Option<u32>,
    pub pricing: Option<Pricing>,
    /// Replaces the provider's own origin, for a fake server or a proxy. Plain `http` is accepted only
    /// for a loopback host. It does not change what a model returns, so it is not in any digest.
    pub endpoint: Option<String>,
    /// Allow the Vertex token to be sent to a non-Vertex HTTPS origin.
    pub allow_custom_endpoint: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RateConfig {
    pub max_concurrency: u32,
    pub requests_per_minute: u32,
    pub tokens_per_minute: u64,
    pub max_attempts: u32,
    pub request_timeout_seconds: u32,
}

impl Default for RateConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 4,
            requests_per_minute: 60,
            tokens_per_minute: 1_000_000,
            max_attempts: 4,
            request_timeout_seconds: 300,
        }
    }
}

/// The period of a total: it starts again at the start of each UTC day or month.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Period {
    Day,
    Month,
}

impl Period {
    /// The period as the document spells it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Day => "day",
            Self::Month => "month",
        }
    }
}

/// The token limits of one stage, independent of the provider's context window. A limit that is
/// `None` is not set. Tokens are input plus output, as the provider bills them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BudgetConfig {
    /// An item whose input is over this many tokens is skipped (`skipped_too_large`).
    pub max_input_tokens_per_item: Option<u64>,
    /// The most output one call may return; the model stops there.
    pub max_output_tokens_per_item: Option<u64>,
    /// The most tokens the stage may consume across all its runs and every caller, in one
    /// `period`, or in all when there is none.
    pub max_tokens: Option<u64>,
    pub period: Option<Period>,
}

/// What sizes one run of the stage: neither limit is a spend limit.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LimitsConfig {
    /// The most model calls one run may make. A run whose window needs more stops before the call
    /// that would pass it (`ENR-BUDGET-EXHAUSTED`); the paid results are cached and the next run
    /// makes the calls that are missing. Cache hits are free.
    pub max_calls_per_run: Option<u64>,
    /// Override the memory-derived maximum number of captured input rows per run.
    pub max_items_per_run: Option<u64>,
}

/// One output table.
#[derive(Clone, Debug, PartialEq)]
pub struct OutputSpec {
    pub table: String,
    pub primary_key: Vec<String>,
    /// The column whose greatest value wins a primary key. `None` means `_runnel_enrich_enriched_at`.
    pub order_by: Option<String>,
    /// The operations, sorted by name.
    pub operations: Vec<Operation>,
    /// The operation names in an order that runs every operation after the one it reads.
    pub order: Vec<String>,
}

impl OutputSpec {
    pub fn operation(&self, name: &str) -> Option<&Operation> {
        self.operations.iter().find(|op| op.name == name)
    }
}

/// What an operation reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Source {
    /// The audio object of the row.
    Audio,
    /// The text another operation of the same output produced.
    Operation(String),
    /// A text column of the input row (`input.<column>`).
    Input(String),
}

/// One operation of an output.
#[derive(Clone, Debug, PartialEq)]
pub struct Operation {
    pub name: String,
    pub kind: OperationKind,
    pub from: Source,
    /// The `prompt:` file, relative to the Pipeline document.
    pub prompt: Option<String>,
    /// The operation's own model name, when it is not the shared one.
    pub model: Option<String>,
    /// A MiniJinja template over the input row's columns, rendered into the prompt.
    pub metadata: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum OperationKind {
    Transcription {
        diarization: bool,
        language_hint: Option<String>,
    },
    Summary,
    Sentiment,
    Classification(Classification),
    /// One call that returns every field of a JSON schema the pipeline supplies.
    Structured {
        /// The instruction files, relative to the Pipeline document, joined in order.
        instructions: Vec<String>,
        /// The JSON schema of the answer: an object whose properties become columns.
        response_schema: serde_json::Value,
        /// A column `<op>_<version_field>` that Runnel Enrich fills with the operation's version, which is
        /// derived from its digest, so that a change of prompt or schema is visible in the data.
        version_field: Option<String>,
    },
    /// Fields of one answer, each cached on its own: see [`crate::analysis`].
    Analysis(Analysis),
}

impl Operation {
    /// The model this operation sends requests to.
    pub fn model_name<'a>(&'a self, default: &'a ModelConfig) -> &'a str {
        self.model.as_deref().unwrap_or(&default.name)
    }
}

impl OperationKind {
    /// The kind as the document spells it.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Transcription { .. } => "transcription",
            Self::Summary => "summary",
            Self::Sentiment => "sentiment",
            Self::Classification(_) => "classification",
            Self::Structured { .. } => "structured",
            Self::Analysis(_) => "analysis",
        }
    }

    /// Whether the operation's result is text another operation may read with `from`.
    pub fn produces_text(&self) -> bool {
        matches!(self, Self::Transcription { .. } | Self::Summary)
    }
}

/// The fields of an `analysis` operation: the units asked for in one call per row, and the groups
/// of units that are asked together.
#[derive(Clone, Debug, PartialEq)]
pub struct Analysis {
    /// Automatic units first, in the order the document lists them; then the manual fields by name.
    pub units: Vec<Unit>,
    pub groups: Vec<Group>,
}

/// One unit of an analysis: a field, cached on its own. A built-in unit has the properties of its
/// built-in definition; a manual unit has the one property named after it.
#[derive(Clone, Debug, PartialEq)]
pub struct Unit {
    pub name: String,
    /// The built-in definition the unit takes its properties and default instruction from.
    pub builtin: Option<Builtin>,
    /// The JSON schema of each property the unit answers, by property name.
    pub properties: serde_json::Map<String, serde_json::Value>,
    /// The instruction text the pipeline gives, which replaces the built-in default.
    pub instructions: Option<Instructions>,
}

/// A built-in unit that the pipeline can select by name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Builtin {
    Summary,
    Sentiment,
}

/// Where an instruction text comes from: written in the document, or a file the document names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Instructions {
    Inline(String),
    /// A path relative to the Pipeline document, read before the block is used.
    File(String),
}

/// Fields that depend on each other: asked together, cached together.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Group {
    pub name: String,
    /// The unit names, in the order the document lists them.
    pub members: Vec<String>,
}

/// Where a classification takes its labels from.
#[derive(Clone, Debug, PartialEq)]
pub enum TaxonomyRef {
    /// Manual mode: the pipeline lists the labels and names the taxonomy version they are.
    Manual {
        name: String,
        version: u32,
        labels: Vec<Label>,
    },
    /// Smart mode: a versioned taxonomy file in the configuration repository.
    File { path: String },
}

/// What a classification does when its taxonomy changes version.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub enum VersionChange {
    /// Classify only the rows enriched after the switch.
    #[default]
    NewItemsOnly,
    /// Reclassify every row, in a backfill pipeline.
    ReclassifyAll,
    /// Reclassify the rows from a date (`YYYY-MM-DD`).
    ReclassifySince(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Propose {
    pub sample_size: u32,
    pub max_labels: u32,
    pub seed: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Drift {
    pub other_threshold: f64,
    pub window_days: u32,
    pub min_items: u32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Classification {
    pub taxonomy: TaxonomyRef,
    pub multi_label: bool,
    pub on_version_change: VersionChange,
    pub propose: Option<Propose>,
    pub drift: Option<Drift>,
}
