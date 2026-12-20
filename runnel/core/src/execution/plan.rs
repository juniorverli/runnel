//! The compiled execution plan and its stream model: selection, destination
//! settings, the accessors adapters read, and the offline request preflight.
use super::auth::RequestAuth;
use super::budget::ApiBudget;
use super::cursor::{Cursor, CursorKind, Partition};
use super::pagination::Pagination;
use super::request::{BodyValue, QueryParameter};
use super::retry::Rule;
use super::{ExecutionError, ExecutionOutcome, HttpMethod, Result};
use crate::{expression::Template, mapping::Mapper, secrets::SecretRef};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// The source sync mode is the persisted commit-pointer mode; it has one definition.
pub type SyncMode = crate::commit::SourceSyncMode;

/// Destination-neutral description of one pipeline-selected source stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectedStreamDescriptor {
    pub source_index: usize,
    pub stream_key: String,
    pub source_mode: crate::commit::SourceSyncMode,
    pub primary_key_paths: Vec<Vec<String>>,
    pub cursor_field: Option<String>,
}

/// A selected stream's manifest catalog entry. `schema` is absent only when
/// the manifest declares a runtime-discovered schema loader.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct DiscoveredStream {
    pub name: String,
    pub namespace: Option<String>,
    pub json_schema: Option<Value>,
    pub schema_is_dynamic: bool,
    pub supported_sync_modes: Vec<SyncMode>,
    pub source_mode: Option<crate::commit::SourceSyncMode>,
    pub primary_key: Vec<Vec<String>>,
    pub cursor_field: Option<String>,
}

#[derive(Clone)]
pub(super) struct Stream {
    pub(super) metric_stream: String,
    pub(super) transport: super::HttpTransportOptions,
    pub(super) url: Template,
    pub(super) path: Template,
    /// The secret references the URL and the path read (`/webfonts?key={{ config['api_key'] }}`):
    /// each value is checked as one URL component when the request is built.
    pub(super) url_secrets: Vec<String>,
    /// The URL opens with a literal `https://host/`: a secret in the body can only go to that host.
    pub(super) literal_origin: bool,
    pub(super) method: HttpMethod,
    pub(super) body: Option<BodyValue>,
    pub(super) body_format: super::request::BodyFormat,
    pub(super) graphql_query: bool,
    pub(super) json_rpc: bool,
    pub(super) decoder: super::decode::Decoder,
    pub(super) query: Vec<(String, QueryParameter)>,
    pub(super) headers: Vec<(String, Template)>,
    pub(super) auth: Option<RequestAuth>,
    pub(super) extraction: super::extractor::RecordExtractor,
    pub(super) pagination: Option<Pagination>,
    pub(super) rules: Vec<Rule>,
    pub(super) paging_reset: Option<PaginationResetPlan>,
    pub(super) window_split: Option<RequestWindowSplittingPlan>,
    /// The stream sends the validators of its last committed response and ends its read on a `304`.
    pub(super) conditional_get: bool,
    pub(super) partition: Option<Partition>,
    /// How many partitions the stream reads at once (`partitions.concurrency`); 1 reads them in turn.
    pub(super) partition_concurrency: usize,
    pub(super) cursor: Option<Cursor>,
    pub(super) primary_key: Vec<Vec<String>>,
    pub(super) schema: Option<Arc<jsonschema::Validator>>,
    pub(super) schema_document: Option<Arc<Value>>,
    pub(super) schema_normalization: SchemaNormalization,
    pub(super) transformations: Vec<super::transform::RecordTransform>,
    pub(super) record_filter: Option<Template>,
    /// The `$params` a filter condition reads as `parameters.key`.
    pub(super) record_filter_parameters: Value,
    pub(super) transform_before_filtering: bool,
    pub(super) async_retriever: Option<Box<JobReaderPlan>>,
    pub(super) dynamic_schema: Option<Box<DynamicSchemaPlan>>,
    /// Set when the server keeps the connection open and sends records over time.
    pub(super) streaming: Option<Box<super::streaming_read::StreamingPlan>>,
}

#[derive(Clone, Copy)]
pub(super) struct PaginationResetPlan {
    pub(super) split_using_cursor: bool,
    pub(super) limit: Option<usize>,
}

/// Bounded retry-by-subdivision policy for datetime request windows.
#[derive(Clone)]
pub(super) struct RequestWindowSplittingPlan {
    pub(super) failure_message: Option<String>,
    pub(super) min_split_window: Option<chrono::Duration>,
}

/// Bounded schema discovery from the first record returned by a manifest
/// retriever. The sample is read before the stream's ordinary extraction.
#[derive(Clone)]
pub(super) struct DynamicSchemaPlan {
    pub(super) fetcher: Box<Stream>,
    pub(super) schema_pointer: Vec<String>,
    pub(super) key_pointer: Vec<String>,
    pub(super) type_pointer: Option<Vec<String>>,
    pub(super) types_mapping: Vec<TypeMapping>,
    /// Applied to the map of generated property schemas.
    pub(super) transformations: Vec<super::transform::RecordTransform>,
}

/// One `TypesMap`: `current_type` names read as `target_type` when `condition` (over the raw
/// schema definition) holds. The first match wins.
#[derive(Clone)]
pub(super) struct TypeMapping {
    pub(super) current: Vec<String>,
    pub(super) target: Value,
    pub(super) condition: Option<Template>,
}

/// The explicitly supported, restart-safe JobReader lifecycle. Requester
/// plans reuse ordinary compiled HTTP request construction; only the provider
/// job ID and validated download URL cross an attempt boundary.
#[derive(Clone)]
pub(super) struct JobReaderPlan {
    pub(super) creation: Box<Stream>,
    pub(super) polling: Box<Stream>,
    pub(super) abort_requester: Option<Box<Stream>>,
    pub(super) delete_requester: Option<Box<Stream>>,
    pub(super) download_target_requester: Option<Box<Stream>>,
    pub(super) download: Box<Stream>,
    /// Where a credentialed download may go: its target comes from the provider.
    pub(super) download_origins: super::download_origin::DownloadOrigins,
    pub(super) response_decoder: super::decode::Decoder,
    pub(super) statuses: super::source_job::JobStatusMap,
    pub(super) creation_id_path: Vec<String>,
    pub(super) status_path: Vec<String>,
    /// Where the polling (or target) response names the download target; none when the finished
    /// job's own id is the target.
    pub(super) target_path: Option<Vec<String>>,
    pub(super) target_response_paths: Vec<Vec<String>>,
    /// Set by a `download_paginator`: where the records of each download page sit. The pages
    /// are read one at a time, each handed on as a page of the stream with its records at this path.
    pub(super) paged_download: Option<Vec<String>>,
    /// The download target is an id the download requester builds its URL from, not a URL the
    /// provider names: it is checked as one path segment, and no origin policy applies, because
    /// the manifest alone fixes where the request goes.
    pub(super) download_by_id: bool,
    pub(super) poll_interval: std::time::Duration,
    pub(super) job_timeout: std::time::Duration,
    pub(super) failed_retry_wait: std::time::Duration,
    pub(super) failed_retry_wait_config_key: Option<String>,
    pub(super) request_context_key: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum SchemaNormalization {
    #[default]
    None,
    Default,
}

#[derive(Clone, Copy)]
pub(super) enum RetentionPeriod {
    Fixed(chrono::Duration),
    Months(u32),
    Years(u32),
}

#[derive(Clone)]
pub(super) struct StreamDelegation {
    pub(super) incremental: Box<Stream>,
    pub(super) retention_period: Option<RetentionPeriod>,
}

/// Compiled streams keyed by their manifest declaration position.
#[derive(Default)]
pub(super) struct StreamSlots(Vec<Option<Stream>>);

impl StreamSlots {
    pub(super) fn new(len: usize) -> Self {
        Self(std::iter::repeat_with(|| None).take(len).collect())
    }

    pub(super) fn insert(&mut self, index: usize, stream: Stream) {
        self.0[index] = Some(stream);
    }

    pub(super) fn get(&self, index: usize) -> Option<&Stream> {
        self.0.get(index)?.as_ref()
    }

    pub(super) fn take(&mut self, index: usize) -> Option<Stream> {
        self.0.get_mut(index)?.take()
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn indexed(&self) -> impl Iterator<Item = (usize, &Stream)> {
        self.0
            .iter()
            .enumerate()
            .filter_map(|(index, slot)| slot.as_ref().map(|stream| (index, stream)))
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Stream> {
        self.0.iter().flatten()
    }
}

impl std::ops::Index<usize> for StreamSlots {
    type Output = Stream;

    fn index(&self, index: usize) -> &Self::Output {
        self.get(index).expect("stream is compiled")
    }
}

/// Only the offline compiler can construct a plan.
pub struct ExecutionPlan {
    pub(super) freshness_observer: Option<Arc<dyn super::FreshnessObserver>>,
    pub(super) request_observer: Option<Arc<dyn super::RequestObserver>>,
    /// The repair this plan runs instead of the stream's live read (`set_repair`).
    pub(super) repair: Option<super::RepairResolution>,
    /// What a run may retain at once and how its batches are cut. Set by the caller; the
    /// default suits a general-purpose instance.
    pub(super) resources: super::ResourceLimits,
    /// A budget shared with other plans of the same process; a run makes its own when unset.
    pub(super) shared_memory: Option<Arc<super::MemoryBudget>>,
    /// The most estimated heap bytes the parent-stream rows held at once may take, across every
    /// worker of a run (see `runner::parent_rows`): set by `set_resources` from `resources.parent_cache_bytes`.
    pub(super) parent_cache_bytes: usize,
    /// The most body bytes a streamed page reads ahead of its first delivered record (zero: none).
    pub(super) body_prefetch_bytes: usize,
    pub(super) requires_dynamic_resolution: bool,
    pub(super) streams: StreamSlots,
    pub(super) available_stream_keys: Vec<String>,
    pub(super) delegated_incremental: BTreeMap<usize, StreamDelegation>,
    pub(super) selected: Vec<usize>,
    pub(super) selected_modes: Vec<SyncMode>,
    pub(super) selected_stream_keys: Vec<String>,
    pub(super) cursor_identity: Option<crate::commit::CursorIdentity>,
    pub(super) stream_cursor_identities: BTreeMap<usize, crate::commit::CursorIdentity>,
    pub(super) source_identity_bound: bool,
    pub(super) manifest_inputs: crate::commit::ManifestInputs,
    pub(super) checks: Vec<usize>,
    /// Whether the manifest check performs stream availability requests.
    pub(super) check_availability: bool,
    /// Literal top-level config values applied only for Mode::Check.
    pub(super) check_config_overrides: Map<String, Value>,
    pub(super) config: Map<String, Value>,
    pub(super) secrets: super::secret_refs::SecretRefs,
    pub(super) config_validator: Option<jsonschema::Validator>,
    pub(super) mapper: Option<Mapper>,
    pub(super) destination: Option<DestinationConfig>,
    pub(super) destination_identity: Option<crate::mapping::OutputIdentity>,
    /// What the pipeline does about a change of a stream's schema, and each stream's own policy.
    pub(super) schema_drift: crate::schema_drift::DriftPolicies,
    pub(super) stream_outputs: BTreeMap<usize, (Mapper, crate::mapping::OutputIdentity)>,
    pub(super) destination_write_modes: Vec<crate::commit::WriteMode>,
    /// Resolved `concurrency_level`; the executor enforces this pool.
    pub(super) concurrency_level: usize,
    /// The secret keys an OAuth `token_rotation` rotates (AD-7): the run needs the
    /// secret write port and reads its streams in order.
    pub(super) rotating_keys: BTreeSet<String>,
    /// Group index for each source stream; members of one group are serialized.
    pub(super) stream_group_indices: Vec<Option<usize>>,
    /// The source's `api_budget`, when it declares one.
    pub(super) budget: Option<ApiBudget>,
    /// The `budget_group` whose windows this plan's runs share, when the source names one.
    pub(super) budget_group: Option<String>,
    /// The registry the group is drawn from; the process's own when unset.
    pub(super) budget_groups: Option<Arc<super::BudgetGroups>>,
    /// Family-neutral metadata for an adapter-owned source document. The
    /// built-in manifest compiler leaves this unset and retains its HTTP plans.
    pub(super) source_document_plan: Option<crate::sources::SourceDocumentPlan>,
    /// The pipeline's opt-in to continue interrupted full refreshes (`resume_full_refresh`).
    pub(super) continuation: Option<super::ContinuationPolicy>,
    /// The `secrets` key that holds the client certificate and its private key. The run
    /// installs the resolved bundle on its transport before the first request.
    pub(super) client_certificate: Option<String>,
    /// The hosts the pipeline accepts plain `http://` for (`insecure_http_hosts`). Empty means
    /// every request must use HTTPS. Every request of a run is checked against it when it is sent.
    pub(super) insecure_http_hosts: crate::insecure_http::InsecureHttpHosts,
    /// Optional sub-schedule cadence validated from `interval_seconds` and `schedule`.
    pub(super) interval: Option<crate::interval::IntervalConfig>,
    /// Effective run deadline in seconds from `limits.deadline_seconds` or the run default.
    pub(super) run_deadline_seconds: u64,
    /// The share of the run's deadline after which a stream opens no new request window
    /// (`limits.soft_stop`; 1 means never).
    pub(super) soft_stop: f64,
    /// Validated `maintenance` block, when it is present and enabled.
    pub(super) maintenance: Option<crate::maintenance::MaintenanceConfig>,
    /// The streams that land raw files (`files` in the pipeline, `file_uploader` in the manifest).
    pub(super) file_landing: super::FileLanding,
    /// The streams that read their owed partitions again (`partition_retry`), by source index.
    pub(super) partition_retry: BTreeMap<usize, crate::partition_retry::PartitionRetryConfig>,
    /// The data-quality checks of the selected streams (`quality`), and what the latest run evaluated.
    pub(super) quality: crate::quality::QualityPlan,
    /// What the latest run validated of each selected stream, by source index.
    pub(super) schema_validation: super::SchemaValidationSlot,
    /// The sessions of the streams read as streams, kept from run to run.
    pub(super) streaming: super::streaming_read::StreamingSessions,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DestinationFormat {
    Avro,
    Parquet,
    /// RFC 4180 text with a header row. A CSV object carries no schema: a reader takes its columns
    /// from the stream's schema.
    Csv,
    /// Apache ORC, written by the `orc-rust` library. Decimals and times are text in the file.
    Orc,
    /// JSON Lines: one JSON object per record per line, in the columns of the other formats. An
    /// object carries its own key names, and a reader still takes the types from the stream's
    /// schema.
    Jsonl,
}

/// An object destination's compression codec. `Default` is the format's own default: Snappy for
/// Avro and Zstandard (level 1) for Parquet. The destination contract checks each level against
/// its codec; the formats map each variant to their own codec. The codec changes bytes, not
/// meaning, so it is not part of the output identity.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Compression {
    /// The format's default: Snappy for Avro, Zstandard (level 1) for Parquet.
    #[default]
    Default,
    Snappy,
    /// Deflate (Avro), level 0 to 9.
    Deflate(u8),
    /// Gzip (Parquet), level 1 to 9.
    Gzip(u8),
    /// Zstandard (Avro and Parquet), level 1 to 22.
    Zstd(i32),
    /// LZ4 raw (Parquet).
    Lz4,
    /// Stored without compression.
    None,
}

/// The destination write mode is the persisted commit-pointer mode; it has one definition.
pub use crate::commit::WriteMode;

#[derive(Clone, Debug)]
pub struct DestinationConfig {
    /// Explicit opt-in; absent retains historical schemas, identities and paths.
    pub date_partitioning: Option<crate::date_partitioning::DatePartitionPolicy>,
    pub bucket: String,
    pub prefix: String,
    pub format: DestinationFormat,
    pub write_mode: WriteMode,
    pub schema: Value,
    /// The writer schema of each stream given its own, by source stream index.
    pub stream_schemas: BTreeMap<usize, Value>,
    /// Effective per-stream destination choices, keyed by compiled source index.
    pub stream_overrides: BTreeMap<usize, StreamDestinationOverride>,
    /// The staging directory of each stream named after it ([`stream_dir`](super::stream_dir)).
    pub stream_dirs: BTreeMap<usize, String>,
    /// `append_deduped`: merge the view every this many runs; the runs between append their
    /// own deduplicated rows (1: every run merges).
    pub compact_every_runs: u32,
    /// `append_deduped`: merge by key while keeping committed objects whose keys did not change
    /// by reference instead of rewriting the whole view (unpartitioned incremental streams with
    /// `compact_every_runs: 1`).
    pub incremental_merge: bool,
    /// Refuse replacing a selected stream with zero output records; append is unchanged.
    pub reject_empty_overwrite: bool,
    /// The codec of the Avro or Parquet objects this destination writes.
    pub compression: Compression,
}

/// A missing date override inherits the default; `Some(None)` disables it.
#[derive(Clone, Debug, Default)]
pub struct StreamDestinationOverride {
    pub write_mode: Option<WriteMode>,
    pub date_partitioning: Option<Option<crate::date_partitioning::DatePartitionPolicy>>,
}

impl ExecutionPlan {
    /// Build the common fenced-execution envelope around a plan compiled by a
    /// registered source-family adapter. The adapter owns parsing/execution;
    /// Runnel retains selection, sink, lease, cursor checkpoint, and destination
    /// publication behavior.
    pub(crate) fn from_source_document_plan(
        source_document_plan: crate::sources::SourceDocumentPlan,
        config: Map<String, Value>,
        secrets: super::secret_refs::SecretRefs,
        mapper: Option<Mapper>,
        destination: Option<DestinationConfig>,
        destination_identity: Option<crate::mapping::OutputIdentity>,
        destination_write_modes: Vec<crate::commit::WriteMode>,
    ) -> Result<Self> {
        source_document_plan
            .validate()
            .map_err(|_| ExecutionError::Configuration)?;
        let available_stream_keys = source_document_plan
            .streams
            .iter()
            .map(|stream| {
                serde_json::to_string(&(stream.namespace.as_deref(), &stream.name))
                    .map_err(|_| ExecutionError::Configuration)
            })
            .collect::<Result<Vec<_>>>()?;
        let selected = source_document_plan
            .selected_streams
            .iter()
            .map(|selected| selected.source_index)
            .collect::<Vec<_>>();
        if destination_write_modes.len() != selected.len() {
            return Err(ExecutionError::Configuration);
        }
        let selected_modes = source_document_plan
            .selected_streams
            .iter()
            .map(|selected| selected.sync_mode)
            .collect::<Vec<_>>();
        let selected_stream_keys = selected
            .iter()
            .map(|index| available_stream_keys[*index].clone())
            .collect();
        Ok(Self {
            freshness_observer: None,
            request_observer: None,
            repair: None,
            resources: super::ResourceLimits::default(),
            shared_memory: None,
            parent_cache_bytes: super::ResourceLimits::default().parent_cache_bytes,
            body_prefetch_bytes: super::DEFAULT_BODY_PREFETCH_BYTES,
            requires_dynamic_resolution: false,
            // An adapter-owned source takes no pipeline-level client certificate.
            client_certificate: None,
            insecure_http_hosts: crate::insecure_http::InsecureHttpHosts::none(),
            streams: StreamSlots::default(),
            streaming: Default::default(),
            available_stream_keys,
            delegated_incremental: BTreeMap::new(),
            selected,
            selected_modes,
            selected_stream_keys,
            cursor_identity: None,
            stream_cursor_identities: BTreeMap::new(),
            source_identity_bound: false,
            manifest_inputs: crate::commit::ManifestInputs::default(),
            checks: Vec::new(),
            check_availability: true,
            check_config_overrides: Map::new(),
            config,
            secrets,
            config_validator: None,
            mapper,
            destination,
            destination_identity,
            schema_drift: crate::schema_drift::DriftPolicies::default(),
            stream_outputs: BTreeMap::new(),
            destination_write_modes,
            concurrency_level: 1,
            rotating_keys: BTreeSet::new(),
            stream_group_indices: vec![None; source_document_plan.streams.len()],
            budget: None,
            budget_group: None,
            budget_groups: None,
            source_document_plan: Some(source_document_plan),
            continuation: None,
            interval: None,
            run_deadline_seconds: super::Limits::run_default().elapsed.as_secs(),
            soft_stop: super::DEFAULT_SOFT_STOP,
            maintenance: None,
            file_landing: super::FileLanding::default(),
            partition_retry: BTreeMap::new(),
            quality: Default::default(),
            schema_validation: Default::default(),
        })
    }

    /// What a run of this plan may retain at once and how its batches are cut.
    pub fn resources(&self) -> super::ResourceLimits {
        self.resources
    }

    /// Bound what runs of this plan retain. The estimate is of retained heap, not process RSS;
    /// choose it below the instance's memory with room for the allocator, native libraries,
    /// and destination allocations outside the sink's declared retained-buffer estimate.
    pub fn set_resources(&mut self, resources: super::ResourceLimits) -> Result<()> {
        resources.validate()?;
        // The files of a run hold their reservation beside the batches and the head reserve; a
        // setting that leaves no room for both is refused here, before any request. When the
        // reservation is that of several workers landing files at once, the refusal says so.
        if resources.memory_bytes
            < self
                .file_landing
                .reserve_bytes()
                .saturating_add(resources.head_reserve())
        {
            return Err(if self.file_landing.is_pooled() {
                ExecutionError::FilePoolMemory
            } else {
                ExecutionError::Configuration
            });
        }
        self.parent_cache_bytes = resources.parent_cache_bytes;
        self.resources = resources;
        Ok(())
    }

    /// Bound how much of a streamed page's body is read into memory before its first record is
    /// decoded and delivered. A body that fits is read whole, so a slow consumer never leaves the
    /// connection idle mid-body; a larger one is decoded as it arrives. Zero reads nothing ahead.
    /// A budget that cannot spare the bytes also leaves the page to be decoded as it arrives.
    pub fn set_body_prefetch_bytes(&mut self, bytes: usize) {
        self.body_prefetch_bytes = bytes;
    }

    /// Install the streams that land raw files. The loader calls this after compilation.
    pub(crate) fn set_file_landing(&mut self, landing: super::FileLanding) {
        self.file_landing = landing;
        self.refresh_file_pools();
    }

    /// Say how many workers land each stream's files at once: the partitions the stream reads at
    /// once. The plan's reservation for files grows with it, so a memory limit that cannot hold
    /// every worker's downloads is refused before the run's first request. Called whenever what
    /// the pool depends on is set.
    pub(crate) fn refresh_file_pools(&mut self) {
        let pools = self
            .file_landing
            .indices()
            .into_iter()
            .map(|index| {
                let pool = self
                    .streams
                    .get(index)
                    .map_or(1, |stream| self.partition_pool(index, stream));
                (index, pool.max(1))
            })
            .collect();
        self.file_landing.set_pools(pools);
    }

    /// The credential a stream's files take from the stream's own requester (`files.auth: inherit`):
    /// the requester's authenticator object, so a token it names is the requester's token.
    ///
    /// # Errors
    /// [`super::ExecutionError::Configuration`] when the stream has no requester authenticator, or
    /// its form is not one a file can use.
    pub(crate) fn inherited_file_credential(
        &self,
        stream_index: usize,
    ) -> Result<super::auth::FileCredential> {
        let auth = self
            .streams
            .get(stream_index)
            .and_then(|stream| stream.auth.clone())
            .ok_or(super::ExecutionError::Configuration)?;
        super::auth::FileCredential::inherit(auth)
    }

    /// The most memory the run's files hold at once (zero when no stream lands files).
    pub fn file_reserve_bytes(&self) -> usize {
        self.file_landing.reserve_bytes()
    }

    /// Whether a selected stream lands raw files.
    pub fn lands_files(&self) -> bool {
        !self.file_landing.is_empty()
    }

    /// Draw this plan's runs from `budget`, shared with the process's other runs, instead of a
    /// budget of their own. The budget's own limit then replaces
    /// [`ResourceLimits::memory_bytes`](super::ResourceLimits::memory_bytes).
    pub fn share_memory_budget(&mut self, budget: Arc<super::MemoryBudget>) {
        self.shared_memory = Some(budget);
    }

    /// Return all manifest streams and their declared schemas.
    /// Dynamic stream definitions have already been resolved by the loader;
    /// dynamic schema loaders are identified explicitly for bounded resolution
    /// by the source operation.
    pub fn discover_streams(&self) -> Vec<DiscoveredStream> {
        self.discover_streams_by_index().into_values().collect()
    }

    /// Compiled catalog entries keyed by their original source index.
    pub fn discover_streams_by_index(&self) -> BTreeMap<usize, DiscoveredStream> {
        if let Some(plan) = &self.source_document_plan {
            return plan
                .streams
                .iter()
                .enumerate()
                .map(|(index, stream)| {
                    (
                        index,
                        DiscoveredStream {
                            name: stream.name.clone(),
                            namespace: stream.namespace.clone(),
                            json_schema: stream.json_schema.clone(),
                            schema_is_dynamic: false,
                            supported_sync_modes: stream.supported_sync_modes.clone(),
                            source_mode: plan
                                .selected_streams
                                .iter()
                                .find(|selected| selected.source_index == index)
                                .map(|selected| selected.sync_mode),
                            primary_key: stream.primary_key.clone(),
                            cursor_field: stream.cursor_field.clone(),
                        },
                    )
                })
                .collect();
        }
        self.streams
            .indexed()
            .map(|(index, stream)| {
                let key = &self.available_stream_keys[index];
                let (namespace, name): (Option<String>, String) =
                    serde_json::from_str(key).expect("compiled stream key is a JSON tuple");
                let selected_mode = self
                    .selected
                    .iter()
                    .position(|selected| *selected == index)
                    .and_then(|position| self.selected_modes.get(position).copied());
                let mut supported_sync_modes = if stream.streaming.is_some() {
                    vec![SyncMode::Incremental]
                } else {
                    vec![SyncMode::FullRefresh]
                };
                if stream.cursor.is_some() && !supported_sync_modes.contains(&SyncMode::Incremental)
                {
                    supported_sync_modes.push(SyncMode::Incremental);
                }
                (
                    index,
                    DiscoveredStream {
                        name,
                        namespace,
                        json_schema: stream.schema_document.as_deref().cloned(),
                        schema_is_dynamic: stream.dynamic_schema.is_some(),
                        supported_sync_modes,
                        source_mode: selected_mode,
                        primary_key: stream.primary_key.clone(),
                        cursor_field: stream.cursor.as_ref().and_then(|cursor| {
                            (cursor.kind != CursorKind::SyncToken || !cursor.field.is_empty())
                                .then(|| cursor.field.clone())
                        }),
                    },
                )
            })
            .collect()
    }

    /// Adapter-owned compiled source metadata passed to the selected source
    /// adapter during check/read/run execution.
    pub fn source_adapter_plan(&self) -> Option<&serde_json::Value> {
        self.source_document_plan
            .as_ref()
            .map(|plan| &plan.adapter_plan)
    }

    pub(crate) fn set_requires_dynamic_resolution(&mut self, required: bool) {
        self.requires_dynamic_resolution = required;
    }

    /// Whether completing this offline plan would require source HTTP resolution.
    pub fn requires_dynamic_resolution(&self) -> bool {
        self.requires_dynamic_resolution
    }

    #[cfg(test)]
    pub(crate) fn set_cursor_identity(&mut self, identity: crate::commit::CursorIdentity) {
        self.cursor_identity = Some(identity);
    }

    pub(crate) fn set_schema_drift(&mut self, policies: crate::schema_drift::DriftPolicies) {
        self.schema_drift = policies;
    }

    /// Whether the run compares a stream's schema with the committed one: not when the
    /// destination writes no typed columns.
    pub fn schema_drift_checked(&self) -> bool {
        !self.schema_drift.unchecked
    }

    /// The schema drift policy of the stream at source index `index`.
    pub fn schema_drift_of(&self, index: usize) -> crate::schema_drift::DriftPolicy {
        self.schema_drift.of(index)
    }

    pub(crate) fn set_stream_cursor_identities(
        &mut self,
        identities: BTreeMap<usize, crate::commit::CursorIdentity>,
    ) {
        self.stream_cursor_identities = identities;
    }

    pub(crate) fn set_source_identity_bound(&mut self, bound: bool) {
        self.source_identity_bound = bound;
    }

    /// Whether cursor identity includes an operator-chosen source label.
    pub fn source_identity_bound(&self) -> bool {
        self.source_identity_bound
    }

    pub(crate) fn set_destination_contract(
        &mut self,
        identity: crate::mapping::OutputIdentity,
        write_modes: Vec<crate::commit::WriteMode>,
    ) -> Result<()> {
        if write_modes.len() != self.selected.len() {
            return Err(ExecutionError::Configuration);
        }
        self.destination_identity = Some(identity);
        self.destination_write_modes = write_modes;
        Ok(())
    }

    pub(crate) fn set_manifest_inputs(&mut self, inputs: crate::commit::ManifestInputs) {
        self.manifest_inputs = inputs;
    }

    pub fn manifest_inputs(&self) -> &crate::commit::ManifestInputs {
        &self.manifest_inputs
    }

    pub(crate) fn set_source_type(&mut self, source_type: String) {
        self.manifest_inputs.source_type = Some(source_type);
    }

    pub(super) fn use_incremental_delegate(
        &self,
        index: usize,
        cursor_states: &BTreeMap<usize, Value>,
        now: DateTime<Utc>,
    ) -> bool {
        // StateSwitchStream is an implementation detail of incremental sync.
        // An explicitly full-refresh pipeline must always use its full branch,
        // even if an older incremental checkpoint is still present.
        if !self
            .selected
            .iter()
            .position(|selected| *selected == index)
            .is_some_and(|position| {
                self.selected_modes.get(position) == Some(&SyncMode::Incremental)
            })
        {
            return false;
        }
        let Some(delegation) = self.delegated_incremental.get(&index) else {
            return false;
        };
        let Some(state) = cursor_states.get(&index) else {
            return false;
        };
        let Some(retention) = delegation.retention_period else {
            return true;
        };
        let Some(cursor) = delegation.incremental.cursor.as_ref() else {
            return false;
        };
        let Ok(state_time) = super::cursor::parse_cursor_datetime(cursor, state) else {
            return false;
        };
        let cutoff = match retention {
            RetentionPeriod::Fixed(duration) => now.checked_sub_signed(duration),
            RetentionPeriod::Months(months) => now.checked_sub_months(chrono::Months::new(months)),
            RetentionPeriod::Years(years) => years
                .checked_mul(12)
                .and_then(|months| now.checked_sub_months(chrono::Months::new(months))),
        };
        cutoff.is_some_and(|cutoff| state_time >= cutoff)
    }

    pub(super) fn execution_stream(
        &self,
        index: usize,
        cursor_states: &BTreeMap<usize, Value>,
        now: DateTime<Utc>,
    ) -> &Stream {
        if self.use_incremental_delegate(index, cursor_states, now) {
            &self.delegated_incremental[&index].incremental
        } else {
            &self.streams[index]
        }
    }

    /// Reject malformed committed cursor values before credential or source
    /// effects. Retention-based delegators intentionally skip validation when
    /// the state is stale or unparseable, since that selects full refresh.
    pub(super) fn validate_cursor_states(
        &self,
        cursor_states: &BTreeMap<usize, Value>,
        now: DateTime<Utc>,
    ) -> Result<()> {
        if let Some(plan) = &self.source_document_plan {
            for selected in &plan.selected_streams {
                if selected.sync_mode != SyncMode::Incremental {
                    continue;
                }
                let Some(state) = cursor_states.get(&selected.source_index) else {
                    continue;
                };
                let stream = &plan.streams[selected.source_index];
                let cursor = stream
                    .cursor_field
                    .as_deref()
                    .ok_or(ExecutionError::Configuration)?;
                if stream.partitioned_cursor_state {
                    let states = state.as_object().ok_or(ExecutionError::Configuration)?;
                    if states.is_empty()
                        || serde_json::to_vec(state)
                            .map_err(|_| ExecutionError::Configuration)?
                            .len()
                            > crate::commit::MAX_CURSOR_STATE_BYTES
                    {
                        return Err(ExecutionError::Configuration);
                    }
                    for (key, value) in states {
                        if key.len() != 64
                            || !key.bytes().all(|byte| byte.is_ascii_hexdigit())
                            || !Self::native_cursor_value_is_valid(stream, value)
                        {
                            return Err(ExecutionError::Configuration);
                        }
                    }
                } else if !Self::native_cursor_value_is_valid(stream, state) {
                    return Err(ExecutionError::Configuration);
                }
                let _ = cursor;
            }
            return Ok(());
        }
        for (index, mode) in self.selected.iter().zip(&self.selected_modes) {
            if *mode != SyncMode::Incremental {
                continue;
            }
            let Some(state) = cursor_states.get(index) else {
                continue;
            };
            if self.delegated_incremental.contains_key(index)
                && !self.use_incremental_delegate(*index, cursor_states, now)
            {
                continue;
            }
            let stream = self.execution_stream(*index, cursor_states, now);
            let cursor = stream
                .cursor
                .as_ref()
                .ok_or(ExecutionError::Configuration)?;
            if stream.partitioned_state() {
                let states = state.as_object().ok_or(ExecutionError::Configuration)?;
                if states.is_empty()
                    || serde_json::to_vec(state)
                        .map_err(|_| ExecutionError::Configuration)?
                        .len()
                        > crate::commit::MAX_CURSOR_STATE_BYTES
                {
                    return Err(ExecutionError::Configuration);
                }
                let (parent_of, stream_keys) =
                    (stream.partition.as_ref(), &self.available_stream_keys);
                for (key, value) in states {
                    if key.len() != 64 || !key.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                        return Err(ExecutionError::Configuration);
                    }
                    // A parent's cursor (`incremental_dependency`) is in the parent's format.
                    if super::cursor::is_parent_state_key(parent_of, key, stream_keys) {
                        continue;
                    }
                    // The owed set (`partition_retry`) is kept even when the stream stopped
                    // retrying: the run drops it then.
                    if self.is_owed_state_key(*index, key) {
                        crate::partition_retry::decode_owed(value)
                            .ok_or(ExecutionError::Configuration)?;
                        continue;
                    }
                    // The progress of a parent window the child committed in part.
                    if self.is_window_state_key(*index, key) {
                        self.check_window_progress(value)?;
                        continue;
                    }
                    match cursor.kind {
                        super::cursor::CursorKind::Datetime => {
                            super::cursor::parse_cursor_datetime(cursor, value)?;
                        }
                        super::cursor::CursorKind::Incrementing => {
                            super::cursor::integer_cursor_value(value)?;
                        }
                        super::cursor::CursorKind::SyncToken => {
                            return Err(ExecutionError::Unsupported);
                        }
                    }
                }
                continue;
            }
            match cursor.kind {
                super::cursor::CursorKind::Datetime => {
                    super::cursor::parse_cursor_datetime(cursor, state)?;
                }
                super::cursor::CursorKind::Incrementing => {
                    super::cursor::integer_cursor_value(state)?;
                }
                super::cursor::CursorKind::SyncToken => {
                    if !crate::commit::sync_token_state_is_valid(state) {
                        return Err(ExecutionError::Configuration);
                    }
                    if let Some(token) = state.get("token").and_then(Value::as_str) {
                        cursor
                            .sync_token
                            .as_ref()
                            .ok_or(ExecutionError::Configuration)?
                            .validate_token(token)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn native_cursor_value_is_valid(
        stream: &crate::sources::SourceStreamDefinition,
        value: &Value,
    ) -> bool {
        match stream.cursor_kind {
            Some(crate::sources::SourceCursorKind::Datetime) => value
                .as_str()
                .is_some_and(|value| chrono::DateTime::parse_from_rfc3339(value).is_ok()),
            Some(crate::sources::SourceCursorKind::Incrementing) => {
                super::cursor::integer_cursor_value(value).is_ok()
            }
            Some(crate::sources::SourceCursorKind::SyncToken) => {
                crate::commit::sync_token_state_is_valid(value)
            }
            None => false,
        }
    }

    /// Attach a validated, non-secret Cloud Run resource identity to future run records.
    pub fn set_runtime_execution_id(&mut self, identity: Option<String>) {
        self.manifest_inputs.runtime_execution_id = identity;
    }

    /// The hosts this plan's pipeline accepts plain `http://` for. Empty means HTTPS only.
    pub fn insecure_http_hosts(&self) -> &crate::insecure_http::InsecureHttpHosts {
        &self.insecure_http_hosts
    }

    pub(crate) fn set_interval_policy(&mut self, pipeline: &Value) {
        self.interval = crate::interval::parse_interval_config(pipeline)
            .ok()
            .flatten();
        self.run_deadline_seconds = crate::interval::run_deadline_seconds(pipeline);
        self.soft_stop = super::pipeline_soft_stop(pipeline);
        self.maintenance =
            crate::maintenance::parse_maintenance_config(pipeline, self.run_deadline_seconds)
                .ok()
                .flatten();
    }

    /// Validated maintenance settings, when the pipeline's `maintenance` block is enabled.
    pub fn maintenance_config(&self) -> Option<crate::maintenance::MaintenanceConfig> {
        self.maintenance
    }

    /// Validated `interval_seconds` and uniform schedule period, when `interval_seconds` is set.
    pub fn interval_config(&self) -> Option<crate::interval::IntervalConfig> {
        self.interval
    }

    /// Effective run deadline in seconds for this pipeline.
    pub fn run_deadline_seconds(&self) -> u64 {
        self.run_deadline_seconds
    }

    /// The share of the run's deadline after which a stream opens no new request window
    /// (`limits.soft_stop`, 0.8 when the pipeline sets none; 1 turns it off).
    pub fn soft_stop(&self) -> f64 {
        self.soft_stop
    }

    /// Returns `Some((interval_seconds, deadline_seconds))` when the interval is shorter than
    /// the effective run deadline.
    pub fn interval_shorter_than_deadline(&self) -> Option<(u64, u64)> {
        self.interval.and_then(|cfg| {
            (cfg.interval_seconds < self.run_deadline_seconds)
                .then_some((cfg.interval_seconds, self.run_deadline_seconds))
        })
    }

    /// Stream keys selected by the validated pipeline configuration.
    pub fn selected_stream_keys(&self) -> &[String] {
        &self.selected_stream_keys
    }

    /// Per-pipeline source configuration passed to a registered source
    /// adapter. Secrets remain references resolved through the secret port.
    pub fn source_config(&self) -> &Map<String, Value> {
        &self.config
    }

    /// Secret references keyed by source configuration field.
    /// The references are identifiers, not resolved credential values.
    pub fn secret_references(&self) -> &BTreeMap<String, SecretRef> {
        self.secrets.as_map()
    }

    /// Whether the compiled authenticators require coordinated secret rotation.
    /// Composition can reject a read-only backend before destination setup;
    /// execution independently enforces the same compiled requirement.
    pub fn requires_secret_writer(&self) -> bool {
        !self.rotating_keys.is_empty()
    }

    /// Adapter identifier selected by the validated project manifest.
    pub fn source_type(&self) -> &str {
        self.manifest_inputs
            .source_type
            .as_deref()
            .unwrap_or(crate::sources::SourceType::API.as_str())
    }

    pub fn selected_destination_write_modes(&self) -> &[crate::commit::WriteMode] {
        &self.destination_write_modes
    }

    /// Expose the validated selection contract to destination adapters without
    /// making those adapters inspect or reinterpret the manifest configuration.
    pub fn selected_stream_descriptors(&self) -> Vec<SelectedStreamDescriptor> {
        if let Some(plan) = &self.source_document_plan {
            return plan
                .selected_streams
                .iter()
                .map(|selected| {
                    let stream = &plan.streams[selected.source_index];
                    SelectedStreamDescriptor {
                        source_index: selected.source_index,
                        stream_key: self.available_stream_keys[selected.source_index].clone(),
                        source_mode: selected.sync_mode,
                        primary_key_paths: stream.primary_key.clone(),
                        // A sync token is an opaque position, not a typed value that a deduplicated
                        // write can rank rows by, so a stream that keeps one has no dedup cursor.
                        cursor_field: stream.cursor_field.clone().filter(|_| {
                            stream.cursor_kind != Some(crate::sources::SourceCursorKind::SyncToken)
                        }),
                    }
                })
                .collect();
        }
        self.selected
            .iter()
            .zip(&self.selected_modes)
            .zip(&self.selected_stream_keys)
            .map(
                |((source_index, mode), stream_key)| SelectedStreamDescriptor {
                    source_index: *source_index,
                    stream_key: stream_key.clone(),
                    source_mode: *mode,
                    primary_key_paths: self.streams[*source_index].primary_key.clone(),
                    cursor_field: self.streams[*source_index].cursor.as_ref().and_then(|c| {
                        (c.kind != CursorKind::SyncToken || !c.field.is_empty())
                            .then(|| c.field.clone())
                    }),
                },
            )
            .collect()
    }

    /// Convert computed source cursor values into destination publication
    /// checkpoints using the plan's selected stream modes and cursor identity.
    pub fn selected_cursor_checkpoints(
        &self,
        outcome: &ExecutionOutcome,
    ) -> Result<BTreeMap<usize, crate::commit::CursorCheckpoint>> {
        if outcome
            .next_cursor_states
            .keys()
            .any(|index| !self.selected.contains(index))
        {
            return Err(ExecutionError::Configuration);
        }
        let mut checkpoints = BTreeMap::new();
        for (index, mode) in self.selected.iter().zip(&self.selected_modes) {
            let Some(value) = outcome.next_cursor_states.get(index) else {
                continue;
            };
            if *mode != SyncMode::Incremental {
                return Err(ExecutionError::Configuration);
            }
            let identity = self
                .cursor_identity_of(*index)
                .ok_or(ExecutionError::Configuration)?;
            let partitioned = self.partitioned_cursor_state(*index);
            let schema_version = if partitioned {
                crate::commit::PARTITIONED_CURSOR_STATE_SCHEMA_VERSION
            } else {
                crate::commit::CURSOR_STATE_SCHEMA_VERSION
            };
            checkpoints.insert(
                *index,
                crate::commit::CursorCheckpoint {
                    boundary_records: outcome
                        .cursor_boundary
                        .get(index)
                        .cloned()
                        .unwrap_or_default(),
                    http_validators: outcome.report.http_validators.get(index).cloned(),
                    schema_version,
                    kind: *outcome
                        .cursor_state_kinds
                        .get(index)
                        .ok_or(ExecutionError::Configuration)?,
                    identity: identity.clone(),
                    sync_mode: crate::commit::SourceSyncMode::Incremental,
                    value: value.clone(),
                    previous: None,
                },
            );
        }
        Ok(checkpoints)
    }

    /// Gate the current durable commit path until cursor and multi-stream support land.
    pub fn validate_single_full_refresh_commit(&self) -> Result<usize> {
        if self.selected.len() != 1 || self.selected_modes.len() != 1 {
            return Err(ExecutionError::SingleStreamCommitRequired);
        }
        if self.selected_modes[0] != SyncMode::FullRefresh {
            return Err(ExecutionError::FullRefreshRequired);
        }
        Ok(self.selected[0])
    }

    pub fn cursor_identity_of(
        &self,
        stream_index: usize,
    ) -> Option<&crate::commit::CursorIdentity> {
        self.stream_cursor_identities
            .get(&stream_index)
            .or(self.cursor_identity.as_ref())
    }

    pub fn cursor_identity(&self) -> Option<&crate::commit::CursorIdentity> {
        if self.cursor_identity.is_some() {
            return self.cursor_identity.as_ref();
        }
        if let [sole] = self.selected.as_slice() {
            return self.stream_cursor_identities.get(sole);
        }
        None
    }

    /// Primary key paths declared by a source stream, in declaration order.
    pub fn primary_key_paths(&self, stream_index: usize) -> Option<&[Vec<String>]> {
        if let Some(plan) = &self.source_document_plan {
            return plan
                .streams
                .get(stream_index)
                .map(|stream| stream.primary_key.as_slice());
        }
        self.streams
            .get(stream_index)
            .map(|stream| stream.primary_key.as_slice())
    }
}

#[path = "plan/body_secrets.rs"]
mod body_secrets;
#[path = "plan/placeholders.rs"]
mod placeholders;
#[path = "plan/preflight.rs"]
mod preflight;
use body_secrets::body_secret_unsafe;
