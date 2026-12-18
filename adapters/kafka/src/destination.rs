//! The Kafka-compatible topic destination (`type: kafka`).
//!
//! Publishes each extracted record as one message to one topic: the key is the primary key of the
//! record, the value is the JSON row of the output contract, and the headers name the stream and
//! the run. The messages of a run are held until the source has ended, then sent in batches, one
//! request for each batch, and a batch counts as sent only when the brokers acknowledged every
//! message of it.
//!
//! A run is not one atomic write: when a batch fails, the batches before it stay in the topic, and
//! a retry of the run sends them again. The delivery is at-least-once. With a declared `control`
//! location the cursor and the receipt of the run are written after the last batch has been
//! acknowledged, and not before.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use runnel_core::commit::{
    ExternalCommittedOutput, ExternalTableRef, ManifestCounts, ManifestInputs, RunFailure,
    RunManifest, SourceSyncMode, TerminalStatus, WriteMode,
};
use runnel_core::destinations::{
    self, ControlLocation, ControlReceiptReader, ControlledDestination, DestinationContract,
    DestinationFlags, DestinationOperation, DestinationRegistration, DestinationRuntime,
    DynSecrets, LoadedDestination, ModePair, OperationCapabilities, Prepared, PublishFailure,
    PublishedStream, RunInvocation, RunOutputs, RunResult, StoreAccess, StreamSelection,
};
use runnel_core::execution::{
    BufferedRows, CancellationPort, DestinationBufferMetrics, DestinationRecordSink,
    DestinationSecretPin, ExecutionError, Mode, RecordSink, SecretBackend,
    SelectedStreamDescriptor,
};
use runnel_core::mapping::{OutputIdentity, RecordContext};
use runnel_core::output_contract::RunLoad;
use runnel_core::sources::SourceRunContext;
use runnel_core::{Diagnostic, ValidatedConfiguration};
use serde_json::{Value, json};

use crate::config::{KafkaDestinationConfig, MessageKey, SUPPORTED_FIELDS};
use crate::message::{BatchLimits, OutgoingMessage, encode_message, plan_batches};
use crate::producer::{ProducerFactory, TopicProducer, broker_factory};
use crate::steps;

const DESTINATION_TYPE: &str = "kafka";
/// The first path segment of the receipts a run under a declared control location writes.
pub const KAFKA_COMMIT_PREFIX: &str = "kafka-commits";
/// The cluster part of the target a receipt names. A topic is named by its own name, and the
/// cluster is whatever the bootstrap servers lead to, so this is a fixed word.
const TARGET_CLUSTER: &str = "kafka";
/// The collection part of the target a receipt names.
const TARGET_COLLECTION: &str = "topics";
/// The diagnostic of an unusable document.
const INVALID: &str = "RNL-KAFKA-DESTINATION-INVALID";

fn invalid(path: &str) -> Diagnostic {
    runnel_core::diagnostic(
        INVALID,
        "destination",
        path,
        "Invalid Kafka destination configuration.",
    )
}

struct LoadedKafka(KafkaDestinationConfig);

impl LoadedDestination for LoadedKafka {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn output_identity(&self) -> OutputIdentity {
        OutputIdentity {
            schema: self
                .0
                .schema
                .as_ref()
                .and_then(runnel_core::mapping::schema_document_identity)
                .unwrap_or_else(|| runnel_core::digest::sha256_hex("kafka-any")),
            // A digest, as the commit records require of every identity.
            format: runnel_core::digest::sha256_hex(format!(
                "kafka-json-v1:output-contract-v{}",
                runnel_core::output_contract::CONTRACT_VERSION
            )),
        }
    }

    fn write_mode(&self, source_mode: SourceSyncMode) -> Result<WriteMode, Diagnostic> {
        mode_for(&self.0, source_mode)
    }

    fn contract_mismatch(&self) -> Diagnostic {
        runnel_core::diagnostic(
            INVALID,
            "destination",
            "/schema",
            "Kafka destination output identity does not match.",
        )
    }
}

/// Append, from a full refresh or an incremental selection. A topic cannot hold a committed
/// cursor, so an incremental selection needs a control location in the document (`control`): the
/// document-level check is [`mode_for`], and the static pair here only lets such a document
/// through.
const KAFKA_MODE_PAIRS: &[ModePair] = &[
    ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: WriteMode::Append,
    },
    ModePair {
        source: SourceSyncMode::Incremental,
        destination: WriteMode::Append,
    },
];

/// The write mode of a source mode for this document, or the refusal that names what is missing.
fn mode_for(cfg: &KafkaDestinationConfig, source: SourceSyncMode) -> Result<WriteMode, Diagnostic> {
    if !capabilities().supports_pair(source, cfg.mode) {
        return Err(runnel_core::diagnostic(
            "RNL-SYNC-DESTINATION-INCOMPATIBLE",
            "destination",
            "/write_mode",
            "Kafka destination supports append only.",
        ));
    }
    if source == SourceSyncMode::Incremental && cfg.control.is_none() {
        return Err(runnel_core::diagnostic(
            "RNL-SYNC-DESTINATION-INCOMPATIBLE",
            "destination",
            "/control",
            "An incremental stream needs a control location: a topic holds no cursor, so set control to the store that keeps it (an object store or a directory).",
        ));
    }
    Ok(cfg.mode)
}

fn capabilities() -> OperationCapabilities {
    OperationCapabilities {
        mode_pairs: KAFKA_MODE_PAIRS,
        default_write_mode: Some(WriteMode::Append),
        control_columns: true,
        // One commit unit: the run. Window checkpoints publish with the run.
        checkpoint: destinations::CheckpointBehavior::WithRun,
        checkpoint_write_modes: &[WriteMode::Append],
        unsupported_config_fields: &[],
    }
}

struct KafkaDestinationContract;

impl DestinationContract for KafkaDestinationContract {
    fn storage_requirements(&self) -> destinations::StorageRequirements {
        destinations::StorageRequirements {
            data: destinations::DataStorage::AdapterManaged,
            control: destinations::ControlStorage::AdapterManaged,
        }
    }

    fn capabilities(&self, _: DestinationOperation) -> Option<OperationCapabilities> {
        Some(capabilities())
    }

    fn specification(&self) -> Option<Value> {
        Some(capabilities().constrain_specification(json!({
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["type", "bootstrap_servers", "topic"],
                "properties": {
                    "type": { "const": "kafka" },
                    "bootstrap_servers": {
                        "type": "array",
                        "minItems": 1,
                        "maxItems": 16,
                        "items": { "type": "string", "minLength": 3, "maxLength": 260 }
                    },
                    "topic": { "type": "string", "minLength": 1, "maxLength": 249 },
                    "tls": { "type": "boolean", "default": true },
                    "sasl_mechanism": { "type": "string" },
                    "sasl_username": { "type": "string", "minLength": 1, "maxLength": 256 },
                    "sasl_password_secret": { "type": "string", "maxLength": 512, "secret": true },
                    "message_key": { "type": "string" },
                    "compression": { "type": "string" },
                    "max_message_bytes": { "type": "integer", "minimum": 1024, "maximum": 16_777_216 },
                    "batch_max_records": { "type": "integer", "minimum": 1, "maximum": 10_000 },
                    "batch_max_bytes": { "type": "integer", "minimum": 1024, "maximum": 67_108_864 },
                    "request_timeout_seconds": { "type": "integer", "minimum": 1, "maximum": 300 },
                    "control": { "type": "object" },
                    "control_secret": { "type": "string", "maxLength": 512, "secret": true },
                    "write_mode": { "type": "string" },
                    "schema": { "type": "object" }
                }
            }
        })))
    }

    fn allowed_fields(&self) -> &'static [&'static str] {
        SUPPORTED_FIELDS
    }

    fn validate(&self, value: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let cfg = match KafkaDestinationConfig::parse(value) {
            Ok(cfg) => cfg,
            Err(path) => return vec![invalid(path)],
        };
        let mut errors = Vec::new();
        for stream in streams {
            let source_mode = match stream.sync_mode.as_deref() {
                Some("full_refresh") => SourceSyncMode::FullRefresh,
                Some("incremental") => SourceSyncMode::Incremental,
                _ => continue,
            };
            if let Err(refusal) = mode_for(&cfg, source_mode) {
                errors.push(refusal);
            }
        }
        if let Some(control) = &cfg.control
            && !control.is_available()
        {
            errors.push(runnel_core::diagnostic(
                INVALID,
                "destination",
                "/control/type",
                "The control location names a destination type that this build does not provide or that keeps no control store.",
            ));
        }
        errors
    }

    fn load(&self, value: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        KafkaDestinationConfig::parse(value)
            .map(|cfg| Arc::new(LoadedKafka(cfg)) as Arc<dyn LoadedDestination>)
            .map_err(invalid)
    }
}

/// Why the sending of the batches of a run stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    /// The run was cancelled before the next batch.
    Cancelled,
    /// The brokers did not acknowledge a batch, or the time for the write was spent.
    Failed,
}

/// Send the messages of one stream: the partitions of the topic are asked for first, so a topic
/// that does not exist fails the run before a message is sent, and then each planned batch is sent
/// and acknowledged before the next. `check` runs before each batch and ends the sending when it
/// says so. Returns the number of messages the brokers acknowledged.
///
/// The batches of a run are separate requests: when a later batch fails, the earlier ones stay in
/// the topic, and a retry of the run sends them again. Delivery is therefore at-least-once. Every
/// message carries the record ID of its row, which a retry of the same run derives again for the
/// same row, so a consumer can drop the repeats.
///
/// # Errors
/// [`Stop::Cancelled`] when `check` says so, [`Stop::Failed`] for any failure of the brokers.
pub fn publish_stream(
    producer: &mut dyn TopicProducer,
    cfg: &KafkaDestinationConfig,
    messages: &[OutgoingMessage],
    check: &mut dyn FnMut() -> Result<(), Stop>,
) -> Result<usize, Stop> {
    let partitions = producer.partitions(&cfg.topic).map_err(|failure| {
        steps::note("topic_partitions", failure.reason());
        Stop::Failed
    })?;
    let limits = BatchLimits {
        max_records: cfg.batch_max_records,
        max_bytes: cfg.batch_max_bytes,
    };
    let mut acknowledged = 0_usize;
    for batch in plan_batches(messages, &partitions, limits) {
        check()?;
        let members: Vec<&OutgoingMessage> = batch
            .positions
            .iter()
            .map(|position| &messages[*position])
            .collect();
        producer
            .send(&cfg.topic, batch.partition, &members)
            .map_err(|failure| {
                steps::note("batch_send", failure.reason());
                Stop::Failed
            })?;
        acknowledged += members.len();
    }
    Ok(acknowledged)
}

/// The primary key of each selected stream, by the index of the stream in the source.
fn primary_keys(
    selected: &[SelectedStreamDescriptor],
    message_key: MessageKey,
) -> BTreeMap<usize, Vec<Vec<String>>> {
    selected
        .iter()
        .map(|stream| {
            let paths = match message_key {
                MessageKey::PrimaryKey => stream.primary_key_paths.clone(),
                MessageKey::None => Vec::new(),
            };
            (stream.source_index, paths)
        })
        .collect()
}

/// The messages of a run with no control location: the control values come from one `RunLoad`
/// fixed before the source is read.
struct BufferSink {
    load: RunLoad,
    stream_keys: BTreeMap<usize, String>,
    primary_keys: BTreeMap<usize, Vec<Vec<String>>>,
    max_message_bytes: usize,
    messages_by_stream: BTreeMap<usize, Vec<OutgoingMessage>>,
    held: BufferedRows,
}

impl RecordSink for BufferSink {
    fn page(&mut self, stream: usize, records: &[Value]) -> Result<(), ExecutionError> {
        let entry = self.messages_by_stream.entry(stream).or_default();
        let key = self
            .stream_keys
            .get(&stream)
            .cloned()
            .unwrap_or_else(|| format!("[null,\"stream_{stream}\"]"));
        let primary_key = self
            .primary_keys
            .get(&stream)
            .map_or(&[][..], Vec::as_slice);
        let context = self.load.start_context(&key);
        for record in records {
            let ordinal = entry.len();
            let message = encode_message(
                record,
                &context,
                stream,
                ordinal,
                primary_key,
                self.max_message_bytes,
            )?;
            self.held.hold_bytes(message.encoded_bytes());
            entry.push(message);
        }
        Ok(())
    }

    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.held.metrics()
    }
}

/// The messages of a run that goes through a declared control location: the contract columns come
/// from the context the commit protocol reserved for the run, so a retry of a run derives the same
/// record IDs for the same rows.
struct ControlledSink {
    contexts: BTreeMap<String, RecordContext>,
    stream_keys: BTreeMap<usize, String>,
    primary_keys: BTreeMap<usize, Vec<Vec<String>>>,
    max_message_bytes: usize,
    messages_by_stream: BTreeMap<usize, Vec<OutgoingMessage>>,
    held: BufferedRows,
}

impl RecordSink for ControlledSink {
    fn wants_record_contexts(&self) -> bool {
        true
    }

    fn set_record_contexts(&mut self, contexts: BTreeMap<String, RecordContext>) {
        self.contexts = contexts;
    }

    fn page(&mut self, stream: usize, records: &[Value]) -> Result<(), ExecutionError> {
        let key = self.stream_keys.get(&stream).ok_or(ExecutionError::Sink)?;
        let context = self.contexts.get(key).ok_or(ExecutionError::Sink)?;
        let offset = usize::try_from(context.record_offset).map_err(|_| ExecutionError::Sink)?;
        let primary_key = self
            .primary_keys
            .get(&stream)
            .map_or(&[][..], Vec::as_slice);
        let entry = self.messages_by_stream.entry(stream).or_default();
        for record in records {
            let ordinal = entry
                .len()
                .checked_add(offset)
                .ok_or(ExecutionError::Sink)?;
            let message = encode_message(
                record,
                context,
                stream,
                ordinal,
                primary_key,
                self.max_message_bytes,
            )?;
            self.held.hold_bytes(message.encoded_bytes());
            entry.push(message);
        }
        Ok(())
    }

    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.held.metrics()
    }
}

impl DestinationRecordSink for ControlledSink {
    type Input = BTreeMap<usize, Vec<OutgoingMessage>>;

    fn finish_selected(
        self,
        _: &BTreeMap<usize, runnel_core::commit::CursorCheckpoint>,
    ) -> Result<Self::Input, ExecutionError> {
        Ok(self.messages_by_stream)
    }
}

fn topic_target_ok(target: &ExternalTableRef) -> bool {
    !target.project.is_empty() && target.dataset == TARGET_COLLECTION && !target.table.is_empty()
}

fn target_of(cfg: &KafkaDestinationConfig) -> ExternalTableRef {
    ExternalTableRef {
        project: TARGET_CLUSTER.to_owned(),
        dataset: TARGET_COLLECTION.to_owned(),
        table: cfg.topic.clone(),
    }
}

/// The password of the login, resolved and pinned for the run, when the document has a login. A
/// document with none needs nothing.
fn login_password(
    cfg: &KafkaDestinationConfig,
    secrets: &mut dyn SecretBackend,
) -> Result<(Option<String>, Vec<DestinationSecretPin>), RunFailure> {
    let Some(sasl) = &cfg.sasl else {
        return Ok((None, Vec::new()));
    };
    let resolved = runnel_core::execution::resolve_destination_secret(
        &mut DynSecrets(secrets),
        &sasl.password_secret,
        None,
        Duration::from_secs(10),
    )
    .map_err(|_| {
        steps::note("secret_resolve", "secret_unavailable");
        RunFailure::Execution("secret_unavailable")
    })?;
    let pin = DestinationSecretPin::new(
        "kafka_sasl_password",
        &sasl.password_secret,
        &resolved.version,
    )?;
    Ok((Some(resolved.value), vec![pin]))
}

/// A run whose cursor and receipts are kept in the declared control location. The topic is written
/// first and the pointer second: the pointer moves only after the brokers acknowledged every
/// message of every batch, and a pointer write that fails leaves the batches in the topic and the
/// cursor where it was, so the retry sends them again.
///
/// A batch whose acknowledgement did not arrive ends the run as `destination_write_failed` and
/// moves no cursor. A pointer write whose answer was lost is the shared `commit_outcome_unknown`
/// path of the commit protocol, which the next run settles.
fn run_controlled(
    invocation: RunInvocation<'_>,
    cfg: KafkaDestinationConfig,
    location: &ControlLocation,
    factory: &ProducerFactory,
) -> RunResult {
    let loaded = invocation.loaded;
    let limits = invocation.limits;
    let cancellation: &dyn CancellationPort = invocation.cancellation;
    let mut store = location
        .open(&mut *invocation.secrets, StoreAccess::Create)
        .map_err(RunFailure::Execution)?;
    let (password, pins) = login_password(&cfg, &mut *invocation.secrets)?;
    let selected = loaded.plan.selected_stream_descriptors();
    let sink = ControlledSink {
        contexts: BTreeMap::new(),
        stream_keys: selected
            .iter()
            .map(|stream| (stream.source_index, stream.stream_key.clone()))
            .collect(),
        primary_keys: primary_keys(&selected, cfg.message_key),
        max_message_bytes: cfg.max_message_bytes,
        messages_by_stream: BTreeMap::new(),
        held: BufferedRows::for_run(limits, loaded.plan.resources().memory_bytes),
    };
    let identity = LoadedKafka(cfg.clone()).output_identity();
    let destination = ControlledDestination {
        record_prefix: KAFKA_COMMIT_PREFIX,
        identity,
        schema: cfg.schema.as_ref(),
        pins,
    };
    destinations::run_under_control(
        &mut store,
        invocation,
        destination,
        sink,
        |mut messages, facts, _| {
            let mut producer = factory(&cfg, password.as_deref()).map_err(|failure| {
                steps::note("producer_connect", failure.reason());
                PublishFailure::Rejected("destination_write_failed")
            })?;
            let deadline = Instant::now() + facts.budget;
            // Before each batch: a cancelled run sends no further batch, and neither does a run
            // whose time for the write is spent.
            let mut check = || {
                if cancellation.is_cancelled() {
                    Err(Stop::Cancelled)
                } else if Instant::now() >= deadline {
                    steps::note("batch_send", "timeout");
                    Err(Stop::Failed)
                } else {
                    Ok(())
                }
            };
            let mut published = Vec::with_capacity(selected.len());
            for stream in &selected {
                let rows = messages.remove(&stream.source_index).unwrap_or_default();
                let count =
                    publish_stream(producer.as_mut(), &cfg, &rows, &mut check).map_err(|stop| {
                        match stop {
                            Stop::Cancelled => PublishFailure::Cancelled,
                            Stop::Failed => PublishFailure::Rejected("destination_write_failed"),
                        }
                    })?;
                published.push(PublishedStream {
                    stream_key: stream.stream_key.clone(),
                    target: target_of(&cfg),
                    mode: cfg.mode,
                    source_mode: stream.source_mode,
                    records: count as u64,
                });
            }
            Ok(published)
        },
    )
}

/// The runtime of the destination. A test builds one over a producer of its own.
pub struct KafkaDestinationRuntime {
    factory: ProducerFactory,
}

impl KafkaDestinationRuntime {
    /// The runtime of a build: it produces to the brokers the document names.
    pub fn new() -> Self {
        Self {
            factory: broker_factory(),
        }
    }

    /// A runtime that opens its producers with `factory`.
    pub fn with_producer_factory(factory: ProducerFactory) -> Self {
        Self { factory }
    }
}

impl Default for KafkaDestinationRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl DestinationRuntime for KafkaDestinationRuntime {
    /// Messages already published keep their field names; only the version is recorded.
    fn contract_migration(&self) -> runnel_core::destinations::ContractMigration {
        runnel_core::destinations::ContractMigration::VersionOnly
    }

    fn run(&self, invocation: RunInvocation<'_>, _: Option<&Prepared>) -> RunResult {
        let cfg = destination_config(invocation.loaded)
            .cloned()
            .ok_or(RunFailure::Execution("destination_invalid"))?;
        match cfg.control.clone() {
            Some(location) => run_controlled(invocation, cfg, &location, &self.factory),
            None => run_without_control(invocation, cfg, &self.factory),
        }
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        describe(manifest)
    }
}

/// A full-refresh run with no control location: the messages go to the topic and nothing else is
/// kept.
fn run_without_control(
    invocation: RunInvocation<'_>,
    cfg: KafkaDestinationConfig,
    factory: &ProducerFactory,
) -> RunResult {
    let RunInvocation {
        loaded,
        run_id,
        attempt_id,
        limits,
        http,
        secrets,
        clock,
        cancellation,
        ..
    } = invocation;
    let started_at = clock.now();
    let selected = loaded.plan.selected_stream_descriptors();
    // Validation refuses an incremental selection without a control location. This is the same
    // refusal for a caller that reaches the runtime without it: nothing is kept here that could
    // hold a cursor, so nothing may be read as one.
    if selected
        .iter()
        .any(|stream| stream.source_mode == SourceSyncMode::Incremental)
    {
        return Err(RunFailure::Execution("incremental_unsupported"));
    }
    let (password, _) = login_password(&cfg, &mut *secrets)?;
    let stream_keys: BTreeMap<usize, String> = selected
        .iter()
        .map(|stream| (stream.source_index, stream.stream_key.clone()))
        .collect();
    // The load begins here, after the configuration is read and before the first record.
    let mut sink = BufferSink {
        load: RunLoad::new(
            &loaded.pipeline_id,
            run_id,
            attempt_id,
            started_at,
            clock.now(),
        ),
        stream_keys,
        primary_keys: primary_keys(&selected, cfg.message_key),
        max_message_bytes: cfg.max_message_bytes,
        messages_by_stream: BTreeMap::new(),
        held: BufferedRows::for_run(limits, loaded.plan.resources().memory_bytes),
    };
    let mut dyn_secrets = DynSecrets(secrets);
    let context = SourceRunContext {
        config: loaded.plan.source_config(),
        secret_references: loaded.plan.secret_references(),
        selected_streams: selected.clone(),
        adapter_plan: loaded.plan.source_adapter_plan(),
        committed_cursor_states: BTreeMap::new(),
        limits,
        mode: Mode::Extract,
        allow_incremental: false,
        pins: &loaded.resolver_secret_pins,
        http,
        secrets: &mut dyn_secrets,
        clock,
        sink: &mut sink,
        lease_supervisor: None,
        cancellation: Some(cancellation),
    };
    let _outcome = loaded
        .plan
        .execute_selected_checked(loaded.plan.source_type(), context)
        .map_err(|error| {
            RunFailure::Execution(
                if matches!(
                    error,
                    runnel_core::execution::ExecutionError::QualityCheckFailed
                ) {
                    runnel_core::quality::CODE_CHECK_FAILED
                } else {
                    "source_execution_failed"
                },
            )
        })?;

    let mut producer = factory(&cfg, password.as_deref()).map_err(|failure| {
        steps::note("producer_connect", failure.reason());
        RunFailure::Execution("destination_write_failed")
    })?;
    let mut check = || {
        if cancellation.is_cancelled() {
            Err(Stop::Cancelled)
        } else {
            Ok(())
        }
    };
    let identity = LoadedKafka(cfg.clone()).output_identity();
    let mut external_outputs = Vec::new();
    let mut total_records = 0_u64;
    for stream in &selected {
        let messages = sink
            .messages_by_stream
            .get(&stream.source_index)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let count = publish_stream(producer.as_mut(), &cfg, messages, &mut check).map_err(
            |stop| match stop {
                Stop::Cancelled => RunFailure::Execution("cancelled"),
                Stop::Failed => RunFailure::Execution("destination_write_failed"),
            },
        )?;
        total_records += count as u64;
        external_outputs.push(ExternalCommittedOutput {
            stream: stream.stream_key.clone(),
            identity: identity.clone(),
            target: target_of(&cfg),
            mode: cfg.mode,
            source_mode: stream.source_mode,
            records: count as u64,
            evolution: None,
        });
    }

    let finished_at = clock.now();
    let output_tables = external_outputs.len();
    let manifest = RunManifest {
        source_schema_observations: BTreeMap::new(),
        schema_version: 1,
        pipeline_id: loaded.pipeline_id.clone(),
        run_id: run_id.to_owned(),
        attempt_id: attempt_id.to_owned(),
        status: TerminalStatus::Succeeded,
        created_at: started_at,
        finished_at,
        configuration: ManifestInputs {
            schema_version: 1,
            source_sha256: loaded.report.source_sha256.clone(),
            pipeline_sha256: loaded.report.pipeline_sha256.clone(),
            destination_sha256: loaded.report.destination_sha256.clone(),
            source_type: Some(loaded.source_type.clone()),
            destination_type: DESTINATION_TYPE.to_owned(),
            selected_streams: selected.len(),
            selected_stream_names: selected
                .iter()
                .map(|stream| stream.stream_key.clone())
                .collect(),
            ..ManifestInputs::default()
        },
        counts: ManifestCounts {
            records: total_records,
            output_objects: 0,
            output_tables,
        },
        outputs: Vec::new(),
        external_outputs,
        cursor_boundaries: BTreeMap::new(),
        safe_error_code: None,
        http_error: None,
        execution_failure: None,
        step_failure: None,
        transport_kind: Some(DESTINATION_TYPE.to_owned()),
        destination_buffer_peak_bytes: None,
        memory_estimate: None,
        continuation: BTreeMap::new(),
        ended_by_expiry: false,
        windows_remaining: false,
        partition_states_evicted: 0,
        checkpoint_outputs: Vec::new(),
        dedup_deltas: false,
        run_progress: None,
        idle: None,
        publication_warnings: Vec::new(),
        partition_retries: BTreeMap::new(),
        repair_stop: None,
    };
    Ok((manifest, false))
}

fn describe(manifest: &RunManifest) -> RunOutputs {
    let lines = if manifest.status == TerminalStatus::Succeeded {
        manifest
            .external_outputs
            .iter()
            .map(|output| {
                format!(
                    "Produced {} records to Kafka topic {}",
                    output.records, output.target.table
                )
            })
            .collect()
    } else {
        Vec::new()
    };
    let rows = manifest
        .external_outputs
        .iter()
        .map(|output| {
            json!({
                "stream": output.stream,
                "topic": output.target.table,
                "records": output.records,
            })
        })
        .collect();
    RunOutputs {
        lines,
        json: vec![("kafka_outputs", Value::Array(rows))],
    }
}

/// Register the destination type with the producer of a build.
///
/// # Errors
/// The stable message of the registration the core rejected.
pub fn register_destination() -> Result<(), &'static str> {
    destinations::register(DestinationRegistration {
        destination_type: DESTINATION_TYPE,
        contract: Arc::new(KafkaDestinationContract),
        flags: DestinationFlags {
            skip_previous_object_reads: true,
            retries_expired_runs: true,
            accepts_files: false,
        },
        terminal_records: Some(Arc::new(ControlReceiptReader {
            destination_type: DESTINATION_TYPE,
            record_prefix: KAFKA_COMMIT_PREFIX,
            target_ok: topic_target_ok,
        })),
    })
    .map_err(|_| "Kafka destination contract registration rejected")?;
    destinations::register_runtime(DESTINATION_TYPE, Arc::new(KafkaDestinationRuntime::new()));
    Ok(())
}

/// The settings of the destination a configuration was loaded with.
pub fn destination_config(loaded: &ValidatedConfiguration) -> Option<&KafkaDestinationConfig> {
    loaded
        .external_destination
        .as_ref()?
        .as_any()
        .downcast_ref::<LoadedKafka>()
        .map(|loaded| &loaded.0)
}
