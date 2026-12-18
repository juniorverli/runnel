//! Google Cloud Pub/Sub record destination (`type: pubsub`).
//!
//! Publishes extracted records as base64-encoded JSON payloads with Runnel
//! output contract attributes in bounded batches via `topics:publish`
//! using `HttpPort` and Google ADC (or an explicit bearer token secret).

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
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
    BufferedRows, DestinationBufferMetrics, DestinationRecordSink, DestinationSecretPin,
    ExecutionError, HttpMethod, HttpPort, HttpRequest, Mode, RecordSink,
};
use runnel_core::mapping::{OutputIdentity, RecordContext};
use runnel_core::output_contract::{
    ControlValues, EXTRACTED_AT_COLUMN, GENERATION_ID_COLUMN, LOADED_AT_COLUMN, META_COLUMN,
    RAW_ID_COLUMN, RowInput, RunLoad, canonical_json,
};
use runnel_core::sources::SourceRunContext;
use runnel_core::{Diagnostic, ValidatedConfiguration};
use runnel_gcp_auth::{GoogleAdcTokenProvider, GoogleTokenPort};
use serde_json::{Map, Value, json};

use crate::steps;
use crate::{PUBSUB_API_ROOT, PUBSUB_SCOPE};

const DESTINATION_TYPE: &str = "pubsub";
/// The first path segment of the receipts a run under a declared control location writes.
pub const PUBSUB_COMMIT_PREFIX: &str = "pubsub-commits";
const SUPPORTED_FIELDS: &[&str] = &[
    "type",
    "project",
    "topic",
    "api_root",
    "access_token_secret",
    "batch_size",
    "ordering_key_field",
    "control",
    "control_secret",
    "write_mode",
    "schema",
];

#[derive(Clone, Debug)]
pub struct PubSubDestinationConfig {
    pub project: String,
    pub topic: String,
    pub api_root: String,
    pub access_token_secret: Option<String>,
    pub batch_size: usize,
    pub ordering_key_field: Option<String>,
    /// Where the commit pointer, the cursor and the receipts are kept. A topic holds none of
    /// them, so an incremental selection needs it.
    pub control: Option<ControlLocation>,
    pub mode: WriteMode,
    pub schema: Option<Value>,
}

impl PubSubDestinationConfig {
    pub fn parse(value: &Value) -> Result<Self, &'static str> {
        let obj = value.as_object().ok_or("/")?;
        if obj.keys().any(|k| !SUPPORTED_FIELDS.contains(&k.as_str())) {
            return Err("/");
        }
        let project = value
            .get("project")
            .and_then(Value::as_str)
            .filter(|s| {
                !s.is_empty()
                    && s.len() <= 128
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b':' | b'.'))
            })
            .ok_or("/project")?
            .to_owned();
        let topic = value
            .get("topic")
            .and_then(Value::as_str)
            .filter(|s| {
                !s.is_empty()
                    && s.len() <= 255
                    && s.bytes().all(|b| {
                        b.is_ascii_alphanumeric()
                            || matches!(b, b'-' | b'_' | b'.' | b'~' | b'+' | b'%')
                    })
            })
            .ok_or("/topic")?
            .to_owned();
        let api_root = match value.get("api_root") {
            None => PUBSUB_API_ROOT.to_owned(),
            Some(v) => v
                .as_str()
                .filter(|s| runnel_core::destinations::valid_api_root(s))
                .ok_or("/api_root")?
                .trim_end_matches('/')
                .to_owned(),
        };
        let access_token_secret = match value.get("access_token_secret") {
            None => None,
            Some(v) => Some(
                v.as_str()
                    .filter(|s| s.len() <= 512 && runnel_core::secrets::reference_is_valid(s))
                    .ok_or("/access_token_secret")?
                    .to_owned(),
            ),
        };
        let batch_size = match value.get("batch_size") {
            None => 100usize,
            Some(v) => v
                .as_u64()
                .filter(|n| (1..=1000).contains(n))
                .map(|n| n as usize)
                .ok_or("/batch_size")?,
        };
        let ordering_key_field = match value.get("ordering_key_field") {
            None => None,
            Some(v) => Some(
                v.as_str()
                    .filter(|s| !s.is_empty() && s.len() <= 128 && !s.chars().any(char::is_control))
                    .ok_or("/ordering_key_field")?
                    .to_owned(),
            ),
        };
        let control = ControlLocation::parse(value)?;
        let mode = match value.get("write_mode") {
            None => WriteMode::Append,
            Some(v) => v
                .as_str()
                .and_then(destinations::parse_write_mode)
                .filter(|m| *m == WriteMode::Append)
                .ok_or("/write_mode")?,
        };
        let schema = match value.get("schema") {
            None => None,
            Some(s) if s.get("type").and_then(Value::as_str) == Some("object") => {
                jsonschema::validator_for(s).map_err(|_| "/schema")?;
                Some(s.clone())
            }
            Some(_) => return Err("/schema"),
        };
        Ok(Self {
            project,
            topic,
            api_root,
            access_token_secret,
            batch_size,
            ordering_key_field,
            control,
            mode,
            schema,
        })
    }
}

struct LoadedPubSub(PubSubDestinationConfig);

impl LoadedDestination for LoadedPubSub {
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
                .unwrap_or_else(|| runnel_core::digest::sha256_hex("pubsub-any")),
            // A digest, as the commit records require of every identity.
            format: runnel_core::digest::sha256_hex(format!(
                "pubsub-json-v1:output-contract-v{}",
                runnel_core::output_contract::CONTRACT_VERSION
            )),
        }
    }
    fn write_mode(&self, source_mode: SourceSyncMode) -> Result<WriteMode, Diagnostic> {
        mode_for(&self.0, source_mode)
    }
    fn contract_mismatch(&self) -> Diagnostic {
        runnel_core::diagnostic(
            "RNL-PUBSUB-DESTINATION-INVALID",
            "destination",
            "/schema",
            "Google Cloud Pub/Sub destination output identity does not match.",
        )
    }
}

/// Append, from a full refresh or an incremental selection. A topic cannot hold a committed
/// cursor, so an incremental selection needs a control location in the document (`control`): the
/// document-level check is [`mode_for`], and the static pair here only lets such a document through.
const PUBSUB_MODE_PAIRS: &[ModePair] = &[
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
fn mode_for(
    cfg: &PubSubDestinationConfig,
    source: SourceSyncMode,
) -> Result<WriteMode, Diagnostic> {
    if !capabilities().supports_pair(source, cfg.mode) {
        return Err(runnel_core::diagnostic(
            "RNL-SYNC-DESTINATION-INCOMPATIBLE",
            "destination",
            "/write_mode",
            "Google Cloud Pub/Sub destination supports append only.",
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
        mode_pairs: PUBSUB_MODE_PAIRS,
        default_write_mode: Some(WriteMode::Append),
        control_columns: true,
        // One commit unit: the run. Window checkpoints publish with the run.
        checkpoint: destinations::CheckpointBehavior::WithRun,
        checkpoint_write_modes: &[WriteMode::Append],
        unsupported_config_fields: &[],
    }
}

struct PubSubDestinationContract;

impl DestinationContract for PubSubDestinationContract {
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
                "required": ["type", "project", "topic"],
                "properties": {
                    "type": { "const": "pubsub" },
                    "project": { "type": "string", "minLength": 1, "maxLength": 128 },
                    "topic": { "type": "string", "minLength": 1, "maxLength": 255 },
                    "api_root": { "type": "string", "minLength": 1, "maxLength": 512 },
                    "access_token_secret": { "type": "string", "maxLength": 512, "secret": true },
                    "batch_size": { "type": "integer", "minimum": 1, "maximum": 1000, "default": 100 },
                    "ordering_key_field": { "type": "string", "minLength": 1, "maxLength": 128 },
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
        let cfg = match PubSubDestinationConfig::parse(value) {
            Ok(c) => c,
            Err(path) => {
                return vec![runnel_core::diagnostic(
                    "RNL-PUBSUB-DESTINATION-INVALID",
                    "destination",
                    path,
                    "Invalid Google Cloud Pub/Sub destination configuration.",
                )];
            }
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
                "RNL-PUBSUB-DESTINATION-INVALID",
                "destination",
                "/control/type",
                "The control location names a destination type that this build does not provide or that keeps no control store.",
            ));
        }
        errors
    }

    fn load(&self, value: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        PubSubDestinationConfig::parse(value)
            .map(|c| Arc::new(LoadedPubSub(c)) as Arc<dyn LoadedDestination>)
            .map_err(|path| {
                runnel_core::diagnostic(
                    "RNL-PUBSUB-DESTINATION-INVALID",
                    "destination",
                    path,
                    "Invalid Google Cloud Pub/Sub destination configuration.",
                )
            })
    }
}

/// Encode one record into a Pub/Sub REST message carrying the lossless JSON payload
/// and Runnel output contract attributes. The control values come from `context` (see
/// [`runnel_core::output_contract::RunLoad`]); `record_index` is the record's position in the
/// stream's extraction.
pub fn encode_pubsub_message(
    record: &Value,
    context: &RecordContext,
    stream_index: usize,
    record_index: usize,
    ordering_key_field: Option<&str>,
) -> Result<(Value, ControlValues), ExecutionError> {
    let stream_key = context.stream_key.as_str();
    let canonical = canonical_json(record).map_err(|_| ExecutionError::Response)?;
    let input = RowInput {
        stream_index,
        record_index,
        canonical: &canonical,
        extracted_at: context.extracted_at,
        context: Some(context),
        content_identity: false,
        changes: &[],
    };
    let ctrl = ControlValues::derive(&input).map_err(|_| ExecutionError::Response)?;
    let mut attributes = Map::new();
    attributes.insert(
        RAW_ID_COLUMN.to_owned(),
        Value::String(ctrl.raw_id.to_string()),
    );
    attributes.insert(
        EXTRACTED_AT_COLUMN.to_owned(),
        Value::String(
            ctrl.extracted_at
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        ),
    );
    attributes.insert(
        LOADED_AT_COLUMN.to_owned(),
        Value::String(
            ctrl.loaded_at
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        ),
    );
    // The context always carries a generation; a record without one is refused rather than sent
    // without the attribute.
    let generation_id = ctrl.generation_id.ok_or(ExecutionError::Response)?;
    attributes.insert(
        GENERATION_ID_COLUMN.to_owned(),
        Value::String(generation_id.to_string()),
    );
    attributes.insert(META_COLUMN.to_owned(), Value::String(ctrl.meta.clone()));
    attributes.insert(
        "runnel_stream".to_owned(),
        Value::String(stream_key.to_owned()),
    );
    let data = base64::engine::general_purpose::STANDARD.encode(ctrl.payload.as_bytes());
    let mut msg = json!({
        "data": data,
        "attributes": attributes,
    });
    if let Some(field) = ordering_key_field
        && let Some(val) = record.get(field)
        && !val.is_null()
    {
        let key = val
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| val.to_string());
        if !key.is_empty() {
            msg["orderingKey"] = Value::String(key);
        }
    }
    Ok((msg, ctrl))
}

/// Publish a slice of encoded Pub/Sub messages in batches via `topics:publish`.
///
/// A batch counts as published only when the service answers with one message ID for each
/// message of the batch. The batches of a run are separate requests: when a later batch fails,
/// the earlier ones stay published, and a retry of the run sends them again. Publication is
/// therefore at-least-once. Each message carries the record ID of its row in the
/// `_runnel_raw_id` attribute, which a retry of the same run derives again for the same row, so
/// a subscriber can drop the repeats.
pub fn publish_batches(
    http: &mut dyn HttpPort,
    cfg: &PubSubDestinationConfig,
    bearer_token: &str,
    messages: &[Value],
    max_response_bytes: usize,
) -> Result<usize, ExecutionError> {
    let url = format!(
        "{}/projects/{}/topics/{}:publish",
        cfg.api_root, cfg.project, cfg.topic
    );
    let mut headers = BTreeMap::new();
    headers.insert("Authorization".to_owned(), format!("Bearer {bearer_token}"));
    headers.insert("Content-Type".to_owned(), "application/json".to_owned());

    let mut published = 0usize;
    for chunk in messages.chunks(cfg.batch_size.max(1)) {
        let body = serde_json::to_vec(&json!({ "messages": chunk }))
            .map_err(|_| ExecutionError::Configuration)?;
        let req = HttpRequest {
            method: HttpMethod::Post,
            url: url.clone(),
            headers: headers.clone(),
            body: Some(body),
            json_rpc_id: None,
            transport: Default::default(),
        };
        let resp = http
            .send(&req, max_response_bytes, Duration::from_secs(30))
            .inspect_err(|error| steps::note_port_error("batch_publish", error))?;
        if !(200..300).contains(&resp.status) {
            steps::note_answer("batch_publish", resp.status);
            return Err(ExecutionError::Http);
        }
        // The service confirms a batch with one ID per message, in request order. Anything else
        // is not a confirmation of this batch.
        let confirmed = serde_json::from_slice::<Value>(&resp.body)
            .ok()
            .and_then(|answer| {
                answer
                    .get("messageIds")
                    .and_then(Value::as_array)
                    .map(|ids| {
                        ids.len() == chunk.len()
                            && ids
                                .iter()
                                .all(|id| id.as_str().is_some_and(|id| !id.is_empty()))
                    })
            })
            .unwrap_or(false);
        if !confirmed {
            steps::note("batch_publish", "unconfirmed");
            return Err(ExecutionError::Response);
        }
        published += chunk.len();
    }
    Ok(published)
}

struct BufferSink {
    load: RunLoad,
    stream_keys: BTreeMap<usize, String>,
    ordering_key_field: Option<String>,
    messages_by_stream: BTreeMap<usize, Vec<Value>>,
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
        let context = self.load.start_context(&key);
        for record in records {
            let ordinal = entry.len();
            let (msg, _) = encode_pubsub_message(
                record,
                &context,
                stream,
                ordinal,
                self.ordering_key_field.as_deref(),
            )?;
            self.held.hold(&msg);
            entry.push(msg);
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
    contexts: BTreeMap<String, runnel_core::mapping::RecordContext>,
    stream_keys: BTreeMap<usize, String>,
    ordering_key_field: Option<String>,
    messages_by_stream: BTreeMap<usize, Vec<Value>>,
    held: BufferedRows,
}

impl RecordSink for ControlledSink {
    fn wants_record_contexts(&self) -> bool {
        true
    }

    fn set_record_contexts(
        &mut self,
        contexts: BTreeMap<String, runnel_core::mapping::RecordContext>,
    ) {
        self.contexts = contexts;
    }

    fn page(&mut self, stream: usize, records: &[Value]) -> Result<(), ExecutionError> {
        let key = self.stream_keys.get(&stream).ok_or(ExecutionError::Sink)?;
        let context = self.contexts.get(key).ok_or(ExecutionError::Sink)?;
        let offset = usize::try_from(context.record_offset).map_err(|_| ExecutionError::Sink)?;
        let entry = self.messages_by_stream.entry(stream).or_default();
        for record in records {
            let ordinal = entry
                .len()
                .checked_add(offset)
                .ok_or(ExecutionError::Sink)?;
            let (message, _) = encode_pubsub_message(
                record,
                context,
                stream,
                ordinal,
                self.ordering_key_field.as_deref(),
            )?;
            self.held.hold(&message);
            entry.push(message);
        }
        Ok(())
    }

    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.held.metrics()
    }
}

impl DestinationRecordSink for ControlledSink {
    type Input = BTreeMap<usize, Vec<Value>>;

    fn finish_selected(
        self,
        _: &BTreeMap<usize, runnel_core::commit::CursorCheckpoint>,
    ) -> Result<Self::Input, ExecutionError> {
        Ok(self.messages_by_stream)
    }
}

fn topic_target_ok(target: &ExternalTableRef) -> bool {
    !target.project.is_empty() && target.dataset == "topics" && !target.table.is_empty()
}

/// A run whose cursor and receipts are kept in the declared control location. The topic is written
/// first and the pointer second, so a pointer write that fails leaves the batches published and the
/// cursor where it was: the retry publishes them again.
fn run_controlled(
    invocation: RunInvocation<'_>,
    cfg: PubSubDestinationConfig,
    location: &ControlLocation,
) -> RunResult {
    let loaded = invocation.loaded;
    let limits = invocation.limits;
    let mut store = location
        .open(&mut *invocation.secrets, StoreAccess::Create)
        .map_err(RunFailure::Execution)?;
    let mut pins = Vec::new();
    let access_token = match &cfg.access_token_secret {
        None => None,
        Some(reference) => {
            let resolved = runnel_core::execution::resolve_destination_secret(
                &mut DynSecrets(&mut *invocation.secrets),
                reference,
                None,
                Duration::from_secs(10),
            )
            .map_err(|_| {
                steps::note("secret_resolve", "secret_unavailable");
                RunFailure::Execution("secret_unavailable")
            })?;
            pins.push(DestinationSecretPin::new(
                "pubsub_access_token",
                reference,
                &resolved.version,
            )?);
            Some(resolved.value)
        }
    };
    let selected = loaded.plan.selected_stream_descriptors();
    let sink = ControlledSink {
        contexts: BTreeMap::new(),
        stream_keys: selected
            .iter()
            .map(|s| (s.source_index, s.stream_key.clone()))
            .collect(),
        ordering_key_field: cfg.ordering_key_field.clone(),
        messages_by_stream: BTreeMap::new(),
        held: BufferedRows::for_run(limits, loaded.plan.resources().memory_bytes),
    };
    let identity = LoadedPubSub(cfg.clone()).output_identity();
    let destination = ControlledDestination {
        record_prefix: PUBSUB_COMMIT_PREFIX,
        identity,
        schema: cfg.schema.as_ref(),
        pins,
    };
    destinations::run_under_control(
        &mut store,
        invocation,
        destination,
        sink,
        |mut messages, _, http| {
            let token = match access_token {
                Some(token) => token,
                None => {
                    let mut provider = GoogleAdcTokenProvider::with_scopes(&[PUBSUB_SCOPE]);
                    provider
                        .access_token(Duration::from_secs(10))
                        .map_err(|_| {
                            steps::note("credential_obtain", "secret_unavailable");
                            PublishFailure::Rejected("secret_unavailable")
                        })?
                        .expose_to_authorization_header()
                        .to_owned()
                }
            };
            let mut published = Vec::with_capacity(selected.len());
            for stream in &selected {
                let rows = messages.remove(&stream.source_index).unwrap_or_default();
                let count = publish_batches(http, &cfg, &token, &rows, limits.response_bytes)
                    .map_err(|_| PublishFailure::Rejected("destination_write_failed"))?;
                published.push(PublishedStream {
                    stream_key: stream.stream_key.clone(),
                    target: ExternalTableRef {
                        project: cfg.project.clone(),
                        dataset: "topics".to_owned(),
                        table: cfg.topic.clone(),
                    },
                    mode: cfg.mode,
                    source_mode: stream.source_mode,
                    records: count as u64,
                });
            }
            Ok(published)
        },
    )
}

pub struct PubSubDestinationRuntime;

impl DestinationRuntime for PubSubDestinationRuntime {
    /// Messages already published keep their field names; only the version is recorded.
    fn contract_migration(&self) -> runnel_core::destinations::ContractMigration {
        runnel_core::destinations::ContractMigration::VersionOnly
    }

    fn run(&self, invocation: RunInvocation<'_>, _: Option<&Prepared>) -> RunResult {
        let cfg = destination_config(invocation.loaded)
            .cloned()
            .ok_or(RunFailure::Execution("destination_invalid"))?;
        match cfg.control.clone() {
            Some(location) => run_controlled(invocation, cfg, &location),
            None => run_without_control(invocation, cfg),
        }
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        describe(manifest)
    }
}

/// A full-refresh run with no control location: the rows go to the topic and nothing else is
/// kept, as before the control location existed.
fn run_without_control(invocation: RunInvocation<'_>, cfg: PubSubDestinationConfig) -> RunResult {
    {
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
        // Validation refuses an incremental selection without a control location. This is the
        // same refusal for a caller that reaches the runtime without it: nothing is kept here
        // that could hold a cursor, so nothing may be read as one.
        if selected
            .iter()
            .any(|s| s.source_mode == SourceSyncMode::Incremental)
        {
            return Err(RunFailure::Execution("incremental_unsupported"));
        }
        let stream_keys: BTreeMap<usize, String> = selected
            .iter()
            .map(|s| (s.source_index, s.stream_key.clone()))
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
            ordering_key_field: cfg.ordering_key_field.clone(),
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

        let bearer_token = if let Some(secret_ref) = &cfg.access_token_secret {
            let resolved = runnel_core::execution::resolve_destination_secret(
                &mut dyn_secrets,
                secret_ref,
                None,
                Duration::from_secs(10),
            )
            .map_err(|_| {
                steps::note("secret_resolve", "secret_unavailable");
                RunFailure::Execution("secret_unavailable")
            })?;
            resolved.value
        } else {
            let mut provider = GoogleAdcTokenProvider::with_scopes(&[PUBSUB_SCOPE]);
            let tok = provider
                .access_token(Duration::from_secs(10))
                .map_err(|_| {
                    steps::note("credential_obtain", "secret_unavailable");
                    RunFailure::Execution("secret_unavailable")
                })?;
            tok.expose_to_authorization_header().to_owned()
        };

        let identity = LoadedPubSub(cfg.clone()).output_identity();
        let mut external_outputs = Vec::new();
        let mut total_records = 0u64;
        for s in &selected {
            let msgs = sink
                .messages_by_stream
                .get(&s.source_index)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let count = publish_batches(http, &cfg, &bearer_token, msgs, limits.response_bytes)
                .map_err(|_| RunFailure::Execution("destination_write_failed"))?;
            total_records += count as u64;
            external_outputs.push(ExternalCommittedOutput {
                stream: s.stream_key.clone(),
                identity: identity.clone(),
                target: ExternalTableRef {
                    project: cfg.project.clone(),
                    dataset: "topics".to_owned(),
                    table: cfg.topic.clone(),
                },
                mode: cfg.mode,
                source_mode: s.source_mode,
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
                selected_stream_names: selected.iter().map(|s| s.stream_key.clone()).collect(),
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
            transport_kind: Some("pubsub".to_owned()),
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
}

fn describe(manifest: &RunManifest) -> RunOutputs {
    {
        let lines = if manifest.status == TerminalStatus::Succeeded {
            manifest
                .external_outputs
                .iter()
                .map(|o| {
                    format!(
                        "Published {} records to Pub/Sub topic projects/{}/topics/{}",
                        o.records, o.target.project, o.target.table
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        let rows = manifest
            .external_outputs
            .iter()
            .map(|o| {
                json!({
                    "stream": o.stream,
                    "project": o.target.project,
                    "topic": o.target.table,
                    "records": o.records,
                })
            })
            .collect();
        RunOutputs {
            lines,
            json: vec![("pubsub_outputs", Value::Array(rows))],
        }
    }
}

pub fn register_destination() -> Result<(), &'static str> {
    destinations::register(DestinationRegistration {
        destination_type: DESTINATION_TYPE,
        contract: Arc::new(PubSubDestinationContract),
        flags: DestinationFlags {
            skip_previous_object_reads: true,
            retries_expired_runs: true,
            accepts_files: false,
        },
        terminal_records: Some(Arc::new(ControlReceiptReader {
            destination_type: DESTINATION_TYPE,
            record_prefix: PUBSUB_COMMIT_PREFIX,
            target_ok: topic_target_ok,
        })),
    })
    .map_err(|_| "Pub/Sub destination contract registration rejected")?;
    destinations::register_runtime(DESTINATION_TYPE, Arc::new(PubSubDestinationRuntime));
    Ok(())
}

pub fn destination_config(loaded: &ValidatedConfiguration) -> Option<&PubSubDestinationConfig> {
    loaded
        .external_destination
        .as_ref()?
        .as_any()
        .downcast_ref::<LoadedPubSub>()
        .map(|l| &l.0)
}
