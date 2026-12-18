//! Zero-I/O `/dev/null` destination (`type: devnull`).
//!
//! Exercises full source extraction and output-contract derivation while discarding records.
//! Useful for throughput benchmarking, dry runs of a whole flow, and source/contract verification.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

use runnel_core::commit::{
    ManifestCounts, ManifestInputs, RunFailure, RunManifest, SourceSyncMode, TerminalStatus,
    WriteMode,
};
use runnel_core::destinations::{
    self, DestinationContract, DestinationFlags, DestinationOperation, DestinationRegistration,
    DestinationRuntime, DynSecrets, LoadedDestination, ModePair, OperationCapabilities, Prepared,
    RunInvocation, RunOutputs, RunResult, StreamSelection,
};
use runnel_core::execution::{ExecutionError, Mode, RecordSink};
use runnel_core::mapping::OutputIdentity;
use runnel_core::output_contract::{ControlValues, RowInput, RunLoad, canonical_json};
use runnel_core::sources::{SourceRunContext, execute_selected};
use runnel_core::{Diagnostic, ValidatedConfiguration};
use serde_json::{Value, json};

const DESTINATION_TYPE: &str = "devnull";
const SUPPORTED_FIELDS: &[&str] = &[
    "type",
    "logging",
    "test_destination_type",
    "write_mode",
    "schema",
];

#[derive(Clone, Debug)]
pub struct DevNullConfig {
    pub logging: bool,
    pub mode: WriteMode,
    pub schema: Option<Value>,
}

impl DevNullConfig {
    pub fn parse(value: &Value) -> Result<Self, &'static str> {
        let obj = value.as_object().ok_or("/")?;
        if obj.keys().any(|k| !SUPPORTED_FIELDS.contains(&k.as_str())) {
            return Err("/");
        }
        let logging_flag = match value.get("logging") {
            None => false,
            Some(v) => v.as_bool().ok_or("/logging")?,
        };
        let test_type = match value.get("test_destination_type") {
            None => "silent",
            Some(v) => v
                .as_str()
                .filter(|s| matches!(*s, "silent" | "logging"))
                .ok_or("/test_destination_type")?,
        };
        let mode = match value.get("write_mode") {
            None => WriteMode::Append,
            Some(v) => v
                .as_str()
                .and_then(destinations::parse_write_mode)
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
            logging: logging_flag || test_type == "logging",
            mode,
            schema,
        })
    }
}

struct LoadedDevNull(DevNullConfig);

impl LoadedDestination for LoadedDevNull {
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
                .unwrap_or_else(|| "devnull-any".to_owned()),
            format: format!(
                "devnull:output-contract-v{}",
                runnel_core::output_contract::CONTRACT_VERSION
            ),
        }
    }
    fn write_mode(&self, mode: SourceSyncMode) -> Result<WriteMode, Diagnostic> {
        if capabilities().supports_pair(mode, self.0.mode) {
            Ok(self.0.mode)
        } else {
            Err(runnel_core::diagnostic(
                "RNL-SYNC-DESTINATION-INCOMPATIBLE",
                "destination",
                "/write_mode",
                "Devnull supports full_refresh with append, overwrite or overwrite_deduped. It keeps no cursor, so it refuses incremental.",
            ))
        }
    }
    fn contract_mismatch(&self) -> Diagnostic {
        runnel_core::diagnostic(
            "RNL-DEVNULL-DESTINATION-INVALID",
            "destination",
            "/schema",
            "Devnull destination output identity does not match.",
        )
    }
}

/// Only full refresh, with every write mode a full refresh pairs with. Nothing is stored here, so
/// there is no committed cursor to resume from: an incremental selection is refused at validation
/// instead of reading the same range again on every run.
const DEVNULL_MODE_PAIRS: &[ModePair] = &[
    ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: WriteMode::Append,
    },
    ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: WriteMode::Overwrite,
    },
    ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: WriteMode::OverwriteDeduped,
    },
];

fn capabilities() -> OperationCapabilities {
    OperationCapabilities {
        mode_pairs: DEVNULL_MODE_PAIRS,
        default_write_mode: Some(WriteMode::Append),
        // Devnull derives the control values of every row and discards the row, so no row carries them.
        control_columns: false,
        checkpoint: destinations::CheckpointBehavior::Unsupported,
        checkpoint_write_modes: &[],
        unsupported_config_fields: &[],
    }
}

struct DevNullContract;

impl DestinationContract for DevNullContract {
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
                "properties": {
                    "type": { "const": "devnull" },
                    "logging": { "type": "boolean", "default": false },
                    "test_destination_type": { "type": "string", "enum": ["silent", "logging"], "default": "silent" },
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
        let cfg = match DevNullConfig::parse(value) {
            Ok(c) => c,
            Err(path) => {
                return vec![runnel_core::diagnostic(
                    "RNL-DEVNULL-DESTINATION-INVALID",
                    "destination",
                    path,
                    "Invalid devnull destination configuration.",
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
            if !capabilities().supports_pair(source_mode, cfg.mode) {
                errors.push(runnel_core::diagnostic(
                    "RNL-SYNC-DESTINATION-INCOMPATIBLE",
                    "destination",
                    "/write_mode",
                    "Devnull supports full_refresh with append, overwrite or overwrite_deduped. It keeps no cursor, so it refuses incremental.",
                ));
            }
        }
        errors
    }

    fn load(&self, value: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        DevNullConfig::parse(value)
            .map(|c| Arc::new(LoadedDevNull(c)) as Arc<dyn LoadedDestination>)
            .map_err(|path| {
                runnel_core::diagnostic(
                    "RNL-DEVNULL-DESTINATION-INVALID",
                    "destination",
                    path,
                    "Invalid devnull destination configuration.",
                )
            })
    }
}

/// Sink that validates output contract derivation for every row and discards the data.
pub struct DevNullSink {
    /// The load of the run: its identity, start instant, load instant and attempt. Devnull keeps
    /// no state, so the generation is the one [`RunLoad::start_generation`] gives.
    pub load: RunLoad,
    pub stream_keys: BTreeMap<usize, String>,
    pub logging: bool,
    pub records_by_stream: BTreeMap<usize, u64>,
    pub bytes_processed: u64,
    pub last_control_values: Option<ControlValues>,
}

impl DevNullSink {
    pub fn process_record(&mut self, stream: usize, record: &Value) -> Result<(), ExecutionError> {
        let canonical = canonical_json(record).map_err(|_| ExecutionError::Response)?;
        let ordinal = *self.records_by_stream.get(&stream).unwrap_or(&0) as usize;
        let stream_key = self
            .stream_keys
            .get(&stream)
            .cloned()
            .unwrap_or_else(|| format!("[null,\"stream_{stream}\"]"));
        let ctx = self.load.start_context(&stream_key);
        let input = RowInput {
            stream_index: stream,
            record_index: ordinal,
            canonical: &canonical,
            extracted_at: self.load.extracted_at(),
            context: Some(&ctx),
            content_identity: false,
            changes: &[],
        };
        let derived = ControlValues::derive(&input).map_err(|_| ExecutionError::Response)?;
        self.bytes_processed = self
            .bytes_processed
            .saturating_add(derived.payload.len() as u64);
        self.last_control_values = Some(derived);
        *self.records_by_stream.entry(stream).or_insert(0) += 1;
        Ok(())
    }
}

impl RecordSink for DevNullSink {
    fn page(&mut self, stream: usize, records: &[Value]) -> Result<(), ExecutionError> {
        for record in records {
            self.process_record(stream, record)?;
        }
        Ok(())
    }

    fn owned_page(&mut self, stream: usize, records: Vec<Value>) -> Result<(), ExecutionError> {
        for record in &records {
            self.process_record(stream, record)?;
        }
        Ok(())
    }
}

pub struct DevNullRuntime;

impl DestinationRuntime for DevNullRuntime {
    /// It stores nothing, so only the version is recorded.
    fn contract_migration(&self) -> runnel_core::destinations::ContractMigration {
        runnel_core::destinations::ContractMigration::VersionOnly
    }

    fn run(&self, invocation: RunInvocation<'_>, _: Option<&Prepared>) -> RunResult {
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
        let cfg = loaded
            .external_destination
            .as_ref()
            .and_then(|d| d.as_any().downcast_ref::<LoadedDevNull>())
            .map(|l| l.0.clone())
            .ok_or(RunFailure::Execution("destination_invalid"))?;

        let started_at = clock.now();
        let selected = loaded.plan.selected_stream_descriptors();
        // Validation refuses an incremental selection. This is the same refusal for a caller that
        // reaches the runtime without it: no cursor is kept here, so nothing may be read as one.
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
        let selected_count = stream_keys.len();
        let selected_names: Vec<String> = stream_keys.values().cloned().collect();
        // The load begins here, after the configuration is read and before the first record.
        let mut sink = DevNullSink {
            load: RunLoad::new(
                &loaded.pipeline_id,
                run_id,
                attempt_id,
                started_at,
                clock.now(),
            ),
            stream_keys,
            logging: cfg.logging,
            records_by_stream: BTreeMap::new(),
            bytes_processed: 0,
            last_control_values: None,
        };
        let mut dyn_secrets = DynSecrets(secrets);
        let context = SourceRunContext {
            config: loaded.plan.source_config(),
            secret_references: loaded.plan.secret_references(),
            selected_streams: selected,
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
        let _outcome = execute_selected(&loaded.plan, loaded.plan.source_type(), context)
            .map_err(|_| RunFailure::Execution("source_execution_failed"))?;
        if sink.logging {
            for (idx, count) in &sink.records_by_stream {
                eprintln!("devnull stream={idx} records={count}");
            }
        }
        let total_records: u64 = sink.records_by_stream.values().sum();
        let finished_at = clock.now();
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
                selected_streams: selected_count,
                selected_stream_names: selected_names,
                ..ManifestInputs::default()
            },
            counts: ManifestCounts {
                records: total_records,
                output_objects: 0,
                output_tables: 0,
            },
            outputs: Vec::new(),
            external_outputs: Vec::new(),
            cursor_boundaries: BTreeMap::new(),
            safe_error_code: None,
            http_error: None,
            execution_failure: None,
            step_failure: None,
            transport_kind: Some("devnull".to_owned()),
            destination_buffer_peak_bytes: Some(0),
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

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        let lines = if manifest.status == TerminalStatus::Succeeded {
            vec![format!(
                "Discarded {} records to devnull",
                manifest.counts.records
            )]
        } else {
            Vec::new()
        };
        RunOutputs {
            lines,
            json: vec![(
                "devnull_summary",
                json!({
                    "records": manifest.counts.records,
                }),
            )],
        }
    }
}

pub fn register_devnull() -> Result<(), &'static str> {
    destinations::register(DestinationRegistration {
        destination_type: DESTINATION_TYPE,
        contract: Arc::new(DevNullContract),
        flags: DestinationFlags {
            skip_previous_object_reads: true,
            retries_expired_runs: true,
            accepts_files: false,
        },
        terminal_records: None,
    })
    .map_err(|_| "devnull contract registration rejected")?;
    destinations::register_runtime(DESTINATION_TYPE, Arc::new(DevNullRuntime));
    Ok(())
}

pub fn devnull_config(loaded: &ValidatedConfiguration) -> Option<&DevNullConfig> {
    loaded
        .external_destination
        .as_ref()?
        .as_any()
        .downcast_ref::<LoadedDevNull>()
        .map(|l| &l.0)
}
