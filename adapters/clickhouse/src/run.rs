//! ClickHouse run orchestration.

use crate::client::ClickHouseClient;
use crate::config::{LoadedClickHouse, destination_config};
use crate::control::{
    ClickHouseControlStore, CursorRecord, Lease, PriorPublication, STATUS_SUCCEEDED,
    prior_publication,
};
use crate::publish::{PublishedStream, Publisher, StreamRows};
use crate::sink::{contract_columns, encode_clickhouse_row};
use crate::types::{ClickHouseColumn, map_json_schema_type};
use runnel_core::commit::{
    CommitError, ExternalCommittedOutput, ExternalTableRef, LeasePolicy, ManifestCounts,
    ManifestInputs, RunFailure, RunManifest, SourceSyncMode, TerminalStatus, WriteMode,
};
use runnel_core::destinations::{
    DestinationRuntime, DynSecrets, LoadedDestination, Prepared, RunInvocation, RunOutputs,
    RunResult,
};
use runnel_core::execution::{
    BufferedRows, DestinationBufferMetrics, ExecutionError, LeaseSupervisor, Mode, RecordSink,
};
use runnel_core::output_contract::RunLoad;
use runnel_core::sources::SourceRunContext;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

pub fn clickhouse_run_lease_policy(run_deadline_seconds: u64) -> Result<LeasePolicy, CommitError> {
    LeasePolicy::new(
        Duration::from_secs(run_deadline_seconds.saturating_add(60)),
        Duration::from_secs(10),
        Duration::from_secs(2),
        Duration::from_secs(run_deadline_seconds),
        Duration::from_secs(10),
    )
}

struct ClickHouseBufferSink {
    load: RunLoad,
    /// The generation of each stream, read from the control table before the source is read.
    generations: BTreeMap<usize, i64>,
    stream_keys: BTreeMap<usize, String>,
    data_columns: Vec<String>,
    rows_by_stream: BTreeMap<usize, Vec<Value>>,
    held: BufferedRows,
}

impl RecordSink for ClickHouseBufferSink {
    fn page(&mut self, stream: usize, records: &[Value]) -> Result<(), ExecutionError> {
        let stream_key = self
            .stream_keys
            .get(&stream)
            .cloned()
            .unwrap_or_else(|| format!("[null,\"stream_{stream}\"]"));
        let generation = *self.generations.get(&stream).ok_or(ExecutionError::Sink)?;
        let context = self.load.context(&stream_key, generation);
        let bucket = self.rows_by_stream.entry(stream).or_default();
        for record in records {
            let ordinal = bucket.len();
            let (row, _) =
                encode_clickhouse_row(record, &self.data_columns, &context, stream, ordinal)?;
            self.held.hold(&row);
            bucket.push(row);
        }
        Ok(())
    }

    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.held.metrics()
    }

    fn owned_page(&mut self, stream: usize, records: Vec<Value>) -> Result<(), ExecutionError> {
        self.page(stream, &records)
    }
}

/// Hands the source the occurrence counts of the records at the committed cursor, so a record the
/// previous run published at the cursor instant is not published again. It holds no lease: the
/// lease of this destination is the claim in the control table, which the run renews itself.
struct CommittedBoundary(BTreeMap<usize, BTreeMap<String, u32>>);

impl LeaseSupervisor for CommittedBoundary {
    fn take_cursor_boundary(&mut self, index: usize) -> BTreeMap<String, u32> {
        self.0.remove(&index).unwrap_or_default()
    }

    fn before_effect(&mut self, _: chrono::DateTime<chrono::Utc>) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn bound_timeout(
        &self,
        _: chrono::DateTime<chrono::Utc>,
        timeout: Duration,
    ) -> Result<Duration, ExecutionError> {
        Ok(timeout)
    }

    fn record_secret_versions(
        &mut self,
        _: &BTreeMap<String, String>,
        _: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), ExecutionError> {
        Ok(())
    }
}

pub struct ClickHouseRuntime;

impl ClickHouseRuntime {
    /// The run, before a failure is noted under its step; see [`DestinationRuntime::run`].
    fn run_unnoted(invocation: RunInvocation<'_>) -> RunResult {
        let RunInvocation {
            loaded,
            run_id,
            attempt_id,
            owner,
            deadline_seconds,
            limits,
            http,
            secrets,
            clock,
            cancellation,
            ..
        } = invocation;
        let config = destination_config(loaded)
            .cloned()
            .ok_or(RunFailure::Execution("destination_invalid"))?;
        let write_mode = WriteMode::parse(&config.write_mode)
            .ok_or(RunFailure::Execution("destination_invalid"))?;

        let started_at = clock.now();
        let selected = loaded.plan.selected_stream_descriptors();
        let stream_keys: BTreeMap<usize, String> = selected
            .iter()
            .map(|s| (s.source_index, s.stream_key.clone()))
            .collect();

        let mut columns = Vec::new();
        let mut data_columns = Vec::new();
        if let Some(props) = config.schema.get("properties").and_then(Value::as_object) {
            for (name, prop_schema) in props {
                let ty = map_json_schema_type(prop_schema, config.use_json_type)
                    .map_err(|_| RunFailure::Execution("destination_invalid"))?;
                columns.push(ClickHouseColumn {
                    name: name.clone(),
                    ty,
                });
                data_columns.push(name.clone());
            }
        }
        columns.extend(contract_columns(config.use_json_type));

        // An incremental stream appends: a replacement would drop the rows an earlier run kept.
        let incremental = selected
            .iter()
            .any(|stream| stream.source_mode == SourceSyncMode::Incremental);
        if incremental && write_mode != WriteMode::Append {
            return Err(RunFailure::Execution("destination_invalid"));
        }

        let mut dyn_secrets = DynSecrets(secrets);
        let client = ClickHouseClient::from_secrets(
            &config.url,
            &config.database,
            &config.user_secret,
            &config.password_secret,
            &mut dyn_secrets,
        )
        .map_err(RunFailure::Execution)?;

        // A table that still has a column an earlier contract version named is not written to.
        crate::contract_migration::require_current_columns(
            &client,
            http,
            &config.database,
            &config.table_prefix,
            stream_keys.values().map(String::as_str),
        )?;
        let control = ClickHouseControlStore::new(&config.database, &config.table_prefix);
        control
            .ensure_tables(&client, http)
            .map_err(RunFailure::Execution)?;

        // One run of a pipeline at a time, as far as the server allows; see
        // `ClickHouseControlStore::acquire_lease`. The claim outlasts the run deadline.
        let lease = Lease {
            pipeline_id: loaded.pipeline_id.clone(),
            run_id: run_id.to_owned(),
            attempt_id: attempt_id.to_owned(),
            owner: owner.to_owned(),
            ttl_ms: deadline_seconds.saturating_add(60).saturating_mul(1000),
        };
        control
            .acquire_lease(&client, http, &lease)
            .map_err(RunFailure::Execution)?;

        let identity = LoadedClickHouse {
            config: config.clone(),
        }
        .output_identity();
        let outcome = (|| -> Result<Vec<PublishedStream>, RunFailure> {
            let has_terminal = control
                .has_terminal_record(&client, http, &loaded.pipeline_id, run_id)
                .map_err(RunFailure::Execution)?;
            if has_terminal {
                // A run that already recorded its success published every stream: nothing is
                // read again, and the streams it published are read from its markers.
                let markers = control
                    .publication_markers(&client, http, &loaded.pipeline_id, run_id)
                    .map_err(RunFailure::Execution)?;
                return selected
                    .iter()
                    .map(
                        |stream| match prior_publication(&markers, &stream.stream_key) {
                            PriorPublication::Published(marker) => Ok(PublishedStream {
                                stream_key: stream.stream_key.clone(),
                                target_table: marker.target_table,
                                records: marker.rows,
                            }),
                            _ => Err(RunFailure::Execution("control_state_invalid")),
                        },
                    )
                    .collect();
            }
            // The load begins here: the generation of each stream comes from the control table,
            // and the load instant is read once, after the control state is read and before the
            // first record is encoded.
            let mut generations = BTreeMap::new();
            for stream in &selected {
                let generation = control
                    .stream_generation(
                        &client,
                        http,
                        &loaded.pipeline_id,
                        run_id,
                        &stream.stream_key,
                    )
                    .map_err(RunFailure::Execution)?;
                generations.insert(stream.source_index, generation);
            }
            // The committed cursor of every incremental stream is read from the markers of the
            // control table before the source is read.
            let mut committed_cursor_states = BTreeMap::new();
            let mut boundaries = BTreeMap::new();
            // The cursors the markers hold now, so the marker of a changed cursor keeps the one it
            // replaces in its `previous` slot.
            let mut stored_cursors = BTreeMap::new();
            for stream in selected
                .iter()
                .filter(|stream| stream.source_mode == SourceSyncMode::Incremental)
            {
                let Some(record) = control
                    .committed_cursor(
                        &client,
                        http,
                        &loaded.pipeline_id,
                        run_id,
                        &stream.stream_key,
                    )
                    .map_err(RunFailure::Execution)?
                else {
                    continue;
                };
                stored_cursors.insert(stream.source_index, record.checkpoint.clone());
                // A cursor whose meaning changed is continued from when its value still reads,
                // and otherwise the stream starts again from its configured start. The control
                // table only gains markers, so the earlier cursor stays recorded there.
                let Some(checkpoint) = loaded
                    .plan
                    .adopt_committed_checkpoint(
                        stream.source_index,
                        &stream.stream_key,
                        record.checkpoint,
                    )
                    .map_err(RunFailure::from)?
                else {
                    continue;
                };
                committed_cursor_states.insert(stream.source_index, checkpoint.value);
                boundaries.insert(stream.source_index, checkpoint.boundary_records);
            }
            let mut supervisor = CommittedBoundary(boundaries);
            let mut buffer = ClickHouseBufferSink {
                load: RunLoad::new(
                    &loaded.pipeline_id,
                    run_id,
                    attempt_id,
                    started_at,
                    clock.now(),
                ),
                generations,
                stream_keys: stream_keys.clone(),
                data_columns,
                rows_by_stream: BTreeMap::new(),
                held: BufferedRows::for_run(limits, loaded.plan.resources().memory_bytes),
            };
            let context = SourceRunContext {
                config: loaded.plan.source_config(),
                secret_references: loaded.plan.secret_references(),
                selected_streams: selected.clone(),
                adapter_plan: loaded.plan.source_adapter_plan(),
                committed_cursor_states,
                limits,
                mode: Mode::Extract,
                allow_incremental: incremental,
                pins: &loaded.resolver_secret_pins,
                http,
                secrets: &mut dyn_secrets,
                clock,
                sink: &mut buffer,
                lease_supervisor: incremental
                    .then_some(&mut supervisor as &mut dyn LeaseSupervisor),
                cancellation: Some(cancellation),
            };
            let outcome = loaded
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
            // The cursor each stream proposes, with the generation of this run. It is written
            // with the stream's marker and takes effect only when that stream is published.
            let checkpoints = loaded
                .plan
                .selected_cursor_checkpoints(&outcome)
                .map_err(|_| RunFailure::Execution("source_execution_failed"))?;

            let primary_keys: Vec<Vec<String>> = selected
                .iter()
                .map(|stream| {
                    stream
                        .primary_key_paths
                        .iter()
                        .filter_map(|path| path.first().cloned())
                        .collect()
                })
                .collect();
            let streams: Vec<StreamRows<'_>> = selected
                .iter()
                .zip(&primary_keys)
                .map(|(stream, primary_key)| StreamRows {
                    stream_key: &stream.stream_key,
                    primary_key,
                    rows: buffer
                        .rows_by_stream
                        .get(&stream.source_index)
                        .map_or(&[], Vec::as_slice),
                    cursor: checkpoints
                        .get(&stream.source_index)
                        .zip(buffer.generations.get(&stream.source_index))
                        .map(|(checkpoint, generation)| CursorRecord {
                            generation: *generation,
                            checkpoint: runnel_core::commit::carry_previous_cursor(
                                stored_cursors.get(&stream.source_index),
                                checkpoint.clone(),
                            ),
                        }),
                })
                .collect();
            let publisher = Publisher {
                client: &client,
                control: &control,
                write_mode,
                columns: &columns,
                pipeline_id: &loaded.pipeline_id,
                run_id,
                attempt_id,
                version: clock.now().timestamp_millis().max(0) as u64,
                lease: Some(&lease),
            };
            let published = publisher
                .publish(http, &streams)
                .map_err(RunFailure::Execution)?;
            control
                .record_terminal(
                    &client,
                    http,
                    &loaded.pipeline_id,
                    run_id,
                    STATUS_SUCCEEDED,
                    "{}",
                )
                .map_err(RunFailure::Execution)?;
            // Whether the run moved anything, noted for `runnel run` to report: the cursor each
            // stream began from against the one this run proposed, and the rows it published.
            let prior: BTreeMap<usize, &runnel_core::commit::CursorCheckpoint> = stored_cursors
                .iter()
                .map(|(index, checkpoint)| (*index, checkpoint))
                .collect();
            runnel_core::run_progress::note(loaded.plan.assess_progress(
                published.iter().map(|stream| stream.records).sum::<u64>(),
                &prior,
                &checkpoints,
                clock.now(),
            ));
            Ok(published)
        })();
        // A transport failure leaves the outcome of the last statement unknown: the claim then
        // stays until it ends, instead of letting another run start under a statement that may
        // still be executing.
        if !matches!(outcome, Err(RunFailure::Execution("http_transport_failed")))
            && let Err(code) = control.release_lease(&client, http, &lease)
        {
            // A claim that is not released ends with its own deadline; the run is not failed for
            // it, and the warning keeps it from being silent.
            crate::refusal::warn_release_failed(code);
        }
        let published = outcome?;
        let mut external_outputs = Vec::new();
        let mut total_records = 0u64;
        for (stream, output) in selected.iter().zip(published) {
            total_records += output.records;
            external_outputs.push(ExternalCommittedOutput {
                stream: output.stream_key,
                identity: identity.clone(),
                target: ExternalTableRef {
                    project: String::new(),
                    dataset: config.database.clone(),
                    table: output.target_table,
                },
                mode: write_mode,
                source_mode: stream.source_mode,
                records: output.records,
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
                destination_type: crate::DESTINATION_TYPE.to_owned(),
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
            transport_kind: Some("clickhouse".to_owned()),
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

impl DestinationRuntime for ClickHouseRuntime {
    /// The tables are renamed in place; ClickHouse has no commit control store, so no version is recorded.
    fn contract_migration(&self) -> runnel_core::destinations::ContractMigration {
        runnel_core::destinations::ContractMigration::Tables
    }

    fn rename_contract_columns(
        &self,
        request: runnel_core::destinations::ContractRenameRequest<'_>,
    ) -> Result<Vec<runnel_core::destinations::TableRename>, &'static str> {
        let config = destination_config(request.loaded).ok_or("destination_invalid")?;
        let mut secrets = DynSecrets(request.secrets);
        let client = ClickHouseClient::from_secrets(
            &config.url,
            &config.database,
            &config.user_secret,
            &config.password_secret,
            &mut secrets,
        )?;
        let mut http = runnel_http::HttpsClient::new().map_err(|_| "http_transport_failed")?;
        let keys: Vec<String> = request
            .loaded
            .plan
            .selected_stream_descriptors()
            .iter()
            .map(|stream| stream.stream_key.clone())
            .collect();
        crate::contract_migration::rename_contract_columns(
            &client,
            &mut http,
            &config.database,
            &config.table_prefix,
            &keys,
            request.renames,
            request.dry_run,
        )
    }

    fn run(&self, invocation: RunInvocation<'_>, _: Option<&Prepared>) -> RunResult {
        let result = Self::run_unnoted(invocation);
        if let Err(failure) = &result {
            crate::refusal::note_failure(failure);
        }
        result
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        let lines = if manifest.status == TerminalStatus::Succeeded {
            manifest
                .external_outputs
                .iter()
                .map(|o| {
                    format!(
                        "Wrote {} rows to ClickHouse table {}.{}",
                        o.records, o.target.dataset, o.target.table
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
                    "database": o.target.dataset,
                    "table": o.target.table,
                    "records": o.records,
                })
            })
            .collect();
        RunOutputs {
            lines,
            json: vec![("clickhouse_outputs", Value::Array(rows))],
        }
    }
}
