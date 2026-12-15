//! The run of the Sheets destination under a declared control location: the tabs are written
//! first, and the cursor, the lease and the receipt are kept in the control location.
use std::collections::BTreeMap;
use std::time::Duration;

use runnel_core::commit::{ExternalTableRef, RunFailure};
use runnel_core::destinations::{
    self, ControlLocation, ControlledDestination, DynSecrets, LoadedDestination, PublishFailure,
    PublishedStream, RunInvocation, RunResult, StoreAccess,
};
use runnel_core::execution::{
    BufferedRows, DestinationBufferMetrics, DestinationRecordSink, DestinationSecretPin,
    ExecutionError, RecordSink,
};
use runnel_core::mapping::RecordContext;
use runnel_gcp_auth::{GoogleAdcTokenProvider, GoogleTokenPort};
use serde_json::Value;

use super::steps;
use super::{
    LoadedSheets, SHEETS_COMMIT_PREFIX, SHEETS_WRITE_SCOPE, SheetsDestinationConfig,
    SheetsWriteError, TabWrite, encode_sheet_row, publish_tabs, sheet_headers, tab_name_for_stream,
};

/// The rows of a run that goes through a declared control location: the contract columns come
/// from the context the commit protocol reserved for the run, so a retry of a run derives the same
/// record IDs for the same rows.
struct ControlledSink {
    contexts: BTreeMap<String, RecordContext>,
    stream_keys: BTreeMap<usize, String>,
    data_columns: Vec<String>,
    rows_by_stream: BTreeMap<usize, Vec<Vec<Value>>>,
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
        let entry = self.rows_by_stream.entry(stream).or_default();
        for record in records {
            let ordinal = entry
                .len()
                .checked_add(offset)
                .ok_or(ExecutionError::Sink)?;
            let (row, _) = encode_sheet_row(record, &self.data_columns, context, stream, ordinal)?;
            self.held.hold_cells(&row);
            entry.push(row);
        }
        Ok(())
    }

    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.held.metrics()
    }
}

impl DestinationRecordSink for ControlledSink {
    type Input = BTreeMap<usize, Vec<Vec<Value>>>;

    fn finish_selected(
        self,
        _: &BTreeMap<usize, runnel_core::commit::CursorCheckpoint>,
    ) -> Result<Self::Input, ExecutionError> {
        Ok(self.rows_by_stream)
    }
}

pub(super) fn tab_target_ok(target: &ExternalTableRef) -> bool {
    !target.dataset.is_empty() && !target.table.is_empty()
}

/// A run whose cursor and receipts are kept in the declared control location. The tabs are written
/// first and the pointer second, so a pointer write that fails leaves the rows in the tab and the
/// cursor where it was: the retry appends them again.
pub(super) fn run_controlled(
    invocation: RunInvocation<'_>,
    cfg: SheetsDestinationConfig,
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
                "sheets_access_token",
                reference,
                &resolved.version,
            )?);
            Some(resolved.value)
        }
    };
    let headers = sheet_headers(cfg.schema.as_ref());
    let selected = loaded.plan.selected_stream_descriptors();
    let sink = ControlledSink {
        contexts: BTreeMap::new(),
        stream_keys: selected
            .iter()
            .map(|s| (s.source_index, s.stream_key.clone()))
            .collect(),
        data_columns: cfg
            .schema
            .as_ref()
            .and_then(|s| s.get("properties"))
            .and_then(Value::as_object)
            .map(|props| props.keys().cloned().collect())
            .unwrap_or_default(),
        rows_by_stream: BTreeMap::new(),
        held: BufferedRows::for_run(limits, loaded.plan.resources().memory_bytes),
    };
    let identity = LoadedSheets(cfg.clone()).output_identity();
    let destination = ControlledDestination {
        record_prefix: SHEETS_COMMIT_PREFIX,
        identity,
        schema: cfg.schema.as_ref(),
        pins,
    };
    destinations::run_under_control(
        &mut store,
        invocation,
        destination,
        sink,
        |rows, _, http| {
            let token = match access_token {
                Some(token) => token,
                None => {
                    let mut provider = GoogleAdcTokenProvider::with_scopes(&[SHEETS_WRITE_SCOPE]);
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
            let tabs: Vec<TabWrite<'_>> = selected
                .iter()
                .map(|s| TabWrite {
                    tab_name: tab_name_for_stream(&cfg.sheet_prefix, &s.stream_key),
                    rows: rows.get(&s.source_index).map_or(&[], Vec::as_slice),
                })
                .collect();
            publish_tabs(http, &cfg, &token, &headers, &tabs, limits.response_bytes).map_err(
                |error| match error {
                    SheetsWriteError::EmptyOverwrite => PublishFailure::EmptyOverwrite,
                    other => PublishFailure::Rejected(other.safe_code()),
                },
            )?;
            Ok(selected
                .iter()
                .zip(&tabs)
                .map(|(stream, tab)| PublishedStream {
                    stream_key: stream.stream_key.clone(),
                    target: ExternalTableRef {
                        project: String::new(),
                        dataset: cfg.spreadsheet_id.clone(),
                        table: tab.tab_name.clone(),
                    },
                    mode: cfg.mode,
                    source_mode: stream.source_mode,
                    records: tab.rows.len() as u64,
                })
                .collect())
        },
    )
}
