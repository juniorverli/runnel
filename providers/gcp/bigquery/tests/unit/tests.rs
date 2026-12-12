//! Fakes shared by the BigQuery adapter's unit tests.
use crate::*;
use runnel_core::commit::{MANIFEST_INPUTS_SCHEMA_VERSION, ManifestInputs};
use runnel_gcp_auth::{BigQueryAccessToken, BigQueryAuthError, GoogleTokenPort};
use serde_json::Value;
use std::collections::VecDeque;
use std::time::Duration;

#[path = "../../../gcs/tests/unit/fake_storage.rs"]
mod fake_storage;
pub(crate) use fake_storage::FakeStorage;
#[allow(unused_imports)]
pub(crate) use runnel_gcs::GcsObjectStore;

pub(crate) fn test_manifest_inputs() -> ManifestInputs {
    runnel_gcs::register_gcs().unwrap();
    // Tests switch these inputs to BigQuery, which the core only accepts
    // once the destination is registered, as the composition root does.
    bigquery_control::register().unwrap();
    ManifestInputs {
        schema_version: MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256: "a".repeat(64),
        source_semantic_sha256: "b".repeat(64),
        connection_sha256: "c".repeat(64),
        connection_semantic_sha256: "d".repeat(64),
        destination_sha256: "e".repeat(64),
        destination_semantic_sha256: "f".repeat(64),
        source_type: Some("api".into()),
        destination_type: "gcs".into(),
        destination_bucket: "example-bucket".into(),
        selected_streams: 1,
        selected_stream_names: vec!["[null,\"items\"]".into()],
        runtime_execution_id: None,
    }
}

#[derive(Default)]
pub(crate) struct FakeBigQueryHttp {
    pub(crate) requests: Vec<(BigQueryHttpMethod, String, String, Option<Vec<u8>>)>,
    pub(crate) metadata_preflight_requests:
        Vec<(BigQueryHttpMethod, String, String, Option<Vec<u8>>)>,
    pub(crate) responses: VecDeque<BigQueryHttpResponse>,
    pub(crate) metadata_preflight_response: Option<BigQueryHttpResponse>,
}

impl BigQueryHttpPort for FakeBigQueryHttp {
    fn send(
        &mut self,
        method: BigQueryHttpMethod,
        url: &str,
        token: &BigQueryAccessToken,
        body: Option<Vec<u8>>,
        _: Duration,
    ) -> Result<BigQueryHttpResponse, BigQueryApiError> {
        if url.ends_with("/queries") {
            self.metadata_preflight_requests.push((
                method,
                url.to_owned(),
                token.expose_to_authorization_header().to_owned(),
                body,
            ));
            return Ok(self.metadata_preflight_response.take().unwrap_or_else(|| {
                BigQueryHttpResponse {
                    status: 200,
                    body: b"{}".to_vec(),
                }
            }));
        }
        self.requests.push((
            method,
            url.to_owned(),
            token.expose_to_authorization_header().to_owned(),
            body,
        ));
        self.responses
            .pop_front()
            .ok_or(BigQueryApiError::Transport)
    }
}

/// A table resource as BigQuery returns it for one owning connection.
pub(crate) fn owned_by(mut definition: Value, connection_id: &str) -> Value {
    definition["labels"] = serde_json::json!({
        crate::bigquery_planner::CONNECTION_LABEL_KEY:
            crate::bigquery_planner::connection_label_value(connection_id).unwrap()
    });
    definition
}

pub(crate) fn owned_by_scoped(
    mut definition: Value,
    control_scope: &str,
    connection_id: &str,
) -> Value {
    definition["labels"] = serde_json::json!({
        crate::bigquery_planner::CONNECTION_LABEL_KEY:
            crate::bigquery_planner::scoped_connection_label_value(control_scope, connection_id).unwrap()
    });
    definition
}

/// The durable context a run reserves for a stream: fixed connection, the first generation.
pub(crate) fn test_context(
    run_id: &str,
    stream_key: &str,
    extracted_at: chrono::DateTime<chrono::Utc>,
) -> runnel_core::mapping::RecordContext {
    runnel_core::mapping::RecordContext {
        connection_id: "test-connection".into(),
        stream_key: stream_key.into(),
        record_offset: 0,
        generation_id: 1,
        extracted_at,
        loaded_at: extracted_at,
        run_id: run_id.into(),
        attempt_id: "attempt-1".into(),
    }
}

/// The control values of row `ordinal` of a stream under [`test_context`].
pub(crate) fn output_metadata(
    run_id: &str,
    stream_key: &str,
    ordinal: usize,
    extracted_at: chrono::DateTime<chrono::Utc>,
) -> Result<crate::bigquery_planner::OutputMetadata, crate::bigquery_planner::RecordError> {
    crate::bigquery_planner::OutputMetadata::from_context(
        &test_context(run_id, stream_key, extracted_at),
        stream_key,
        ordinal,
    )
}

/// Control values for a test that only needs some row metadata: the first row of a fixed run.
pub(crate) fn literal_metadata() -> crate::bigquery_planner::OutputMetadata {
    output_metadata(
        "run-1",
        "[null,\"items\"]",
        0,
        chrono::DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
            .unwrap()
            .to_utc(),
    )
    .unwrap()
}

/// A collector whose streams all have the durable context of [`test_context`], as a run reserves.
pub(crate) fn collector<'a>(
    config: crate::bigquery_planner::DestinationConfig,
    run_id: &str,
    extracted_at: chrono::DateTime<chrono::Utc>,
    selected: Vec<runnel_core::execution::SelectedStreamDescriptor>,
    limits: crate::BigQueryStageLimits,
    stager: Box<dyn crate::bigquery_stage::RowStager + 'a>,
) -> Result<crate::BigQueryRecordCollector<'a>, runnel_core::execution::ExecutionError> {
    use runnel_core::execution::RecordSink;
    let contexts = selected
        .iter()
        .map(|stream| {
            (
                stream.stream_key.clone(),
                test_context(run_id, &stream.stream_key, extracted_at),
            )
        })
        .collect();
    let mut collector = crate::BigQueryRecordCollector::new(config, selected, limits, stager)?;
    collector.set_record_contexts(contexts);
    Ok(collector)
}

/// One batch a collector handed its stager: the stream, the batch and its mapped rows.
pub(crate) type RecordedBatch = (usize, crate::bigquery_stage::StageBatch, Vec<Value>);

/// A stager that records every batch instead of staging it, and can fail one.
#[derive(Clone, Default)]
pub(crate) struct RecordingStager {
    pub(crate) batches: std::rc::Rc<std::cell::RefCell<Vec<RecordedBatch>>>,
    /// Fail the call with this 0-based number (and stage nothing for it).
    pub(crate) fail_at: Option<(usize, BigQueryApiError)>,
    pub(crate) calls: std::rc::Rc<std::cell::Cell<usize>>,
}

impl crate::bigquery_stage::RowStager for RecordingStager {
    fn stage(
        &mut self,
        stream_index: usize,
        batch: crate::bigquery_stage::StageBatch,
        rows: &[Value],
    ) -> Result<(), BigQueryApiError> {
        let call = self.calls.get();
        self.calls.set(call + 1);
        if let Some((at, error)) = self.fail_at
            && at == call
        {
            return Err(error);
        }
        self.batches
            .borrow_mut()
            .push((stream_index, batch, rows.to_vec()));
        Ok(())
    }
}

pub(crate) struct FakeBigQueryAuth;

impl GoogleTokenPort for FakeBigQueryAuth {
    fn access_token(&mut self, _: Duration) -> Result<BigQueryAccessToken, BigQueryAuthError> {
        Ok(BigQueryAccessToken::from_value("test-token").expect("a valid test token"))
    }
}

pub(crate) fn ok(body: Vec<u8>) -> BigQueryHttpResponse {
    BigQueryHttpResponse { status: 200, body }
}

pub(crate) fn status(status: u16) -> BigQueryHttpResponse {
    BigQueryHttpResponse {
        status,
        body: Vec::new(),
    }
}
