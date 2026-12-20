//! The GCS runtime: one run through the core's commit protocol, staging Avro or Parquet objects
//! with the configured format adapter. Its control state lives in the control bucket the caller
//! selects, and its Iceberg snapshot is published after the commit when the build has Iceberg.
use std::time::Duration;

use runnel_core::commit::{RunFailure, RunManifest, TerminalStatus};
use runnel_core::destinations::{
    DestinationRuntime, DestinationStore, DynCancellation, DynClock, DynHttp, DynSecrets, Prepared,
    RunInvocation, RunOutputs, RunResult, SecretSource, StoreRefusal, StoreRequest,
};
use serde_json::Value;

use runnel_runtime::object::{events_prepare_run, publish_after_run, run_with_ports};

/// The GCS destination runtime.
pub struct GcsRuntime;

impl DestinationRuntime for GcsRuntime {
    fn run(&self, invocation: RunInvocation<'_>, _prepared: Option<&Prepared>) -> RunResult {
        let RunInvocation {
            loaded,
            control_bucket,
            run_id,
            attempt_id,
            owner,
            limits,
            deadline_seconds,
            http,
            secrets,
            clock,
            cancellation,
            ..
        } = invocation;
        let destination = loaded
            .plan
            .destination()
            .expect("validated GCS destination");
        let mut objects = runnel_gcs::GcsObjectStore::new(
            destination.bucket.clone(),
            runnel_runtime::composition::gcs_client().map_err(RunFailure::Execution)?,
        );
        // Raw files land through the same bucket and prefix, one storage client per worker.
        if loaded.plan.lands_files() {
            objects = objects.with_file_sinks(std::sync::Arc::new(runnel_gcs::GcsFileSinks::new(
                destination.bucket.clone(),
                &destination.prefix,
                run_id,
                runnel_runtime::composition::gcs_client,
            )));
        }
        // The control records lie under the destination prefix's hidden root.
        let mut control = runnel_gcs::GcsObjectStore::new(
            control_bucket.to_owned(),
            runnel_runtime::composition::gcs_client().map_err(RunFailure::Execution)?,
        )
        .in_prefix(&destination.prefix);
        runnel_gcs::remember_destination_prefix(&loaded.pipeline_id, &destination.prefix);
        // The events baseline is recorded before the commit, so a run whose publication does not
        // happen is still covered by the next successful one. Refused before any commit if it fails.
        #[allow(clippy::let_unit_value)]
        let events_before =
            events_prepare_run(&mut control, &loaded.pipeline_id, &loaded.destination_bytes)
                .map_err(RunFailure::Execution)?;
        let mut manifest = run_with_ports(
            loaded,
            run_id,
            attempt_id,
            owner,
            limits,
            objects,
            &mut control,
            &mut DynHttp(http),
            &mut DynSecrets(secrets),
            &mut DynClock(clock),
            &DynCancellation(cancellation),
            runnel_core::commit::object_run_lease_policy(deadline_seconds)?,
        )?;
        publish_after_run(&mut control, loaded, &mut manifest.0, run_id, events_before);
        Ok(manifest)
    }

    fn remember_prefix(&self, pipeline_id: &str, prefix: &str) {
        runnel_gcs::remember_destination_prefix(pipeline_id, prefix);
    }

    fn opens_store(&self) -> bool {
        true
    }

    fn open_store(
        &self,
        request: StoreRequest<'_>,
    ) -> Result<Option<DestinationStore>, StoreRefusal> {
        let client = runnel_runtime::composition::gcs_client().map_err(StoreRefusal::Failed)?;
        Ok(Some(DestinationStore::new(
            runnel_gcs::GcsObjectStore::new(request.bucket.to_owned(), client)
                .in_prefix(request.prefix),
        )))
    }

    /// A repair commits each window through the commit pointer, as a live checkpoint does, and a
    /// `flat_parts` stream's raw folder then follows the pointer window by window.
    fn repair_support(
        &self,
        _loaded: &runnel_core::ValidatedConfiguration,
    ) -> Result<(), &'static str> {
        Ok(())
    }

    fn validate_document(&self, destination: &Value) -> Result<(), &'static str> {
        let bucket = destination["bucket"]
            .as_str()
            .ok_or("RNL-DESTINATION-CONFIG-INVALID")?;
        if !runnel_gcs::valid_gcs_bucket_name(bucket) {
            return Err("RNL-DESTINATION-CONFIG-INVALID");
        }
        jsonschema::validator_for(&destination["schema"])
            .map_err(|_| "RNL-DESTINATION-CONFIG-INVALID")?;
        Ok(())
    }

    fn check(
        &self,
        destination: &Value,
        _secrets: SecretSource<'_>,
        timeout: Duration,
    ) -> Result<(), &'static str> {
        let bucket = destination["bucket"]
            .as_str()
            .ok_or("RNL-DESTINATION-CONFIG-INVALID")?;
        // The client a run uses, so that the check reaches the same endpoint and identity: with
        // `RUNNEL_GCS_LOOPBACK_ENDPOINT` set (test only) it is the loopback one, and the real
        // endpoint is never a fallback.
        let client = runnel_runtime::composition::gcs_client()
            .map_err(|_| "RNL-DESTINATION-CHECK-FAILED")?;
        let mut store = runnel_gcs::GcsObjectStore::new(bucket.to_owned(), client);
        store
            .check_write_access(timeout)
            .map_err(|_| "RNL-DESTINATION-CHECK-FAILED")
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        // The same gate as the CLI: the lines print for a succeeded run only.
        let lines = if manifest.status == TerminalStatus::Succeeded {
            std::iter::once(format!(
                "Run record: {}",
                object_manifest_uri(
                    &manifest.configuration.destination_bucket,
                    &manifest.pipeline_id,
                    &manifest.run_id,
                )
            ))
            .chain(
                manifest
                    .outputs
                    .iter()
                    .map(|output| format!("Committed output: {}", output.uri)),
            )
            .collect()
        } else {
            Vec::new()
        };
        // The manifest key comes from `manifest_uri`, so the JSON adds no key of its own.
        RunOutputs {
            lines,
            json: Vec::new(),
        }
    }

    fn manifest_uri(
        &self,
        destination_bucket: &str,
        pipeline_id: &str,
        run_id: &str,
    ) -> Option<String> {
        Some(object_manifest_uri(destination_bucket, pipeline_id, run_id))
    }
}

/// The URI of a run's manifest object in a GCS bucket. The URI is a plain projection, so `status`
/// reports it without any SDK.
fn object_manifest_uri(bucket: &str, pipeline: &str, run: &str) -> String {
    runnel_gcs::gcs_run_manifest_uri(
        bucket,
        &runnel_gcs::destination_prefix_of(pipeline),
        pipeline,
        run,
    )
}
