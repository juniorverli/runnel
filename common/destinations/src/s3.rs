//! The S3 runtime: one run through the core's commit protocol over an Amazon S3 bucket or an
//! S3-compatible store. Its control records lie in the control bucket the caller selects, under the
//! destination prefix's hidden root. The runtime lands no raw files and publishes no events. A document
//! with `table: iceberg` publishes an Iceberg snapshot after the commit through the runtime's own object
//! store, in a build with the `iceberg-rest` feature.
use std::time::Duration;

use runnel_core::commit::{RunFailure, RunManifest, TerminalStatus};
use runnel_core::destinations::{
    DestinationRuntime, DestinationStore, DynCancellation, DynClock, DynHttp, DynSecrets, Prepared,
    RunInvocation, RunOutputs, RunResult, SecretSource, StoreRefusal, StoreRequest,
};
use runnel_runtime::object::{
    events_prepare_run, publish_after_run, publish_after_run_with_objects, run_with_ports,
};
use runnel_s3::{
    ObjectStore, S3DestinationConfig, S3StorageClient, destination_prefix_of,
    remember_destination_prefix, s3_run_manifest_uri,
};
use serde_json::Value;

use crate::failure::{component::S3 as COMPONENT, noted, noted_code, noted_commit, refused, step};

/// The S3 destination runtime.
pub struct S3Runtime;

impl DestinationRuntime for S3Runtime {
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
        let destination = loaded.plan.destination().expect("validated S3 destination");
        let invalid = || refused(COMPONENT, step::CONFIG, CONFIG_INVALID);
        let document: Value =
            serde_json::from_slice(&loaded.destination_bytes).map_err(|_| invalid())?;
        let config = S3DestinationConfig::parse(&document).map_err(|_| invalid())?;
        let objects = ObjectStore::new(
            destination.bucket.clone(),
            client(&config, &destination.bucket, step::CLIENT_DATA)?,
        );
        // The snapshot's manifests are written to, and read back from, the destination's own bucket
        // with the same client settings as the run. The store is opened before the commit, so a
        // client that cannot be built refuses the run and never leaves a committed run unpublished.
        let mut publication_objects =
            if runnel_iceberg::declares_iceberg_table(&loaded.destination_bytes) {
                Some(ObjectStore::new(
                    destination.bucket.clone(),
                    client(&config, &destination.bucket, step::CLIENT_PUBLICATION)?,
                ))
            } else {
                None
            };
        // The control records lie under the destination prefix's hidden root.
        let mut control = ObjectStore::new(
            control_bucket.to_owned(),
            client(&config, control_bucket, step::CLIENT_CONTROL)?,
        )
        .in_prefix(&destination.prefix);
        remember_destination_prefix(&loaded.pipeline_id, &destination.prefix);
        #[allow(clippy::let_unit_value)]
        let events_before =
            events_prepare_run(&mut control, &loaded.pipeline_id, &loaded.destination_bytes)
                .map_err(|code| refused(COMPONENT, step::EVENTS_PREPARE, code))?;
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
            runnel_core::commit::object_run_lease_policy(deadline_seconds)
                .map_err(noted_commit(COMPONENT, step::LEASE_POLICY))?,
        )
        .map_err(noted(COMPONENT, step::RUN))?;
        match publication_objects.as_mut() {
            Some(store) => publish_after_run_with_objects(
                &mut control,
                loaded,
                &mut manifest.0,
                run_id,
                events_before,
                store,
            ),
            None => publish_after_run(&mut control, loaded, &mut manifest.0, run_id, events_before),
        }
        Ok(manifest)
    }

    fn remember_prefix(&self, pipeline_id: &str, prefix: &str) {
        remember_destination_prefix(pipeline_id, prefix);
    }

    fn opens_store(&self) -> bool {
        true
    }

    fn open_store(
        &self,
        request: StoreRequest<'_>,
    ) -> Result<Option<DestinationStore>, StoreRefusal> {
        let invalid =
            || StoreRefusal::Failed(noted_code(COMPONENT, step::OPEN_CONFIG, CONFIG_INVALID));
        let document: Value =
            serde_json::from_slice(request.destination_bytes).map_err(|_| invalid())?;
        let config = S3DestinationConfig::parse(&document).map_err(|_| invalid())?;
        let client =
            client(&config, request.bucket, step::OPEN_CLIENT).map_err(
                |failure| match failure {
                    RunFailure::Execution(code) => StoreRefusal::Failed(code),
                    _ => StoreRefusal::Failed("storage_failed"),
                },
            )?;
        Ok(Some(DestinationStore::new(
            ObjectStore::new(request.bucket.to_owned(), client).in_prefix(request.prefix),
        )))
    }

    /// A repair commits each window through the commit pointer, as a live checkpoint does.
    fn repair_support(
        &self,
        _loaded: &runnel_core::ValidatedConfiguration,
    ) -> Result<(), &'static str> {
        Ok(())
    }

    fn validate_document(&self, destination: &Value) -> Result<(), &'static str> {
        S3DestinationConfig::parse(destination).map_err(|_| "RNL-DESTINATION-CONFIG-INVALID")?;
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
        let config = S3DestinationConfig::parse(destination)
            .map_err(|_| noted_code(COMPONENT, step::CHECK_CONFIG, CONFIG_INVALID))?;
        let client = config
            .build_client(config.bucket(), runnel_http::current_egress_policy)
            .map_err(|_| noted_code(COMPONENT, step::CHECK_CLIENT, CHECK_FAILED))?;
        let mut store = ObjectStore::new(config.bucket().to_owned(), client);
        store
            .check_write_access(timeout)
            .map_err(|_| noted_code(COMPONENT, step::CHECK_WRITE, CHECK_FAILED))
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        // The same gate as the other object destinations: the lines print for a succeeded run only.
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

/// The registered code of a destination document that is refused.
const CONFIG_INVALID: &str = "RNL-DESTINATION-CONFIG-INVALID";
/// The registered code of a destination check that is refused.
const CHECK_FAILED: &str = "RNL-DESTINATION-CHECK-FAILED";

/// The client of one bucket, built from the document. Each store gets its own client: a client
/// holds its own connection. `at` is the step a failure is noted at: the store the client is for.
fn client(
    config: &S3DestinationConfig,
    bucket: &str,
    at: &'static str,
) -> Result<S3StorageClient, RunFailure> {
    config
        .build_client(bucket, runnel_http::current_egress_policy)
        .map_err(|error| refused(COMPONENT, at, error.code()))
}

/// The URI of a run's manifest object in an S3 bucket. The URI is a plain projection, so `status`
/// reports it without a client.
fn object_manifest_uri(bucket: &str, pipeline: &str, run: &str) -> String {
    s3_run_manifest_uri(bucket, &destination_prefix_of(pipeline), pipeline, run)
}
