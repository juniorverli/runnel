//! The Azure Blob Storage runtime: one run through the core's commit protocol, staging Avro or Parquet
//! objects in the container with the configured format adapter. Its control records lie in the
//! control container the caller selects, under the destination prefix's hidden root. The runtime
//! lands no raw files and publishes no events. A document with `table: iceberg` publishes an
//! Iceberg snapshot after the commit through the runtime's own object store, in a build with the
//! `iceberg-rest` feature (experimental).
use std::time::Duration;

use runnel_azure_blob::{
    AzureBlobClient, AzureBlobConfig, ObjectStore, azure_blob_run_manifest_uri,
    destination_prefix_of, remember_destination_prefix,
};
use runnel_core::commit::{RunFailure, RunManifest, TerminalStatus};
use runnel_core::destinations::{
    DestinationRuntime, DestinationStore, DynCancellation, DynClock, DynHttp, DynSecrets, Prepared,
    RunInvocation, RunOutputs, RunResult, SecretSource, StoreRefusal, StoreRequest,
};
use runnel_core::execution::SecretBackend;
use serde_json::Value;

use runnel_runtime::object::{
    events_prepare_run, publish_after_run, publish_after_run_with_objects, run_with_ports,
};

use crate::failure::{
    component::AZURE_BLOB as COMPONENT, noted, noted_code, noted_commit, refused, step,
};

/// The longest wait for the secret that holds the account key or the signature.
const SECRET_TIMEOUT: Duration = Duration::from_secs(30);

/// The Azure Blob Storage destination runtime.
pub struct AzureBlobRuntime;

impl DestinationRuntime for AzureBlobRuntime {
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
            .expect("validated Azure Blob Storage destination");
        let invalid = || refused(COMPONENT, step::CONFIG, CONFIG_INVALID);
        let document: Value =
            serde_json::from_slice(&loaded.destination_bytes).map_err(|_| invalid())?;
        let config = AzureBlobConfig::parse(&document).map_err(|_| invalid())?;
        let secret = resolve_secret(&config, secrets, step::SECRET)?;
        let objects = ObjectStore::new(
            destination.bucket.clone(),
            client(&config, secret.as_deref(), step::CLIENT_DATA)?,
        );
        // The snapshot's manifests are written to, and read back from, the destination's own
        // container with the same client settings as the run. The store is opened before the
        // commit, so a client that cannot be built refuses the run and never leaves a committed
        // run unpublished.
        let mut publication_objects =
            if runnel_iceberg::declares_iceberg_table(&loaded.destination_bytes) {
                Some(ObjectStore::new(
                    destination.bucket.clone(),
                    client(&config, secret.as_deref(), step::CLIENT_PUBLICATION)?,
                ))
            } else {
                None
            };
        // The control records lie under the destination prefix's hidden root.
        let mut control = ObjectStore::new(
            control_bucket.to_owned(),
            client(&config, secret.as_deref(), step::CLIENT_CONTROL)?,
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
        let to_refusal = |failure: RunFailure| match failure {
            RunFailure::Execution(code) => StoreRefusal::Failed(code),
            _ => StoreRefusal::Failed("storage_failed"),
        };
        let invalid =
            || StoreRefusal::Failed(noted_code(COMPONENT, step::OPEN_CONFIG, CONFIG_INVALID));
        let document: Value =
            serde_json::from_slice(request.destination_bytes).map_err(|_| invalid())?;
        let config = AzureBlobConfig::parse(&document).map_err(|_| invalid())?;
        let secret = match config.secret_reference() {
            None => None,
            Some(_) => {
                let mut backend = (request.secrets)().map_err(|_| {
                    StoreRefusal::Failed(noted_code(
                        COMPONENT,
                        step::OPEN_SECRET,
                        "secret_unavailable",
                    ))
                })?;
                resolve_secret(&config, &mut *backend, step::OPEN_SECRET).map_err(to_refusal)?
            }
        };
        let client = client(&config, secret.as_deref(), step::OPEN_CLIENT).map_err(to_refusal)?;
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
        AzureBlobConfig::parse(destination).map_err(|_| "RNL-DESTINATION-CONFIG-INVALID")?;
        jsonschema::validator_for(&destination["schema"])
            .map_err(|_| "RNL-DESTINATION-CONFIG-INVALID")?;
        Ok(())
    }

    fn check(
        &self,
        destination: &Value,
        secrets: SecretSource<'_>,
        timeout: Duration,
    ) -> Result<(), &'static str> {
        let config = AzureBlobConfig::parse(destination)
            .map_err(|_| noted_code(COMPONENT, step::CHECK_CONFIG, CONFIG_INVALID))?;
        let secret = match config.secret_reference() {
            None => None,
            Some(reference) => {
                let mut backend = secrets()
                    .map_err(|_| noted_code(COMPONENT, step::CHECK_SECRET, CHECK_FAILED))?;
                let value = backend
                    .access(reference, timeout)
                    .map_err(|_| noted_code(COMPONENT, step::CHECK_SECRET, CHECK_FAILED))?;
                Some(value.value)
            }
        };
        let client = config
            .build_client(secret.as_deref(), runnel_http::current_egress_policy)
            .map_err(|_| noted_code(COMPONENT, step::CHECK_CLIENT, CHECK_FAILED))?;
        let mut store = ObjectStore::new(config.container().to_owned(), client);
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

/// The client of one store, built from the document and the resolved secret. Each store gets its
/// own client: a client holds its own token cache and connection. `at` is the step a failure is
/// noted at: the store the client is for.
fn client(
    config: &AzureBlobConfig,
    secret: Option<&str>,
    at: &'static str,
) -> Result<AzureBlobClient, RunFailure> {
    config
        .build_client(secret, runnel_http::current_egress_policy)
        .map_err(|error| refused(COMPONENT, at, error.code()))
}

/// The secret that holds the account key or the signature, when the authorization takes one.
fn resolve_secret(
    config: &AzureBlobConfig,
    secrets: &mut dyn SecretBackend,
    at: &'static str,
) -> Result<Option<String>, RunFailure> {
    let Some(reference) = config.secret_reference() else {
        return Ok(None);
    };
    secrets
        .access(reference, SECRET_TIMEOUT)
        .map(|value| Some(value.value))
        .map_err(|error| refused(COMPONENT, at, error.code()))
}

/// The URI of a run's manifest object in an Azure Blob Storage container. The URI is a plain
/// projection, so `status` reports it without a client.
fn object_manifest_uri(container: &str, pipeline: &str, run: &str) -> String {
    azure_blob_run_manifest_uri(container, &destination_prefix_of(pipeline), pipeline, run)
}
