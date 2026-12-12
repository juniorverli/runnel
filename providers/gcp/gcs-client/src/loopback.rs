//! A loopback-only endpoint hook for the Cloud Storage clients. Test only: it lets a fake GCS
//! server on a literal loopback address stand in for `storage.googleapis.com` in a run, with
//! anonymous credentials. Nothing here reaches a non-loopback host.

use crate::google::GoogleStorageClient;
use google_cloud_auth::credentials::anonymous;
use google_cloud_storage::client::{Storage, StorageControl};
use runnel_core::execution::ExecutionError;

impl GoogleStorageClient {
    /// Clients bound to `endpoint`, with anonymous credentials and one current-thread runtime of
    /// their own. `endpoint` must come from [`runnel_gcp_auth::loopback_endpoint`]. Building makes no request.
    pub fn loopback(endpoint: &str) -> Result<Self, ExecutionError> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| ExecutionError::Sink)?;
        let (storage, control) = runtime.block_on(async {
            let storage = Storage::builder()
                .with_endpoint(endpoint)
                .with_credentials(anonymous::Builder::new().build())
                .build()
                .await
                .map_err(|_| ExecutionError::Sink)?;
            let control = StorageControl::builder()
                .with_endpoint(endpoint)
                .with_credentials(anonymous::Builder::new().build())
                .build()
                .await
                .map_err(|_| ExecutionError::Sink)?;
            Ok::<_, ExecutionError>((storage, control))
        })?;
        Ok(Self::from_bound_clients(runtime, storage, control))
    }

    /// Build the default Cloud Storage client, or a loopback-bound client when
    /// `RUNNEL_GCS_LOOPBACK_ENDPOINT` is set. A non-loopback value is refused and never falls back
    /// to the real Cloud Storage endpoint.
    pub fn from_environment() -> Result<Self, &'static str> {
        match std::env::var_os(runnel_gcp_auth::LOOPBACK_ENDPOINT_ENV) {
            None => Ok(Self::default()),
            Some(value) => {
                let text = value.to_str().ok_or("gcs_endpoint_invalid")?;
                let endpoint =
                    runnel_gcp_auth::loopback_endpoint(text).ok_or("gcs_endpoint_invalid")?;
                Self::loopback(&endpoint).map_err(|_| "gcs_client_unavailable")
            }
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/loopback/tests.rs"]
mod tests;
