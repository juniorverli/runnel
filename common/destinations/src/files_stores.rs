//! The Amazon S3 and Azure Blob Storage stores a `files` source reads, opened from the pipeline's
//! source `config` and `secrets`.
//!
//! Each store is the destination's own: the settings go through the same document, parser, client
//! and egress policy that the `s3` and `azure_blob` destinations use, so the region, the endpoint,
//! the loopback switch and the credential chain (the AWS chain for S3; the account key, the
//! signature or an Entra ID identity for Azure) are the destination's, and nothing here names a
//! new secret mechanism. The store is the generic `ObjectStore` over that client, whose listing,
//! generations and bounded reads the Cloud Storage source already uses, so a prefix is listed and
//! ordered, and an object read one at a time under the run's byte cap, as it is on Cloud Storage.
use runnel_core::execution::ExecutionError;
use runnel_core::sources::SourceObjectStore;
use runnel_files::StoreSettings;
use serde_json::{Value, json};

/// A settings document made of `base` and the fields of the pipeline's source config that `fields`
/// names: the fields of the destination document of the same store.
fn document(base: Value, settings: &StoreSettings, fields: &[&str]) -> Value {
    let mut document = base;
    for field in fields {
        if let Some(value) = settings.config().get(*field) {
            document[*field] = value.clone();
        }
    }
    document
}

/// The store of an S3 bucket. The credentials are the AWS chain, as the S3 destination's.
///
/// # Errors
/// `Configuration` when the settings are not those of an S3 destination, or the client cannot be
/// built.
#[cfg(feature = "s3")]
pub(crate) fn open_s3(
    bucket: &str,
    settings: &StoreSettings,
) -> Result<Box<dyn SourceObjectStore>, ExecutionError> {
    let document = document(
        json!({"bucket": bucket}),
        settings,
        &["region", "endpoint", "allow_insecure_loopback"],
    );
    let config = runnel_s3::S3DestinationConfig::parse(&document)
        .map_err(|_| ExecutionError::Configuration)?;
    let client = config.build_client(bucket, runnel_http::current_egress_policy)?;
    Ok(Box::new(runnel_s3::ObjectStore::new(
        bucket.to_owned(),
        client,
    )))
}

/// The store of an Azure Blob Storage container. The authorization is the destination's `auth`,
/// with the secret the pipeline named in `source.secrets.secret`.
///
/// # Errors
/// `Configuration` when the settings are not those of an Azure Blob Storage destination, or the
/// client cannot be built; `Secret` when the authorization needs a secret the pipeline did not name.
#[cfg(feature = "azure")]
pub(crate) fn open_azure(
    container: &str,
    settings: &StoreSettings,
) -> Result<Box<dyn SourceObjectStore>, ExecutionError> {
    let mut document = document(
        json!({"container": container}),
        settings,
        &[
            "account",
            "endpoint",
            "allow_insecure_loopback",
            "auth",
            "client_id",
        ],
    );
    if let Some(reference) = settings.secret_reference() {
        document["secret"] = Value::String(reference.to_owned());
    }
    let config = runnel_azure_blob::AzureBlobConfig::parse(&document)
        .map_err(|_| ExecutionError::Configuration)?;
    let client = config.build_client(settings.secret(), runnel_http::current_egress_policy)?;
    Ok(Box::new(runnel_azure_blob::ObjectStore::new(
        container.to_owned(),
        client,
    )))
}

#[cfg(test)]
#[path = "../tests/unit/files_stores.rs"]
mod tests;
