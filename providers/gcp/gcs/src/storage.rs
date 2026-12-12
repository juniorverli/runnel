//! Cloud Storage: the object store over a [`StorageClient`]. The store is the shared
//! `runnel_object_store::ObjectStore`; this module binds it to the Google client by default.
#[cfg(unix)]
#[path = "binary_transfer.rs"]
mod binary_transfer;
#[cfg(unix)]
pub use binary_transfer::{
    BinaryObjectReceipt, BinaryObjectSink, transfer_binary, transfer_binary_content_addressed,
};
use runnel_gcs_client::GoogleStorageClient;
use runnel_object_store::ObjectStore;

pub use runnel_object_store::{
    CONNECTION_NOT_FOUND, ConnectionLookup, StagingGarbage, StagingGcOptions, require_connection,
};

/// The Cloud Storage object store: the shared store over the Google client.
pub type GcsObjectStore<C = GoogleStorageClient> = ObjectStore<C>;

// The tests of this module reach the port and the store's methods through the module's imports.
#[cfg(test)]
use runnel_core::commit::{CasResult, CommitControlPort, CommitError, VersionedObject};
#[cfg(test)]
use runnel_core::execution::{ExecutionError, ObjectPort};
#[cfg(test)]
use runnel_gcs_client::StorageClient;
#[cfg(test)]
use std::time::Duration;

#[cfg(test)]
#[path = "../tests/unit/storage/access_tests.rs"]
mod access_tests;

#[cfg(test)]
#[path = "../tests/unit/storage/tests.rs"]
mod tests;
