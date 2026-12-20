//! The Cloud Storage client: the [`StorageClient`] port and [`GoogleStorageClient`], its
//! implementation over Google's official SDK. Construction is lazy and errors never retain SDK
//! chains.
//!
//! - `client`: the port, now defined in `runnel-object-store` and re-exported here.
//! - `google`: the SDK implementation.
//! - `loopback`: the test-only constructor that binds the clients to a loopback endpoint.
mod google;
mod loopback;

pub use google::{
    GoogleStorageClient, ObjectError, ObjectMetadata, RUN_PERMISSIONS, StreamingUpload,
    take_storage_class,
};
pub use runnel_object_store::{ListingFailure, StorageClient};
