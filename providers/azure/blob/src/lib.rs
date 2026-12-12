//! The Azure Blob Storage destination: the `azure_blob` contract over the commit protocol's object
//! store. A container is the destination's namespace; the account, endpoint, authorization and
//! secret reference are read beside the object fields by [`AzureBlobConfig`], which also builds the
//! client ([`AzureBlobConfig::build_client`]).
//!
//! The object rules are the core's shared ones, so a run commits the same way it does on Cloud
//! Storage. Control records lie under the prefix's hidden root in the control container. This
//! destination lands no raw files, and it publishes neither events nor Iceberg tables.
//!
//! A build that leaves this crate out refuses the type with `RNL-TYPE-NOT-COMPILED`.
mod config;
mod destination;

pub use config::{ACCOUNT_FIELD, AuthKind, AzureBlobConfig, CONTAINER_FIELD, valid_container_name};
pub use destination::{
    AZURE_BLOB_DESTINATION_TYPE, AzureBlobDestinationContract, azure_blob_run_manifest_uri,
    destination_prefix_of, register_azure_blob, remember_destination_prefix,
};
pub use runnel_azure_blob_client::AzureBlobClient;
pub use runnel_object_store::ObjectStore;
