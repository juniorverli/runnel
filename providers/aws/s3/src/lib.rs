//! The Amazon S3 destination: the `s3` contract over the commit protocol's object store. A bucket
//! is the destination's namespace. The region, endpoint and loopback switch are read beside the
//! object fields by [`S3DestinationConfig`], which also builds the client. Credentials come from
//! the standard AWS chain; the document holds no secret.
//!
//! The object rules are the core's shared ones, so a run commits the same way it does on Cloud
//! Storage. Control records lie under the prefix's hidden root in the control bucket. This
//! destination lands no raw files and publishes no events. With `table: iceberg` the run also
//! publishes an Iceberg snapshot of the committed view through a REST catalog, in a build with the
//! `iceberg` feature.
//!
//! A build that leaves this crate out refuses the type with `RNL-TYPE-NOT-COMPILED`.
mod config;
mod destination;

pub use config::{
    BUCKET_FIELD, S3_FIELDS, S3DestinationConfig, valid_bucket_name, valid_region_name,
};
pub use destination::{
    S3_DESTINATION_TYPE, S3DestinationContract, destination_prefix_of, register_s3,
    remember_destination_prefix, s3_run_manifest_uri,
};
pub use runnel_object_store::ObjectStore;
pub use runnel_s3_client::S3StorageClient;
