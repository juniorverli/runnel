//! Amazon S3 and S3-compatible object storage client implementing [`runnel_object_store::StorageClient`].

pub mod client;
pub mod credentials;
pub mod generation;
pub mod sigv4;
pub mod xml;

pub use client::{S3Config, S3StorageClient, check_endpoint, map_conditional_error};
pub use credentials::{
    CredentialsProvider, DefaultCredentialsChain, EnvCredentials, ImdsV2Credentials, S3Credentials,
    SharedConfigCredentials, StaticCredentials, WebIdentityCredentials,
};
pub use generation::{generation_of_etag, quoted_etag, token_to_generation};
