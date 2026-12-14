//! Iceberg table contract, catalog port and snapshot publication. `contract` holds the
//! `table: iceberg` rules the core's table-format hook runs and the settings a destination declares.
//! `catalog` holds the REST catalog trait that adapters implement. `publish`, behind the `publish`
//! feature, makes a catalog's `main` branch equal a Runnel view, and encodes its metadata through
//! `runnel-formats`. `rest`, behind its feature, is the provider-neutral Iceberg REST catalog client:
//! the protocol once, with bearer and OAuth2 client-credentials authentication. `biglake`, behind its
//! feature, is that client with Google's ADC token and the GCS object store. `sigv4`, behind its feature, signs the
//! client's requests with AWS Signature Version 4.
#[cfg(feature = "biglake")]
pub mod biglake;
pub mod catalog;
pub mod contract;
#[cfg(feature = "publish")]
pub mod publish;
#[cfg(feature = "rest")]
pub mod rest;
#[cfg(feature = "sigv4")]
pub mod sigv4;

pub use catalog::*;
pub use contract::{TableSettings, declares_iceberg_table, register};
