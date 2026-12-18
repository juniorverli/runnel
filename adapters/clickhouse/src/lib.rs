//! ClickHouse HTTP destination adapter for Runnel.
//!
//! Uses the ClickHouse HTTP interface over HTTPS via `runnel-http` (rustls).
//! Plain HTTP is refused except for explicit loopback configurations.

pub mod client;
pub mod config;
pub mod contract_migration;
pub mod control;
pub mod publish;
pub mod refusal;
pub mod run;
pub mod sink;
pub mod types;

pub use client::{ClickHouseClient, QueryResponse};
pub use config::{DestinationConfig, LoadedClickHouse, destination_config, register};
pub use control::{
    ClickHouseControlStore, Lease, PriorPublication, PublicationMarker, prior_publication,
};
pub use publish::{PublishedStream, Publisher, StreamRows};
pub use run::clickhouse_run_lease_policy;
pub use sink::ClickHouseRecordSink;
pub use types::{
    ClickHouseColumn, ClickHouseType, EvolutionDiff, map_json_schema_type, plan_schema_evolution,
    quote_identifier,
};

pub const DESTINATION_TYPE: &str = "clickhouse";
pub const OUTPUT_FORMAT: &str = "clickhouse-json-each-row-v1";
pub const CLICKHOUSE_COMMIT_PREFIX: &str = "clickhouse-commits";

const SUPPORTED_FIELDS: &[&str] = &[
    "type",
    "url",
    "database",
    "table_prefix",
    "write_mode",
    "schema",
    "user_secret",
    "password_secret",
    "allow_insecure_http_loopback",
    "reject_empty_overwrite",
    "use_json_type",
    "require_strict_lease",
];
