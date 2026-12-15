//! Runnel core: offline configuration validation, the native interpreter, and
//! the commit protocol. No transport or cloud dependencies.
//!
//! `adapters` holds the declarations of adapters a build leaves out, and the
//! `RNL-TYPE-NOT-COMPILED` diagnostic they produce.
//!
//! Configuration handling is split by concern, and every public item is
//! re-exported here at its `runnel_core::<name>` path:
//!
//! - `diagnostics`: the structured diagnostics validation reports.
//! - `document`: reading and parsing configuration documents, and their digests.
//! - `components`: the pinned Airbyte schema, the runtime component allowlist,
//!   and per-component semantic rules.
//! - `validation`: source, pipeline, and destination configuration checks.
//! - `load`: `load_pipeline`, which yields a `ValidatedConfiguration`.
pub mod adapters;
pub mod attachments;
pub mod authoring;
pub mod commit;
mod components;
pub mod date_partitioning;
pub mod dedup;
pub mod destinations;
pub mod diagnostic_registry;
mod diagnostics;
pub mod digest;
mod document;
pub mod documents;
pub mod downstream_trigger;
mod egress;
#[cfg(feature = "events")]
pub mod events;
pub mod execution;
mod expression;
mod extensions;
pub mod file_download;
pub mod files;
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzz_api;
mod hmac_sha2;
mod ignored_streams;
mod insecure_http;
pub mod interval;
mod load;
pub mod maintenance;
mod manifest;
pub mod mapping;
pub mod native_manifest;
pub mod object_failure;
pub mod output_contract;
mod overlay;
mod partial;
pub mod partition_retry;
pub mod postgres_contract;
pub mod protobuf;
mod pycompat;
pub mod quality;
pub mod raw_names;
pub mod recording;
mod runnel_template;
pub mod schema_drift;
mod secret_paths;
pub mod secrets;
mod security_hardening;
pub mod serve_auth;
pub mod serve_contract;
mod source_identity;
pub mod sources;
mod stream_refusal;
pub mod streaming;
mod strict_json;
mod template_engine;
pub mod time;
pub mod transform;
mod validation;

pub use components::default_component_type;
#[cfg(feature = "airbyte-import")]
pub use components::{
    PINNED_AIRBYTE_CDK_VERSION, pinned_schema, pinned_schema_definition_count,
    pinned_schema_sha256, schema_component_types,
};
pub use diagnostics::{Diagnostic, ValidationFailure};
pub use documents::{read_document_value, valid_document_id};
pub use egress::{
    EGRESS_ALLOW_HOSTS_FIELD, MAX_EGRESS_ALLOW_HOSTS, METADATA_NAMES, is_metadata_host,
    is_metadata_ip, parse_egress_host, pipeline_egress_allow_hosts,
    read_pipeline_egress_allow_hosts,
};
pub use insecure_http::{
    EXTRA_CA_FILE_FIELD, INSECURE_HTTP_HOSTS_FIELD, InsecureHttpHosts, MAX_INSECURE_HTTP_HOSTS,
    TransportSettings, read_pipeline_transport,
};
pub use load::{
    CommitGranularity, LoadPorts, LoadScope, ResolvedPipelineBlocks, SourceExecutionConfiguration,
    ValidatedConfiguration, ValidationReport, ValueRole, check_config_keys_declared,
    check_config_schema_closed, check_values, load_manifest_config_schema, load_pipeline,
    load_pipeline_for_source, load_pipeline_stream, load_pipeline_with_family,
    load_source_execution, load_source_execution_files_with_ports,
    load_source_execution_with_ports, load_source_read_files_with_ports,
    load_source_read_with_ports, load_stage, read_pipeline_limits, read_pipeline_source,
    read_stage_limits, resolve_pipeline_blocks,
};
#[cfg(feature = "airbyte-import")]
pub use partial::stream_support;
pub use partial::{IgnoredCause, IgnoredKind, IgnoredStream, IgnoredStreams, StreamSupport};
pub use secret_paths::spec_secret_paths;

pub(crate) use components::SUPPORTED_COMPONENTS;
pub use diagnostics::{diagnostic, text_line as diagnostic_text_line};
pub use document::parse_config_yaml;
pub use strict_json::parse_strict_json;
pub(crate) use validation::resolve_local_ref;
#[cfg(test)]
pub(crate) use validation::validate_configs;
pub use validation::{StreamDescriptor, stream_descriptor};

pub use overlay::{
    ManifestAdaptation, ManifestPolicy, OverlayMetadata, apply_manifest_overlay, overlay_metadata,
    register_manifest_adaptation,
};

// The pipeline fixture is shared with the other crates' tests by path, and names this crate
// as they do.
#[cfg(test)]
extern crate self as runnel_core;
#[cfg(test)]
#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

#[cfg(feature = "otel")]
pub mod telemetry;
