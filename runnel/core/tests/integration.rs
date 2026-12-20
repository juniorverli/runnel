//! The integration test executable of `runnel-core`.
//!
//! Cargo links one executable for every file of `tests/`, so the test files are modules of this
//! file and `Cargo.toml` sets `autotests = false`. To add a test, put the file next to this one
//! and declare it below in file-name order; a file that is neither declared here nor named by a
//! `[[test]]` entry in `Cargo.toml` never runs. A file that needs a feature is gated on it here:
//! the tests that read a protobuf descriptor need `protobuf`. A file that
//! reads or sets the environment, owns a process-wide registry or is named by a script keeps its
//! own `[[test]]` entry.

// Each test file keeps its own `mod common;` and its own include of the shared fixtures, so one
// file is loaded as a module once per test file: `clippy::duplicate_mod` reports exactly that.
#![allow(clippy::duplicate_mod)]

#[path = "archived_scope.rs"]
mod archived_scope;
#[path = "client_certificate.rs"]
mod client_certificate;
#[path = "component_field_owner.rs"]
mod component_field_owner;
#[path = "destination_manifests.rs"]
mod destination_manifests;
#[path = "diagnostic_family_convention.rs"]
mod diagnostic_family_convention;
#[path = "document_schemas.rs"]
mod document_schemas;
#[path = "documentation_blocks.rs"]
mod documentation_blocks;
#[path = "egress_field.rs"]
mod egress_field;
#[path = "golden_control_records.rs"]
mod golden_control_records;
#[cfg(feature = "protobuf")]
#[path = "gtfs_realtime_source.rs"]
mod gtfs_realtime_source;
#[path = "hidden_parent_reads.rs"]
mod hidden_parent_reads;
#[path = "incremental_overlap.rs"]
mod incremental_overlap;
#[path = "insecure_http_field.rs"]
mod insecure_http_field;
#[path = "interval_field.rs"]
mod interval_field;
#[path = "line_endings_digest.rs"]
mod line_endings_digest;
#[path = "maintenance_field.rs"]
mod maintenance_field;
#[path = "manifest_schema_coverage.rs"]
mod manifest_schema_coverage;
#[path = "metadata_compatibility.rs"]
mod metadata_compatibility;
#[path = "metadata_names_golden.rs"]
mod metadata_names_golden;
#[path = "multi_resource_run.rs"]
mod multi_resource_run;
#[path = "native_config_normalization.rs"]
mod native_config_normalization;
#[path = "native_dynamic_streams.rs"]
mod native_dynamic_streams;
#[path = "native_request_signing.rs"]
mod native_request_signing;
#[path = "native_token_pool.rs"]
mod native_token_pool;
#[path = "object_stream_overrides.rs"]
mod object_stream_overrides;
#[path = "parent_detail_incremental.rs"]
mod parent_detail_incremental;
#[path = "partial_manifests.rs"]
mod partial_manifests;
#[path = "partition_retry_run.rs"]
mod partition_retry_run;
#[path = "pipeline_blocks.rs"]
mod pipeline_blocks;
#[path = "pipeline_document.rs"]
mod pipeline_document;
#[path = "pokeapi_example.rs"]
mod pokeapi_example;
#[cfg(feature = "protobuf")]
#[path = "protobuf_decoder_load.rs"]
mod protobuf_decoder_load;
#[path = "raw_files_config.rs"]
mod raw_files_config;
#[path = "raw_files_run.rs"]
mod raw_files_run;
#[path = "response_wait_contexts.rs"]
mod response_wait_contexts;
#[path = "resume_full_refresh_config.rs"]
mod resume_full_refresh_config;
#[path = "scoped_date_partition.rs"]
mod scoped_date_partition;
#[path = "scoped_date_partition_native.rs"]
mod scoped_date_partition_native;
#[path = "scoped_rows.rs"]
mod scoped_rows;
#[path = "secret_rules_golden.rs"]
mod secret_rules_golden;
#[path = "shared_parent_child_incremental.rs"]
mod shared_parent_child_incremental;
#[path = "shipped_source_goldens.rs"]
mod shipped_source_goldens;
#[path = "shipped_sources.rs"]
mod shipped_sources;
#[path = "slo_latency.rs"]
mod slo_latency;
#[path = "source_identity.rs"]
mod source_identity;
#[path = "stream_identity_isolation.rs"]
mod stream_identity_isolation;
#[path = "telemetry_docs.rs"]
mod telemetry_docs;
#[path = "window_partition_files.rs"]
mod window_partition_files;
