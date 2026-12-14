//! The one integration test executable of package `runnel`. Cargo links a separate executable for every file
//! in `tests/`, so the files that can share a process are declared here instead (`autotests = false` in
//! Cargo.toml stops Cargo from building them one by one).
//!
//! To add a test file, put it in `tests/` and declare it below with a `#[path]` line, in file-name order.
//! A file that needs a feature the build may leave out gates itself with `#![cfg(...)]` at its top; the
//! ones Cargo.toml used to list with `required-features` are gated here instead. A file that must not
//! share a process (it reads or sets environment variables, asserts a time limit, registers adapters in
//! the process-wide registries, or a script runs it with `--test <name>`) stays its own executable: give
//! it a `[[test]]` table in Cargo.toml with a `# standalone:` comment.
//! `test_layout.rs` fails when a file is declared in neither place.

// Merged files load the same helper (support/native.rs, support/legacy_args.rs) through their own `mod`
// line, as they did when each file was its own crate; clippy::duplicate_mod would flag each repeat.
#![allow(clippy::duplicate_mod)]

#[path = "airbyte_import_refused.rs"]
mod airbyte_import_refused;
#[path = "commands_by_noun.rs"]
mod commands_by_noun;
#[path = "deployment_contract.rs"]
mod deployment_contract;
#[cfg(feature = "airbyte-import")]
#[path = "destination_refusals.rs"]
mod destination_refusals;
#[path = "dockerfile_pins.rs"]
mod dockerfile_pins;
#[path = "documentation_blocks.rs"]
mod documentation_blocks;
#[path = "duckdb_example_validate.rs"]
mod duckdb_example_validate;
#[path = "emulator_scripts_count.rs"]
mod emulator_scripts_count;
#[path = "enrich_command.rs"]
mod enrich_command;
#[path = "evidence_page.rs"]
mod evidence_page;
#[path = "examples_validate.rs"]
mod examples_validate;
#[cfg(feature = "airbyte-import")]
#[path = "exit_code_matrix.rs"]
mod exit_code_matrix;
#[path = "exit_codes.rs"]
mod exit_codes;
#[path = "experimental_destination_notice.rs"]
mod experimental_destination_notice;
#[path = "failure_streams.rs"]
mod failure_streams;
#[path = "features.rs"]
mod features;
#[path = "files_source_cli.rs"]
mod files_source_cli;
#[path = "help.rs"]
mod help;
#[path = "http_manifest_features.rs"]
mod http_manifest_features;
#[path = "iceberg_maintain.rs"]
mod iceberg_maintain;
#[path = "insecure_http.rs"]
mod insecure_http;
#[path = "limits_in_pipeline.rs"]
mod limits_in_pipeline;
#[path = "log_level.rs"]
mod log_level;
#[cfg(feature = "airbyte-import")]
#[path = "manifest.rs"]
mod manifest;
#[path = "manifest_bootstrap.rs"]
mod manifest_bootstrap;
#[path = "manifest_create.rs"]
mod manifest_create;
#[path = "manifest_import_openapi.rs"]
mod manifest_import_openapi;
#[cfg(feature = "airbyte-import")]
#[path = "native_manifest_e2e.rs"]
mod native_manifest_e2e;
// `otlp.rs` declares a module `otlp` itself; a module of the same name
// inside it would trip `clippy::module_inception`, so this one is named differently.
#[path = "otlp.rs"]
mod otlp_tests;
#[path = "pipeline_add.rs"]
mod pipeline_add;
#[path = "pipeline_alone.rs"]
mod pipeline_alone;
#[path = "pipeline_create.rs"]
mod pipeline_create;
#[path = "pipeline_document_identity.rs"]
mod pipeline_document_identity;
#[cfg(feature = "airbyte-import")]
#[path = "raw_files_destinations.rs"]
mod raw_files_destinations;
#[cfg(feature = "airbyte-import")]
#[path = "raw_files_orphans.rs"]
mod raw_files_orphans;
#[cfg(feature = "airbyte-import")]
#[path = "raw_files_run.rs"]
mod raw_files_run;
#[path = "release_image.rs"]
mod release_image;
#[path = "removed_location_flags.rs"]
mod removed_location_flags;
#[path = "repository_hygiene.rs"]
mod repository_hygiene;
#[path = "runnel_view_dedup.rs"]
mod runnel_view_dedup;
#[cfg(feature = "airbyte-import")]
#[path = "schema_drift_local.rs"]
mod schema_drift_local;
#[path = "serve_multi.rs"]
mod serve_multi;
#[path = "serve_otlp.rs"]
mod serve_otlp;
#[cfg(feature = "airbyte-import")]
#[path = "serve_readiness.rs"]
mod serve_readiness;
#[path = "serve_token_digest.rs"]
mod serve_token_digest;
#[path = "sigterm_exit.rs"]
mod sigterm_exit;
#[path = "source_conformance.rs"]
mod source_conformance;
#[path = "test_layout.rs"]
mod test_layout;
#[path = "toolchain_agreement.rs"]
mod toolchain_agreement;
#[cfg(feature = "airbyte-import")]
#[path = "transform_block.rs"]
mod transform_block;
#[path = "transform_command.rs"]
mod transform_command;
#[path = "usage_exit.rs"]
mod usage_exit;
// `vocabulary.rs` declares a module `vocabulary` itself; a module of the same name
// inside it would trip `clippy::module_inception`, so this one is named differently.
#[path = "vocabulary.rs"]
mod vocabulary_tests;
#[path = "workflow_policy.rs"]
mod workflow_policy;
