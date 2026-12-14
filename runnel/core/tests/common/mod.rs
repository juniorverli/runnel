//! Explicit adapter setup for historical object fixtures; no cloud transport.
//! Each test binary uses a different part of this module.
#![allow(dead_code)]

use runnel_core::destinations::{
    DestinationFlags, DestinationRegistration, ObjectDestinationContract, register,
};
use runnel_core::secrets::{Segment, SlashPathSyntax, register_syntax};
use std::path::Path;
use std::sync::Arc;

/// Reads a schema of the `schemas/` directory by file name, so that a `$ref` from one schema to a
/// sibling file (`runnel-pipeline.schema.json` names `enrich.schema.json`) resolves offline.
struct SchemasDirectory;

impl jsonschema::Retrieve for SchemasDirectory {
    fn retrieve(
        &self,
        uri: &jsonschema::Uri<String>,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let name = uri.path().as_str().rsplit('/').next().unwrap_or_default();
        if !name.ends_with(".schema.json") || name.contains(['\\', '/']) || name.starts_with('.') {
            return Err(format!("{uri} is not a schema of the schemas directory").into());
        }
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../schemas")
            .join(name);
        Ok(serde_json::from_str(&std::fs::read_to_string(path)?)?)
    }
}

/// Compiles a schema of `schemas/`, resolving a relative `$ref` to a sibling schema from the
/// directory.
pub fn compile_schema(schema: &serde_json::Value) -> jsonschema::Validator {
    jsonschema::options()
        .with_base_uri("https://schemas.invalid/")
        .with_retriever(SchemasDirectory)
        .build(schema)
        .unwrap_or_else(|error| panic!("the schema does not compile: {error}"))
}

/// The reference shape a cloud provider registers with the CLI. The core knows no provider, so a
/// test that reads pinned references registers the same table, as the binary does at start.
fn register_reference_syntax() {
    register_syntax(Arc::new(SlashPathSyntax::new(
        "secret-manager",
        &[
            Segment::Literal("projects"),
            Segment::Any,
            Segment::Literal("secrets"),
            Segment::Any,
            Segment::Literal("versions"),
            Segment::Any,
        ],
        Some(1),
    )));
}

pub fn register_objects() {
    register_reference_syntax();
    register(DestinationRegistration {
        destination_type: "gcs",
        contract: Arc::new(ObjectDestinationContract::new("gcs").with_uri_prefix("gs://")),
        flags: DestinationFlags {
            retries_expired_runs: true,
            accepts_files: true,
            ..DestinationFlags::default()
        },
        terminal_records: None,
    })
    .unwrap();
}

/// Scripted ports and a temporary document directory for the neutral execution tests.
pub mod scripted;

/// A descriptor set built in code, and bodies encoded through it, for the protobuf tests.
#[cfg(feature = "protobuf")]
pub mod protobuf_descriptor;
