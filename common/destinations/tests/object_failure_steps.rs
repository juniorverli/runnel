//! A failing runtime: each object-store runtime refuses a destination document it cannot use, and
//! the refusal names its component and step (the terminal event's `component` and `step`) with a
//! registered code and nothing of the document.
#![allow(unused_imports, dead_code)]
use std::time::Duration;

use runnel_core::destinations::DestinationRuntime;
use runnel_core::execution::SecretBackend;
use runnel_core::sources::failure::take_failure;
use serde_json::json;

const SECRET_TEXT: &str = "secret-document-text";

fn no_secrets() -> Result<Box<dyn SecretBackend>, &'static str> {
    Err("no secrets in this test")
}

/// Checks `document` with `runtime` and returns the code it refuses with and the step it noted.
#[cfg(any(feature = "s3", feature = "azure", feature = "localfs"))]
fn refusal(
    runtime: &dyn DestinationRuntime,
    document: &serde_json::Value,
) -> (&'static str, String) {
    let _ = take_failure();
    let code = runtime
        .check(document, &no_secrets, Duration::from_secs(1))
        .expect_err("the document is refused");
    let failure = take_failure().expect("the refusal noted its step");
    assert_eq!(failure.code, code);
    assert!(failure.reason.is_none() && failure.file_key.is_none());
    assert!(!format!("{failure:?}").contains(SECRET_TEXT), "{failure:?}");
    (code, format!("{}/{}", failure.component, failure.step))
}

#[cfg(feature = "localfs")]
#[test]
fn a_local_document_without_a_path_names_its_step() {
    let (code, at) = refusal(
        &runnel_destinations::LocalRuntime,
        &json!({"type": "local", "note": SECRET_TEXT}),
    );
    assert_eq!(code, "RNL-DESTINATION-CONFIG-INVALID");
    assert_eq!(at, "local/check_config");
}

#[cfg(feature = "s3")]
#[test]
fn an_s3_document_without_a_bucket_names_its_step() {
    let (code, at) = refusal(
        &runnel_destinations::S3Runtime,
        &json!({"type": "s3", "note": SECRET_TEXT}),
    );
    assert_eq!(code, "RNL-DESTINATION-CONFIG-INVALID");
    assert_eq!(at, "s3/check_config");
}

#[cfg(feature = "azure")]
#[test]
fn an_azure_document_without_a_container_names_its_step() {
    let (code, at) = refusal(
        &runnel_destinations::AzureBlobRuntime,
        &json!({"type": "azure_blob", "note": SECRET_TEXT}),
    );
    assert_eq!(code, "RNL-DESTINATION-CONFIG-INVALID");
    assert_eq!(at, "azure_blob/check_config");
}
