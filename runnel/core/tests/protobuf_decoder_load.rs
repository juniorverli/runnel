//! The `protobuf` response decoder at load: the descriptor file beside the manifest is read,
//! confined to the manifest's folder, and the message is found in it before any run.
mod common;

use common::protobuf_descriptor::{FEED, feed_descriptor};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

fn manifest(descriptor: &str, message: &str) -> Value {
    json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "snapshots", "version": "0.1.0",
        "base_url": "https://api.example.com/",
        "streams": [{
            "name": "items",
            "path": "feed",
            "decoder": {"type": "protobuf", "descriptor": descriptor, "message": message},
            "records_path": ["entity"],
            "schema": {"type": "object"}
        }]
    })
}

/// A project in a scratch directory; `descriptor` is what `feed.pb` holds (`None` writes no file).
fn stage(tag: &str, manifest: &Value, descriptor: Option<&[u8]>) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("protobuf-decoder-load")
        .join(tag);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("manifests/snapshots")).unwrap();
    std::fs::create_dir_all(dir.join("pipelines")).unwrap();
    std::fs::write(
        dir.join("manifests/snapshots/manifest.yaml"),
        serde_json::to_vec_pretty(manifest).unwrap(),
    )
    .unwrap();
    if let Some(bytes) = descriptor {
        std::fs::write(dir.join("manifests/snapshots/feed.pb"), bytes).unwrap();
    }
    // A file the manifest must not reach: it sits beside the manifest's folder.
    std::fs::write(dir.join("manifests/outside.pb"), feed_descriptor()).unwrap();
    std::fs::write(
        dir.join("pipelines/pipeline.json"),
        serde_json::to_vec_pretty(&json!({
            "api_version": "runnel/v1", "kind": "pipeline", "id": "snapshots",
            "source": {"manifest": "snapshots", "config": {}},
            "destination": {
                "manifest": "gcs", "config": {"bucket": "example-bucket", "format": "parquet"}
            },
            "streams": [{"name": "items", "sync_mode": "full_refresh"}],
            "output": {"write_mode": "append"}
        }))
        .unwrap(),
    )
    .unwrap();
    dir.join("pipelines/pipeline.json")
}

fn load(
    tag: &str,
    manifest: &Value,
    descriptor: Option<&[u8]>,
) -> Result<runnel_core::ValidatedConfiguration, Vec<String>> {
    common::register_objects();
    let path = stage(tag, manifest, descriptor);
    runnel_core::load_pipeline(&path, runnel_core::LoadScope::All, None)
        .map_err(|failure| failure.0.iter().map(|d| d.code.to_owned()).collect())
}

fn refused_with(tag: &str, manifest: &Value, descriptor: Option<&[u8]>, code: &str) {
    match load(tag, manifest, descriptor) {
        Ok(_) => panic!("{tag}: the loader accepts the decoder"),
        Err(codes) => assert!(
            codes.iter().any(|found| found == code),
            "{tag}: expected {code}, got {codes:?}"
        ),
    }
}

#[test]
fn a_descriptor_beside_the_manifest_with_the_message_in_it_loads() {
    let descriptor = feed_descriptor();
    if let Err(codes) = load("valid", &manifest("feed.pb", FEED), Some(&descriptor)) {
        panic!("the decoder is refused: {codes:?}");
    }
}

#[test]
fn a_descriptor_outside_the_manifest_folder_is_refused() {
    let descriptor = feed_descriptor();
    refused_with(
        "outside",
        &manifest("../outside.pb", FEED),
        Some(&descriptor),
        "RNL-PROTOBUF-DESCRIPTOR-OUTSIDE-BUNDLE",
    );
}

#[test]
fn a_descriptor_file_that_is_missing_or_empty_is_refused() {
    refused_with(
        "missing",
        &manifest("feed.pb", FEED),
        None,
        "RNL-PROTOBUF-DESCRIPTOR-READ",
    );
    refused_with(
        "empty",
        &manifest("feed.pb", FEED),
        Some(b""),
        "RNL-PROTOBUF-DESCRIPTOR-READ",
    );
}

#[test]
fn a_descriptor_file_over_four_mebibytes_is_refused() {
    let big = vec![0_u8; 4 * 1024 * 1024 + 1];
    refused_with(
        "too-large",
        &manifest("feed.pb", FEED),
        Some(&big),
        "RNL-PROTOBUF-DESCRIPTOR-TOO-LARGE",
    );
}

#[test]
fn a_message_the_descriptor_does_not_define_is_refused_at_load() {
    let descriptor = feed_descriptor();
    refused_with(
        "message",
        &manifest("feed.pb", "feed.v1.Missing"),
        Some(&descriptor),
        "RNL-EXECUTION-PROTOBUF-MESSAGE",
    );
}

#[test]
fn a_file_that_is_not_a_descriptor_set_is_refused_at_load() {
    refused_with(
        "not-a-set",
        &manifest("feed.pb", FEED),
        Some(b"\xff\xff\xff this is not a descriptor set"),
        "RNL-EXECUTION-PROTOBUF-DESCRIPTOR",
    );
}

#[test]
fn a_decoder_without_a_message_is_refused() {
    let descriptor = feed_descriptor();
    assert!(load("no-message", &manifest("feed.pb", ""), Some(&descriptor)).is_err());
}
