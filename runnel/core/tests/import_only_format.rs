//! Runnel runs manifests of `kind: manifest` and nothing else, in every build. A document in the
//! Airbyte declarative format is input to the importer: the loader refuses it, the same way with
//! the importer compiled in as without it, and names the command that converts it.
use runnel_core::{adapters, load_source_execution};
use serde_json::{Value, json};

/// The code a build gives the refusal of the declarative format: a build without the importer
/// reports a component it does not contain, a build with it a document it does not run.
fn refusal_code() -> &'static str {
    if cfg!(feature = "airbyte-import") {
        "RNL-MANIFEST-INVALID"
    } else {
        adapters::ADAPTER_NOT_COMPILED
    }
}

fn declarative() -> Value {
    json!({
        "type": "DeclarativeSource",
        "version": "0.1.0",
        "check": {"type": "CheckStream", "stream_names": ["items"]},
        "streams": [{
            "type": "DeclarativeStream",
            "name": "items",
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {
                    "type": "HttpRequester",
                    "url_base": "https://api.example.invalid",
                    "path": "items",
                    "http_method": "GET"
                },
                "record_selector": {
                    "type": "RecordSelector",
                    "extractor": {"type": "DpathExtractor", "field_path": []}
                }
            },
            "schema_loader": {
                "type": "InlineSchemaLoader",
                "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
            }
        }]
    })
}

#[test]
fn the_gate_refuses_the_declarative_format_and_names_the_converting_command() {
    let refusal = adapters::require_runnel_manifest(&declarative()).unwrap_err();
    assert_eq!(refusal.code, refusal_code());
    assert!(
        refusal
            .message
            .contains("runnel manifest import --from airbyte")
    );
    // A document with no `kind` is the same format.
    let mut without_type = declarative();
    without_type.as_object_mut().unwrap().remove("type");
    assert_eq!(
        adapters::require_runnel_manifest(&without_type)
            .unwrap_err()
            .code,
        refusal_code()
    );
}

#[test]
fn the_gate_refuses_another_kind_and_accepts_a_manifest() {
    let other = json!({"api_version": "runnel/v1", "kind": "postgres"});
    assert_eq!(
        adapters::require_runnel_manifest(&other).unwrap_err().code,
        "RNL-MANIFEST-INVALID"
    );
    let manifest = json!({"api_version": "runnel/v1", "kind": "manifest"});
    assert!(adapters::require_runnel_manifest(&manifest).is_ok());
}

#[test]
fn the_loader_refuses_a_file_in_the_declarative_format() {
    let dir = std::env::temp_dir().join(format!("runnel-import-only-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("source.json");
    std::fs::write(&path, serde_json::to_vec(&declarative()).unwrap()).unwrap();
    let connection =
        json!({"id": "items", "streams": [{"name": "items", "sync_mode": "full_refresh"}]});
    let failure = load_source_execution(&path, connection).err().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(failure.0.len(), 1, "{failure:?}");
    assert_eq!(failure.0[0].code, refusal_code());
    assert_eq!(failure.0[0].document, "source");
}

/// What the loader refuses, the importer converts into a document the gate accepts.
#[cfg(feature = "airbyte-import")]
#[test]
fn the_importer_turns_the_refused_document_into_one_the_gate_accepts() {
    let converted = runnel_core::native_manifest::import_airbyte(declarative(), "items", None)
        .unwrap_or_else(|failure| panic!("{failure:?}"));
    assert!(adapters::require_runnel_manifest(&converted).is_ok());
}
