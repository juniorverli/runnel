//! Golden control-column names and output digests for the `_runnel_*` direct layout.
use runnel_core::mapping::{Mapper, MetadataNames};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// Schema identity and canonical format-schema digest for the `_runnel_*` direct layout.
const GOLDEN_SCHEMA_DIGEST: &str =
    "a4ed76a85273695b47235a6719698acd8006577a5d1f26e6cb2b1efeede28d29";
const GOLDEN_FORMAT_DIGEST: &str =
    "a9194d2371daa028cecd1f4de0cfc9e38371e7974d6f6b74af35063a7838dbd5";

fn schema() -> Value {
    json!({"type":"object","properties":{"id":{"type":"integer"}}})
}

fn compile() -> Mapper {
    Mapper::compile_with_metadata(&schema(), "avro").unwrap()
}

fn format_digest(mapper: &Mapper) -> String {
    let bytes = serde_json_canonicalizer::to_vec(mapper.format_schema()).unwrap();
    hex::encode(Sha256::digest(bytes))
}

/// Sorted control columns: every output property except the source `id` and `_runnel_record_json`.
fn control_columns(mapper: &Mapper) -> Vec<String> {
    let mut names: Vec<String> = mapper.format_schema()["properties"]
        .as_object()
        .unwrap()
        .keys()
        .filter(|name| name.as_str() != "id" && name.as_str() != "_runnel_record_json")
        .cloned()
        .collect();
    names.sort();
    names
}

fn sorted(names: &[&str]) -> Vec<String> {
    let mut names: Vec<String> = names.iter().map(|name| (*name).to_owned()).collect();
    names.sort();
    names
}

#[test]
fn control_column_names_for_runnel_direct_layout() {
    let mapper = compile();
    assert_eq!(
        control_columns(&mapper),
        sorted(&[
            "_runnel_raw_id",
            "_runnel_generation_id",
            "_runnel_extracted_at",
            "_runnel_loaded_at",
            "_runnel_metadata_json",
        ])
    );
    let mut declared_required: Vec<String> = mapper.format_schema()["required"]
        .as_array()
        .map(|names| {
            names
                .iter()
                .map(|name| name.as_str().unwrap().to_owned())
                .collect()
        })
        .unwrap_or_default();
    declared_required.sort();
    assert_eq!(
        declared_required,
        sorted(&[
            "_runnel_raw_id",
            "_runnel_extracted_at",
            "_runnel_loaded_at",
            "_runnel_metadata_json"
        ])
    );
}

// The execution write mode is the commit write mode, not a parallel enum.
const _: fn(runnel_core::execution::WriteMode) -> runnel_core::commit::WriteMode = |mode| mode;

#[test]
fn write_and_sync_mode_text_round_trips_and_serializes_to_the_same_text() {
    use runnel_core::commit::{SourceSyncMode, WriteMode};
    assert_eq!(
        WriteMode::ALL.map(WriteMode::as_str),
        ["append", "overwrite", "append_deduped", "overwrite_deduped"]
    );
    assert_eq!(
        SourceSyncMode::ALL.map(SourceSyncMode::as_str),
        ["full_refresh", "incremental"]
    );
    for mode in WriteMode::ALL {
        assert_eq!(WriteMode::parse(mode.as_str()), Some(mode));
        assert_eq!(serde_json::to_value(mode).unwrap(), json!(mode.as_str()));
        assert_eq!(mode.is_deduplicated(), mode.as_str().ends_with("_deduped"));
    }
    for mode in SourceSyncMode::ALL {
        assert_eq!(SourceSyncMode::parse(mode.as_str()), Some(mode));
        assert_eq!(serde_json::to_value(mode).unwrap(), json!(mode.as_str()));
    }
    assert_eq!(WriteMode::parse("Append"), None);
    assert_eq!(WriteMode::parse("deduped"), None);
    assert_eq!(SourceSyncMode::parse("Incremental"), None);
}

#[test]
fn schema_and_format_digests_are_unchanged() {
    let mapper = compile();
    assert_eq!(mapper.identity().schema, GOLDEN_SCHEMA_DIGEST);
    assert_eq!(format_digest(&mapper), GOLDEN_FORMAT_DIGEST);
}

/// The identity document names no control column.
#[test]
fn control_column_names_are_not_in_the_identity_document() {
    let mapper = compile();
    let document = mapper.identity_document();
    let text = document.to_string();
    let names = MetadataNames::new();
    for name in names.all() {
        assert!(
            !text.contains(name),
            "the identity document holds the column {name}"
        );
    }
    let mut keys: Vec<&str> = document
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, ["mapping_policy", "schema"]);
}
