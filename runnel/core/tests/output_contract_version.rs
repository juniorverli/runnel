//! The output contract changes only with a new version number, a golden file of that version and
//! the reference page, all in one commit. This test fails when the definition in
//! `runnel_core::output_contract` differs from the golden file of its version, when a version has
//! no golden file, and when the page does not state the version or name every column.
use runnel_core::output_contract::{
    CHANGE_TYPES, CONTRACT_VERSION, CONTROL_COLUMNS, FIELD_CHANGE_FIELDS, FILE_LANDING_COLUMNS,
    FILES_COLUMN, META_FIELDS, ORIGIN_REPAIR, ORIGIN_RUN, PAYLOAD_COLUMN, REASON_TYPES,
    RESERVED_CDC_PREFIX, definition, is_reserved_column,
};
use serde_json::Value;
use std::path::PathBuf;

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn golden_path(version: u32) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden/output_contract")
        .join(format!("v{version}.json"))
}

#[test]
fn the_definition_equals_the_golden_file_of_its_version() {
    let path = golden_path(CONTRACT_VERSION);
    let current = definition();
    if std::env::var_os("BLESS_OUTPUT_CONTRACT").is_some() && !path.exists() {
        let text = serde_json::to_string_pretty(&current).unwrap() + "\n";
        std::fs::write(&path, text).unwrap();
    }
    let golden: Value = serde_json::from_str(
        &std::fs::read_to_string(&path)
            .unwrap_or_else(|_| panic!("no golden file for contract version {CONTRACT_VERSION}")),
    )
    .unwrap();
    assert_eq!(
        golden, current,
        "the output contract changed: raise CONTRACT_VERSION, add the golden file of the new \
         version, and update docs/reference/output-contract.md and the changelog in the same commit"
    );
}

#[test]
fn every_version_up_to_the_current_has_a_golden_file_naming_its_number() {
    for version in 2..=CONTRACT_VERSION {
        let text = std::fs::read_to_string(golden_path(version))
            .unwrap_or_else(|_| panic!("contract version {version} has no golden file"));
        let golden: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(golden["version"], version);
    }
    assert!(
        !golden_path(CONTRACT_VERSION + 1).exists(),
        "a golden file exists for a version above CONTRACT_VERSION"
    );
}

#[test]
fn the_page_states_the_version_and_names_every_column() {
    let page = std::fs::read_to_string(root().join("docs/reference/output-contract.md"))
        .expect("docs/reference/output-contract.md");
    assert!(
        page.contains(&format!("Contract version: {CONTRACT_VERSION}")),
        "the page must state `Contract version: {CONTRACT_VERSION}`"
    );
    let names = CONTROL_COLUMNS
        .iter()
        .map(|column| column.name)
        .chain([PAYLOAD_COLUMN, FILES_COLUMN, RESERVED_CDC_PREFIX])
        .chain(FILE_LANDING_COLUMNS);
    for name in names {
        assert!(page.contains(name), "the page does not name `{name}`");
    }
    // The fields of the metadata object and the closed sets of its values are on the page too.
    let values = META_FIELDS
        .into_iter()
        .chain(FIELD_CHANGE_FIELDS)
        .chain([ORIGIN_RUN, ORIGIN_REPAIR])
        .chain(CHANGE_TYPES.map(|value| value.as_str()))
        .chain(REASON_TYPES.map(|value| value.as_str()));
    for name in values {
        assert!(
            page.contains(&format!("`{name}`")),
            "the page does not list `{name}`"
        );
    }
    let changelog = std::fs::read_to_string(root().join("CHANGELOG.md")).expect("CHANGELOG.md");
    assert!(
        changelog.contains(&format!("output contract version {CONTRACT_VERSION}")),
        "CHANGELOG.md must mention `output contract version {CONTRACT_VERSION}`"
    );
}

#[test]
fn control_columns_are_prefixed_nullable_and_unique() {
    let mut seen = std::collections::BTreeSet::new();
    for column in CONTROL_COLUMNS {
        assert!(column.name.starts_with("_runnel_"));
        assert!(column.nullable, "{} must be nullable", column.name);
        assert!(seen.insert(column.name));
        assert!(!column.name.starts_with(RESERVED_CDC_PREFIX));
    }
}

#[test]
fn the_timestamp_cursor_requires_a_completed_publication() {
    let page = std::fs::read_to_string(root().join("docs/reference/output-contract.md")).unwrap();
    let loaded_at = page.split("### `_runnel_loaded_at`").nth(1).unwrap();
    let loaded_at = loaded_at.split("\n## ").next().unwrap();
    assert!(loaded_at.contains("commit pointer or an Iceberg snapshot"));
    assert!(loaded_at.contains("completed flat-parts publication"));
}

#[test]
fn the_timestamp_definition_distinguishes_databases_from_object_destinations() {
    let page = std::fs::read_to_string(root().join("docs/reference/output-contract.md")).unwrap();
    let loaded_at = page.split("### `_runnel_loaded_at`").nth(1).unwrap();
    let loaded_at = loaded_at.split("\n## ").next().unwrap();
    assert!(loaded_at.contains("**Object store destinations** with the staged commit"));
    assert!(loaded_at.contains("**Database destinations**"));
}

#[test]
fn the_reserved_prefix_has_one_exception_the_enrich_row_columns() {
    for column in CONTROL_COLUMNS {
        assert!(is_reserved_column(column.name), "{}", column.name);
    }
    assert!(is_reserved_column(PAYLOAD_COLUMN));
    assert!(is_reserved_column("_runnel_enrich"));
    assert!(is_reserved_column("_runnel_transform_status"));
    assert!(is_reserved_column("_runnel_anything"));
    assert!(!is_reserved_column("_runnel_enrich_status"));
    assert!(!is_reserved_column("_runnel_enrich_enriched_at"));
    assert!(!is_reserved_column("status"));
}
