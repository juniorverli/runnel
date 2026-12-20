//! The `_runnel_*` names that the output tables of a stage use beyond the six columns of the output
//! contract: the ten row columns of Runnel Enrich, and the names of the date partition and of the
//! window labels that a transformation adds, which Runnel Transform reads and writes beside the
//! contract. The golden file `golden/stage_column_names.json` holds them. This test fails when one is
//! added, renamed or dropped, when one becomes a name of the contract, or when the page of the output
//! contract stops naming it. A change here is a change of what a reader of a stage's output sees:
//! it needs the owner's decision and the golden, the page and the changelog in one commit.
use std::path::{Path, PathBuf};

use runnel_core::output_contract::{ENRICH_COLUMN_PREFIX, is_contract_column};
use serde_json::Value;

fn golden() -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/stage_column_names.json");
    serde_json::from_str(&std::fs::read_to_string(&path).expect("the golden file"))
        .expect("the golden file is JSON")
}

fn names(value: &Value) -> Vec<String> {
    value
        .as_array()
        .expect("a list of names")
        .iter()
        .map(|name| name.as_str().expect("a name").to_owned())
        .collect()
}

fn repository(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(path)
}

fn read(path: &str) -> String {
    std::fs::read_to_string(repository(path)).unwrap_or_else(|_| panic!("cannot read {path}"))
}

#[test]
fn the_ten_row_columns_of_runnel_enrich_are_the_golden_names_in_their_order() {
    let golden = golden();
    let pinned = names(&golden["enrich"]["row_columns"]);
    assert_eq!(pinned.len(), 10);
    assert_eq!(
        runnel_enrich::row_columns(),
        pinned.iter().map(String::as_str).collect::<Vec<_>>(),
        "a row column of Runnel Enrich changed: this is a change of the output of every enrich stage"
    );
    assert_eq!(golden["enrich"]["prefix"], ENRICH_COLUMN_PREFIX);
    for name in &pinned {
        assert!(name.starts_with(ENRICH_COLUMN_PREFIX), "{name}");
        // A row column is a column of the table's own schema, not a column of the contract, and
        // an output of Runnel Transform or of Runnel Enrich may declare it.
        assert!(!is_contract_column(name), "{name} is a contract column");
        assert!(
            !runnel_runtime::derived::target::reserved_name(name),
            "{name} would be refused in an output table"
        );
    }
}

#[test]
fn the_date_partition_and_window_label_names_are_the_golden_names() {
    let golden = golden();
    let partition = golden["transform"]["partition_column"]
        .as_str()
        .expect("a name");
    assert_eq!(partition, runnel_core::date_partitioning::PARTITION_COLUMN);
    let labels = names(&golden["transform"]["scope_window_labels"]);
    assert_eq!(
        labels,
        ["_runnel_scope_interval_start", "_runnel_scope_interval_end"]
    );
    // The window labels are literals of the date partitioning, which reads them from the output
    // row (`date_partitioning.rs`); the constant above is its column. Neither is a name of the
    // contract, and the output table of a transform stage may not declare them
    // (`RNL-TRANSFORM-RESERVED-COLUMN`): the writer owns them.
    let source = read("runnel/core/src/date_partitioning.rs");
    for name in labels.iter().map(String::as_str).chain([partition]) {
        assert!(!is_contract_column(name), "{name} is a contract column");
        assert!(
            runnel_runtime::derived::target::reserved_name(name),
            "{name} is declarable in an output table"
        );
    }
    for label in &labels {
        assert!(
            source.contains(&format!("\"{label}\"")),
            "date_partitioning.rs no longer names {label}"
        );
    }
}

#[test]
fn the_page_of_the_output_contract_names_every_golden_name() {
    let golden = golden();
    let page = read("docs/reference/output-contract.md");
    let enrich = names(&golden["enrich"]["row_columns"]);
    let transform = names(&golden["transform"]["scope_window_labels"]);
    let partition = golden["transform"]["partition_column"]
        .as_str()
        .expect("a name")
        .to_owned();
    for name in enrich.iter().chain(&transform).chain([&partition]) {
        assert!(
            page.contains(&format!("`{name}`")),
            "docs/reference/output-contract.md does not name `{name}`"
        );
    }
}
