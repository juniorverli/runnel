//! Every source and destination type has a page under `docs/reference/sources/` or
//! `docs/reference/destinations/`, the README links both indexes, and the write modes a destination
//! page states are the ones the destination accepts. The modes come from the shipped manifest
//! under `destinations/`; for each adapter this build compiles they are also compared with the
//! pairs of source and write mode that `runnel validate` accepts (`operation_capabilities`).
//! A page cannot drift from the code without this test failing.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Once;

use runnel_core::destinations::{
    DestinationOperation, capabilities, catalog_entry, catalog_ids, parse_source_mode,
    parse_write_mode,
};

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("runnel/cli lives two levels below the workspace root")
        .to_path_buf()
}

fn read(path: &str) -> String {
    std::fs::read_to_string(root().join(path)).unwrap_or_else(|error| panic!("{path}: {error}"))
}

static REGISTER: Once = Once::new();

/// Registers every adapter this build compiles in, and returns the destination types.
fn register_compiled() -> Vec<&'static str> {
    let mut types: Vec<&'static str> = Vec::new();
    REGISTER.call_once(|| {
        runnel_destinations::devnull::register_devnull().expect("devnull");
        #[cfg(feature = "sheets")]
        runnel_sheets::destination::register_destination().expect("sheets");
        #[cfg(feature = "pubsub")]
        runnel_pubsub::destination::register_destination().expect("pubsub");
        #[cfg(feature = "gcs")]
        runnel_gcs::register_gcs().expect("gcs");
        #[cfg(feature = "localfs")]
        runnel_local::register_local().expect("local");
        #[cfg(feature = "s3")]
        runnel_s3::register_s3().expect("s3");
        #[cfg(feature = "azure")]
        runnel_azure_blob::register_azure_blob().expect("azure_blob");
        #[cfg(feature = "bigquery")]
        runnel_bigquery::bigquery_control::register().expect("bigquery");
        #[cfg(feature = "databricks")]
        runnel_databricks::register().expect("databricks");
        #[cfg(feature = "duckdb")]
        runnel_duckdb::register().expect("duckdb");
        #[cfg(feature = "mysql")]
        runnel_mysql::register().expect("mysql");
        #[cfg(feature = "mssql")]
        runnel_mssql::register().expect("mssql");
        #[cfg(feature = "postgres-destination")]
        runnel_postgres::destination::register_destination().expect("postgres");
        #[cfg(feature = "snowflake")]
        runnel_snowflake::register().expect("snowflake");
        #[cfg(feature = "redshift")]
        runnel_redshift::register().expect("redshift");
        #[cfg(feature = "clickhouse")]
        runnel_clickhouse::register().expect("clickhouse");
        #[cfg(feature = "kafka")]
        runnel_kafka::register().expect("kafka");
    });
    types.push("devnull");
    #[cfg(feature = "sheets")]
    types.push("sheets");
    #[cfg(feature = "pubsub")]
    types.push("pubsub");
    #[cfg(feature = "gcs")]
    types.push("gcs");
    #[cfg(feature = "localfs")]
    types.push("local");
    #[cfg(feature = "s3")]
    types.push("s3");
    #[cfg(feature = "azure")]
    types.push("azure_blob");
    #[cfg(feature = "bigquery")]
    types.push("bigquery");
    #[cfg(feature = "databricks")]
    types.push("databricks");
    #[cfg(feature = "duckdb")]
    types.push("duckdb");
    #[cfg(feature = "mysql")]
    types.push("mysql");
    #[cfg(feature = "mssql")]
    types.push("mssql");
    #[cfg(feature = "postgres-destination")]
    types.push("postgres");
    #[cfg(feature = "snowflake")]
    types.push("snowflake");
    #[cfg(feature = "redshift")]
    types.push("redshift");
    #[cfg(feature = "clickhouse")]
    types.push("clickhouse");
    #[cfg(feature = "kafka")]
    types.push("kafka");
    types
}

/// The text of the row `| <label> | ... |` of the fact table that opens a page.
fn fact_row(page: &str, label: &str) -> String {
    let start = format!("| {label} | ");
    let line = page
        .lines()
        .find(|line| line.starts_with(&start))
        .unwrap_or_else(|| panic!("no fact row `{label}`"));
    line[start.len()..].trim_end_matches(" |").to_owned()
}

/// The backticked words of a cell.
fn quoted(cell: &str) -> BTreeSet<String> {
    cell.split('`')
        .skip(1)
        .step_by(2)
        .map(str::to_owned)
        .collect()
}

fn destination_types() -> Vec<String> {
    catalog_ids().into_iter().map(str::to_owned).collect()
}

/// A directory of `sources/` is a source type, except `derived` (the family a runnel-transform or runnel-enrich
/// pipeline reads through) and `pokeapi` (a shipped example manifest of the `api` type).
fn source_types() -> Vec<String> {
    let mut types: Vec<String> = std::fs::read_dir(root().join("sources"))
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.path().is_dir())
        .map(|entry| entry.file_name().into_string().unwrap())
        .filter(|name| !["derived", "pokeapi"].contains(&name.as_str()))
        .collect();
    types.sort();
    types
}

fn cargo_features() -> BTreeSet<String> {
    let cargo = read("runnel/cli/Cargo.toml");
    let section = cargo.split("[features]").nth(1).expect("[features]");
    section
        .lines()
        .take_while(|line| !line.starts_with("[dependencies") && !line.starts_with("[dev-dep"))
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| line.split_once(" = "))
        .map(|(name, _)| name.trim().to_owned())
        .collect()
}

#[test]
fn every_destination_page_is_reachable_through_its_index() {
    let index_path = "docs/reference/destinations/README.md";
    let index = read(index_path);
    assert!(
        read("README.md").contains(&format!("]({index_path})")),
        "the README does not link {index_path}"
    );
    for id in destination_types()
        .into_iter()
        .chain(["iceberg".to_owned()])
    {
        let page = format!("docs/reference/destinations/{id}.md");
        assert!(root().join(&page).is_file(), "{page} is missing");
        assert!(
            index.contains(&format!("]({id}.md)")),
            "the index does not link {id}"
        );
        assert!(
            read(&page).contains("\n## At a glance\n"),
            "{page} has no fact table"
        );
    }
}

#[test]
fn every_source_page_is_reachable_through_its_index() {
    let index_path = "docs/reference/sources/README.md";
    let index = read(index_path);
    assert!(
        read("README.md").contains(&format!("]({index_path})")),
        "the README does not link {index_path}"
    );
    let types = source_types();
    assert!(types.len() >= 9, "sources found: {types:?}");
    for id in types {
        let page = format!("docs/reference/sources/{id}.md");
        assert!(root().join(&page).is_file(), "{page} is missing");
        assert!(
            index.contains(&format!("]({id}.md)")),
            "the index does not link {id}"
        );
        assert!(
            read(&page).contains("\n## At a glance\n"),
            "{page} has no fact table"
        );
    }
}

#[test]
fn the_cargo_feature_of_each_page_exists() {
    let features = cargo_features();
    let mut pages = Vec::new();
    for dir in ["destinations", "sources"] {
        for entry in std::fs::read_dir(root().join("docs/reference").join(dir)).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            if name != "README.md" && name.ends_with(".md") {
                pages.push(format!("docs/reference/{dir}/{name}"));
            }
        }
    }
    for page in pages {
        let text = read(&page);
        let cell = fact_row(&text, "Cargo feature");
        if cell.starts_with("Always compiled") {
            continue;
        }
        let first = quoted(&cell).into_iter().next().expect("a feature");
        let named = cell.split('`').nth(1).unwrap_or(&first).to_owned();
        assert!(
            features.contains(&named),
            "{page}: `{named}` is not a feature of runnel"
        );
    }
}

fn mode_set(cell: &str) -> BTreeSet<String> {
    if cell.starts_with("none") {
        return BTreeSet::new();
    }
    quoted(cell.split(" (").next().unwrap())
}

#[test]
fn the_write_modes_of_each_page_are_the_modes_the_manifest_declares() {
    for id in destination_types() {
        let page = read(&format!("docs/reference/destinations/{id}.md"));
        let mut stated = mode_set(&fact_row(&page, "Full refresh write modes"));
        stated.extend(mode_set(&fact_row(&page, "Incremental write modes")));
        let manifest = catalog_entry(&id).expect("catalog entry").manifest;
        let declared: BTreeSet<String> = manifest["write_modes"]
            .as_array()
            .expect("write_modes")
            .iter()
            .map(|mode| mode.as_str().unwrap().to_owned())
            .collect();
        assert_eq!(
            stated, declared,
            "{id}: the page and destinations/{id}/manifest.yaml differ"
        );
    }
}

#[test]
fn the_write_modes_of_each_page_are_the_pairs_validation_accepts() {
    let compiled = register_compiled();
    assert!(!compiled.is_empty());
    for id in compiled {
        let page = read(&format!("docs/reference/destinations/{id}.md"));
        let capabilities = capabilities(id, DestinationOperation::NativeRun)
            .unwrap_or_else(|| panic!("{id}: no native run capabilities"));
        for (label, source) in [
            ("Full refresh write modes", "full_refresh"),
            ("Incremental write modes", "incremental"),
        ] {
            let stated = mode_set(&fact_row(&page, label));
            let source = parse_source_mode(source).unwrap();
            let accepted: BTreeSet<String> =
                ["append", "overwrite", "append_deduped", "overwrite_deduped"]
                    .into_iter()
                    .filter(|mode| {
                        capabilities.supports_pair(source, parse_write_mode(mode).unwrap())
                    })
                    .map(str::to_owned)
                    .collect();
            assert_eq!(
                stated, accepted,
                "{id}: {label} on the page and in validation differ"
            );
        }
    }
}

/// The cells of the row of the index table that starts with the link of `id`, and the cells of the
/// header row, so a column is found by its name.
fn index_row_and_header(index: &str, id: &str) -> (Vec<String>, Vec<String>) {
    let cells = |line: &str| -> Vec<String> {
        line.trim()
            .trim_matches('|')
            .split('|')
            .map(|cell| cell.trim().to_owned())
            .collect()
    };
    let header = index
        .lines()
        .find(|line| line.starts_with("| Type |"))
        .expect("the index table has a header");
    let row = index
        .lines()
        .find(|line| line.starts_with(&format!("| [`{id}`]({id}.md) |")))
        .unwrap_or_else(|| panic!("the index has no row for {id}"));
    (cells(row), cells(header))
}

#[test]
fn the_stability_of_each_page_and_of_the_index_is_the_one_the_manifest_declares() {
    let index = read("docs/reference/destinations/README.md");
    let column = |header: &[String], name: &str| -> usize {
        header
            .iter()
            .position(|cell| cell == name)
            .unwrap_or_else(|| panic!("the index table has no {name} column"))
    };
    for id in destination_types() {
        let declared = catalog_entry(&id).expect("catalog entry").manifest["stability"]
            .as_str()
            .expect("stability")
            .to_owned();
        let page = read(&format!("docs/reference/destinations/{id}.md"));
        assert_eq!(
            fact_row(&page, "Stability").to_lowercase(),
            declared,
            "{id}: the page and destinations/{id}/manifest.yaml differ in stability"
        );
        let (row, header) = index_row_and_header(&index, &id);
        assert_eq!(
            row[column(&header, "Stability")].to_lowercase(),
            declared,
            "{id}: the index and destinations/{id}/manifest.yaml differ in stability"
        );
        // Evidence is a second fact: the column exists next to stability and is never a stability word.
        let evidence = &row[column(&header, "Evidence")];
        assert!(
            !evidence.is_empty() && !evidence.eq_ignore_ascii_case("experimental"),
            "{id}: the Evidence cell says {evidence:?}"
        );
    }
    // Iceberg is an option of `gcs`, has no manifest of its own, and is experimental.
    let page = read("docs/reference/destinations/iceberg.md");
    assert_eq!(fact_row(&page, "Stability"), "Experimental");
    let (row, header) = index_row_and_header(&index, "iceberg");
    assert_eq!(row[column(&header, "Stability")], "Experimental");
}

/// The members of each feature of `runnel/cli/Cargo.toml`.
fn feature_members() -> std::collections::BTreeMap<String, Vec<String>> {
    let cargo = read("runnel/cli/Cargo.toml");
    let section = cargo.split("[features]").nth(1).expect("[features]");
    section
        .lines()
        .take_while(|line| !line.starts_with("[dependencies") && !line.starts_with("[dev-dep"))
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| line.split_once(" = "))
        .map(|(name, list)| {
            let members = list
                .trim()
                .trim_start_matches('[')
                .trim_end_matches(']')
                .split(',')
                .map(|member| member.trim().trim_matches('"').to_owned())
                .filter(|member| !member.is_empty())
                .collect();
            (name.trim().to_owned(), members)
        })
        .collect()
}

#[test]
fn no_experimental_destination_is_in_the_default_build() {
    let members = feature_members();
    let mut enabled = BTreeSet::new();
    let mut pending = vec!["default".to_owned()];
    while let Some(name) = pending.pop() {
        if !enabled.insert(name.clone()) {
            continue;
        }
        for member in members.get(&name).into_iter().flatten() {
            if !member.starts_with("dep:") && !member.contains('/') {
                pending.push(member.clone());
            }
        }
    }
    assert!(
        enabled.contains("gcs") && enabled.contains("localfs"),
        "{enabled:?}"
    );
    for id in destination_types() {
        if catalog_entry(&id).expect("catalog entry").manifest["stability"] != "experimental" {
            continue;
        }
        let page = read(&format!("docs/reference/destinations/{id}.md"));
        for feature in quoted(&fact_row(&page, "Cargo feature")) {
            assert!(
                !enabled.contains(&feature),
                "{id} is experimental and its feature {feature} is in the default build"
            );
        }
    }
}
