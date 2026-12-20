//! Every source and destination type has a page under `docs/reference/sources/` or
//! `docs/reference/destinations/`, the README links both indexes, and the write modes a destination
//! page states are the ones the destination accepts. The modes come from the shipped manifest
//! under `destinations/`; for each adapter this build compiles they are also compared with the
//! pairs of source and write mode that `runnel validate` accepts (`operation_capabilities`).
//! The repair table of `docs/reference/repair.md` (destination by operation) and the repair row of each
//! page are compared with the repair block of each manifest, its stability, and the jobs of
//! `.github/workflows/gate.yml` that prove it.
//! The write-mode contract of `docs/reference/delivery-guarantees.md` (the matrix of destination by write
//! mode, the commit and default columns, the divergence table and the refusals of an absent mode), the
//! mode columns of the destination index, the sync-mode matrix of
//! `docs/compatibility/destination-output-contract.md` and the table of what a commit makes visible are
//! compared with the manifests, with the pairs each compiled type declares, and with the refusal each
//! compiled type gives an absent mode today.
//! A page cannot drift from the code without this test failing.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Once;

use runnel_core::destinations::{
    DestinationOperation, REPAIR_DESTINATION_UNSUPPORTED, STANDARD_MODE_PAIRS, StreamSelection,
    capabilities, catalog_entry, catalog_ids, parse_source_mode, parse_write_mode,
    preflight_operation, registered, repair_dedup_declared, stability_declared,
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

// ---- Repair: the support table of docs/reference/repair.md ----

const REPAIR_SUPPORTED: &str = "supported";
const REPAIR_UNPROVEN: &str = "experimental (unproven)";
const REPAIR_REFUSED: &str = "refused (RNL-REPAIR-DESTINATION-UNSUPPORTED)";
/// The commands of a repair, in the order of the columns of the support table. A repair that stopped
/// is resumed by `run`, which has a column of its own because its proof is a case of its own.
const REPAIR_OPERATIONS: [&str; 5] = ["plan", "run", "resume", "list", "abandon"];

/// The cells of a Markdown table row.
fn table_cells(line: &str) -> Vec<String> {
    line.trim()
        .trim_matches('|')
        .split('|')
        .map(|cell| cell.trim().to_owned())
        .collect()
}

/// The body of the `## heading` section of a page, up to the next `## `.
fn section(page: &str, heading: &str) -> String {
    let start = format!("\n## {heading}\n");
    let from = page
        .find(&start)
        .unwrap_or_else(|| panic!("no section `{heading}`"))
        + start.len();
    let rest = &page[from..];
    rest[..rest.find("\n## ").unwrap_or(rest.len())].to_owned()
}

/// The rows of the tables of a section that start with a backticked name, as cells.
fn backticked_rows(section: &str) -> Vec<Vec<String>> {
    section
        .lines()
        .filter(|line| line.starts_with("| `"))
        .map(table_cells)
        .collect()
}

/// The first backticked word of a cell.
fn first_quoted(cell: &str) -> String {
    cell.split('`')
        .nth(1)
        .unwrap_or_else(|| panic!("no backticked word in {cell:?}"))
        .to_owned()
}

/// The names of the jobs of a workflow file, in the order they are written.
fn job_names(workflow: &str) -> Vec<String> {
    let jobs = workflow
        .lines()
        .skip_while(|line| *line != "jobs:")
        .skip(1)
        .take_while(|line| line.is_empty() || line.starts_with(' '));
    jobs.filter(|line| line.starts_with("  ") && !line.starts_with("   "))
        .filter_map(|line| line.trim().strip_suffix(':').map(str::to_owned))
        .filter(|name| !name.starts_with('#') && !name.contains(' '))
        .collect()
}

/// The lines of one job of a workflow file.
fn job_text(workflow: &str, job: &str) -> String {
    let header = format!("  {job}:");
    let mut lines = workflow.lines().skip_while(|line| *line != header);
    assert!(lines.next().is_some(), "gate.yml has no job `{job}`");
    lines
        .take_while(|line| line.is_empty() || line.starts_with("   "))
        .collect::<Vec<_>>()
        .join("\n")
}

/// The jobs of the Gate that run the repair proof of `id` and gate a merge: the job that runs the
/// test target of the proof for that destination, with the settings that make it run.
fn gate_jobs_proving_repair(id: &str) -> Vec<String> {
    let workflow = read(".github/workflows/gate.yml");
    let gate_script = read("dev/scripts/gate.sh");
    job_names(&workflow)
        .into_iter()
        .filter(|job| {
            let text = job_text(&workflow, job);
            if text.contains("continue-on-error") {
                return false;
            }
            match id {
                "local" => {
                    text.contains("--test emulator_repair") && text.contains("--include-ignored")
                }
                "gcs" | "s3" | "azure_blob" => {
                    let emulator = match id {
                        "gcs" => "RUNNEL_TEST_FLOCI_GCP",
                        "s3" => "RUNNEL_TEST_FLOCI_AWS",
                        _ => "RUNNEL_TEST_FLOCI_AZ",
                    };
                    text.contains("--test emulator_repair")
                        && text.contains("--include-ignored")
                        && text.contains(emulator)
                }
                "postgres" | "mysql" | "mssql" => {
                    text.contains("--test table_repair")
                        && text.contains(&format!("--ignored {id}_"))
                }
                // The DuckDB cells are not ignored: the workspace test of the Gate runs them.
                "duckdb" => {
                    text.contains("dev/scripts/gate.sh test")
                        && gate_script.contains("runnel/duckdb")
                }
                _ => false,
            }
        })
        .collect()
}

/// What the code declares of a repair on `id`: refused when its manifest has no `repair` block,
/// supported when it has one and the destination is stable, unproven when it has one and the
/// destination is experimental. `iceberg` is an option of `gcs`, `s3` and `azure_blob`, has no
/// manifest, and no repair code or test looks at it.
fn declared_repair_status(id: &str) -> &'static str {
    if id == "iceberg" {
        assert!(
            catalog_entry("iceberg").is_none(),
            "iceberg has a manifest now"
        );
        for host in ["gcs", "s3", "azure_blob"] {
            assert!(
                repair_dedup_declared(host).is_some(),
                "{host} no longer declares a repair, so `table: iceberg` on it is refused"
            );
        }
        return REPAIR_UNPROVEN;
    }
    match (repair_dedup_declared(id), stability_declared(id)) {
        (None, _) => REPAIR_REFUSED,
        (Some(_), Some("stable")) => REPAIR_SUPPORTED,
        (Some(_), _) => REPAIR_UNPROVEN,
    }
}

#[test]
fn the_repair_support_table_lists_every_destination_with_what_the_manifest_declares() {
    assert_eq!(
        REPAIR_DESTINATION_UNSUPPORTED, "RNL-REPAIR-DESTINATION-UNSUPPORTED",
        "the refused cells of the table name this code"
    );
    let page = read("docs/reference/repair.md");
    let table = section(&page, "Support by destination and operation");
    let header = table
        .lines()
        .find(|line| line.starts_with("| Destination |"))
        .map(table_cells)
        .expect("the support table has a header");
    let mut expected_header = vec!["Destination".to_owned()];
    expected_header.extend(REPAIR_OPERATIONS.iter().map(|name| (*name).to_owned()));
    expected_header.push("Proof job".to_owned());
    assert_eq!(header, expected_header);

    let mut stated = BTreeSet::new();
    for row in backticked_rows(&table) {
        assert_eq!(row.len(), header.len(), "{row:?}");
        let id = first_quoted(&row[0]);
        assert!(stated.insert(id.clone()), "{id} has two rows");
        let status = declared_repair_status(&id);
        for (operation, cell) in REPAIR_OPERATIONS
            .iter()
            .zip(&row[1..=REPAIR_OPERATIONS.len()])
        {
            assert_eq!(
                cell, status,
                "{id}: `{operation}` in repair.md and the manifest of {id} (repair block, stability) differ"
            );
        }
        let proof = row.last().expect("proof job");
        if status == REPAIR_SUPPORTED {
            let jobs = gate_jobs_proving_repair(&id);
            assert!(
                jobs.contains(&first_quoted(proof)),
                "{id}: repair.md names the job {proof}, the jobs of gate.yml that run its repair proof are {jobs:?}"
            );
        } else {
            assert_eq!(
                proof, "none",
                "{id} has no proof job, so the cell says none"
            );
        }
    }
    let expected: BTreeSet<String> = destination_types()
        .into_iter()
        .chain(["iceberg".to_owned()])
        .collect();
    assert_eq!(
        stated, expected,
        "the support table has one row for each destination type and one for iceberg"
    );
}

#[test]
fn the_evidence_table_of_repair_md_names_the_jobs_and_labels_of_the_support_table() {
    let page = read("docs/reference/repair.md");
    let support = backticked_rows(&section(&page, "Support by destination and operation"));
    let evidence = backticked_rows(&section(&page, "Evidence per destination"));
    assert!(!evidence.is_empty());
    let mut seen = BTreeSet::new();
    for row in evidence {
        assert_eq!(row.len(), 5, "{row:?}");
        let id = first_quoted(&row[0]);
        seen.insert(id.clone());
        let status = declared_repair_status(&id);
        let (job, label) = (&row[3], &row[4]);
        if status == REPAIR_SUPPORTED {
            assert_eq!(label, "stable", "{id}");
            let jobs = gate_jobs_proving_repair(&id);
            assert!(
                jobs.contains(&first_quoted(job)),
                "{id}: the evidence table names the Gate job {job}, the jobs of gate.yml that run its proof are {jobs:?}"
            );
            let in_support = support
                .iter()
                .find(|support_row| first_quoted(&support_row[0]) == id)
                .unwrap_or_else(|| panic!("{id} has no row in the support table"));
            assert_eq!(
                first_quoted(job),
                first_quoted(in_support.last().expect("proof job")),
                "{id}: the evidence table and the support table name another job"
            );
        } else {
            assert_eq!(label, "experimental", "{id}");
        }
    }
    for id in destination_types() {
        if declared_repair_status(&id) != REPAIR_REFUSED {
            assert!(
                seen.contains(&id),
                "{id} declares a repair and has no evidence row"
            );
        }
    }
}

#[test]
fn the_repair_row_of_each_destination_page_states_what_the_manifest_declares() {
    let value_words = ["none", "replace", "skip_existing", "when_changed"];
    for id in destination_types()
        .into_iter()
        .chain(["iceberg".to_owned()])
    {
        let page = read(&format!("docs/reference/destinations/{id}.md"));
        assert!(
            !page.contains("--dedup none"),
            "{id}: `--dedup none` was renamed `replace`"
        );
        let row = fact_row(&page, "`runnel repair`");
        let status = declared_repair_status(&id);
        if status == REPAIR_REFUSED {
            assert!(row.starts_with("No"), "{id}: {row}");
            assert!(row.contains(REPAIR_DESTINATION_UNSUPPORTED), "{id}: {row}");
            continue;
        }
        assert!(row.starts_with("Yes"), "{id}: {row}");
        // The values of `--dedup` are the ones the manifest of the destination declares; iceberg
        // takes those of the object store it sits on.
        let declared: BTreeSet<String> =
            repair_dedup_declared(if id == "iceberg" { "gcs" } else { id.as_str() })
                .expect("a declared repair")
                .into_iter()
                .collect();
        let stated: BTreeSet<String> = quoted(&row)
            .into_iter()
            .filter(|word| value_words.contains(&word.as_str()))
            .collect();
        assert_eq!(
            stated, declared,
            "{id}: the `--dedup` values of the page and the manifest differ"
        );
        let says_experimental = row.to_lowercase().contains("experimental");
        assert_eq!(
            says_experimental,
            status == REPAIR_UNPROVEN,
            "{id}: the repair row says {row:?}, the support table says {status}"
        );
    }
}

#[test]
fn a_table_destination_page_says_that_a_repair_takes_append_deduped_streams() {
    for id in destination_types() {
        let manifest = catalog_entry(&id).expect("catalog entry").manifest;
        let repairs_in_transactions = manifest["repair"]["commit"] == "transaction";
        let has_append_deduped = manifest["write_modes"]
            .as_array()
            .expect("write_modes")
            .iter()
            .any(|mode| mode.as_str() == Some("append_deduped"));
        if !(repairs_in_transactions && has_append_deduped) {
            continue;
        }
        let page = read(&format!("docs/reference/destinations/{id}.md"));
        let repair = section(&page, "Repair");
        assert!(
            repair.contains("`append_deduped`"),
            "{id}: the Repair section says a repair works only on `append`, but the destination also repairs `append_deduped` streams"
        );
    }
}

/// The text of every Rust file under `dir`, found recursively.
fn rust_sources(dir: &Path) -> String {
    let mut text = String::new();
    for entry in std::fs::read_dir(dir).unwrap_or_else(|error| panic!("{}: {error}", dir.display()))
    {
        let path = entry.expect("directory entry").path();
        if path.is_dir() {
            text.push_str(&rust_sources(&path));
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            text.push_str(&std::fs::read_to_string(&path).expect("a Rust source file"));
        }
    }
    text
}

#[test]
fn a_table_destination_that_repairs_by_replace_checks_the_bounds_of_its_cursor_column() {
    // `--dedup replace` deletes by the window's bounds. Core refuses a bound the cursor column
    // cannot hold (`RNL-REPAIR-BOUND-UNREPRESENTABLE`) when the destination says what the column
    // holds, so every destination that repairs in transactions must say it.
    let mut checked = Vec::new();
    for id in destination_types() {
        let manifest = catalog_entry(&id).expect("catalog entry").manifest;
        if manifest["repair"]["commit"] != "transaction" {
            continue;
        }
        let sources = rust_sources(&root().join(format!("adapters/{id}/src")));
        assert!(
            sources.contains("fn repair_cursor_column("),
            "{id} repairs in transactions and gives no cursor column to check the bounds of a replace against"
        );
        checked.push(id);
    }
    for id in [
        "duckdb",
        "postgres",
        "mysql",
        "mssql",
        "snowflake",
        "redshift",
    ] {
        assert!(checked.iter().any(|checked| checked == id), "{id}");
    }
    let page = read("docs/reference/repair.md");
    assert!(
        !page.contains("do not run it"),
        "repair.md says that a table destination does not run the bounds check"
    );
}

// ---- Write modes: the single contract of docs/reference/delivery-guarantees.md ----

const CONTRACT_PAGE: &str = "docs/reference/delivery-guarantees.md";
/// The write modes, in the order of the columns of the matrix.
const WRITE_MODE_ORDER: [&str; 4] = ["append", "overwrite", "append_deduped", "overwrite_deduped"];
/// The destination types that keep no cursor and so take full refresh only, whatever their manifest
/// lists: `devnull` stores nothing, so an incremental read would start again on every run.
const FULL_REFRESH_ONLY: [&str; 1] = ["devnull"];

/// What a destination type answers today to a write mode its manifest does not list: the type, the
/// mode, and the code of the diagnostic that `runnel validate` shows. The codes are existing codes and
/// are not unified here (that is a decision of the owner); a change of any of them fails the tests
/// below, so it is seen.
const ABSENT_MODE_CODES: [(&str, &str, &str); 14] = [
    (
        "clickhouse",
        "append_deduped",
        "RNL-CLICKHOUSE-DESTINATION-INVALID",
    ),
    ("snowflake", "append_deduped", "RNL-SNOWFLAKE-CONFIG"),
    ("snowflake", "overwrite_deduped", "RNL-SNOWFLAKE-CONFIG"),
    ("redshift", "append_deduped", "RNL-REDSHIFT-CONFIG"),
    ("redshift", "overwrite_deduped", "RNL-REDSHIFT-CONFIG"),
    ("sheets", "append_deduped", "RNL-SHEETS-DESTINATION-INVALID"),
    (
        "sheets",
        "overwrite_deduped",
        "RNL-SHEETS-DESTINATION-INVALID",
    ),
    ("pubsub", "overwrite", "RNL-PUBSUB-DESTINATION-INVALID"),
    ("pubsub", "append_deduped", "RNL-PUBSUB-DESTINATION-INVALID"),
    (
        "pubsub",
        "overwrite_deduped",
        "RNL-PUBSUB-DESTINATION-INVALID",
    ),
    ("kafka", "overwrite", "RNL-KAFKA-DESTINATION-INVALID"),
    ("kafka", "append_deduped", "RNL-KAFKA-DESTINATION-INVALID"),
    (
        "kafka",
        "overwrite_deduped",
        "RNL-KAFKA-DESTINATION-INVALID",
    ),
    (
        "devnull",
        "append_deduped",
        "RNL-SYNC-DESTINATION-INCOMPATIBLE",
    ),
];

/// The commit boundary the contract page states for the types whose manifest has no `repair` block
/// (the others state the word of `repair.commit`, which a test compares).
const UNREPAIRED_COMMIT_CLASSES: [(&str, &str); 7] = [
    ("bigquery", "job, then control state"),
    ("databricks", "statement or steps"),
    ("clickhouse", "table swap, then markers"),
    ("sheets", "request"),
    ("pubsub", "request"),
    ("kafka", "request"),
    ("devnull", "none"),
];

/// A pair of sync mode and write mode, as the words of the documents.
type Pair = (String, String);

/// The write modes a destination type lists in its manifest.
fn declared_modes(id: &str) -> BTreeSet<String> {
    let manifest = catalog_entry(id)
        .unwrap_or_else(|| panic!("{id} has no manifest"))
        .manifest;
    manifest["write_modes"]
        .as_array()
        .expect("write_modes")
        .iter()
        .map(|mode| mode.as_str().expect("a write mode").to_owned())
        .collect()
}

/// `stable` or `experimental`, as the manifest says.
fn stability_of(id: &str) -> String {
    let manifest = catalog_entry(id)
        .unwrap_or_else(|| panic!("{id} has no manifest"))
        .manifest;
    manifest["stability"]
        .as_str()
        .expect("stability")
        .to_owned()
}

fn standard_pairs() -> BTreeSet<Pair> {
    STANDARD_MODE_PAIRS
        .iter()
        .map(|pair| {
            (
                pair.source.as_str().to_owned(),
                pair.destination.as_str().to_owned(),
            )
        })
        .collect()
}

/// The pairs of sync mode and write mode a type takes part in, as its manifest says: the standard
/// five that use a mode it lists, and for a type that keeps no cursor, those of full refresh. A test
/// compares this rule with the pairs each compiled type declares in code.
fn implied_pairs(id: &str) -> BTreeSet<Pair> {
    let modes = declared_modes(id);
    standard_pairs()
        .into_iter()
        .filter(|(source, mode)| {
            modes.contains(mode) && !(FULL_REFRESH_ONLY.contains(&id) && source == "incremental")
        })
        .collect()
}

/// The write modes the manifest of `id` does not list, in the order of the matrix.
fn absent_modes(id: &str) -> Vec<&'static str> {
    let declared = declared_modes(id);
    WRITE_MODE_ORDER
        .into_iter()
        .filter(|mode| !declared.contains(*mode))
        .collect()
}

/// The code pinned for an absent mode of a type.
fn pinned_code(id: &str, mode: &str) -> &'static str {
    ABSENT_MODE_CODES
        .iter()
        .find(|(kind, absent, _)| *kind == id && *absent == mode)
        .map(|(_, _, code)| *code)
        .unwrap_or_else(|| {
            panic!("{id} does not list {mode} and the test pins no refusal code for it")
        })
}

/// The rows of the table between `<!-- {name}:begin -->` and `<!-- {name}:end -->`: its header and
/// its body rows, as cells.
fn marked_table(page: &str, name: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let begin = format!("<!-- {name}:begin -->");
    let end = format!("<!-- {name}:end -->");
    let from = page
        .find(&begin)
        .unwrap_or_else(|| panic!("the page has no {begin}"))
        + begin.len();
    let to = page
        .find(&end)
        .unwrap_or_else(|| panic!("the page has no {end}"));
    let mut lines = page[from..to].lines().filter(|line| line.starts_with('|'));
    let header = table_cells(lines.next().expect("a header row"));
    let rows = lines
        .filter(|line| !line.starts_with("|---"))
        .map(table_cells)
        .collect();
    (header, rows)
}

#[test]
fn every_manifest_lists_the_write_modes_of_the_pairs_it_takes_part_in() {
    assert_eq!(
        standard_pairs().len(),
        5,
        "the standard pairs are five: {:?}",
        standard_pairs()
    );
    for id in destination_types() {
        let modes = declared_modes(&id);
        assert!(modes.contains("append"), "{id} does not list `append`");
        let paired: BTreeSet<String> = implied_pairs(&id)
            .into_iter()
            .map(|(_, mode)| mode)
            .collect();
        assert_eq!(
            modes, paired,
            "{id}: a write mode its manifest lists takes part in no pair the type can accept"
        );
    }
}

#[test]
fn the_pairs_each_compiled_type_declares_are_the_ones_its_manifest_implies() {
    for id in register_compiled() {
        let declared = capabilities(id, DestinationOperation::NativeRun)
            .unwrap_or_else(|| panic!("{id}: no native run capabilities"));
        let actual: BTreeSet<Pair> = declared
            .mode_pairs
            .iter()
            .map(|pair| {
                (
                    pair.source.as_str().to_owned(),
                    pair.destination.as_str().to_owned(),
                )
            })
            .collect();
        assert_eq!(
            actual,
            implied_pairs(id),
            "{id}: the mode pairs of the code and the write modes of destinations/{id}/manifest.yaml differ"
        );
    }
}

#[test]
fn the_mode_columns_of_the_destination_index_are_the_pairs_each_manifest_implies() {
    let index = read("docs/reference/destinations/README.md");
    for id in destination_types() {
        let (row, header) = index_row_and_header(&index, &id);
        for (name, source) in [
            ("Full refresh modes", "full_refresh"),
            ("Incremental modes", "incremental"),
        ] {
            let column = header
                .iter()
                .position(|cell| cell == name)
                .unwrap_or_else(|| panic!("the index table has no {name} column"));
            let implied: BTreeSet<String> = implied_pairs(&id)
                .into_iter()
                .filter(|(pair_source, _)| pair_source == source)
                .map(|(_, mode)| mode)
                .collect();
            assert_eq!(
                mode_set(&row[column]),
                implied,
                "{id}: `{name}` in the index and the pairs of its manifest differ"
            );
        }
    }
}

#[test]
fn the_sync_mode_matrix_of_the_compatibility_page_is_what_the_manifests_imply() {
    let page = read("docs/compatibility/destination-output-contract.md");
    let table = section(&page, "Sync-mode matrix");
    let columns = [
        ("full_refresh", "overwrite"),
        ("full_refresh", "append"),
        ("full_refresh", "overwrite_deduped"),
        ("incremental", "append"),
        ("incremental", "append_deduped"),
    ];
    let header = table
        .lines()
        .find(|line| line.starts_with("| Destination |"))
        .map(table_cells)
        .expect("the matrix has a header");
    assert_eq!(
        header,
        [
            "Destination",
            "Full Refresh - Overwrite",
            "Full Refresh - Append",
            "Full Refresh - Overwrite + Deduped",
            "Incremental - Append",
            "Incremental - Append + Deduped",
        ]
    );
    let mut seen = BTreeSet::new();
    for row in backticked_rows(&table) {
        assert_eq!(row.len(), 6, "{row:?}");
        let id = first_quoted(&row[0]);
        assert!(seen.insert(id.clone()), "{id} has two rows");
        let implied = implied_pairs(&id);
        let stable = stability_of(&id) == "stable";
        for ((source, mode), cell) in columns.iter().zip(&row[1..]) {
            let taken = implied.contains(&((*source).to_owned(), (*mode).to_owned()));
            let expected = match (taken, stable) {
                (false, _) => "Not accepted",
                (true, true) => "Implemented",
                (true, false) => "Experimental",
            };
            assert!(
                cell.starts_with(expected),
                "{id}: {source} with {mode} says {cell:?}; its manifest and pairs say {expected}"
            );
        }
    }
    let expected: BTreeSet<String> = destination_types().into_iter().collect();
    assert_eq!(
        seen, expected,
        "the sync-mode matrix has one row for each destination type"
    );
}

/// What a cell of the contract matrix says of `mode` on `id`.
fn expected_matrix_cell(id: &str, mode: &str) -> String {
    if declared_modes(id).contains(mode) {
        if stability_of(id) == "stable" {
            "supported".to_owned()
        } else {
            "experimental".to_owned()
        }
    } else {
        format!("refused ({})", pinned_code(id, mode))
    }
}

#[test]
fn the_write_mode_matrix_of_the_contract_page_is_what_the_manifests_declare() {
    let page = read(CONTRACT_PAGE);
    let (header, rows) = marked_table(&page, "write-modes");
    let mut expected_header = vec!["Destination".to_owned()];
    expected_header.extend(WRITE_MODE_ORDER.iter().map(|mode| format!("`{mode}`")));
    assert_eq!(header, expected_header);
    let mut seen = BTreeSet::new();
    for row in rows {
        assert_eq!(row.len(), header.len(), "{row:?}");
        let id = first_quoted(&row[0]);
        assert!(seen.insert(id.clone()), "{id} has two rows");
        for (mode, cell) in WRITE_MODE_ORDER.iter().zip(&row[1..]) {
            let expected = if id == "iceberg" {
                // An option of its host: no manifest, experimental.
                "experimental".to_owned()
            } else {
                expected_matrix_cell(&id, mode)
            };
            assert_eq!(
                cell, &expected,
                "{id}: `{mode}` on the contract page and in destinations/{id}/manifest.yaml differ"
            );
        }
    }
    let expected: BTreeSet<String> = destination_types()
        .into_iter()
        .chain(["iceberg".to_owned()])
        .collect();
    assert_eq!(
        seen, expected,
        "the matrix has one row for each destination type and one for iceberg"
    );
    assert!(
        catalog_entry("iceberg").is_none(),
        "iceberg has a manifest now: its row is read from it"
    );
    for host in ["gcs", "s3", "azure_blob"] {
        assert_eq!(
            absent_modes(host),
            Vec::<&str>::new(),
            "{host} hosts iceberg, which takes every write mode of its host"
        );
    }
}

#[test]
fn the_pinned_codes_of_an_absent_mode_cover_exactly_the_modes_the_manifests_do_not_list() {
    let pinned: BTreeSet<(String, String)> = ABSENT_MODE_CODES
        .iter()
        .map(|(id, mode, _)| ((*id).to_owned(), (*mode).to_owned()))
        .collect();
    assert_eq!(
        pinned.len(),
        ABSENT_MODE_CODES.len(),
        "a cell is pinned twice"
    );
    let mut absent = BTreeSet::new();
    for id in destination_types() {
        for mode in absent_modes(&id) {
            absent.insert((id.clone(), mode.to_owned()));
        }
    }
    assert_eq!(
        pinned, absent,
        "a write mode that a manifest does not list needs its refusal code pinned here"
    );
}

#[test]
fn the_refusal_table_of_the_contract_page_is_the_pinned_codes() {
    let page = read(CONTRACT_PAGE);
    let (header, rows) = marked_table(&page, "write-mode-refusals");
    assert_eq!(
        header,
        ["Destination", "Modes not accepted", "Code", "Where"]
    );
    let mut seen = BTreeSet::new();
    for row in rows {
        assert_eq!(row.len(), 4, "{row:?}");
        let id = first_quoted(&row[0]);
        assert!(seen.insert(id.clone()), "{id} has two rows");
        let stated: BTreeSet<String> = quoted(&row[1]);
        let absent: BTreeSet<String> = absent_modes(&id).into_iter().map(str::to_owned).collect();
        assert_eq!(stated, absent, "{id}: the modes of the refusal table");
        let code = first_quoted(&row[2]);
        for mode in &absent {
            assert_eq!(pinned_code(&id, mode), code, "{id}/{mode}");
        }
        assert!(row[3].starts_with("`/write_mode`"), "{id}: {}", row[3]);
    }
    let expected: BTreeSet<String> = destination_types()
        .into_iter()
        .filter(|id| !absent_modes(id).is_empty())
        .collect();
    assert_eq!(
        seen, expected,
        "the refusal table has one row for each type that does not list every mode"
    );
}

/// A destination document of `id` that is valid in every field but, perhaps, the write mode.
fn document_with_mode(id: &str, mode: &str) -> serde_json::Value {
    use serde_json::json;
    let schema = json!({"type": "object", "properties": {"id": {"type": "integer"}}});
    match id {
        "clickhouse" => json!({
            "type": "clickhouse",
            "url": "https://clickhouse.example:8443",
            "database": "db",
            "table_prefix": "runnel",
            "user_secret": "env:RUNNEL_TEST_CLICKHOUSE_USER",
            "password_secret": "env:RUNNEL_TEST_CLICKHOUSE_PASSWORD",
            "write_mode": mode,
            "schema": schema,
        }),
        "snowflake" => json!({
            "type": "snowflake",
            "account": "myorg-account",
            "database": "ANALYTICS",
            "oauth_token_secret": "env:RUNNEL_TEST_SNOWFLAKE_TOKEN",
            "write_mode": mode,
            "schema": schema,
        }),
        "redshift" => json!({
            "type": "redshift",
            "region": "us-east-1",
            "database": "dev",
            "target_schema": "analytics",
            "workgroup_name": "workgroup",
            "s3_bucket": "bucket",
            "iam_role_arn": "arn:aws:iam::123456789012:role/RedshiftRead",
            "write_mode": mode,
            "schema": schema,
        }),
        "sheets" => json!({
            "type": "sheets",
            "spreadsheet_id": "sheet-1",
            "write_mode": mode,
            "schema": schema,
        }),
        "pubsub" => json!({
            "type": "pubsub",
            "project": "project-1",
            "topic": "items",
            "write_mode": mode,
            "schema": schema,
        }),
        "kafka" => json!({
            "type": "kafka",
            "bootstrap_servers": ["localhost:9092"],
            "topic": "items",
            "write_mode": mode,
            "schema": schema,
        }),
        "devnull" => json!({
            "type": "devnull",
            "write_mode": mode,
            "schema": schema,
        }),
        other => panic!("the test has no document for {other}"),
    }
}

fn full_refresh_stream() -> StreamSelection {
    StreamSelection {
        index: 0,
        name: Some("items".to_owned()),
        sync_mode: Some("full_refresh".to_owned()),
        primary_key: Ok(None),
        cursor: None,
    }
}

#[test]
fn an_absent_write_mode_is_refused_before_any_write_on_every_compiled_destination() {
    // `validate` and `preflight_operation` are offline: no source is read, no secret is resolved and
    // no destination is contacted, so a refusal here is a refusal before any write. The code is the
    // one `runnel validate` shows today (the type's own check runs before the core's); the core's own
    // answer for a mode no pair of the type holds is one code for every type.
    let compiled = register_compiled();
    assert!(compiled.contains(&"devnull"));
    let mut checked = Vec::new();
    for (id, mode, code) in ABSENT_MODE_CODES {
        if !compiled.contains(&id) {
            continue;
        }
        let registration = registered(id).unwrap_or_else(|| panic!("{id} is not registered"));
        let streams = [full_refresh_stream()];
        // The same document with a mode the type lists is accepted, so the refusal below is the
        // write mode and nothing else in it.
        let clean = registration
            .contract
            .validate(&document_with_mode(id, "append"), &streams);
        assert!(
            clean.is_empty(),
            "{id}: the document is not valid: {clean:?}"
        );
        let document = document_with_mode(id, mode);
        let errors = registration.contract.validate(&document, &streams);
        assert!(
            !errors.is_empty(),
            "{id}: `{mode}` is not in its manifest and validation accepted it"
        );
        for error in &errors {
            assert_eq!(error.code, code, "{id}/{mode}: the code of the refusal");
            assert_eq!(error.path, "/write_mode", "{id}/{mode}: the path");
        }
        let refusal = preflight_operation(id, DestinationOperation::NativeRun, &document, &[])
            .expect_err("preflight must refuse a mode no pair of the type holds");
        assert_eq!(
            refusal.code, "RNL-DESTINATION-WRITE-MODE-UNSUPPORTED",
            "{id}/{mode}: the core's answer"
        );
        checked.push(id);
    }
    assert!(
        checked.contains(&"devnull"),
        "the refusal of devnull is checked in every build"
    );
}

#[test]
fn the_commit_and_default_columns_of_the_contract_page_agree_with_the_code_and_the_divergence_table()
 {
    let compiled = register_compiled();
    let page = read(CONTRACT_PAGE);
    let (header, rows) = marked_table(&page, "write-mode-classes");
    assert_eq!(
        header,
        [
            "Destination",
            "Commit boundary",
            "When `write_mode` is omitted",
            "Divergences"
        ]
    );
    let mut seen = BTreeSet::new();
    let mut listed: std::collections::BTreeMap<String, BTreeSet<String>> = Default::default();
    let mut without_default = BTreeSet::new();
    for row in &rows {
        assert_eq!(row.len(), 4, "{row:?}");
        let id = first_quoted(&row[0]);
        assert!(seen.insert(id.clone()), "{id} has two rows");
        let class = &row[1];
        if id != "iceberg" {
            let manifest = catalog_entry(&id)
                .unwrap_or_else(|| panic!("{id} has no manifest"))
                .manifest;
            match manifest["repair"]["commit"].as_str() {
                Some(commit) => assert_eq!(
                    class.split(',').next().expect("a class").trim(),
                    commit,
                    "{id}: the commit boundary and `repair.commit` of its manifest differ"
                ),
                None => {
                    let pinned = UNREPAIRED_COMMIT_CLASSES
                        .iter()
                        .find(|(kind, _)| *kind == id)
                        .unwrap_or_else(|| panic!("{id} has no repair block and no pinned class"))
                        .1;
                    assert_eq!(class, pinned, "{id}");
                }
            }
        }
        let omitted = &row[2];
        if omitted.starts_with("refused") {
            assert!(omitted.starts_with("refused (RNL-"), "{id}: {omitted}");
            without_default.insert(id.clone());
        }
        if compiled.contains(&id.as_str()) {
            let default = capabilities(&id, DestinationOperation::NativeRun)
                .unwrap_or_else(|| panic!("{id}: no native run capabilities"))
                .default_write_mode;
            match default {
                Some(mode) => assert_eq!(omitted, mode.as_str(), "{id}: the default"),
                None => assert!(
                    omitted.starts_with("refused"),
                    "{id} declares no default write mode and the page says {omitted}"
                ),
            }
        }
        for label in row[3].split(',').map(str::trim) {
            listed
                .entry(label.to_owned())
                .or_default()
                .insert(id.clone());
        }
    }
    let expected: BTreeSet<String> = destination_types()
        .into_iter()
        .chain(["iceberg".to_owned()])
        .collect();
    assert_eq!(
        seen, expected,
        "one row for each destination type and iceberg"
    );

    // The divergence table names the same types as the rows above, label by label.
    let (div_header, div_rows) = marked_table(&page, "write-mode-divergences");
    assert_eq!(div_header, ["Label", "What differs", "Where"]);
    let mut named: std::collections::BTreeMap<String, BTreeSet<String>> = Default::default();
    for row in div_rows {
        assert_eq!(row.len(), 3, "{row:?}");
        assert!(
            named.insert(row[0].clone(), quoted(&row[2])).is_none(),
            "{} is defined twice",
            row[0]
        );
    }
    assert_eq!(
        listed, named,
        "the Divergences column and the Where column of the divergence table name different types"
    );

    // Four labels follow from the manifests, so they are derived and compared.
    let with_absent_mode: BTreeSet<String> = destination_types()
        .into_iter()
        .filter(|id| !absent_modes(id).is_empty())
        .collect();
    assert_eq!(
        named["W1"], with_absent_mode,
        "W1: types with a refused cell"
    );
    let mut no_default = without_default;
    no_default.insert("iceberg".to_owned());
    assert_eq!(
        named["W2"], no_default,
        "W2: types with no default write mode"
    );
    // `devnull` stores nothing, so what an overwrite or a key means does not apply to it.
    let with_overwrite: BTreeSet<String> = destination_types()
        .into_iter()
        .filter(|id| id != "devnull" && declared_modes(id).contains("overwrite"))
        .collect();
    assert_eq!(named["W3"], with_overwrite, "W3: types that overwrite");
    let with_dedup: BTreeSet<String> = destination_types()
        .into_iter()
        .filter(|id| {
            id != "devnull"
                && declared_modes(id)
                    .iter()
                    .any(|mode| mode.ends_with("_deduped"))
        })
        .collect();
    assert_eq!(named["W4"], with_dedup, "W4: types that deduplicate");
}

/// The Rust source of the crates that hold the tests the commit table names.
fn test_sources() -> String {
    [
        "adapters",
        "providers",
        "common",
        "runnel",
        "transform",
        "enrich",
    ]
    .iter()
    .map(|dir| rust_sources(&root().join(dir)))
    .collect()
}

#[test]
fn the_commit_table_of_delivery_guarantees_has_a_row_for_every_type_and_names_tests_that_exist() {
    // The first cell of each row of "What a commit makes visible", and the types the row covers.
    let rows_of: [(&str, &[&str]); 16] = [
        ("GCS and local directory", &["gcs", "local"]),
        ("DuckDB", &["duckdb"]),
        ("PostgreSQL", &["postgres"]),
        ("SQL Server", &["mssql"]),
        ("ClickHouse", &["clickhouse"]),
        ("BigQuery", &["bigquery"]),
        ("Snowflake", &["snowflake"]),
        ("Databricks", &["databricks"]),
        ("MySQL", &["mysql"]),
        ("Amazon S3", &["s3"]),
        ("Azure Blob Storage", &["azure_blob"]),
        ("Amazon Redshift", &["redshift"]),
        ("Google Sheets", &["sheets"]),
        ("Pub/Sub", &["pubsub"]),
        ("Kafka-compatible topics", &["kafka"]),
        ("devnull", &["devnull"]),
    ];
    let page = read(CONTRACT_PAGE);
    let table = section(&page, "What a commit makes visible");
    let rows: Vec<Vec<String>> = table
        .lines()
        .filter(|line| line.starts_with("| ") && !line.starts_with("| Destination |"))
        .filter(|line| !line.starts_with("| ---"))
        .map(table_cells)
        .collect();
    assert_eq!(
        rows.len(),
        rows_of.len(),
        "the commit table has one row for each entry of this test"
    );
    let sources = test_sources();
    let mut covered = BTreeSet::new();
    for (label, ids) in rows_of {
        let matching: Vec<&Vec<String>> = rows
            .iter()
            .filter(|row| row[0].starts_with(label))
            .collect();
        assert_eq!(matching.len(), 1, "{label}: rows of the commit table");
        let row = matching[0];
        assert_eq!(row.len(), 3, "{label}: {row:?}");
        covered.extend(ids.iter().map(|id| (*id).to_owned()));
        // A test the row names has a function of that name in the tree: a word of five or more
        // parts joined by underscores is a test name.
        for name in quoted(&row[2]) {
            if name.matches('_').count() >= 4 && !name.starts_with('_') {
                assert!(
                    sources.contains(&format!("fn {name}(")),
                    "{label}: the commit table names the test `{name}`, which no source defines"
                );
            }
        }
    }
    let expected: BTreeSet<String> = destination_types().into_iter().collect();
    assert_eq!(
        covered, expected,
        "the commit table must cover every destination type"
    );
}
