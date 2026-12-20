//! Every source and destination type has a page under `docs/reference/sources/` or
//! `docs/reference/destinations/`, the README links both indexes, and the write modes a destination
//! page states are the ones the destination accepts. The modes come from the shipped manifest
//! under `destinations/`; for each adapter this build compiles they are also compared with the
//! pairs of source and write mode that `runnel validate` accepts (`operation_capabilities`).
//! The repair table of `docs/reference/repair.md` (destination by operation) and the repair row of each
//! page are compared with the repair block of each manifest, its stability, and the jobs of
//! `.github/workflows/gate.yml` that prove it.
//! A page cannot drift from the code without this test failing.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Once;

use runnel_core::destinations::{
    DestinationOperation, REPAIR_DESTINATION_UNSUPPORTED, capabilities, catalog_entry, catalog_ids,
    parse_source_mode, parse_write_mode, repair_dedup_declared, stability_declared,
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
