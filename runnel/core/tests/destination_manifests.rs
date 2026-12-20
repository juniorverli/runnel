//! The shipped destination manifests are complete, closed and agree with their schema
//! (`schemas/runnel-destination-manifest.schema.json`). The drift test against each adapter's own
//! specification is `runnel/cli/tests/destination_manifests.rs`, which links the adapters.

use std::collections::BTreeSet;
use std::path::PathBuf;

use runnel_core::destinations::{catalog_entry, catalog_ids};
use runnel_core::documents::PIPELINE_OWNED_DESTINATION_FIELDS;
use serde_json::Value;

fn destination_manifest(id: &str) -> Option<Value> {
    catalog_entry(id).map(|entry| entry.manifest)
}

fn destination_manifest_ids() -> Vec<&'static str> {
    catalog_ids()
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn is_secret_name(name: &str) -> bool {
    name == "secret" || name.ends_with("_secret")
}

fn objects<'a>(node: &'a Value, out: &mut Vec<&'a Value>) {
    match node {
        Value::Object(map) => {
            if map.get("type").and_then(Value::as_str) == Some("object")
                && map.contains_key("properties")
            {
                out.push(node);
            }
            map.values().for_each(|child| objects(child, out));
        }
        Value::Array(items) => items.iter().for_each(|child| objects(child, out)),
        _ => {}
    }
}

#[test]
fn the_embedded_manifests_are_exactly_the_files_under_destinations() {
    let mut on_disk: Vec<String> = std::fs::read_dir(repo_root().join("destinations"))
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.path().is_dir())
        .map(|entry| entry.file_name().into_string().unwrap())
        .collect();
    on_disk.sort();
    let embedded: Vec<String> = destination_manifest_ids()
        .into_iter()
        .map(str::to_owned)
        .collect();
    assert_eq!(embedded, on_disk);
    for id in &embedded {
        let text =
            std::fs::read_to_string(repo_root().join(format!("destinations/{id}/manifest.yaml")))
                .unwrap();
        assert_eq!(catalog_entry(id).unwrap().bytes, text.as_bytes());
    }
}

#[test]
fn every_manifest_validates_against_the_manifest_schema() {
    let schema: Value = serde_json::from_str(
        &std::fs::read_to_string(
            repo_root().join("schemas/runnel-destination-manifest.schema.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let validator = jsonschema::validator_for(&schema).unwrap();
    for id in destination_manifest_ids() {
        let manifest = destination_manifest(id).unwrap_or_else(|| panic!("{id} parses"));
        let errors: Vec<String> = validator
            .iter_errors(&manifest)
            .map(|e| format!("{e}"))
            .collect();
        assert!(errors.is_empty(), "{id}: {errors:?}");
    }
}

#[test]
fn the_schema_refuses_what_a_manifest_must_not_say() {
    let schema: Value = serde_json::from_str(
        &std::fs::read_to_string(
            repo_root().join("schemas/runnel-destination-manifest.schema.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let validator = jsonschema::validator_for(&schema).unwrap();
    let base = destination_manifest("postgres").unwrap();
    let mut open = base.clone();
    open["config_schema"]
        .as_object_mut()
        .unwrap()
        .remove("additionalProperties");
    let mut default_on_secret = base.clone();
    default_on_secret["config_schema"]["properties"]["password_secret"]["default"] =
        Value::from("x");
    let mut unknown_keyword = base.clone();
    unknown_keyword["config_schema"]["properties"]["host"]["unknown_marker"] = Value::Bool(true);
    let mut bad_mode = base.clone();
    bad_mode["write_modes"] = serde_json::json!(["upsert"]);
    let mut owned = base.clone();
    owned["config_schema"]["properties"]["write_mode"] = serde_json::json!({"type": "string"});
    for (name, document) in [
        ("open object", open),
        ("default on a secret", default_on_secret),
        ("keyword outside the vocabulary", unknown_keyword),
        ("unknown write mode", bad_mode),
        ("pipeline-owned property", owned),
    ] {
        assert!(!validator.is_valid(&document), "{name} must be refused");
    }
}

#[test]
fn every_manifest_declares_its_header_and_closed_objects() {
    for id in destination_manifest_ids() {
        let manifest = destination_manifest(id).unwrap();
        assert_eq!(manifest["api_version"], "runnel/v1", "{id}");
        assert_eq!(manifest["kind"], "destination_manifest", "{id}");
        assert_eq!(manifest["id"], id);
        assert_eq!(manifest["destination_type"], id);
        let schema = &manifest["config_schema"];
        assert_eq!(schema["type"], "object", "{id}");
        let mut found = Vec::new();
        objects(schema, &mut found);
        assert!(!found.is_empty(), "{id}");
        for object in found {
            assert_eq!(
                object["additionalProperties"],
                Value::Bool(false),
                "{id}: an object is open"
            );
        }
    }
}

#[test]
fn the_secret_fields_are_marked_and_carry_no_default() {
    for id in destination_manifest_ids() {
        let manifest = destination_manifest(id).unwrap();
        let properties = manifest["config_schema"]["properties"].as_object().unwrap();
        for (name, property) in properties {
            let marked = property["secret"] == Value::Bool(true);
            assert_eq!(marked, is_secret_name(name), "{id}.{name}: secret marker");
            if marked {
                for banned in ["default", "examples"] {
                    assert!(
                        property.get(banned).is_none(),
                        "{id}.{name} must not carry {banned}"
                    );
                }
            }
        }
    }
}

#[test]
fn no_manifest_declares_a_pipeline_owned_field_or_type() {
    for id in destination_manifest_ids() {
        let manifest = destination_manifest(id).unwrap();
        let properties = manifest["config_schema"]["properties"].as_object().unwrap();
        let names: BTreeSet<&str> = properties.keys().map(String::as_str).collect();
        for owned in PIPELINE_OWNED_DESTINATION_FIELDS.iter().chain(&["type"]) {
            assert!(!names.contains(owned), "{id} declares {owned}");
        }
    }
}

#[test]
fn repair_is_declared_by_the_destinations_that_take_part_and_by_no_other() {
    use runnel_core::destinations::repair_dedup_declared;
    let all = ["replace", "skip_existing", "when_changed"];
    // The object stores and the table destinations whose commit this release repairs.
    for taking_part in [
        "gcs",
        "s3",
        "azure_blob",
        "local",
        "postgres",
        "mysql",
        "mssql",
        "duckdb",
        "snowflake",
        "redshift",
    ] {
        let declared = repair_dedup_declared(taking_part)
            .unwrap_or_else(|| panic!("{taking_part} declares no repair"));
        assert_eq!(declared, all, "{taking_part}");
    }
    // Everything else stays refused, with a diagnostic of its own, until it declares a repair.
    for refused in [
        "bigquery",
        "databricks",
        "clickhouse",
        "pubsub",
        "kafka",
        "sheets",
        "devnull",
    ] {
        assert_eq!(repair_dedup_declared(refused), None, "{refused}");
    }
    assert_eq!(repair_dedup_declared("no-such-destination"), None);
}

#[test]
fn a_declared_repair_names_known_modes_and_a_commit_kind() {
    for id in destination_manifest_ids() {
        let manifest = destination_manifest(id).expect("manifest");
        let Some(repair) = manifest.get("repair") else {
            continue;
        };
        let commit = repair["commit"].as_str().unwrap_or_default();
        assert!(
            ["pointer", "transaction", "steps"].contains(&commit),
            "{id}: commit {commit}"
        );
        for mode in repair["dedup"].as_array().expect("dedup list") {
            assert!(
                ["replace", "skip_existing", "when_changed"]
                    .contains(&mode.as_str().unwrap_or_default()),
                "{id}: {mode}"
            );
        }
    }
}

#[test]
fn every_manifest_declares_its_stability_and_the_catalog_reads_it() {
    use runnel_core::destinations::stability_declared;
    for id in destination_manifest_ids() {
        let manifest = destination_manifest(id).expect("manifest");
        let declared = manifest["stability"]
            .as_str()
            .unwrap_or_else(|| panic!("{id} declares no stability"));
        assert!(["stable", "experimental"].contains(&declared), "{id}");
        assert_eq!(stability_declared(id), Some(declared), "{id}");
    }
    assert_eq!(stability_declared("no-such-destination"), None);
}

#[test]
fn the_experimental_destinations_are_the_ones_without_proof_against_a_service_or_an_emulator() {
    // Owner decision of 2026-12-12: a destination with no run against a real service or an emulator
    // in this repository's tests is experimental. The list changes only with a proof that is
    // added to the tree (then the destination moves to stable) or a destination that is added.
    // Evidence of the stable ones: real server in CI (postgres, mysql), real engine run by an
    // operator (mssql, bigquery, gcs), emulator (s3, azure_blob, gcs in CI), local engine or
    // directory (duckdb, local), nothing to store (devnull).
    let experimental: BTreeSet<&str> = destination_manifest_ids()
        .into_iter()
        .filter(|id| destination_manifest(id).unwrap()["stability"] == "experimental")
        .collect();
    assert_eq!(
        experimental,
        BTreeSet::from([
            "clickhouse",
            "databricks",
            "kafka",
            "pubsub",
            "redshift",
            "sheets",
            "snowflake",
        ])
    );
}

#[test]
fn the_schema_requires_a_stability_and_refuses_another_word() {
    let schema: Value = serde_json::from_str(
        &std::fs::read_to_string(
            repo_root().join("schemas/runnel-destination-manifest.schema.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let validator = jsonschema::validator_for(&schema).unwrap();
    let base = destination_manifest("postgres").unwrap();
    let mut missing = base.clone();
    missing.as_object_mut().unwrap().remove("stability");
    let mut other = base;
    other["stability"] = Value::from("beta");
    assert!(
        !validator.is_valid(&missing),
        "a missing stability is refused"
    );
    assert!(!validator.is_valid(&other), "another word is refused");
}

// ---- The schema drift table of docs/reference/schema-drift.md ----

fn drift_page() -> String {
    std::fs::read_to_string(repo_root().join("docs/reference/schema-drift.md"))
        .expect("docs/reference/schema-drift.md")
}

/// The text of a page between `from` and the first line that starts with `until` after it.
fn between<'a>(page: &'a str, from: &str, until: &str) -> &'a str {
    let start = page
        .find(from)
        .unwrap_or_else(|| panic!("the page has no `{}`", from.trim()))
        + from.len();
    let rest = &page[start..];
    &rest[..rest.find(until).unwrap_or(rest.len())]
}

/// The backticked words of a table cell.
fn backticked(cell: &str) -> BTreeSet<String> {
    cell.split('`')
        .skip(1)
        .step_by(2)
        .map(str::to_owned)
        .collect()
}

/// The cells of the rows of a Markdown table that start with a backticked word.
fn backticked_rows(text: &str) -> Vec<Vec<String>> {
    text.lines()
        .filter(|line| line.starts_with("| `"))
        .map(|line| {
            line.trim()
                .trim_matches('|')
                .split('|')
                .map(|cell| cell.trim().to_owned())
                .collect()
        })
        .collect()
}

#[test]
fn the_schema_drift_table_of_the_reference_page_lists_what_each_manifest_declares() {
    let page = drift_page();
    let table = between(&page, "\n## Support by destination\n", "\n### ");
    let mut seen = BTreeSet::new();
    for row in backticked_rows(table) {
        assert_eq!(row.len(), 5, "a row has five cells: {row:?}");
        for id in backticked(&row[0]) {
            assert!(seen.insert(id.clone()), "{id} has two rows in the table");
            let manifest = destination_manifest(&id)
                .unwrap_or_else(|| panic!("the table names {id}, which has no manifest"));
            for (class, cell) in ["additive", "removal", "widening"].iter().zip(&row[1..4]) {
                let declared: BTreeSet<String> = manifest["schema_drift"][*class]
                    .as_array()
                    .unwrap_or_else(|| panic!("{id}: schema_drift.{class} is a list"))
                    .iter()
                    .map(|value| value.as_str().expect("a policy value").to_owned())
                    .collect();
                let stated = if cell == "none" {
                    BTreeSet::new()
                } else {
                    backticked(cell)
                };
                assert_eq!(
                    stated, declared,
                    "{id}: {class} on schema-drift.md and in destinations/{id}/manifest.yaml differ"
                );
            }
        }
    }
    let expected: BTreeSet<String> = destination_manifest_ids()
        .into_iter()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        seen, expected,
        "the table has one row for each destination type"
    );
}

#[test]
fn the_destinations_that_cannot_type_columns_are_the_manifests_that_say_so() {
    let page = drift_page();
    let table = between(&page, "\n### Destinations that cannot\n", "\n## ");
    let stated: BTreeSet<String> = backticked_rows(table)
        .into_iter()
        .map(|row| backticked(&row[0]).into_iter().next().expect("a type"))
        .collect();
    let declared: BTreeSet<String> = destination_manifest_ids()
        .into_iter()
        .filter(|id| destination_manifest(id).unwrap()["schema_drift"]["typed_columns"] == false)
        .map(str::to_owned)
        .collect();
    assert_eq!(
        stated, declared,
        "schema-drift.md and the manifests differ on which destinations write no typed columns"
    );
    for id in &declared {
        let manifest = destination_manifest(id).unwrap();
        for class in ["additive", "removal", "widening"] {
            assert_eq!(
                manifest["schema_drift"][class].as_array().map(Vec::len),
                Some(0),
                "{id} has no typed columns and still lists {class} values"
            );
        }
    }
}
