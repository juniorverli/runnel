use runnel_core::sources::SourceType;
use std::fs;
use std::path::Path;

/// Reads every reference under `sources/`. Returns the names of the native manifests (`kind: manifest`,
/// which must lower) and the names of the other references (the document or config of a source
/// family, which must have the form that family reads). A descriptor with no adapter behind it fails
/// here.
fn read_references() -> (Vec<String>, Vec<String>) {
    let sources = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources");
    let mut native = Vec::new();
    let mut other = Vec::new();

    for entry in fs::read_dir(&sources).unwrap() {
        let directory = entry.unwrap().path();
        if !directory.is_dir() {
            continue;
        }
        // Git tracks no empty directory: one left behind by a local import is not shipped.
        if fs::read_dir(&directory).unwrap().next().is_none() {
            continue;
        }
        let name = directory.file_name().unwrap().to_str().unwrap().to_owned();
        let manifest = directory.join("manifest.yaml");
        let yaml = fs::read_to_string(&manifest)
            .unwrap_or_else(|error| panic!("could not read {}: {error}", manifest.display()));
        let doc: serde_json::Value = serde_saphyr::from_str(&yaml)
            .unwrap_or_else(|error| panic!("invalid YAML in {}: {error}", manifest.display()));
        if doc["api_version"] == "runnel/v1" && doc["kind"] == "manifest" {
            runnel_core::native_manifest::lower(&doc)
                .unwrap_or_else(|error| panic!("could not lower {}: {error}", manifest.display()));
            native.push(name);
        } else {
            assert!(
                is_family_document(&name, &doc),
                "sources/{name} has no adapter that reads it"
            );
            other.push(name);
        }
    }

    native.sort();
    other.sort();
    (native, other)
}

/// Whether a directory whose manifest is not `kind: manifest` holds the document or the config that
/// its source family reads.
fn is_family_document(name: &str, doc: &serde_json::Value) -> bool {
    match name {
        // The PostgreSQL source family (`--features postgres`).
        "postgres" => doc["kind"] == "postgres",
        // The DuckDB source family (`--features duckdb`).
        "duckdb" => doc["kind"] == "duckdb",
        // The MySQL source family (`--features mysql`).
        "mysql" => doc["kind"] == "mysql",
        // The SQL Server source family (`--features mssql`).
        "mssql" => doc["kind"] == "mssql",
        // The BigQuery source family (`--features bigquery`).
        "bigquery" => doc["kind"] == "bigquery",
        // The files source family, which runnel-transform and runnel-enrich register (adapters/files).
        "files" => doc["kind"] == "files",
        // The view source family (`--features view`, adapters/runnel-view).
        "view" => doc["kind"] == "runnel-view",
        // The Google Sheets source family (`--features sheets`): its document holds the tabs and the
        // config_schema of its values.
        "sheets" => {
            doc["sheets"].is_array()
                && doc.as_object().is_some_and(|object| {
                    object
                        .keys()
                        .all(|key| key == "sheets" || key == "config_schema")
                })
        }
        // The derived source family reads the config of its pipeline (common/runtime/src/derived).
        "derived" => {
            doc["config"]["table"].is_string()
                && doc["config"]["primary_key"].is_array()
                && doc["config"]["slot"].is_string()
        }
        _ => false,
    }
}

/// Every directory of `sources/` holds a manifest some documented build reads: a Runnel manifest
/// (`kind: manifest`, which must lower) or the document or config of a source family.
#[test]
fn every_shipped_source_directory_holds_a_manifest_an_adapter_reads() {
    let (native, other) = read_references();
    assert_eq!(native, ["api", "gtfs-realtime", "pokeapi"]);
    assert_eq!(
        other,
        [
            "bigquery", "derived", "duckdb", "files", "mssql", "mysql", "postgres", "sheets",
            "view"
        ]
    );
}

/// The built-in source type has a reference under `sources/`, and every non-native reference names
/// a valid adapter source selector distinct from the built-in type. A native manifest is an API
/// source, so its type is `api`; `pokeapi` is one API written in that form and needs no type name
/// of its own.
#[test]
fn every_source_type_has_a_reference_and_every_typed_reference_names_one() {
    let (_native, other) = read_references();
    let sources = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources");
    assert!(
        sources
            .join(SourceType::API.as_str())
            .join("manifest.yaml")
            .is_file(),
        "built-in source type {} has no reference under sources/",
        SourceType::API
    );
    for name in &other {
        assert!(
            SourceType::is_valid_selector(name) && name != SourceType::API.as_str(),
            "sources/{name} is not a valid adapter source selector"
        );
    }
}
