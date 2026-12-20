//! What a published manifest version means is pinned, so a change in how an old manifest is
//! lowered is found by a test and not by a user.
//!
//! `runnel/core/tests/golden/shipped-sources/<id>/<version>.json` holds, for every version the
//! index of `sources/` lists, what the loader makes of that version's manifest when a pipeline
//! reads every one of its streams:
//! - per stream: its name, its sync modes, its primary key, its cursor field, the meaning of its
//!   cursor (`execution::cursor_meaning`: kind, field, value format, partitions) with the digest
//!   a stored cursor is compared by, the digest of its schema, and the digest of its whole
//!   resolved definition (the request, the pagination, the retries and every other default the
//!   lowering fills in);
//! - for the document: the digest of the manifest file and the digest of the lowered graph.
//!
//! A published version never changes (`shipped_sources.rs`), so a golden that stops matching means
//! the loader now reads the same bytes differently. Two readings are possible and the failure
//! prints the new value of each file so a reviewer can tell them apart:
//! - the cursor meaning, the primary key, the schema or the sync modes moved: a user's stored
//!   cursor or output changes with a Runnel upgrade. That is a break of the manifest contract and
//!   needs the owner's decision and a migration, never a new golden;
//! - only a digest of a definition or of the lowered graph moved: the lowering was reshaped.
//!   Check, field by field, that the same manifest still sends the same requests, then write the
//!   printed value.
//!
//! A golden that does not exist yet fails with the text to write (this is how a new version of a
//! source gets its file, and how the first run after these files were introduced printed them).
mod common;

use runnel_core::{LoadScope, load_pipeline};
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};

fn sources() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources")
}

fn goldens() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/shipped-sources")
}

/// The config a pipeline gives each official source, with every setting its schema requires.
/// A source with no row here fails with the reason, so a new official source cannot be added
/// without a golden.
fn sample_config(id: &str) -> Value {
    match id {
        "api" => json!({"page_size": 100}),
        "pokeapi" => json!({"page_size": 200}),
        "gtfs-realtime" => json!({
            "vehicle_positions_url": "https://feeds.example.com/vehicle-positions",
            "trip_updates_url": "https://feeds.example.com/trip-updates",
            "alerts_url": "https://feeds.example.com/alerts"
        }),
        other => panic!(
            "sources/{other} has no sample config in shipped_source_goldens.rs: add the settings its config_schema requires"
        ),
    }
}

/// Keys sorted at every level, so a digest and a printed golden do not depend on the order in
/// which the loader happened to build an object.
fn sorted(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut out = Map::new();
            for key in keys {
                out.insert(key.clone(), sorted(&map[key]));
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(sorted).collect()),
        other => other.clone(),
    }
}

fn digest_of(value: &Value) -> String {
    runnel_core::digest::sha256_hex(sorted(value).to_string())
}

/// The text of a golden file.
fn render(value: &Value) -> String {
    let mut text = serde_json::to_string_pretty(&sorted(value)).unwrap();
    text.push('\n');
    text
}

/// Whether the manifest reads a protobuf descriptor, which a build reads only with the
/// `protobuf` feature.
fn needs_protobuf(manifest: &Value) -> bool {
    manifest.to_string().contains(r#""type":"protobuf""#)
}

fn read_manifest(bytes: &[u8]) -> Value {
    let yaml = std::str::from_utf8(bytes).expect("a manifest is UTF-8");
    serde_saphyr::from_str(yaml).expect("a manifest is YAML")
}

/// A project that holds the files of one published version and a pipeline that reads every
/// stream of its manifest.
fn project(id: &str, version: &str, files: &[String], manifest: &Value) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("shipped-source-goldens")
        .join(format!("{id}-{version}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("manifests").join(id)).unwrap();
    std::fs::create_dir_all(dir.join("pipelines")).unwrap();
    for path in files {
        let name = path.rsplit('/').next().unwrap();
        std::fs::copy(
            sources().join(path),
            dir.join("manifests").join(id).join(name),
        )
        .unwrap_or_else(|error| panic!("{path}: {error}"));
    }
    let streams = manifest["streams"]
        .as_array()
        .expect("a manifest has streams");
    let incremental = streams
        .iter()
        .any(|stream| stream.get("incremental").is_some());
    let selected: Vec<Value> = streams
        .iter()
        .map(|stream| {
            let mode = if stream.get("incremental").is_some() {
                "incremental"
            } else {
                "full_refresh"
            };
            json!({"name": stream["name"], "sync_mode": mode})
        })
        .collect();
    let pipeline = dir.join("pipelines/pipeline.json");
    std::fs::write(
        &pipeline,
        serde_json::to_vec_pretty(&json!({
            "api_version": "runnel/v1", "kind": "pipeline", "id": "golden",
            "source": {"manifest": id, "config": sample_config(id)},
            "destination": {
                "manifest": "gcs", "config": {"bucket": "example-bucket", "format": "parquet"}
            },
            "streams": selected,
            "output": {
                "prefix": "golden/",
                "write_mode": if incremental { "append" } else { "overwrite" }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    pipeline
}

/// What the loader makes of one published version, as the golden file says it.
fn describe(id: &str, version: &str, files: &[String], manifest_bytes: &[u8]) -> Value {
    let manifest = read_manifest(manifest_bytes);
    let lowered = runnel_core::native_manifest::lower(&manifest)
        .unwrap_or_else(|error| panic!("{id} {version} no longer lowers: {error}"));
    let pipeline = project(id, version, files, &manifest);
    let configuration = load_pipeline(&pipeline, LoadScope::All, None)
        .unwrap_or_else(|error| panic!("{id} {version} no longer loads: {error}"));
    let plan = &configuration.plan;
    let streams: Vec<Value> = plan
        .discover_streams_by_index()
        .into_iter()
        .map(|(index, stream)| {
            let identity = plan
                .cursor_identity_of(index)
                .unwrap_or_else(|| panic!("{id} {version}: stream {index} has no cursor identity"));
            let mut found = serde_json::to_value(&stream).unwrap();
            let schema = found["json_schema"].take();
            found["schema_sha256"] = if schema.is_null() {
                Value::Null
            } else {
                json!(digest_of(&schema))
            };
            found.as_object_mut().unwrap().remove("json_schema");
            found["cursor_meaning"] = identity.cursor_meaning.clone().unwrap_or(Value::Null);
            found["cursor_definition_sha256"] = json!(identity.cursor_definition_sha256);
            found["definition_sha256"] = json!(identity.manifest_sha256);
            found
        })
        .collect();
    json!({
        "id": id,
        "version": version,
        "manifest_sha256": runnel_core::digest::sha256_hex(manifest_bytes),
        "lowered_sha256": digest_of(&lowered),
        "streams": streams
    })
}

/// A published version of the index: `(id, version, files)`.
fn published() -> Vec<(String, String, Vec<String>)> {
    let index: Value =
        serde_json::from_slice(&std::fs::read(sources().join("index.json")).unwrap()).unwrap();
    let mut found = Vec::new();
    for (id, source) in index["sources"].as_object().expect("a sources object") {
        for entry in source["versions"].as_array().expect("a versions list") {
            let files = entry["files"]
                .as_array()
                .expect("a files list")
                .iter()
                .map(|file| file["path"].as_str().expect("a path").to_owned())
                .collect();
            found.push((
                id.clone(),
                entry["version"].as_str().expect("a version").to_owned(),
                files,
            ));
        }
    }
    found
}

/// How a golden file and the value computed now differ: `None` when they are the same.
fn mismatch(path: &Path, actual: &Value) -> Option<String> {
    let wanted = render(actual);
    match std::fs::read_to_string(path) {
        Ok(text) if text == wanted => None,
        Ok(text) => Some(format!(
            "{} differs from what the loader makes of the manifest now.\n--- the file:\n{text}--- now (write this only when the reading of the manifest did not change, see the header of shipped_source_goldens.rs):\n{wanted}",
            path.display()
        )),
        Err(_) => Some(format!(
            "{} does not exist (needs first CI run). It holds:\n{wanted}",
            path.display()
        )),
    }
}

/// Every published version reads as its golden says.
#[test]
fn every_published_version_means_what_its_golden_says() {
    common::register_objects();
    let mut failures = Vec::new();
    let mut checked = 0;
    for (id, version, files) in published() {
        let manifest_path = sources().join(format!("{id}/{version}/manifest.yaml"));
        let bytes = std::fs::read(&manifest_path)
            .unwrap_or_else(|error| panic!("{}: {error}", manifest_path.display()));
        let manifest = read_manifest(&bytes);
        if needs_protobuf(&manifest) && !cfg!(feature = "protobuf") {
            eprintln!(
                "{id} {version}: reads a protobuf descriptor, checked in a build with the protobuf feature"
            );
            continue;
        }
        let actual = describe(&id, &version, &files, &bytes);
        if let Some(text) = mismatch(
            &goldens().join(&id).join(format!("{version}.json")),
            &actual,
        ) {
            failures.push(text);
        }
        checked += 1;
    }
    assert!(checked >= 2, "only {checked} versions were checked");
    assert!(
        failures.is_empty(),
        "{} of {checked} published versions do not read as their golden says:\n\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// A golden belongs to a published version: one left behind by a version that is gone means the
/// index lost a version, which `shipped_sources.rs` also refuses.
#[test]
fn every_golden_belongs_to_a_published_version() {
    let listed: Vec<String> = published()
        .into_iter()
        .map(|(id, version, _)| format!("{id}/{version}.json"))
        .collect();
    let mut found = Vec::new();
    let Ok(directories) = std::fs::read_dir(goldens()) else {
        // Before the first golden is written there is nothing to compare; the test above fails.
        return;
    };
    for directory in directories {
        let directory = directory.unwrap().path();
        let id = directory.file_name().unwrap().to_str().unwrap().to_owned();
        for file in std::fs::read_dir(&directory).unwrap() {
            let name = file.unwrap().file_name().into_string().unwrap();
            found.push(format!("{id}/{name}"));
        }
    }
    let orphans: Vec<&String> = found.iter().filter(|name| !listed.contains(name)).collect();
    assert!(
        orphans.is_empty(),
        "goldens of versions the index does not list: {orphans:?}"
    );
}

#[test]
fn a_golden_digest_does_not_depend_on_the_order_of_keys() {
    let one: Value =
        serde_json::from_str(r#"{"a": 1, "b": {"x": [1, {"q": 1, "p": 2}], "y": 2}}"#).unwrap();
    let other: Value =
        serde_json::from_str(r#"{"b": {"y": 2, "x": [1, {"p": 2, "q": 1}]}, "a": 1}"#).unwrap();
    assert_eq!(digest_of(&one), digest_of(&other));
    assert_eq!(render(&one), render(&other));
    let changed: Value =
        serde_json::from_str(r#"{"a": 1, "b": {"x": [1, {"q": 1, "p": 3}], "y": 2}}"#).unwrap();
    assert_ne!(digest_of(&one), digest_of(&changed));
}

/// A golden that is absent or different is reported with the value to write, and one that matches
/// is not: the check can fail.
#[test]
fn a_missing_or_different_golden_is_reported_with_the_value_to_write() {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join("shipped-source-goldens-self");
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("one.json");
    let value = json!({"id": "x", "streams": [{"name": "a", "primary_key": [["id"]]}]});
    let absent = mismatch(&path, &value).expect("an absent golden is reported");
    assert!(absent.contains("needs first CI run"), "{absent}");
    assert!(absent.contains("\"primary_key\""), "{absent}");
    std::fs::write(&path, render(&value)).unwrap();
    assert_eq!(mismatch(&path, &value), None);
    let moved = json!({"id": "x", "streams": [{"name": "a", "primary_key": [["id"], ["day"]]}]});
    let different = mismatch(&path, &moved).expect("a different golden is reported");
    assert!(different.contains("\"day\""), "{different}");
}
