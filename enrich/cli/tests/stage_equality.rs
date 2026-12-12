//! Stage equality for Runnel Enrich: each
//! Connection of `enrich/examples/herbarium-memos`, written with its block as a stage (the stage id is
//! the id the Connection had, because it reads a `files` source as it is), loads as a stage to what
//! the Connection loads to as the old single block. Every key Runnel Enrich derives its state from (the
//! pointer, the output ids, the spend, taxonomy and stats paths, the operation digests) is computed
//! from the loaded configuration, so equal configurations keep it.

use std::path::{Path, PathBuf};

use runnel_core::transform::Tool;
use runnel_core::{ValidatedConfiguration, load_stage};
use serde_json::{Map, Value, json};

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn example() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../examples/herbarium-memos")
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn read(path: &Path) -> Value {
    serde_saphyr::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// The Connection with its block written as the stage of the same id.
fn as_stage(old: &Value) -> Value {
    let id = old["id"].as_str().unwrap().to_owned();
    let mut stage = old["enrich"].as_object().unwrap().clone();
    let stream = stage.remove("stream").unwrap();
    stage.insert("input".to_owned(), json!({"stream": stream}));
    let schemas = old["output"]["stream_schemas"].as_object().unwrap();
    for (table, output) in stage["outputs"].as_object_mut().unwrap() {
        output["schema"] = schemas[table].clone();
    }
    let mut placement = Map::new();
    for key in [
        "prefix",
        "table_prefix",
        "raw_path",
        "date_partitioning",
        "events",
    ] {
        if let Some(value) = old["output"].get(key) {
            placement.insert(key.to_owned(), value.clone());
        }
    }
    if !placement.is_empty() {
        stage.insert("output".to_owned(), Value::Object(placement));
    }
    let mut new = old.clone();
    new["enrich"] = json!({ id: stage });
    new.as_object_mut().unwrap().remove("output");
    new
}

fn load(path: &Path) -> ValidatedConfiguration {
    runnel_enrich_cli::documents::register();
    load_stage(path, Tool::Enrich, None)
        .unwrap_or_else(|failure| panic!("{} does not load: {failure}", path.display()))
}

fn identity(loaded: &ValidatedConfiguration) -> Value {
    let connection = runnel_core::transform::connection_document(&loaded.connection_bytes).unwrap();
    json!({
        "connection_id": loaded.connection_id,
        "pointer": runnel_core::commit::pointer_path(&loaded.connection_id),
        "source_type": loaded.source_type,
        "destination_type": loaded.destination_type,
        "destination": runnel_core::destinations::destination_document(&loaded.destination_bytes),
        "source_semantic": loaded.report.source_semantic_sha256,
        "destination_semantic": loaded.report.destination_semantic_sha256,
        "cursor_definition": loaded.report.cursor_definition_sha256,
        "block": connection["enrich"],
        "streams": connection["streams"],
        "output": connection["output"],
        "limits": connection.get("limits"),
    })
}

#[test]
fn t39_each_herbarium_connection_loads_the_same_as_a_stage() {
    let scratch =
        Scratch(std::env::temp_dir().join(format!("enrich-stage-{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&scratch.0);
    copy_dir(&example(), &scratch.0.join("old"));
    copy_dir(&example(), &scratch.0.join("new"));
    let mut checked = 0;
    for entry in std::fs::read_dir(example().join("connections")).unwrap() {
        let file = entry.unwrap().file_name();
        let old_path = scratch.0.join("old/connections").join(&file);
        let new_path = scratch.0.join("new/connections").join(&file);
        let old = read(&old_path);
        std::fs::write(&new_path, as_stage(&old).to_string()).unwrap();
        assert_eq!(
            identity(&load(&new_path)),
            identity(&load(&old_path)),
            "{}",
            file.to_string_lossy()
        );
        checked += 1;
    }
    assert_eq!(checked, 4);
}

/// The stage's `output` may carry the drift policy of the stage's tables.
#[test]
fn a_stage_output_carries_the_drift_policy_of_its_tables() {
    use runnel_core::schema_drift::{AdditivePolicy, DriftPolicy};
    let scratch =
        Scratch(std::env::temp_dir().join(format!("enrich-stage-drift-{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&scratch.0);
    copy_dir(&example(), &scratch.0);
    let file = std::fs::read_dir(example().join("connections"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .file_name();
    let path = scratch.0.join("connections").join(file);
    let mut stage = as_stage(&read(&path));
    let id = stage["enrich"]
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    std::fs::write(&path, stage.to_string()).unwrap();
    assert_eq!(load(&path).plan.schema_drift_of(0), DriftPolicy::default());
    stage["enrich"][&id]["output"] = json!({"schema_drift": {"additive": "refuse"}});
    std::fs::write(&path, stage.to_string()).unwrap();
    assert_eq!(
        load(&path).plan.schema_drift_of(0).additive,
        AdditivePolicy::Refuse
    );
    stage["enrich"][&id]["output"] = json!({"schema_drift": {"additive": "sometimes"}});
    std::fs::write(&path, stage.to_string()).unwrap();
    runnel_enrich_cli::documents::register();
    let refused = load_stage(&path, Tool::Enrich, None)
        .err()
        .expect("a policy value that is not one");
    assert!(
        format!("{refused}").contains("RNL-SCHEMA-DRIFT-POLICY"),
        "{refused}"
    );
}
