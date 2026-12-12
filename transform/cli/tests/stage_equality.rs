//! Stage equality for Runnel Transform: the
//! Connection `pokemon` with the stage `pokemon-transform` loads, as a stage, to what the separate
//! companion Connection of `transform/cli/tests/fixtures/pokemon-transform` loads to. Every key a
//! companion derives its state from is computed from the loaded configuration, so equal
//! configurations keep the commit pointer, the output ids, the run keys, the ownership markers and
//! the family digest of the companion that ran before the stage existed.

use std::path::{Path, PathBuf};

use runnel_core::transform::Tool;
use runnel_core::{ValidatedConfiguration, load_stage};
use runnel_runtime::derived::{Block, output};
use runnel_transform_cli::transform::run::plan_of;
use serde_json::{Value, json};

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn fixtures() -> PathBuf {
    repo().join("runnel/cli/tests/fixtures")
}

/// The directory of the separate companion Connection `pokemon-transform`.
fn companion() -> PathBuf {
    repo().join("transform/cli/tests/fixtures/pokemon-transform/connections/pokemon-transform")
}

/// A bundle with the Connection `pokemon` and its stage, in the form the stage replaces the second
/// Connection with.
fn stage_bundle(name: &str, extra: &str) -> (Scratch, PathBuf) {
    let dir = std::env::temp_dir().join(format!("transform-stage-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let connection_dir = dir.join("connections/pokemon");
    std::fs::create_dir_all(connection_dir.join("sql")).unwrap();
    std::fs::create_dir_all(dir.join("manifests/pokeapi")).unwrap();
    std::fs::copy(
        fixtures().join("connection-create-pokeapi/manifests/pokeapi/manifest.yaml"),
        dir.join("manifests/pokeapi/manifest.yaml"),
    )
    .unwrap();
    std::fs::copy(
        companion().join("sql/pokemon.sql"),
        connection_dir.join("sql/pokemon.sql"),
    )
    .unwrap();
    let connection = connection_dir.join("connection.yaml");
    std::fs::write(
        &connection,
        format!(
            r#"api_version: runnel/v1
kind: connection
id: pokemon
source:
  manifest: pokeapi
  config: {{page_size: 200}}
destination:
  manifest: gcs
  config: {{bucket: example-bucket, format: parquet}}
streams:
  - name: pokemon
    sync_mode: full_refresh
output:
  write_mode: append
transform:
  pokemon-transform:
    inputs: [{{stream: pokemon}}]
    outputs:
      pokemon:
        sql: sql/pokemon.sql
        primary_key: [name, url]
        schema:
          type: object
          required: [name, url]
          properties:
            name: {{type: string}}
            url: {{type: string, format: uri}}
{extra}"#
        ),
    )
    .unwrap();
    (Scratch(dir), connection)
}

fn old_connection() -> PathBuf {
    companion().join("connection.yaml")
}

fn load(path: &Path, stage: Option<&str>) -> ValidatedConfiguration {
    runnel_transform_cli::command::register();
    load_stage(path, Tool::Transform, stage)
        .unwrap_or_else(|failure| panic!("{} does not load: {failure}", path.display()))
}

/// Everything a companion's state keys come from. The family document's bytes are not compared: a
/// stage renders it without the comment a person wrote above the old file, and every digest below
/// is computed from the parsed value, so the text does not reach a state key.
fn identity(loaded: &ValidatedConfiguration) -> Value {
    let plan = plan_of(loaded).unwrap().expect("the block is there");
    let configurations =
        output::output_configurations(Block::TRANSFORM, loaded, &plan.outputs, false).unwrap();
    json!({
        "connection_id": loaded.connection_id,
        "pointer": runnel_core::commit::pointer_path(&loaded.connection_id),
        "marker": output::owner_marker_path(&loaded.connection_id),
        "source_type": loaded.source_type,
        "destination_type": loaded.destination_type,
        "destination": output::destination_value(loaded),
        "streams": output::stream_names(loaded),
        "source_semantic": loaded.report.source_semantic_sha256,
        "destination_semantic": loaded.report.destination_semantic_sha256,
        "cursor_definition": loaded.report.cursor_definition_sha256,
        "outputs": plan.outputs.iter().map(|spec| json!({
            "table": spec.table,
            "definition": spec.definition_digest(),
        })).collect::<Vec<_>>(),
        "output_ids": configurations.iter().map(|c| json!({
            "id": c.connection_id,
            "marker": output::owner_marker_path(&c.connection_id),
            "source_semantic": c.loaded.report.source_semantic_sha256,
            "connection_semantic": c.loaded.report.connection_semantic_sha256,
            "destination_semantic": c.loaded.report.destination_semantic_sha256,
            "cursor_definition": c.loaded.report.cursor_definition_sha256,
        })).collect::<Vec<_>>(),
        "run_key": output::output_run_id(&loaded.connection_id, "w", &plan.outputs[0].definition_digest(), 0),
    })
}

#[test]
fn t39_a_stage_loads_to_what_its_companion_connection_loaded_to() {
    let (_scratch, connection) = stage_bundle("equal", "");
    let old = identity(&load(&old_connection(), None));
    let new = identity(&load(&connection, None));
    for (key, value) in old.as_object().unwrap() {
        assert_eq!(&new[key], value, "{key} differs");
    }
    assert_eq!(new, old);
    assert_eq!(new["connection_id"], "pokemon-transform");
    assert_eq!(new["output_ids"][0]["id"], "pokemon-transform--pokemon");
}

#[test]
fn t39_the_stage_is_named_by_its_key_and_an_unknown_stage_is_refused() {
    let (_scratch, connection) = stage_bundle("named", "");
    assert_eq!(
        load(&connection, Some("pokemon-transform")).connection_id,
        "pokemon-transform"
    );
    runnel_transform_cli::command::register();
    let error = load_stage(&connection, Tool::Transform, Some("other"))
        .err()
        .expect("refused");
    assert_eq!(error.0[0].code, "RNL-STAGE-NOT-FOUND");
}

#[test]
fn t39_editing_a_stage_does_not_change_what_identifies_the_extraction() {
    // The extraction is the Connection without its stages: the loaded identity of `runnel run`.
    let (_a, one) = stage_bundle("extraction-a", "");
    let (_b, two) = stage_bundle("extraction-b", "");
    let text = std::fs::read_to_string(&two).unwrap();
    std::fs::write(
        &two,
        text.replace("primary_key: [name, url]", "primary_key: [name]"),
    )
    .unwrap();
    runnel_transform_cli::command::register();
    let first = runnel_core::load_connection(&one, runnel_core::LoadScope::All, None).unwrap();
    let second = runnel_core::load_connection(&two, runnel_core::LoadScope::All, None).unwrap();
    assert_eq!(
        first.report.connection_semantic_sha256,
        second.report.connection_semantic_sha256
    );
    assert_eq!(
        first.report.source_semantic_sha256,
        second.report.source_semantic_sha256
    );
    assert_eq!(
        first.report.cursor_definition_sha256,
        second.report.cursor_definition_sha256
    );
    assert!(first.connection_bytes == second.connection_bytes);
    // The stage itself did change.
    let changed = identity(&load(&two, None));
    let unchanged = identity(&load(&one, None));
    assert_ne!(changed["outputs"], unchanged["outputs"]);
}

/// Adds the Connection `battles` to the bundle of `connection`: the same source, written to
/// `bucket`. Then the stage of `pokemon` reads its stream `pokemon` as the relation `rivals`.
fn join_battles(connection: &Path, bucket: &str) {
    let text = std::fs::read_to_string(connection).unwrap();
    let raw = text.split("transform:").next().unwrap();
    let battles = connection
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("battles");
    std::fs::create_dir_all(&battles).unwrap();
    std::fs::write(
        battles.join("connection.yaml"),
        raw.replace("id: pokemon", "id: battles")
            .replace("bucket: example-bucket", &format!("bucket: {bucket}")),
    )
    .unwrap();
    std::fs::write(
        connection,
        text.replace(
            "inputs: [{stream: pokemon}]",
            "inputs: [{stream: pokemon}, {connection: battles, stream: pokemon, as: rivals}]",
        ),
    )
    .unwrap();
}

#[test]
fn t45_a_stage_reads_a_stream_of_another_connection_of_the_same_store_in_one_input_run() {
    let (_scratch, connection) = stage_bundle("join", "");
    join_battles(&connection, "example-bucket");
    let loaded = load(&connection, None);
    // One input run, one view document, two origins of one store: each stream keeps its own cursor.
    let plan = loaded.plan.source_adapter_plan().expect("a view plan");
    assert_eq!(plan["origin"]["connection_id"], "pokemon");
    assert_eq!(plan["origin"]["bucket"], "example-bucket");
    assert_eq!(plan["streams"], serde_json::json!(["pokemon", "rivals"]));
    assert_eq!(
        plan["stream_origins"],
        serde_json::json!({"rivals": {"connection_id": "battles", "stream": "pokemon"}})
    );
    let names: Vec<String> = output::stream_names(&loaded)
        .expect("the streams are named")
        .into_values()
        .collect();
    assert_eq!(names, ["pokemon", "rivals"]);
}

#[test]
fn t47_a_stream_of_a_connection_in_another_store_is_refused_at_the_input() {
    let (_scratch, connection) = stage_bundle("elsewhere", "");
    join_battles(&connection, "another-bucket");
    runnel_transform_cli::command::register();
    let error = load_stage(&connection, Tool::Transform, None)
        .err()
        .expect("refused");
    assert_eq!(error.0[0].code, "RNL-STAGE-INPUT-ELSEWHERE");
    assert_eq!(
        error.0[0].path,
        "/transform/pokemon-transform/inputs/1/connection"
    );
}

/// The stage's `output` may carry the drift policy of the stage's tables; the Connection's own
/// `output` policy does not reach them.
#[test]
fn a_stage_output_carries_the_drift_policy_of_its_tables() {
    use runnel_core::schema_drift::{AdditivePolicy, DriftPolicy};
    let (_scratch, connection) = stage_bundle("drift-policy", "");
    let text = std::fs::read_to_string(&connection).unwrap();
    let marker = "    inputs: [{stream: pokemon}]\n";
    assert!(text.contains(marker));
    let plain = load(&connection, Some("pokemon-transform"));
    assert_eq!(plain.plan.schema_drift_of(0), DriftPolicy::default());
    std::fs::write(
        &connection,
        text.replacen(
            marker,
            &format!("{marker}    output:\n      schema_drift: {{additive: refuse}}\n"),
            1,
        ),
    )
    .unwrap();
    let loaded = load(&connection, Some("pokemon-transform"));
    assert_eq!(
        loaded.plan.schema_drift_of(0).additive,
        AdditivePolicy::Refuse
    );
    // A value that is not one is refused where the stage writes it.
    std::fs::write(
        &connection,
        text.replacen(
            marker,
            &format!("{marker}    output:\n      schema_drift: {{additive: sometimes}}\n"),
            1,
        ),
    )
    .unwrap();
    runnel_transform_cli::command::register();
    let refused = load_stage(&connection, Tool::Transform, Some("pokemon-transform"))
        .err()
        .expect("a policy value that is not one");
    assert!(
        format!("{refused}").contains("RNL-SCHEMA-DRIFT-POLICY"),
        "{refused}"
    );
}
