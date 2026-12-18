//! The `output` of a Runnel Enrich stage: it may carry the schema drift policy of the stage's tables,
//! and a policy value that is not one is refused at the stage.

use std::path::{Path, PathBuf};

use runnel_core::load_stage;
use runnel_core::schema_drift::{AdditivePolicy, DriftPolicy};
use runnel_core::transform::Tool;
use serde_json::{Value, json};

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

/// The stage's `output` may carry the drift policy of the stage's tables.
#[test]
fn a_stage_output_carries_the_drift_policy_of_its_tables() {
    let scratch =
        Scratch(std::env::temp_dir().join(format!("enrich-stage-drift-{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&scratch.0);
    copy_dir(&example(), &scratch.0);
    let path = scratch.0.join("pipelines/herbarium-memos-enriched.yaml");
    let mut document = read(&path);
    let id = document["enrich"]
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    runnel_enrich_cli::documents::register();
    let load = |path: &Path| load_stage(path, Tool::Enrich, None);
    assert_eq!(
        load(&path)
            .unwrap_or_else(|failure| panic!("{failure}"))
            .plan
            .schema_drift_of(0),
        DriftPolicy::default()
    );
    document["enrich"][&id]["output"] = json!({"schema_drift": {"additive": "refuse"}});
    std::fs::write(&path, document.to_string()).unwrap();
    assert_eq!(
        load(&path)
            .unwrap_or_else(|failure| panic!("{failure}"))
            .plan
            .schema_drift_of(0)
            .additive,
        AdditivePolicy::Refuse
    );
    document["enrich"][&id]["output"] = json!({"schema_drift": {"additive": "sometimes"}});
    std::fs::write(&path, document.to_string()).unwrap();
    let refused = load(&path).err().expect("a policy value that is not one");
    assert!(
        format!("{refused}").contains("RNL-SCHEMA-DRIFT-POLICY"),
        "{refused}"
    );
}
