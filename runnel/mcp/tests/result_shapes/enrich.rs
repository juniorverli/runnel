//! The tools of Runnel Enrich that read a Pipeline and its state: their real results against the
//! output schemas the server lists, from a copy of the repository's example whose destination is a
//! local directory of the working directory.
//!
//! The other tools of the group are not here: `enrich_run` and the taxonomy tools call a model
//! endpoint, `enrich_plan` reads the input of the stage and the endpoint's token counts, and
//! `enrich_cache_prune` needs a cache that a run filled. Their recorded results are validated by
//! the unit test of `src/tools/output.rs` (`runnel/mcp/tests/fixtures/results/`).

use std::path::Path;

use serde_json::json;

use super::super::{Session, companion_binary, scenario_dir};
use super::Shapes;

/// The tools whose result a test of this file takes from the real command.
pub(super) const CHECKED: &[&str] = &["enrich_validate", "enrich_describe", "enrich_status"];

/// The pipeline of the example the tests below read.
const PIPELINE: &str = "pipelines/herbarium-memos-enriched.yaml";

/// Copy the directory `from` to `to`, files and directories.
fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("create the copy");
    for entry in std::fs::read_dir(from).expect("read the example") {
        let entry = entry.expect("entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).expect("copy a file");
        }
    }
}

#[test]
fn the_results_of_the_enrich_tools_that_read_match_their_output_schemas() {
    let dir = scenario_dir("shapes-enrich");
    let work = dir.join("work");
    copy_tree(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../enrich/examples/herbarium-memos"),
        &work,
    );
    // The example names an object store, which needs a network and credentials: the copy writes
    // its destination to a local directory instead.
    let file = work.join(PIPELINE);
    let text = std::fs::read_to_string(&file).expect("read the pipeline");
    let object_store =
        "  manifest: gcs\n  config:\n    bucket: example-derived-bucket\n    format: parquet\n";
    assert!(
        text.contains(object_store),
        "the destination of the example changed"
    );
    let local = format!(
        "  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
        work.join("derived").display()
    );
    // The server judges each file a companion pipeline names from the pipeline's directory and
    // from the working directory, so a name that climbs out of `pipelines/` (`../prompts/...`)
    // leaves the working directory when it is read from its root. The copy names them below
    // `pipelines/` and holds them there, which both readings stay inside.
    let moved = [
        ("../prompts/memo_summary.j2", "prompts/memo_summary.j2"),
        (
            "../taxonomies/growth-topic.yaml",
            "taxonomies/growth-topic.yaml",
        ),
    ];
    let mut text = text.replace(object_store, &local);
    for (climbing, below) in moved {
        assert!(
            text.contains(climbing),
            "the example no longer names {climbing}"
        );
        text = text.replace(climbing, below);
    }
    // The server refuses to read a stage that has an `audio` block (`RNL-MCP-AUDIO-REFUSED`): the
    // audio files are read from the places the rows name, which the document does not. `enrich_status`
    // and `enrich_plan` check every stage for it. The block holds the defaults of the stage, so the
    // copy leaves it out, and the rest of the stage is what the results below are read from.
    let mut kept = Vec::new();
    let mut inside = false;
    for line in text.lines() {
        if line.starts_with("    audio:") {
            inside = true;
            continue;
        }
        if inside && (line.starts_with("     ") || line.trim().is_empty()) {
            continue;
        }
        inside = false;
        kept.push(line);
    }
    assert!(
        kept.len() + 8 < text.lines().count(),
        "the example has no `audio` block to leave out"
    );
    let text = format!("{}\n", kept.join("\n"));
    assert!(
        !text.contains("\n    audio:"),
        "the copy still has an audio block"
    );
    for directory in ["prompts", "taxonomies"] {
        copy_tree(
            &work.join(directory),
            &work.join("pipelines").join(directory),
        );
    }
    std::fs::write(&file, text).expect("write the pipeline");

    let enrich = companion_binary("runnel-enrich");
    let mut session = Session::start(
        &dir,
        &[],
        &[("RUNNEL_ENRICH_BIN", enrich.to_str().unwrap())],
    );
    let shapes = Shapes::of(&mut session);
    let pipeline = json!({"pipeline": PIPELINE});

    let validated = session.call("enrich_validate", pipeline.clone());
    shapes.assert_success(CHECKED, "enrich_validate", &validated);

    let described = session.call("enrich_describe", pipeline.clone());
    shapes.assert_success(CHECKED, "enrich_describe", &described);

    // A stage that has run nothing has no jobs and no ledger.
    let status = session.call("enrich_status", pipeline);
    shapes.assert_success(CHECKED, "enrich_status", &status);
    let output = &status["structuredContent"]["output"];
    assert_eq!(output["jobs"], json!([]), "{status}");
    assert!(output["reservations"].is_null(), "{status}");
    session.finish();
}
