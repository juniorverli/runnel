//! The chain, offline: an origin connection lands survey_memos in a local directory, `runnel-enrich run`
//! enriches them with a fake Vertex into `<connection>--memo_enrichment`, and `runnel-transform run` reads that
//! view and writes its own table. Runnel Enrich and Runnel Transform meet only in committed data: the test runs `runnel-transform`
//! as a child process, as `runnel transform` does, and `runnel-enrich-cli` links no transform code.

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "support/responder.rs"]
mod responder;

use fixture::{Memo, Settings, World, sibling_binary, view_rows};
use responder::Script;

const SQL: &str = "SELECT survey_id, memo_id, sentiment, visit_reason, visit_reason_taxonomy_version, _runnel_enrich_enriched_at
FROM memo_enrichment
WHERE _runnel_enrich_status <> 'failed'
";

fn write_transform_project(world: &World, enriched_connection: &str) -> std::path::PathBuf {
    let derived = world.dir.join("enriched");
    world.write_manifest(
        "enriched-view",
        &format!(
            "api_version: runnel/v1\nkind: runnel-view\norigin:\n  connection_id: {enriched_connection}--memo_enrichment\n  path: {}\n  format: parquet\nstreams:\n  - name: memo_enrichment\n",
            world.destination().display()
        ),
    );
    std::fs::write(world.dir.join("survey_facts.sql"), SQL).unwrap();
    let connection = world.dir.join("survey-facts.yaml");
    std::fs::write(
        &connection,
        format!(
            "api_version: runnel/v1
kind: connection
id: survey-facts
source:
  manifest: enriched-view
destination:
  manifest: local
  config:
    path: {}
    format: parquet
streams:
  - name: memo_enrichment
    sync_mode: incremental
transform:
  outputs:
    survey_facts:
      sql: survey_facts.sql
      primary_key: [survey_id, memo_id]
      order_by: _runnel_enrich_enriched_at
output:
  write_mode: append_deduped
  schema: {{type: object}}
  stream_schemas:
    survey_facts:
      type: object
      required: [survey_id, memo_id]
      properties:
        survey_id: {{type: string}}
        memo_id: {{type: string}}
        sentiment: {{type: string}}
        visit_reason: {{type: string}}
        visit_reason_taxonomy_version: {{type: string}}
        _runnel_enrich_enriched_at: {{type: string, format: date-time}}
",
            derived.display()
        ),
    )
    .unwrap();
    connection
}

#[test]
fn enrich_enriches_what_is_landed_and_transform_reads_the_enriched_view() {
    let world = World::new("chain");
    world.publish_origin(
        "origin-1",
        &[Memo::stored("r1"), Memo::stored("r2"), Memo::failed("r3")],
    );
    let (fake, _) = responder::start(Script::default());
    let connection = world.write_connection(&Settings::new("surveys-chain", &fake.endpoint));

    let (code, result, stderr) = world.run(&connection, "chain-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], 2, "{result}");
    assert_eq!(result["skipped"], 1, "{result}");

    // The enriched view: one row per landed memo, with the columns the connection declares.
    let rows = view_rows(
        &world.destination(),
        "surveys-chain--memo_enrichment",
        "memo_enrichment",
    );
    assert_eq!(rows.len(), 2, "{rows:?}");
    for row in &rows {
        assert_eq!(row["_runnel_enrich_status"], "succeeded", "{row}");
        assert_eq!(row["sentiment"], "positive", "{row}");
        assert_eq!(row["visit_reason"], "catalogue_question", "{row}");
        assert_eq!(
            row["visit_reason_taxonomy_version"], "survey-reason@1",
            "{row}"
        );
        assert!(
            row["_runnel_file_path"]
                .as_str()
                .unwrap()
                .starts_with("file://"),
            "the input column is copied: {row}"
        );
        assert!(
            row["transcript"]
                .as_str()
                .unwrap()
                .starts_with("transcript of"),
            "{row}"
        );
        assert!(row["_runnel_enrich_cost_usd"].as_f64().unwrap() > 0.0);
    }

    // Runnel Transform reads that view with the `runnel-view` source and writes its own table.
    let transform = sibling_binary("runnel-transform-cli", "runnel-transform");
    let facts = write_transform_project(&world, "surveys-chain");
    let output = std::process::Command::new(transform)
        .args([
            "run",
            "--json",
            "--idempotency-key",
            "facts-1",
            "--connection",
        ])
        .arg(&facts)
        .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
        .env_remove("RUNNEL_ENRICH_LOG_LEVEL")
        .current_dir(&world.dir)
        .output()
        .expect("run runnel-transform");
    let (code, result, stderr) = fixture::parsed(output);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "succeeded", "{result}");
    let facts = view_rows(
        &world.dir.join("enriched"),
        "survey-facts--survey_facts",
        "survey_facts",
    );
    assert_eq!(facts.len(), 2, "{facts:?}");
    let mut survey_memos: Vec<&str> = facts
        .iter()
        .map(|row| row["memo_id"].as_str().unwrap())
        .collect();
    survey_memos.sort_unstable();
    assert_eq!(survey_memos, ["r1", "r2"]);
    assert!(
        facts
            .iter()
            .all(|row| row["visit_reason"] == "catalogue_question")
    );
}
