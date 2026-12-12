//! `enrich.mode: batch` through the binary, offline: the model is a fake Vertex on loopback that
//! learned the batch job endpoints (create, list by name, get, and the output file of a job). The
//! batch input and output are local files, as the loopback fake reads them.
//!
//! The cadence minimums (10 s to poll, 60 s to submit) make a chain over several runs slow in real
//! time, so these tests drive one submit and one collect, and `batch_stage.rs` drives the cadence
//! with an injected clock.

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "support/responder.rs"]
mod responder;

use std::path::Path;

use fake_vertex::FakeVertex;
use fixture::{Memo, Ops, Settings, World, sibling_binary, view_rows};
use responder::{Script, generate_calls};
use serde_json::Value;

const BATCH_MODE: &str =
    "  mode: batch\n  batch:\n    poll_interval_seconds: 10\n    submit_interval_seconds: 60\n";
const TABLE: &str = "memo_enrichment";

fn survey_memos(count: usize) -> Vec<Memo> {
    (0..count)
        .map(|index| Memo::stored(&format!("r{index:02}")))
        .collect()
}

fn control_file(destination: &Path, path: &str) -> std::path::PathBuf {
    destination
        .join("objects")
        .join(runnel_core::digest::sha256_hex(path))
}

fn committed(world: &World, connection: &str) -> bool {
    control_file(
        &world.destination(),
        &runnel_core::commit::pointer_path(&format!("{connection}--{TABLE}")),
    )
    .exists()
}

fn batch_settings(id: &str, endpoint: &str) -> Settings {
    let mut settings = Settings::new(id, endpoint);
    settings.ops = Ops::TranscriptOnly;
    settings.mode = BATCH_MODE;
    settings
}

/// The job calls the fake saw: `POST` creates, and `GET` status calls (the search by name also
/// reads with `GET`, but carries a query).
fn job_calls(fake: &FakeVertex, method: &str) -> usize {
    fake.seen()
        .iter()
        .filter(|seen| {
            seen.method == method
                && seen.path.contains("/batchPredictionJobs")
                && (method == "POST" || !seen.path.contains('?'))
        })
        .count()
}

/// The table schema that declares the metrics columns, which the default fixture leaves out.
fn metrics_schema() -> Value {
    serde_json::json!({
        "type": "object",
        "required": ["survey_id", "memo_id", "_runnel_enrich_status"],
        "properties": {
            "survey_id": {"type": "string"},
            "memo_id": {"type": "string"},
            "transcript": {"type": "string"},
            "_runnel_enrich_status": {"type": "string"},
            "_runnel_enrich_errors_json": {"type": "string"},
            "_runnel_enrich_mode": {"type": "string"},
            "_runnel_enrich_model_version": {"type": "string"},
            "_runnel_enrich_input_tokens": {"type": "integer"},
            "_runnel_enrich_output_tokens": {"type": "integer"},
            "_runnel_enrich_cost_usd": {"type": "number"},
            "_runnel_enrich_enriched_at": {"type": "string", "format": "date-time"}
        }
    })
}

fn script(running_polls: usize) -> Script {
    let script = Script::default();
    script.batch.lock().unwrap().running_polls = running_polls;
    script
}

/// The lines of the input file of the job the fake received.
fn input_lines(fake: &FakeVertex) -> Vec<Value> {
    let create = fake
        .seen()
        .into_iter()
        .find(|seen| seen.method == "POST")
        .expect("a create call");
    let uri = create.body["inputConfig"]["gcsSource"]["uris"][0]
        .as_str()
        .expect("an input URI");
    std::fs::read_to_string(uri.strip_prefix("file://").unwrap())
        .expect("the input file")
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[test]
fn the_first_run_submits_one_job_and_ends_waiting_committing_nothing() {
    let world = World::new("batch-wait");
    world.publish_origin("origin-1", &survey_memos(3));
    let (fake, generated) = responder::start(script(0));
    let connection = world.write_connection(&batch_settings("surveys-batch", &fake.endpoint));

    let (code, result, stderr) = world.run(&connection, "key-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "waiting_for_batch", "{result}");
    assert_eq!(result["outputs"], serde_json::json!([]));
    assert_eq!(result["batch"]["open_jobs"], 1, "{result}");
    assert_eq!(result["batch"]["queued_calls"], 0, "{result}");
    assert!(result["batch"]["submitted_job"].is_string(), "{result}");
    assert!(!committed(&world, "surveys-batch"), "nothing committed");
    // One job, no online call.
    assert_eq!(job_calls(&fake, "POST"), 1);
    assert_eq!(generated.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(generate_calls(&fake), 0);
    let create = fake
        .seen()
        .into_iter()
        .find(|s| s.method == "POST")
        .unwrap();
    assert_eq!(
        create.body["model"],
        "publishers/google/models/example-model"
    );
    // The input holds one request per call, each keyed by its call key.
    let lines = input_lines(&fake);
    assert_eq!(lines.len(), 3);
    for line in &lines {
        let key = line["request"]["labels"]["enrich_call"].as_str().unwrap();
        assert_eq!(key.len(), 32);
        assert_eq!(line["request"]["labels"]["enrich_op"], "transcript");
    }
}

#[test]
fn the_next_run_collects_the_answers_and_commits_the_same_rows_as_online() {
    // The online connection, in a world of its own.
    let online = World::new("batch-online");
    online.publish_origin("origin-1", &survey_memos(3));
    let (online_fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-online", &online_fake.endpoint);
    settings.ops = Ops::TranscriptOnly;
    settings.stream_schema = Some(metrics_schema());
    let connection = online.write_connection(&settings);
    let (code, result, stderr) = online.run(&connection, "key-1");
    assert_eq!(code, Some(0), "{result} {stderr}");

    let world = World::new("batch-chain");
    world.publish_origin("origin-1", &survey_memos(3));
    let (fake, _) = responder::start(script(0));
    let mut settings = batch_settings("surveys-batch", &fake.endpoint);
    settings.stream_schema = Some(metrics_schema());
    let connection = world.write_connection(&settings);
    let (code, first, stderr) = world.run(&connection, "key-1");
    assert_eq!(code, Some(0), "{first} {stderr}");
    assert_eq!(first["status"], "waiting_for_batch");

    // The job has succeeded: the run collects, and the normal commit writes the rows.
    let (code, second, stderr) = world.run(&connection, "key-2");
    assert_eq!(code, Some(0), "{second} {stderr}");
    assert_eq!(second["status"], "succeeded", "{second}");
    assert_eq!(second["items"], 3, "{second}");
    assert_eq!(
        second["provider_calls"], 3,
        "the answers of the job: {second}"
    );
    assert!(second["cost_usd"].as_f64().unwrap() > 0.0, "{second}");
    assert!(second["input_tokens"].as_u64().unwrap() > 0, "{second}");
    assert!(committed(&world, "surveys-batch"));
    assert_eq!(generate_calls(&fake), 0, "no online call was made");
    assert_eq!(job_calls(&fake, "POST"), 1, "one job in all");

    let mut batch_rows = view_rows(
        &world.destination(),
        "surveys-batch--memo_enrichment",
        TABLE,
    );
    let mut online_rows = view_rows(
        &online.destination(),
        "surveys-online--memo_enrichment",
        TABLE,
    );
    assert_eq!(batch_rows.len(), 3);
    let key = |row: &Value| row["memo_id"].as_str().unwrap().to_owned();
    batch_rows.sort_by_key(key);
    online_rows.sort_by_key(key);
    for (batch, online) in batch_rows.iter().zip(&online_rows) {
        assert_eq!(batch["_runnel_enrich_mode"], "batch", "{batch}");
        assert_eq!(online["_runnel_enrich_mode"], "online", "{online}");
        assert_eq!(batch["_runnel_enrich_input_tokens"], 1000, "{batch}");
        assert_eq!(batch["_runnel_enrich_output_tokens"], 100, "{batch}");
        assert!(batch["_runnel_enrich_cost_usd"].as_f64().unwrap() > 0.0);
        // Everything the contract defines is the same in both modes: only the mode and the time differ.
        let same = |row: &Value| {
            let mut out = serde_json::Map::new();
            for column in [
                "survey_id",
                "memo_id",
                "transcript",
                "_runnel_enrich_status",
                "_runnel_enrich_errors_json",
                "_runnel_enrich_model_version",
                "_runnel_enrich_input_tokens",
                "_runnel_enrich_output_tokens",
                "_runnel_enrich_cost_usd",
            ] {
                out.insert(column.to_owned(), row[column].clone());
            }
            Value::Object(out)
        };
        assert_eq!(same(batch), same(online));
    }

    // A rerun with a new key is idle: the window is consumed.
    let (code, idle, _) = world.run(&connection, "key-3");
    assert_eq!(code, Some(0));
    assert_eq!(idle["idle"], true, "{idle}");
}

#[test]
fn a_later_run_does_not_send_the_calls_an_open_job_holds_and_polls_only_when_due() {
    let world = World::new("batch-held");
    world.publish_origin("origin-1", &survey_memos(2));
    // The job keeps running.
    let (fake, _) = responder::start(script(1000));
    let connection = world.write_connection(&batch_settings("surveys-held", &fake.endpoint));

    let (_, first, _) = world.run(&connection, "key-1");
    assert_eq!(first["status"], "waiting_for_batch", "{first}");
    assert_eq!(
        job_calls(&fake, "GET"),
        0,
        "no job is open before the submit"
    );

    // The input cursor did not move: the window is read again, and its calls are held.
    let (code, second, stderr) = world.run(&connection, "key-2");
    assert_eq!(code, Some(0), "{second} {stderr}");
    assert_eq!(second["status"], "waiting_for_batch", "{second}");
    assert_eq!(second["batch"]["submitted_job"], Value::Null, "{second}");
    assert_eq!(second["batch"]["open_jobs"], 1, "{second}");
    assert_eq!(second["batch"]["queued_calls"], 0, "{second}");
    assert_eq!(
        job_calls(&fake, "POST"),
        1,
        "the held calls were not sent again"
    );
    assert_eq!(job_calls(&fake, "GET"), 1, "the first poll was due");

    // A third run, at once: the poll interval has not passed, so the provider is not asked.
    let (_, third, _) = world.run(&connection, "key-3");
    assert_eq!(third["status"], "waiting_for_batch", "{third}");
    assert_eq!(
        job_calls(&fake, "GET"),
        1,
        "the cadence survived the restart"
    );
    assert_eq!(job_calls(&fake, "POST"), 1);
    assert!(!committed(&world, "surveys-held"));
}

#[test]
fn a_call_the_job_could_not_answer_is_a_failed_row_and_the_window_commits() {
    let world = World::new("batch-item-failure");
    world.publish_origin("origin-1", &survey_memos(2));
    let script = script(0);
    script.batch.lock().unwrap().error_operations = vec!["transcript".to_owned()];
    let (fake, _) = responder::start(script);
    let connection = world.write_connection(&batch_settings("surveys-failed", &fake.endpoint));
    let (_, first, _) = world.run(&connection, "key-1");
    assert_eq!(first["status"], "waiting_for_batch", "{first}");

    let (code, second, stderr) = world.run(&connection, "key-2");
    assert_eq!(code, Some(0), "{second} {stderr}");
    assert_eq!(second["status"], "succeeded", "{second}");
    assert_eq!(
        generate_calls(&fake),
        0,
        "a failed call is not asked online"
    );
    let rows = view_rows(
        &world.destination(),
        "surveys-failed--memo_enrichment",
        TABLE,
    );
    assert_eq!(rows.len(), 2);
    for row in &rows {
        assert_eq!(row["_runnel_enrich_status"], "failed", "{row}");
        let errors: Value =
            serde_json::from_str(row["_runnel_enrich_errors_json"].as_str().unwrap()).unwrap();
        assert_eq!(errors[0]["code"], "permanent", "{row}");
        assert_eq!(errors[0]["retryable"], false);
    }
}

#[test]
fn a_call_a_succeeded_job_left_out_of_its_output_fails_without_an_online_call() {
    let world = World::new("batch-missing");
    world.publish_origin("origin-1", &survey_memos(2));
    let script = script(0);
    script.batch.lock().unwrap().omit_operations = vec!["transcript".to_owned()];
    let (fake, _) = responder::start(script);
    let connection = world.write_connection(&batch_settings("surveys-missing", &fake.endpoint));
    world.run(&connection, "key-1");
    let (code, second, stderr) = world.run(&connection, "key-2");
    // The job left no line at all, so the file is empty of answers: every call failed.
    assert_eq!(code, Some(0), "{second} {stderr}");
    assert_eq!(generate_calls(&fake), 0);
    let rows = view_rows(
        &world.destination(),
        "surveys-missing--memo_enrichment",
        TABLE,
    );
    assert!(
        rows.iter()
            .all(|row| row["_runnel_enrich_status"] == "failed"),
        "{rows:?}"
    );
}

#[test]
fn a_total_that_the_job_would_pass_stops_the_run_before_the_submission() {
    let world = World::new("batch-budget");
    world.publish_origin("origin-1", &survey_memos(3));
    let (fake, _) = responder::start(script(0));
    let mut settings = batch_settings("surveys-capped", &fake.endpoint);
    settings.max_tokens = Some(100);
    let connection = world.write_connection(&settings);
    let (code, result, stderr) = world.run(&connection, "key-1");
    // A batch stopped by a limit ends as every other path does: exit 0 and the `limit` object.
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "limit_reached", "{result}");
    assert_eq!(result["limit"]["level"], "connection", "{result}");
    assert_eq!(
        result["limit"]["key"], "enrich.budget.max_tokens",
        "{result}"
    );
    assert_eq!(result["limit"]["limit"], 100, "{result}");
    assert_eq!(result["limit"]["items_done"], 0, "{result}");
    assert_eq!(result["limit"]["items_remaining"], 3, "{result}");
    assert!(stderr.contains("ENR-TOKEN-LIMIT-REACHED"), "{stderr}");
    assert_eq!(job_calls(&fake, "POST"), 0, "no job was created");
    assert!(!committed(&world, "surveys-capped"), "nothing is published");
}

#[test]
fn a_provider_that_refuses_the_job_stops_the_run() {
    let world = World::new("batch-refused");
    world.publish_origin("origin-1", &survey_memos(1));
    // A create the provider refuses with 400 is not worth waiting for.
    let fake = FakeVertex::start(vec![fake_vertex::Reply {
        status: 400,
        body: "{}".to_owned(),
        headers: Vec::new(),
    }]);
    let connection = world.write_connection(&batch_settings("surveys-refused", &fake.endpoint));
    let (code, result, stderr) = world.run(&connection, "key-1");
    assert_eq!(code, Some(3), "{result} {stderr}");
    assert!(stderr.contains("ENR-BATCH-SUBMIT-FAILED"), "{stderr}");
    assert!(!committed(&world, "surveys-refused"));
}

#[test]
fn transform_reads_the_batch_view_as_it_reads_the_online_one() {
    let facts = |name: &str, batch: bool| -> Vec<Value> {
        let world = World::new(name);
        world.publish_origin("origin-1", &survey_memos(2));
        let (fake, _) = responder::start(script(0));
        let id = format!("surveys-{name}");
        let mut settings = Settings::new(&id, &fake.endpoint);
        settings.ops = Ops::TranscriptOnly;
        if batch {
            settings.mode = BATCH_MODE;
        }
        let connection = world.write_connection(&settings);
        let (code, first, stderr) = world.run(&connection, "key-1");
        assert_eq!(code, Some(0), "{first} {stderr}");
        if batch {
            assert_eq!(first["status"], "waiting_for_batch");
            let (code, second, stderr) = world.run(&connection, "key-2");
            assert_eq!(code, Some(0), "{second} {stderr}");
            assert_eq!(second["status"], "succeeded", "{second}");
        }
        transform_facts(&world, &id)
    };
    let batch = facts("transform-batch", true);
    let online = facts("transform-online", false);
    assert_eq!(batch.len(), 2);
    let columns = |rows: &[Value]| {
        let mut out: Vec<(String, String)> = rows
            .iter()
            .map(|row| {
                (
                    row["memo_id"].as_str().unwrap().to_owned(),
                    row["survey_id"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        out.sort();
        out
    };
    assert_eq!(columns(&batch), columns(&online));
    for (a, b) in batch.iter().zip(&online) {
        assert_eq!(
            a["transcript"]
                .as_str()
                .map(|t| t.starts_with("transcript of")),
            b["transcript"]
                .as_str()
                .map(|t| t.starts_with("transcript of"))
        );
    }
}

/// `runnel-transform run` over the enriched view of `enriched`, and the rows of its table.
fn transform_facts(world: &World, enriched: &str) -> Vec<Value> {
    let enriched_dir = world.dir.join("enriched");
    world.write_manifest(
        "enriched-view",
        &format!(
            "api_version: runnel/v1\nkind: runnel-view\norigin:\n  connection_id: {enriched}--memo_enrichment\n  path: {}\n  format: parquet\nstreams:\n  - name: memo_enrichment\n",
            world.destination().display()
        ),
    );
    std::fs::write(
        world.dir.join("survey_facts.sql"),
        "SELECT survey_id, memo_id, transcript, _runnel_enrich_enriched_at FROM memo_enrichment WHERE _runnel_enrich_status <> 'failed'\n",
    )
    .unwrap();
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
        transcript: {{type: string}}
        _runnel_enrich_enriched_at: {{type: string, format: date-time}}
",
            enriched_dir.display()
        ),
    )
    .unwrap();
    let output =
        std::process::Command::new(sibling_binary("runnel-transform-cli", "runnel-transform"))
            .args([
                "run",
                "--json",
                "--idempotency-key",
                "facts-1",
                "--connection",
            ])
            .arg(&connection)
            .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
            .env_remove("RUNNEL_ENRICH_LOG_LEVEL")
            .current_dir(&world.dir)
            .output()
            .expect("run runnel-transform");
    let (code, result, stderr) = fixture::parsed(output);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "succeeded", "{result}");
    view_rows(&enriched_dir, "survey-facts--survey_facts", "survey_facts")
}

#[test]
fn legacy_list_prevents_batch_submission() {
    let world = World::new("batch-memo-skip");
    world.publish_origin("origin-1", &[Memo::stored("r1")]);
    let (fake, _) = responder::start(Script::default());
    let connection = world.write_connection(&batch_settings("batch-legacy", &fake.endpoint));
    let text = std::fs::read_to_string(&connection).unwrap().replace(
        "  stream: survey_memos\n",
        "  stream: survey_memos\n  skip:\n    path: legacy.csv\n    input_key: memo_id\n    list_key: memo_id\n",
    );
    std::fs::write(&connection, text).unwrap();
    std::fs::write(world.dir.join("legacy.csv"), "memo_id\nr1\n").unwrap();
    let (code, result, stderr) = world.run(&connection, "batch-legacy");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["skipped_reasons"]["skip_list"], 1);
    assert_eq!(job_calls(&fake, "POST"), 0);
}

#[test]
fn a_run_cap_puts_at_most_that_many_calls_in_a_job_and_the_rest_wait_for_the_next_submission() {
    let world = World::new("batch-run-cap");
    world.publish_origin("origin-1", &survey_memos(3));
    let (fake, generated) = responder::start(script(0));
    let connection =
        world.write_connection(&batch_settings("surveys-batch-capped", &fake.endpoint));
    let text = std::fs::read_to_string(&connection).unwrap().replace(
        "  outputs:\n",
        "  limits:\n    max_calls_per_run: 2\n  outputs:\n",
    );
    std::fs::write(&connection, text).unwrap();

    let (code, result, stderr) = world.run(&connection, "key-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "waiting_for_batch", "{result}");
    assert_eq!(result["batch"]["queued_calls"], 1, "{result}");
    assert_eq!(job_calls(&fake, "POST"), 1, "one job");
    assert_eq!(
        input_lines(&fake).len(),
        2,
        "the job holds the cap, no more"
    );
    assert_eq!(generated.load(std::sync::atomic::Ordering::SeqCst), 0);
}
