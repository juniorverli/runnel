//! Schema drift (experimental) through a BigQuery run: a stream is written, its destination schema
//! changes, and the next run is applied or refused as the policy says. The runs go through the real
//! runtime and commit protocol against an in-memory control store and a provider double that keeps
//! its tables, so what the second run does to the table (a PATCH) or does not do (anything at
//! all) is read from what the provider received.
use crate::fixture_connection;
use crate::tests::{FakeBigQueryAuth, FakeStorage};
use crate::*;
use runnel_core::commit::TerminalStatus;
use runnel_core::execution::{
    ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, NeverCancelled, SecretPort,
    SecretValue,
};
use runnel_gcp_auth::BigQueryAccessToken;
use runnel_gcs::GcsObjectStore;
use serde_json::{Value, json};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

/// What reached the source and the provider, in order.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
    SourcePage,
    Insert,
    CreateTable(String),
    DeleteTable(String),
    Patch(String),
    Job,
}

#[derive(Default)]
struct State {
    events: Vec<Event>,
    tables: BTreeMap<String, Value>,
    /// The body of every PATCH, by table.
    patches: Vec<(String, Value)>,
    jobs: BTreeMap<String, String>,
}

type Shared = Rc<RefCell<State>>;

/// One page of one row.
struct OneRow(Shared);

impl HttpPort for OneRow {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.0.borrow_mut().events.push(Event::SourcePage);
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({"items": [{"id": 1}]})).unwrap(),
        })
    }
}

/// A provider that keeps the tables it is asked to create and patch.
struct Provider(Shared);

impl BigQueryHttpPort for Provider {
    fn send(
        &mut self,
        method: BigQueryHttpMethod,
        url: &str,
        _: &BigQueryAccessToken,
        body: Option<Vec<u8>>,
        _: Duration,
    ) -> Result<BigQueryHttpResponse, BigQueryApiError> {
        let ok = |body: Value| BigQueryHttpResponse {
            status: 200,
            body: body.to_string().into_bytes(),
        };
        let missing = || BigQueryHttpResponse {
            status: 404,
            body: Vec::new(),
        };
        let json_body = || serde_json::from_slice::<Value>(body.as_ref().unwrap()).unwrap();
        let table_id = || {
            url.split("/tables/")
                .nth(1)
                .unwrap()
                .split('?')
                .next()
                .unwrap()
        };
        let mut state = self.0.borrow_mut();
        Ok(match (method, url) {
            (BigQueryHttpMethod::Post, url) if url.ends_with("/queries") => ok(json!({})),
            (BigQueryHttpMethod::Post, url) if url.ends_with("/insertAll") => {
                state.events.push(Event::Insert);
                ok(json!({"insertErrors": []}))
            }
            (BigQueryHttpMethod::Post, url) if url.ends_with("/tables") => {
                let table = json_body();
                let id = table["tableReference"]["tableId"]
                    .as_str()
                    .unwrap()
                    .to_owned();
                state.events.push(Event::CreateTable(id.clone()));
                state.tables.insert(id, table.clone());
                ok(table)
            }
            (BigQueryHttpMethod::Post, url) if url.ends_with("/jobs") => {
                state.events.push(Event::Job);
                let job = json_body();
                let job_id = job["jobReference"]["jobId"].as_str().unwrap().to_owned();
                let query = job["configuration"]["query"]["query"]
                    .as_str()
                    .unwrap()
                    .to_owned();
                state.jobs.insert(job_id, query);
                ok(json!({"jobReference": job["jobReference"]}))
            }
            (BigQueryHttpMethod::Get, url) if url.contains("/jobs/") => {
                let job_id = url
                    .split("/jobs/")
                    .nth(1)
                    .unwrap()
                    .split('?')
                    .next()
                    .unwrap();
                match state.jobs.get(job_id) {
                    Some(query) => ok(json!({
                        "jobReference": {"projectId": "demo-project", "jobId": job_id, "location": "US"},
                        "configuration": {"query": {"query": query}},
                        "status": {"state": "DONE"},
                    })),
                    None => missing(),
                }
            }
            (BigQueryHttpMethod::Get, url) if url.contains("/tables/") => {
                match state.tables.get(table_id()) {
                    Some(table) => ok(table.clone()),
                    None => missing(),
                }
            }
            (BigQueryHttpMethod::Patch, url) if url.contains("/tables/") => {
                let id = table_id().to_owned();
                let patch = json_body();
                state.events.push(Event::Patch(id.clone()));
                state.patches.push((id.clone(), patch.clone()));
                let table = state.tables.get_mut(&id).expect("a patched table exists");
                table["schema"] = patch["schema"].clone();
                ok(table.clone())
            }
            (BigQueryHttpMethod::Get, _) => missing(),
            (BigQueryHttpMethod::Delete, url) => {
                let id = url.rsplit('/').next().unwrap().to_owned();
                state.tables.remove(&id);
                state.events.push(Event::DeleteTable(id));
                BigQueryHttpResponse {
                    status: 204,
                    body: Vec::new(),
                }
            }
            other => panic!("unexpected provider request {other:?}"),
        })
    }
}

struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
    }
}

struct TestClock;
impl runnel_core::execution::Clock for TestClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-10-28T12:00:00Z")
            .unwrap()
            .to_utc()
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}

const STREAM: &str = "[null,\"items\"]";

/// The destination document of a run: the columns it declares and the lines after them.
fn destination(write_mode: &str, properties: &str, extra: &str) -> String {
    format!(
        "type: bigquery\nproject_id: demo-project\ndataset_id: analytics\nlocation: US\ntable_prefix: runnel\nwrite_mode: {write_mode}\nschema:\n  type: object\n  required: [id]\n  properties: {properties}\n{extra}"
    )
}

fn load(
    destination: &str,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    bigquery_control::register().unwrap();
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let root = std::env::temp_dir().join(format!(
        "runnel-bigquery-drift-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(
        root.join("manifest.json"),
        r#"{
          "type":"DeclarativeSource","version":"7.28.0",
          "check":{"type":"CheckStream","stream_names":["items"]},
          "streams":[{"type":"DeclarativeStream","name":"items",
            "retriever":{"type":"SimpleRetriever",
              "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
              "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}},
              "paginator":{"type":"DefaultPaginator",
                "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"},
                "pagination_strategy":{"type":"PageIncrement","page_size":100,"start_from_page":1}}},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}}}]
        }"#,
    )
    .unwrap();
    std::fs::write(
        root.join("connection.yaml"),
        "id: test\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    )
    .unwrap();
    std::fs::write(root.join("destination.yaml"), destination).unwrap();
    let loaded = fixture_connection::load(
        &root.join("manifest.json"),
        &root.join("connection.yaml"),
        &root.join("destination.yaml"),
    );
    std::fs::remove_dir_all(&root).unwrap();
    loaded
}

/// A run's end: how it ended, what the provider and the source saw, and what the drift check
/// noted.
struct Run {
    result: Result<(runnel_core::commit::RunManifest, bool), runnel_core::commit::RunFailure>,
    events: Vec<Event>,
    applied: Vec<runnel_core::schema_drift::DriftDiagnostic>,
    refused: Vec<runnel_core::schema_drift::DriftDiagnostic>,
}

/// The provider's tables and the control store, kept across the runs of a test.
struct World {
    state: Shared,
    store: GcsObjectStore<FakeStorage>,
    runs: usize,
}

impl World {
    fn new() -> Self {
        Self {
            state: Shared::default(),
            store: GcsObjectStore::new("example-bucket".into(), FakeStorage::default()),
            runs: 0,
        }
    }

    fn run(&mut self, destination: &str) -> Run {
        self.runs += 1;
        let loaded = load(destination).unwrap_or_else(|failure| panic!("invalid: {failure:?}"));
        self.state.borrow_mut().events.clear();
        runnel_core::schema_drift::take_applied();
        runnel_core::schema_drift::take_refused();
        let mut client =
            BigQueryRestClient::new(Provider(Rc::clone(&self.state)), FakeBigQueryAuth);
        let result = run_bigquery_with_ports(
            &loaded,
            "example-bucket",
            &format!("run-{}", self.runs),
            &format!("attempt-{}", self.runs),
            "worker-1",
            &Limits {
                retries: 0,
                ..Limits::default()
            },
            &mut self.store,
            &mut OneRow(Rc::clone(&self.state)),
            &mut NoSecrets,
            &mut TestClock,
            &NeverCancelled,
            bigquery_run_lease_policy(60).unwrap(),
            &mut client,
        );
        Run {
            result,
            events: self.state.borrow().events.clone(),
            applied: runnel_core::schema_drift::take_applied(),
            refused: runnel_core::schema_drift::take_refused(),
        }
    }

    /// The identity the committed view of the stream is held under, once a run committed it.
    fn committed_schema(&self) -> Option<String> {
        let pointer = self
            .store
            .client()
            .control
            .iter()
            .find(|(key, _)| key.ends_with("/commit-pointer.json"))?
            .1;
        let pointer: runnel_core::commit::CommitPointer =
            serde_json::from_slice(&pointer.bytes).ok()?;
        Some(
            pointer
                .external_streams
                .get(STREAM)?
                .identity
                .schema
                .clone(),
        )
    }

    fn target_table(&self) -> String {
        let created = self
            .state
            .borrow()
            .events
            .iter()
            .find_map(|event| match event {
                Event::CreateTable(table) if !table.starts_with("stage_") => Some(table.clone()),
                _ => None,
            });
        created.unwrap_or_default()
    }
}

fn columns(table: &Value) -> Vec<String> {
    table["schema"]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|field| field["name"].as_str().unwrap().to_owned())
        .collect()
}

const ID: &str = "{id: {type: integer}}";
const ID_NOTE_STRING: &str = "{id: {type: integer}, z_note: {type: string}}";
const ID_NOTE_INTEGER: &str = "{id: {type: integer}, z_note: {type: integer}}";
const ID_NOTE_BOOLEAN: &str = "{id: {type: integer}, z_note: {type: boolean}}";

fn succeeded(run: &Run) {
    let manifest = &run.result.as_ref().expect("the run ended").0;
    assert_eq!(manifest.status, TerminalStatus::Succeeded, "{run:?}");
}

impl std::fmt::Debug for Run {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ended = self.result.as_ref().map(|(manifest, _)| {
            (
                manifest.status,
                manifest.safe_error_code.clone(),
                manifest.execution_failure,
                manifest.step_failure.clone(),
            )
        });
        write!(
            formatter,
            "result {ended:?}, events {:?}, applied {:?}, refused {:?}",
            self.events, self.applied, self.refused
        )
    }
}

/// A refused run ended before any source request or provider write, and left the committed view
/// as it was.
fn assert_refused_before_any_write(run: &Run, code: &str, field: &str, committed: Option<String>) {
    assert_eq!(run.refused.len(), 1, "exactly one refusal: {run:?}");
    assert_eq!(run.refused[0].code, code, "{run:?}");
    assert_eq!(run.refused[0].field, field, "{run:?}");
    assert_eq!(run.refused[0].outcome, "refused");
    assert!(run.applied.is_empty(), "{run:?}");
    assert!(
        run.events.is_empty(),
        "nothing reached the source or the provider: {run:?}"
    );
    assert!(
        !matches!(&run.result, Ok((manifest, _)) if manifest.status == TerminalStatus::Succeeded),
        "{run:?}"
    );
    assert!(committed.is_some());
}

#[test]
fn an_additive_change_is_applied_by_one_table_patch() {
    let mut world = World::new();
    succeeded(&world.run(&destination("append", ID, "")));
    let table = world.target_table();
    let first_schema = world.committed_schema().unwrap();

    let run = world.run(&destination("append", ID_NOTE_STRING, ""));
    succeeded(&run);
    assert_eq!(run.applied.len(), 1, "{run:?}");
    assert_eq!(run.applied[0].code, "RNL-SCHEMA-DRIFT-ADDITIVE");
    assert_eq!(run.applied[0].field, "z_note");
    assert_eq!(run.applied[0].outcome, "applied");
    assert!(run.refused.is_empty(), "{run:?}");
    assert_eq!(
        run.events
            .iter()
            .filter(|e| **e == Event::Patch(table.clone()))
            .count(),
        1,
        "{run:?}"
    );
    let state = world.state.borrow();
    assert_eq!(state.patches.len(), 1);
    assert!(columns(&state.tables[&table]).contains(&"z_note".to_owned()));
    assert_ne!(world.committed_schema().unwrap(), first_schema);
}

#[test]
fn an_additive_change_the_policy_refuses_writes_nothing() {
    let mut world = World::new();
    succeeded(&world.run(&destination("append", ID, "")));
    let committed = world.committed_schema();
    let table = world.target_table();
    let before = world.state.borrow().tables[&table].clone();

    let run = world.run(&destination(
        "append",
        ID_NOTE_STRING,
        "schema_drift: {additive: refuse}\n",
    ));
    assert_refused_before_any_write(
        &run,
        "RNL-SCHEMA-DRIFT-ADDITIVE",
        "z_note",
        committed.clone(),
    );
    assert_eq!(world.state.borrow().tables[&table], before);
    assert_eq!(world.committed_schema(), committed);
}

#[test]
fn a_removed_field_is_refused_when_the_policy_says_refuse() {
    let mut world = World::new();
    succeeded(&world.run(&destination("append", ID_NOTE_INTEGER, "")));
    let committed = world.committed_schema();
    let table = world.target_table();
    let before = world.state.borrow().tables[&table].clone();

    let run = world.run(&destination(
        "append",
        ID,
        "schema_drift: {removal: refuse}\n",
    ));
    assert_refused_before_any_write(
        &run,
        "RNL-SCHEMA-DRIFT-REMOVAL",
        "z_note",
        committed.clone(),
    );
    assert_eq!(world.state.borrow().tables[&table], before);
    assert_eq!(world.committed_schema(), committed);
}

#[test]
fn a_removed_field_is_refused_by_default_because_the_destination_cannot_keep_it() {
    let mut world = World::new();
    succeeded(&world.run(&destination("append", ID_NOTE_INTEGER, "")));
    let committed = world.committed_schema();
    let table = world.target_table();
    let before = world.state.borrow().tables[&table].clone();

    // No policy is named: the default of a destination whose manifest lists `refuse` alone.
    let run = world.run(&destination("append", ID, ""));
    assert_refused_before_any_write(
        &run,
        "RNL-SCHEMA-DRIFT-REMOVAL",
        "z_note",
        committed.clone(),
    );
    assert_eq!(world.state.borrow().tables[&table], before);
    assert_eq!(world.committed_schema(), committed);
}

#[test]
fn a_widening_is_refused_by_default_and_writes_nothing() {
    let mut world = World::new();
    succeeded(&world.run(&destination("append", ID_NOTE_INTEGER, "")));
    let committed = world.committed_schema();
    let table = world.target_table();
    let before = world.state.borrow().tables[&table].clone();

    let run = world.run(&destination("append", ID_NOTE_STRING, ""));
    assert_refused_before_any_write(
        &run,
        "RNL-SCHEMA-DRIFT-WIDENING",
        "z_note",
        committed.clone(),
    );
    assert_eq!(run.refused[0].old_type.as_deref(), Some("integer"));
    assert_eq!(run.refused[0].new_type.as_deref(), Some("string"));
    assert_eq!(world.state.borrow().tables[&table], before);
    assert_eq!(world.committed_schema(), committed);
}

#[test]
fn a_breaking_change_is_refused_in_append_and_in_overwrite() {
    for write_mode in ["append", "overwrite"] {
        let mut world = World::new();
        succeeded(&world.run(&destination(write_mode, ID_NOTE_INTEGER, "")));
        let committed = world.committed_schema();
        let table = world.target_table();
        let before = world.state.borrow().tables[&table].clone();

        let run = world.run(&destination(write_mode, ID_NOTE_BOOLEAN, ""));
        assert_refused_before_any_write(
            &run,
            "RNL-SCHEMA-DRIFT-BREAKING",
            "z_note",
            committed.clone(),
        );
        assert_eq!(run.refused[0].old_type.as_deref(), Some("integer"));
        assert_eq!(run.refused[0].new_type.as_deref(), Some("boolean"));
        assert_eq!(world.state.borrow().tables[&table], before, "{write_mode}");
        assert_eq!(world.committed_schema(), committed, "{write_mode}");
    }
}

#[test]
fn a_policy_the_manifest_does_not_list_fails_validation() {
    for (extra, key) in [
        ("schema_drift: {removal: keep}\n", "removal"),
        ("schema_drift: {widening: apply}\n", "widening"),
    ] {
        let Err(failure) = load(&destination("append", ID, extra)) else {
            panic!("{extra}: the document was accepted");
        };
        let report = format!("{failure:?}");
        assert!(
            report.contains("RNL-SCHEMA-DRIFT-POLICY-UNSUPPORTED") && report.contains(key),
            "{extra}: {report}"
        );
    }
    for extra in [
        "schema_drift: {additive: apply}\n",
        "schema_drift: {additive: refuse}\n",
        "schema_drift: {removal: refuse}\n",
        "schema_drift: {widening: refuse}\n",
    ] {
        load(&destination("append", ID, extra))
            .unwrap_or_else(|failure| panic!("{extra}: {failure:?}"));
    }
}
