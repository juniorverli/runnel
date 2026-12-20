//! Offline run-level proofs for the DuckDB destination: a fake HTTP transport
//! stands in for the source and a side connection injects publication faults.

#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

use runnel_core::commit::TerminalStatus;
use runnel_core::execution::{
    CancellationPort, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, SecretPort,
    SecretValue,
};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

struct FakeHttp {
    requests: Arc<AtomicUsize>,
}

impl HttpPort for FakeHttp {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: br#"{"results":[{"id":1,"name":"one"},{"id":2,"name":"two"},{"id":3,"name":"three"}]}"#
                .to_vec(),
        })
    }
}

struct NoSecrets;

impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
    }
}

struct NotCancelled;

impl CancellationPort for NotCancelled {
    fn is_cancelled(&self) -> bool {
        false
    }

    fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
        Some(Box::new(Self))
    }
}

struct Workspace {
    dir: PathBuf,
}

impl Workspace {
    fn new(name: &str) -> Self {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("runnel-{name}-{nonce}"));
        std::fs::create_dir_all(&dir).unwrap();
        Self { dir }
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn limits() -> Limits {
    Limits {
        requests: 100,
        pages: 100,
        records: 100_000,
        response_bytes: 8 * 1024 * 1024,
        total_bytes: 64 * 1024 * 1024,
        partitions: 1_000,
        retries: 0,
        retry_delay: Duration::from_secs(1),
        elapsed: Duration::from_secs(60),
    }
}

const SOURCE: &str = r#"api_version: runnel/v1
kind: manifest
id: fixture-source
version: 0.1.0
base_url: https://fake.example/api/
config_schema:
  type: object
  additionalProperties: false
  properties: {}
check:
  stream_names: [items]
streams:
  - name: items
    path: items
    records_path: [results]
    schema:
      type: object
      properties:
        id: {type: integer}
        name: {type: string}
      required: [id, name]
"#;

fn load(workspace: &Workspace, database: &std::path::Path) -> runnel_core::ValidatedConfiguration {
    load_with(workspace, database, "")
}

fn load_with(
    workspace: &Workspace,
    database: &std::path::Path,
    extra_destination: &str,
) -> runnel_core::ValidatedConfiguration {
    runnel_duckdb::register().unwrap();
    let source = workspace.dir.join("source.yaml");
    let pipeline = workspace.dir.join("pipeline.yaml");
    let destination = workspace.dir.join("destination.yaml");
    std::fs::write(&source, SOURCE).unwrap();
    std::fs::write(
        &pipeline,
        "id: items-pipeline\nstreams:\n  - name: items\n    sync_mode: full_refresh\nconfig: {}\n",
    )
    .unwrap();
    std::fs::write(
        &destination,
        format!(
            "type: duckdb\npath: {:?}\ntable_prefix: runnel\nwrite_mode: overwrite\nschema:\n  type: object\n  properties:\n    id: {{type: integer}}\n    name: {{type: string}}\n  required: [id, name]\n{extra_destination}",
            database.to_string_lossy()
        ),
    )
    .unwrap();
    fixture_pipeline::load(&source, &pipeline, &destination)
        .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"))
}

fn run(
    loaded: &runnel_core::ValidatedConfiguration,
    control: &mut runnel_duckdb::DuckDbControlStore,
    requests: &Arc<AtomicUsize>,
    attempt: &str,
) -> Result<(runnel_core::commit::RunManifest, bool), runnel_core::commit::RunFailure> {
    let mut http = FakeHttp {
        requests: requests.clone(),
    };
    runnel_duckdb::run_duckdb_with_ports(
        loaded,
        "run-1",
        attempt,
        "owner",
        &limits(),
        control,
        &mut http,
        &mut NoSecrets,
        &mut runnel_core::execution::SystemClock::default(),
        &NotCancelled,
        runnel_duckdb::duckdb_run_lease_policy(60).unwrap(),
    )
}

fn count(control: &runnel_duckdb::DuckDbControlStore, table: &str) -> i64 {
    control
        .connection()
        .lock()
        .unwrap()
        .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
            row.get(0)
        })
        .unwrap()
}

#[test]
fn a_failed_publication_is_retried_from_staging_without_new_source_requests() {
    let workspace = Workspace::new("retry");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load(&workspace, &database);
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(AtomicUsize::new(0));

    // The output table refuses every row, so the publication fails after the extraction
    // completed.
    control
        .connection()
        .lock()
        .unwrap()
        .execute_batch("CREATE TABLE runnel_items (id BIGINT CHECK (id < 0));")
        .unwrap();
    let failure = run(&loaded, &mut control, &requests, "attempt-1").unwrap_err();
    assert_eq!(failure.safe_code(), "execution_failed");
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    assert_eq!(count(&control, "runnel_staging_rows"), 3);

    // The failure left no terminal outcome, so the same run_id is claimable.
    control
        .connection()
        .lock()
        .unwrap()
        .execute_batch("DROP TABLE runnel_items;")
        .unwrap();
    let (manifest, reused) = run(&loaded, &mut control, &requests, "attempt-2").unwrap();
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1,
        "the retry must not call the source again"
    );
    assert_eq!(count(&control, "runnel_items"), 3);
    assert_eq!(count(&control, "runnel_staging_rows"), 0);
    assert_eq!(count(&control, "runnel_staging_manifest"), 0);
}

// ---- Checkpoint commits ----

const INCREMENTAL_SOURCE: &str = r#"api_version: runnel/v1
kind: manifest
id: fixture-source
version: 0.1.0
base_url: https://fake.example/api/
config_schema:
  type: object
  additionalProperties: false
  properties: {}
check:
  stream_names: [events]
streams:
  - name: events
    path: events
    primary_key: [id]
    records_path: [results]
    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%d"
      granularity: P1D
      step: P1D
      start: "2024-01-01"
      end: "2024-01-04"
      start_param: start
      end_param: end
    schema:
      type: object
      properties:
        id: {type: integer}
        updated_at: {type: string, format: date}
      required: [id, updated_at]
"#;

/// One record per day: the record of `2024-01-0N` has id N.
struct DailyHttp {
    requests: Arc<std::sync::Mutex<Vec<String>>>,
    /// Fail the request for this day, as a crash between two checkpoints.
    fail_on: Option<String>,
    /// Return records dated this many days after the requested window, as a
    /// source that ignores the end bound.
    ahead_days: i64,
    /// Move the commit pointer behind the run's back before answering this day,
    /// as another holder taking the lease over would.
    tamper_on: Option<(String, runnel_duckdb::SharedConnection)>,
    /// Answer every day with no record, as a quiet stretch of a backfill.
    empty: bool,
    /// Answer only this day with its record, every other day with none.
    only_on: Option<String>,
}

impl HttpPort for DailyHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let day = request
            .url
            .split("start=")
            .nth(1)
            .and_then(|rest| rest.split('&').next())
            .unwrap()
            .to_owned();
        self.requests.lock().unwrap().push(day.clone());
        if let Some((tamper_day, connection)) = &self.tamper_on
            && *tamper_day == day
        {
            connection
                .lock()
                .unwrap()
                .execute(
                    "UPDATE runnel_control_objects SET generation = generation + 1 WHERE path = 'pipelines/events-pipeline/commit-pointer.json'",
                    [],
                )
                .unwrap();
        }
        if self.fail_on.as_deref() == Some(day.as_str()) {
            return Err(ExecutionError::Http);
        }
        if self.empty || self.only_on.as_ref().is_some_and(|only| *only != day) {
            return Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: br#"{"results":[]}"#.to_vec(),
            });
        }
        let id: u32 = day[8..].parse().unwrap();
        let dated = chrono::NaiveDate::parse_from_str(&day, "%Y-%m-%d").unwrap()
            + chrono::Duration::days(self.ahead_days);
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: format!(r#"{{"results":[{{"id":{id},"updated_at":"{dated}"}}]}}"#).into_bytes(),
        })
    }
}

fn load_incremental(
    workspace: &Workspace,
    database: &std::path::Path,
    pipeline_extra: &str,
    sync_mode: &str,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    runnel_duckdb::register().unwrap();
    let source = workspace.dir.join("events-source.yaml");
    let pipeline = workspace.dir.join("events-pipeline.yaml");
    let destination = workspace.dir.join("events-destination.yaml");
    std::fs::write(&source, INCREMENTAL_SOURCE).unwrap();
    std::fs::write(
        &pipeline,
        format!(
            "id: events-pipeline\n{pipeline_extra}streams:\n  - name: events\n    sync_mode: {sync_mode}\nconfig: {{}}\n"
        ),
    )
    .unwrap();
    std::fs::write(
        &destination,
        format!(
            "type: duckdb\npath: {:?}\ntable_prefix: runnel\nwrite_mode: append_deduped\nschema:\n  type: object\n  properties:\n    id: {{type: integer}}\n    updated_at: {{type: string, format: date}}\n  required: [id, updated_at]\n",
            database.to_string_lossy()
        ),
    )
    .unwrap();
    fixture_pipeline::load(&source, &pipeline, &destination)
}

fn run_events(
    loaded: &runnel_core::ValidatedConfiguration,
    control: &mut runnel_duckdb::DuckDbControlStore,
    run_id: &str,
    http: &mut DailyHttp,
) -> Result<(runnel_core::commit::RunManifest, bool), runnel_core::commit::RunFailure> {
    run_events_within(loaded, control, run_id, http, &limits())
}

fn run_events_within(
    loaded: &runnel_core::ValidatedConfiguration,
    control: &mut runnel_duckdb::DuckDbControlStore,
    run_id: &str,
    http: &mut DailyHttp,
    limits: &Limits,
) -> Result<(runnel_core::commit::RunManifest, bool), runnel_core::commit::RunFailure> {
    runnel_duckdb::run_duckdb_with_ports(
        loaded,
        run_id,
        &format!("attempt-{run_id}"),
        "owner",
        limits,
        control,
        http,
        &mut NoSecrets,
        &mut runnel_core::execution::SystemClock::default(),
        &NotCancelled,
        runnel_duckdb::duckdb_run_lease_policy(60).unwrap(),
    )
}

fn event_ids(control: &runnel_duckdb::DuckDbControlStore) -> Vec<i64> {
    let connection = control.connection();
    let connection = connection.lock().unwrap();
    let mut statement = connection
        .prepare("SELECT CAST(json_extract_string(_runnel_record_json, '$.id') AS BIGINT) FROM runnel_events ORDER BY 1")
        .unwrap();
    statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn committed_cursor(control: &mut runnel_duckdb::DuckDbControlStore) -> Option<String> {
    use runnel_core::commit::CommitControlPort;
    let object = control
        .read(
            "pipelines/events-pipeline/commit-pointer.json",
            Duration::from_secs(1),
        )
        .unwrap()?;
    let pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&object.bytes).unwrap();
    pointer
        .cursor_states
        .values()
        .next()
        .and_then(|state| state.value.as_str().map(str::to_owned))
}

#[test]
fn checkpoint_commits_keep_finished_intervals_when_a_later_interval_fails() {
    let workspace = Workspace::new("checkpoint");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_incremental(
        &workspace,
        &database,
        "commit_granularity: window\n",
        "incremental",
    )
    .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"));
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));

    // The third daily interval fails: the first two were committed already.
    let mut failing = DailyHttp {
        requests: requests.clone(),
        fail_on: Some("2024-01-03".to_owned()),
        ahead_days: 0,
        tamper_on: None,
        empty: false,
        only_on: None,
    };
    let failed = run_events(&loaded, &mut control, "run-1", &mut failing);
    assert!(
        failed.is_err()
            || failed.is_ok_and(|(manifest, _)| manifest.status != TerminalStatus::Succeeded)
    );
    assert_eq!(event_ids(&control), [1, 2]);
    assert_eq!(
        committed_cursor(&mut control).as_deref(),
        Some("2024-01-02")
    );

    // The next run resumes from the committed cursor and loses or repeats nothing.
    requests.lock().unwrap().clear();
    let mut healthy = DailyHttp {
        requests: requests.clone(),
        fail_on: None,
        ahead_days: 0,
        tamper_on: None,
        empty: false,
        only_on: None,
    };
    let (manifest, _) = run_events(&loaded, &mut control, "run-2", &mut healthy).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(event_ids(&control), [1, 2, 3, 4]);
    let days = requests.lock().unwrap().clone();
    assert_eq!(days, ["2024-01-02", "2024-01-03", "2024-01-04"]);
    assert_eq!(
        committed_cursor(&mut control).as_deref(),
        Some("2024-01-04")
    );
}

#[test]
fn plain_append_checkpoint_resume_does_not_repeat_inclusive_boundary_record() {
    let workspace = Workspace::new("checkpoint-plain-append");
    let database = workspace.dir.join("out.duckdb");
    runnel_duckdb::register().unwrap();
    let source = workspace.dir.join("events-source.yaml");
    let pipeline = workspace.dir.join("events-pipeline.yaml");
    let destination = workspace.dir.join("events-destination.yaml");
    std::fs::write(&source, INCREMENTAL_SOURCE).unwrap();
    std::fs::write(
        &pipeline,
        "id: events-pipeline\ncommit_granularity: window\nstreams:\n  - name: events\n    sync_mode: incremental\nconfig: {}\n",
    )
    .unwrap();
    std::fs::write(
        &destination,
        format!(
            "type: duckdb\npath: {:?}\ntable_prefix: runnel\nwrite_mode: append\nschema:\n  type: object\n  properties:\n    id: {{type: integer}}\n    updated_at: {{type: string, format: date}}\n  required: [id, updated_at]\n",
            database.to_string_lossy()
        ),
    )
    .unwrap();
    let loaded = fixture_pipeline::load(&source, &pipeline, &destination)
        .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"));
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));

    let mut failing = DailyHttp {
        requests: requests.clone(),
        fail_on: Some("2024-01-03".to_owned()),
        ahead_days: 0,
        tamper_on: None,
        empty: false,
        only_on: None,
    };
    let failed = run_events(&loaded, &mut control, "run-1", &mut failing);
    assert!(
        failed.is_err()
            || failed.is_ok_and(|(manifest, _)| manifest.status != TerminalStatus::Succeeded)
    );
    assert_eq!(event_ids(&control), [1, 2]);
    assert_eq!(
        committed_cursor(&mut control).as_deref(),
        Some("2024-01-02")
    );

    requests.lock().unwrap().clear();
    let mut healthy = DailyHttp {
        requests: requests.clone(),
        fail_on: None,
        ahead_days: 0,
        tamper_on: None,
        empty: false,
        only_on: None,
    };
    let (manifest, _) = run_events(&loaded, &mut control, "run-2", &mut healthy).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(event_ids(&control), [1, 2, 3, 4]);
    let days = requests.lock().unwrap().clone();
    assert_eq!(days, ["2024-01-02", "2024-01-03", "2024-01-04"]);
    assert_eq!(
        committed_cursor(&mut control).as_deref(),
        Some("2024-01-04")
    );
}

fn daily(requests: &Arc<std::sync::Mutex<Vec<String>>>, empty: bool) -> DailyHttp {
    DailyHttp {
        requests: requests.clone(),
        fail_on: None,
        ahead_days: 0,
        tamper_on: None,
        empty,
        only_on: None,
    }
}

#[test]
fn a_backfill_longer_than_the_partition_limit_finishes_over_checkpointed_runs() {
    // Four daily windows, two per run: each run reads what it can hold, checkpoints it,
    // succeeds, and the next one starts at its last checkpoint.
    let workspace = Workspace::new("checkpoint-backfill");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_incremental(
        &workspace,
        &database,
        "commit_granularity: window\n",
        "incremental",
    )
    .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"));
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let two_windows = Limits {
        partitions: 2,
        ..limits()
    };
    let mut cursors = Vec::new();
    for run in 1..=3 {
        let outcome = run_events_within(
            &loaded,
            &mut control,
            &format!("run-{run}"),
            &mut daily(&requests, false),
            &two_windows,
        );
        // A run that leaves windows for the next one succeeds with what it read, and its
        // manifest says the backfill continues.
        let succeeded = outcome.is_ok_and(|(manifest, _)| {
            manifest.status == TerminalStatus::Succeeded && manifest.windows_remaining == (run < 3)
        });
        assert!(succeeded, "run {run}");
        cursors.push(committed_cursor(&mut control));
    }
    assert_eq!(
        cursors,
        [
            Some("2024-01-02".to_owned()),
            Some("2024-01-03".to_owned()),
            Some("2024-01-04".to_owned())
        ]
    );
    assert_eq!(
        event_ids(&control),
        [1, 2, 3, 4],
        "nothing lost or repeated"
    );
    assert_eq!(
        requests.lock().unwrap().clone(),
        [
            "2024-01-01",
            "2024-01-02",
            "2024-01-02",
            "2024-01-03",
            "2024-01-03",
            "2024-01-04"
        ]
    );
}

#[test]
fn quiet_windows_after_a_record_still_move_the_backfill_forward() {
    // One record on the first day, then nothing: each run still ends further on, because a
    // window bounded by its end checkpoints that end.
    let workspace = Workspace::new("checkpoint-sparse");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_incremental(
        &workspace,
        &database,
        "commit_granularity: window\n",
        "incremental",
    )
    .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"));
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut cursors = Vec::new();
    for run in 1..=3 {
        let mut sparse = daily(&requests, false);
        sparse.only_on = Some("2024-01-01".to_owned());
        let outcome = run_events_within(
            &loaded,
            &mut control,
            &format!("run-{run}"),
            &mut sparse,
            &Limits {
                partitions: 2,
                ..limits()
            },
        );
        // A run that leaves windows for the next one succeeds with what it read.
        let succeeded =
            outcome.is_ok_and(|(manifest, _)| manifest.status == TerminalStatus::Succeeded);
        assert!(succeeded, "run {run}");
        cursors.push(committed_cursor(&mut control));
    }
    assert_eq!(
        cursors,
        [
            Some("2024-01-02".to_owned()),
            Some("2024-01-03".to_owned()),
            Some("2024-01-04".to_owned())
        ]
    );
    assert_eq!(event_ids(&control), [1]);
}

#[test]
fn a_successful_run_of_quiet_windows_commits_the_last_windows_end() {
    let workspace = Workspace::new("checkpoint-quiet-success");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_incremental(
        &workspace,
        &database,
        "commit_granularity: window\n",
        "incremental",
    )
    .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"));
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (manifest, _) =
        run_events(&loaded, &mut control, "run-1", &mut daily(&requests, true)).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(
        committed_cursor(&mut control).as_deref(),
        Some("2024-01-04")
    );
}

#[test]
fn a_partition_limit_that_only_rereads_the_last_window_stops_before_any_request() {
    // With one window per run, a run would only re-read the window it last checkpointed.
    let workspace = Workspace::new("checkpoint-stalled");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_incremental(
        &workspace,
        &database,
        "commit_granularity: window\n",
        "incremental",
    )
    .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"));
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let one_window = Limits {
        partitions: 1,
        ..limits()
    };
    let first = run_events_within(
        &loaded,
        &mut control,
        "run-1",
        &mut daily(&requests, false),
        &one_window,
    );
    // The first run moves the cursor and succeeds; the second could only re-read that window.
    assert!(first.is_ok_and(|(manifest, _)| manifest.status == TerminalStatus::Succeeded));
    assert_eq!(
        committed_cursor(&mut control).as_deref(),
        Some("2024-01-01")
    );
    requests.lock().unwrap().clear();
    let second = run_events_within(
        &loaded,
        &mut control,
        "run-2",
        &mut daily(&requests, false),
        &one_window,
    );
    assert!(!second.is_ok_and(|(manifest, _)| manifest.status == TerminalStatus::Succeeded));
    assert!(requests.lock().unwrap().is_empty(), "no request is wasted");
    assert_eq!(
        committed_cursor(&mut control).as_deref(),
        Some("2024-01-01")
    );
}

#[test]
fn a_stream_without_checkpoints_still_fails_before_reading_windows_it_cannot_hold() {
    let workspace = Workspace::new("run-backfill");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_incremental(&workspace, &database, "", "incremental")
        .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"));
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let outcome = run_events_within(
        &loaded,
        &mut control,
        "run-1",
        &mut daily(&requests, false),
        &Limits {
            partitions: 2,
            ..limits()
        },
    );
    assert!(!outcome.is_ok_and(|(manifest, _)| manifest.status == TerminalStatus::Succeeded));
    assert!(requests.lock().unwrap().is_empty());
}

#[test]
fn an_empty_window_checkpoints_its_end_when_its_request_carried_the_end() {
    // A quiet stretch still moves the cursor: each window asked for its own end and got
    // nothing, so nothing up to that end is left to read.
    let workspace = Workspace::new("checkpoint-empty");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_incremental(
        &workspace,
        &database,
        "commit_granularity: window\n",
        "incremental",
    )
    .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"));
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut quiet = daily(&requests, true);
    quiet.fail_on = Some("2024-01-03".to_owned());
    let failed = run_events(&loaded, &mut control, "run-1", &mut quiet);
    assert!(!failed.is_ok_and(|(manifest, _)| manifest.status == TerminalStatus::Succeeded));
    assert_eq!(
        committed_cursor(&mut control).as_deref(),
        Some("2024-01-02")
    );
    assert!(event_ids(&control).is_empty());
}

#[test]
fn run_granularity_commits_nothing_when_a_later_interval_fails() {
    let workspace = Workspace::new("run-granularity");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_incremental(&workspace, &database, "", "incremental")
        .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"));
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let mut failing = DailyHttp {
        requests: Arc::new(std::sync::Mutex::new(Vec::new())),
        fail_on: Some("2024-01-03".to_owned()),
        ahead_days: 0,
        tamper_on: None,
        empty: false,
        only_on: None,
    };
    let failed = run_events(&loaded, &mut control, "run-1", &mut failing);
    assert!(
        failed.is_err()
            || failed.is_ok_and(|(manifest, _)| manifest.status != TerminalStatus::Succeeded)
    );
    assert!(
        control
            .connection()
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM runnel_events", [], |row| row
                .get::<_, i64>(0))
            .is_err()
    );
    assert_eq!(committed_cursor(&mut control), None);
}

#[test]
fn checkpoint_granularity_is_rejected_for_unsupported_setups() {
    let workspace = Workspace::new("checkpoint-invalid");
    let database = workspace.dir.join("out.duckdb");
    assert!(
        load_incremental(
            &workspace,
            &database,
            "commit_granularity: nonsense\n",
            "incremental"
        )
        .is_err()
    );
}

#[test]
fn checkpoint_granularity_requires_an_incremental_stream() {
    let workspace = Workspace::new("checkpoint-full-refresh");
    let database = workspace.dir.join("out.duckdb");
    assert!(
        load_incremental(
            &workspace,
            &database,
            "commit_granularity: window\n",
            "full_refresh"
        )
        .is_err()
    );
}

#[test]
fn a_failed_checkpoint_transaction_leaves_no_rows_and_no_cursor() {
    let workspace = Workspace::new("checkpoint-atomic");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_incremental(
        &workspace,
        &database,
        "commit_granularity: window\n",
        "incremental",
    )
    .unwrap();
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    // The cursor table has the wrong shape, so the cursor write fails after the
    // rows were applied inside the same checkpoint transaction.
    control
        .connection()
        .lock()
        .unwrap()
        .execute_batch("CREATE TABLE runnel__runnel_state (unrelated INTEGER);")
        .unwrap();
    let mut http = DailyHttp {
        requests: Arc::new(std::sync::Mutex::new(Vec::new())),
        fail_on: None,
        ahead_days: 0,
        tamper_on: None,
        empty: false,
        only_on: None,
    };
    let outcome = run_events(&loaded, &mut control, "run-1", &mut http);
    assert!(outcome.is_err() || outcome.is_ok_and(|(m, _)| m.status != TerminalStatus::Succeeded));
    assert!(
        control
            .connection()
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM runnel_events", [], |row| row
                .get::<_, i64>(0))
            .is_err(),
        "the output table and its rows must have rolled back"
    );
    assert_eq!(committed_cursor(&mut control), None);
}

#[test]
fn a_checkpoint_is_skipped_when_the_source_returned_records_beyond_the_interval() {
    let workspace = Workspace::new("checkpoint-unsafe");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_incremental(
        &workspace,
        &database,
        "commit_granularity: window\n",
        "incremental",
    )
    .unwrap();
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    // Every window answers with records dated two days later, so the running
    // maximum is past the interval end and committing it could skip days.
    let mut http = DailyHttp {
        requests: Arc::new(std::sync::Mutex::new(Vec::new())),
        fail_on: Some("2024-01-03".to_owned()),
        ahead_days: 2,
        tamper_on: None,
        empty: false,
        only_on: None,
    };
    let outcome = run_events(&loaded, &mut control, "run-1", &mut http);
    assert!(outcome.is_err() || outcome.is_ok_and(|(m, _)| m.status != TerminalStatus::Succeeded));
    assert!(
        control
            .connection()
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM runnel_events", [], |row| row
                .get::<_, i64>(0))
            .is_err(),
        "no checkpoint may have been committed"
    );
    assert_eq!(committed_cursor(&mut control), None);
}

#[test]
fn a_run_that_leaves_windows_never_moves_the_cursor_past_the_last_window_it_read() {
    // Records dated two days after their window (a source that ignores the end bound): the
    // run reads two of four windows, and its cursor stops at the second window's end, not at
    // the later record, so the next run still reads the days left.
    let workspace = Workspace::new("checkpoint-ahead-windows-left");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_incremental(
        &workspace,
        &database,
        "commit_granularity: window\n",
        "incremental",
    )
    .unwrap();
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let mut ahead = daily(&Arc::new(std::sync::Mutex::new(Vec::new())), false);
    ahead.ahead_days = 2;
    let (manifest, _) = run_events_within(
        &loaded,
        &mut control,
        "run-1",
        &mut ahead,
        &Limits {
            partitions: 2,
            ..limits()
        },
    )
    .unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(event_ids(&control), [1, 2]);
    assert_eq!(
        committed_cursor(&mut control).as_deref(),
        Some("2024-01-02")
    );
}

#[test]
fn a_backfill_without_an_end_bound_still_moves_on_over_runs_that_leave_windows() {
    // Requests carry only their start, and only the first day has a record: each run that
    // leaves windows still ends at its last window, so the next reads new windows instead of
    // the same ones.
    let workspace = Workspace::new("checkpoint-no-end-bound");
    let database = workspace.dir.join("out.duckdb");
    load_incremental(
        &workspace,
        &database,
        "commit_granularity: window\n",
        "incremental",
    )
    .unwrap();
    let source = workspace.dir.join("events-source.yaml");
    let without_end = INCREMENTAL_SOURCE.replace("      end_param: end\n", "");
    assert_ne!(without_end, INCREMENTAL_SOURCE);
    std::fs::write(&source, without_end).unwrap();
    let loaded = fixture_pipeline::load(
        &source,
        &workspace.dir.join("events-pipeline.yaml"),
        &workspace.dir.join("events-destination.yaml"),
    )
    .unwrap();
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut cursors = Vec::new();
    for run in 1..=3 {
        let mut sparse = daily(&requests, false);
        sparse.only_on = Some("2024-01-01".to_owned());
        let (manifest, _) = run_events_within(
            &loaded,
            &mut control,
            &format!("run-{run}"),
            &mut sparse,
            &Limits {
                partitions: 2,
                ..limits()
            },
        )
        .unwrap();
        assert_eq!(manifest.status, TerminalStatus::Succeeded, "run {run}");
        cursors.push(committed_cursor(&mut control));
    }
    // The third run reads the last windows: complete, it keeps the greatest record cursor
    // rule (no record, so the cursor stays), as any run without an end bound.
    assert_eq!(
        cursors,
        [
            Some("2024-01-02".to_owned()),
            Some("2024-01-03".to_owned()),
            Some("2024-01-03".to_owned())
        ]
    );
    assert_eq!(
        requests.lock().unwrap().clone(),
        [
            "2024-01-01",
            "2024-01-02",
            "2024-01-02",
            "2024-01-03",
            "2024-01-03",
            "2024-01-04"
        ]
    );
    assert_eq!(event_ids(&control), [1]);
}

#[test]
fn windows_read_in_parallel_still_stop_the_cursor_at_the_last_window_read() {
    // As `a_run_that_leaves_windows_never_moves_the_cursor_past_the_last_window_it_read`, with
    // three windows read by two workers.
    let workspace = Workspace::new("checkpoint-ahead-parallel");
    let database = workspace.dir.join("out.duckdb");
    load_incremental(
        &workspace,
        &database,
        "commit_granularity: window\n",
        "incremental",
    )
    .unwrap();
    let source = workspace.dir.join("events-source.yaml");
    let parallel = format!("{INCREMENTAL_SOURCE}concurrency:\n  default: 2\n");
    std::fs::write(&source, parallel).unwrap();
    let loaded = fixture_pipeline::load(
        &source,
        &workspace.dir.join("events-pipeline.yaml"),
        &workspace.dir.join("events-destination.yaml"),
    )
    .unwrap();
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let mut ahead = daily(&Arc::new(std::sync::Mutex::new(Vec::new())), false);
    ahead.ahead_days = 2;
    let (manifest, _) = run_events_within(
        &loaded,
        &mut control,
        "run-1",
        &mut ahead,
        &Limits {
            partitions: 3,
            ..limits()
        },
    )
    .unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert!(manifest.windows_remaining);
    assert_eq!(event_ids(&control), [1, 2, 3]);
    assert_eq!(
        committed_cursor(&mut control).as_deref(),
        Some("2024-01-03")
    );
}

#[test]
fn a_checkpointed_run_that_succeeds_publishes_every_row_once() {
    let workspace = Workspace::new("checkpoint-success");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_incremental(
        &workspace,
        &database,
        "commit_granularity: window\n",
        "incremental",
    )
    .unwrap();
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let mut http = DailyHttp {
        requests: Arc::new(std::sync::Mutex::new(Vec::new())),
        fail_on: None,
        ahead_days: 0,
        tamper_on: None,
        empty: false,
        only_on: None,
    };
    let (manifest, reused) = run_events(&loaded, &mut control, "run-1", &mut http).unwrap();
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(event_ids(&control), [1, 2, 3, 4]);
    assert_eq!(manifest.counts.records, 4);
    assert_eq!(
        committed_cursor(&mut control).as_deref(),
        Some("2024-01-04")
    );
}

#[test]
fn a_checkpoint_from_a_holder_whose_lease_was_taken_over_is_refused() {
    let workspace = Workspace::new("checkpoint-fence");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_incremental(
        &workspace,
        &database,
        "commit_granularity: window\n",
        "incremental",
    )
    .unwrap();
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    // After the first interval is committed, the pointer generation moves while
    // the second interval is read, so this holder's checkpoint carries a stale
    // generation.
    let mut http = DailyHttp {
        requests: Arc::new(std::sync::Mutex::new(Vec::new())),
        fail_on: None,
        ahead_days: 0,
        empty: false,
        only_on: None,
        tamper_on: Some(("2024-01-02".to_owned(), control.connection())),
    };
    let outcome = run_events(&loaded, &mut control, "run-1", &mut http);
    assert!(outcome.is_err() || outcome.is_ok_and(|(m, _)| m.status != TerminalStatus::Succeeded));
    assert_eq!(
        event_ids(&control),
        [1],
        "the stale checkpoint must not commit"
    );
    assert_eq!(
        committed_cursor(&mut control).as_deref(),
        Some("2024-01-01")
    );
}

struct EmptyHttp;

impl HttpPort for EmptyHttp {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: br#"{"results":[]}"#.to_vec(),
        })
    }
}

fn run_empty(
    loaded: &runnel_core::ValidatedConfiguration,
    control: &mut runnel_duckdb::DuckDbControlStore,
    run_id: &str,
) -> Result<(runnel_core::commit::RunManifest, bool), runnel_core::commit::RunFailure> {
    runnel_duckdb::run_duckdb_with_ports(
        loaded,
        run_id,
        "attempt-1",
        "owner",
        &limits(),
        control,
        &mut EmptyHttp,
        &mut NoSecrets,
        &mut runnel_core::execution::SystemClock::default(),
        &NotCancelled,
        runnel_duckdb::duckdb_run_lease_policy(60).unwrap(),
    )
}

#[test]
fn an_empty_overwrite_is_rejected_by_default_and_keeps_the_previous_table() {
    let workspace = Workspace::new("empty-overwrite");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load(&workspace, &database);
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let (first, _) = run(&loaded, &mut control, &requests, "attempt-1").unwrap();
    assert_eq!(first.status, TerminalStatus::Succeeded);
    assert_eq!(count(&control, "runnel_items"), 3);

    let second = run_empty(&loaded, &mut control, "run-2");
    assert!(!matches!(
        second,
        Ok((ref manifest, _)) if manifest.status == TerminalStatus::Succeeded
    ));
    assert_eq!(count(&control, "runnel_items"), 3);
}

#[test]
fn an_empty_overwrite_replaces_the_table_when_explicitly_allowed() {
    let workspace = Workspace::new("empty-overwrite-allowed");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_with(&workspace, &database, "reject_empty_overwrite: false\n");
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    run(&loaded, &mut control, &requests, "attempt-1").unwrap();
    let (second, _) = run_empty(&loaded, &mut control, "run-2").unwrap();
    assert_eq!(second.status, TerminalStatus::Succeeded);
    assert_eq!(count(&control, "runnel_items"), 0);
}

#[test]
fn a_run_puts_the_destinations_resource_limits_in_force_on_the_writer_pipeline() {
    let workspace = Workspace::new("resources");
    let database = workspace.dir.join("runs.duckdb");
    let spill = workspace.dir.join("spill");
    let loaded = load_with(
        &workspace,
        &database,
        &format!(
            "memory_limit_bytes: 268435456\nthreads: 1\nmax_temp_directory_bytes: 536870912\ntemp_directory: {:?}\n",
            spill.to_string_lossy()
        ),
    );
    // Opened plainly, as a caller that does not know the destination's settings does.
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    run(&loaded, &mut control, &requests, "attempt-1").unwrap();

    let effective = control.effective_resources().unwrap();
    assert_eq!(effective.threads, 1);
    assert_eq!(effective.memory_limit, "256.0 MiB");
    assert_eq!(effective.max_temp_directory_size, "512.0 MiB");
    assert_eq!(effective.temp_directory, spill.to_string_lossy());
    assert_eq!(count(&control, "runnel_items"), 3);
}

#[test]
fn required_datetime_cursor_failures_after_a_valid_page_preserve_committed_rows_and_state() {
    use serde_json::{Value, json};
    struct Pages(std::collections::VecDeque<Value>);
    impl HttpPort for Pages {
        fn send(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: serde_json::to_vec(&self.0.pop_front().unwrap()).unwrap(),
            })
        }
    }
    let workspace = Workspace::new("required-cursor");
    let database = workspace.dir.join("out.duckdb");
    runnel_duckdb::register().unwrap();
    let source_path = workspace.dir.join("source.json");
    let pipeline_path = workspace.dir.join("pipeline.json");
    let destination_path = workspace.dir.join("destination.json");
    let source = json!({"api_version":"runnel/v1","kind":"manifest","id":"fixture-source","version":"0.1.0",
        "base_url":"https://example.invalid/",
        "config_schema":{"type":"object","additionalProperties":false,"properties":{}},
        "check":{"stream_names":["events"]},
        "streams":[{"name":"events","path":"events","primary_key":["id"],"records_path":["records"],
            "pagination":{"type":"cursor","expression":"{{ response.get('next_cursor') }}","stop_condition":"{{ not response.get('next_cursor') }}","param":"start_cursor"},
            "incremental":{"cursor_field":"updated_at","format":"%Y-%m-%dT%H:%M:%S.%fZ",
                "read_formats":["%Y-%m-%dT%H:%M:%S%z","%Y-%m-%dT%H:%M:%S.%f%z"],
                "start":{"datetime":"2024-01-01T00:00:00Z","format":"%Y-%m-%dT%H:%M:%S%z"}},
            "schema":{"type":"object","properties":{"id":{"type":"integer"},"updated_at":{"type":"string","format":"date-time"}},"additionalProperties":true}}]});
    let pipeline = json!({"id":"required-cursor","streams":[{"name":"events","sync_mode":"incremental"}],"config":{}});
    let destination = json!({"type":"duckdb","path":database,"table_prefix":"runnel","write_mode":"append_deduped",
        "schema":{"type":"object","required":["id","updated_at"],"properties":{"id":{"type":"integer"},"updated_at":{"type":"string","format":"date-time"}}}});
    for (path, value) in [
        (&source_path, source),
        (&pipeline_path, pipeline),
        (&destination_path, destination),
    ] {
        std::fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let loaded = fixture_pipeline::load(&source_path, &pipeline_path, &destination_path).unwrap();
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let execute =
        |control: &mut runnel_duckdb::DuckDbControlStore, run_id: &str, pages: Vec<Value>| {
            runnel_duckdb::run_duckdb_with_ports(
                &loaded,
                run_id,
                &format!("attempt-{run_id}"),
                "owner",
                &limits(),
                control,
                &mut Pages(pages.into()),
                &mut NoSecrets,
                &mut runnel_core::execution::SystemClock::default(),
                &NotCancelled,
                runnel_duckdb::duckdb_run_lease_policy(60).unwrap(),
            )
        };
    execute(&mut control,"baseline",vec![json!({"records":[{"id":1,"updated_at":"2026-10-29T10:00:00.123456Z","nested":{"kept":[1,true,null]}}]})]).unwrap();
    let snapshot = |control: &runnel_duckdb::DuckDbControlStore| {
        let conn = control.connection();
        let conn = conn.lock().unwrap();
        let data: String = conn
            .query_row(
                "SELECT CAST(_runnel_record_json AS VARCHAR) FROM runnel_events",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let state: String = conn
            .query_row(
                "SELECT CAST(cursor_state AS VARCHAR) FROM runnel__runnel_state",
                [],
                |row| row.get(0),
            )
            .unwrap();
        (data, state)
    };
    let baseline = snapshot(&control);
    for (index, bad) in [
        json!({"id":3}),
        json!({"id":3,"updated_at":null}),
        json!({"id":3,"updated_at":"bad"}),
        json!({"id":3,"updated_at":"2026-10-29"}),
        json!({"id":3,"updated_at":"2026-10-29T11:00:00"}),
        json!({"id":3,"updated_at":123}),
        json!({"id":3,"updated_at":{}}),
    ]
    .into_iter()
    .enumerate()
    {
        let failed = execute(
            &mut control,
            &format!("failure-{index}"),
            vec![
                json!({"records":[{"id":2,"updated_at":"2026-10-29T11:00:00Z"}],"next_cursor":"second"}),
                json!({"records":[bad]}),
            ],
        );
        let (manifest, _) = failed.expect("a cursor violation records a terminal failed run");
        assert_eq!(manifest.status, TerminalStatus::Failed);
        assert_eq!(
            manifest.safe_error_code.as_deref(),
            Some("execution_failed")
        );
        assert_eq!(count(&control, "runnel_events"), 1);
        assert_eq!(
            snapshot(&control),
            baseline,
            "failed run must preserve both data and durable state"
        );
    }
    let (manifest,_) = execute(&mut control,"valid-next",vec![json!({"records":[{"id":1,"updated_at":"2026-10-29T12:00:00.654321+01:00","nested":{"updated":true}}]})]).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(count(&control, "runnel_events"), 1);
    assert_ne!(snapshot(&control), baseline);
}

// ---- Additive evolution of an external table ----

const ITEMS_V1: &str = "  type: object\n  properties:\n    id: {type: integer}\n    name: {type: string}\n  required: [id, name]\n";
const ITEMS_V2: &str = "  type: object\n  properties:\n    id: {type: integer}\n    name: {type: string}\n    note: {type: string}\n  required: [id, name]\n";
const ITEMS_RETYPED: &str = "  type: object\n  properties:\n    id: {type: integer}\n    name: {type: string}\n    note: {type: integer}\n  required: [id, name]\n";
const ITEMS_REQUIRED: &str = "  type: object\n  properties:\n    id: {type: integer}\n    name: {type: string}\n    note: {type: string}\n  required: [id, name, note]\n";

const EVENTS_V1: &str = "  type: object\n  properties:\n    id: {type: integer}\n    updated_at: {type: string, format: date}\n  required: [id, updated_at]\n";
const EVENTS_V2: &str = "  type: object\n  properties:\n    id: {type: integer}\n    updated_at: {type: string, format: date}\n    note: {type: string}\n  required: [id, updated_at]\n";

fn items_v2_document() -> serde_json::Value {
    serde_json::json!({"type":"object","properties":{"id":{"type":"integer"},"name":{"type":"string"},"note":{"type":"string"}},"required":["id","name"]})
}

fn events_v2_document() -> serde_json::Value {
    serde_json::json!({"type":"object","properties":{"id":{"type":"integer"},"updated_at":{"type":"string","format":"date"},"note":{"type":"string"}},"required":["id","updated_at"]})
}

/// Answers every request with one fixed body, so the test chooses the records of a run.
struct BodyHttp {
    requests: Arc<AtomicUsize>,
    body: &'static str,
}

impl HttpPort for BodyHttp {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: self.body.as_bytes().to_vec(),
        })
    }
}

/// The `items` stream written to `items-pipeline`, with the destination's schema block.
fn load_items(
    workspace: &Workspace,
    database: &std::path::Path,
    write_mode: &str,
    schema: &str,
) -> runnel_core::ValidatedConfiguration {
    runnel_duckdb::register().unwrap();
    let source = workspace.dir.join("items-source.yaml");
    let pipeline = workspace.dir.join("items-pipeline.yaml");
    let destination = workspace.dir.join("items-destination.yaml");
    std::fs::write(&source, SOURCE).unwrap();
    std::fs::write(
        &pipeline,
        "id: items-pipeline\nstreams:\n  - name: items\n    sync_mode: full_refresh\nconfig: {}\n",
    )
    .unwrap();
    std::fs::write(
        &destination,
        format!(
            "type: duckdb\npath: {:?}\ntable_prefix: runnel\nwrite_mode: {write_mode}\nschema:\n{schema}",
            database.to_string_lossy()
        ),
    )
    .unwrap();
    fixture_pipeline::load(&source, &pipeline, &destination)
        .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"))
}

/// The `events` stream written to `events-pipeline` by checkpoint commits.
fn load_events(
    workspace: &Workspace,
    database: &std::path::Path,
    schema: &str,
) -> runnel_core::ValidatedConfiguration {
    runnel_duckdb::register().unwrap();
    let source = workspace.dir.join("events-source.yaml");
    let pipeline = workspace.dir.join("events-pipeline.yaml");
    let destination = workspace.dir.join("events-destination.yaml");
    std::fs::write(&source, INCREMENTAL_SOURCE).unwrap();
    std::fs::write(
        &pipeline,
        "id: events-pipeline\ncommit_granularity: window\nstreams:\n  - name: events\n    sync_mode: incremental\nconfig: {}\n",
    )
    .unwrap();
    std::fs::write(
        &destination,
        format!(
            "type: duckdb\npath: {:?}\ntable_prefix: runnel\nwrite_mode: append_deduped\nschema:\n{schema}",
            database.to_string_lossy()
        ),
    )
    .unwrap();
    fixture_pipeline::load(&source, &pipeline, &destination)
        .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"))
}

fn run_items(
    loaded: &runnel_core::ValidatedConfiguration,
    control: &mut runnel_duckdb::DuckDbControlStore,
    run_id: &str,
    http: &mut impl HttpPort,
) -> Result<(runnel_core::commit::RunManifest, bool), runnel_core::commit::RunFailure> {
    runnel_duckdb::run_duckdb_with_ports(
        loaded,
        run_id,
        &format!("attempt-{run_id}"),
        "owner",
        &limits(),
        control,
        http,
        &mut NoSecrets,
        &mut runnel_core::execution::SystemClock::default(),
        &NotCancelled,
        runnel_duckdb::duckdb_run_lease_policy(60).unwrap(),
    )
}

/// The identity the pointer's external view of `stream` was written under.
fn view_identity(
    control: &mut runnel_duckdb::DuckDbControlStore,
    pipeline: &str,
    stream: &str,
) -> runnel_core::mapping::OutputIdentity {
    use runnel_core::commit::CommitControlPort;
    let object = control
        .read(
            &format!("pipelines/{pipeline}/commit-pointer.json"),
            Duration::from_secs(1),
        )
        .unwrap()
        .unwrap();
    let pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&object.bytes).unwrap();
    // The view is keyed by the stream's JSON key, `[namespace, "name"]`.
    let key = format!("\"{stream}\"");
    pointer
        .external_streams
        .iter()
        .find(|(name, _)| name.contains(&key))
        .expect("the stream's external view")
        .1
        .identity
        .clone()
}

/// Whether a run stopped without publishing: an error, or a terminal outcome that is not success.
fn stopped(
    result: Result<(runnel_core::commit::RunManifest, bool), runnel_core::commit::RunFailure>,
) -> bool {
    match result {
        Err(_) => true,
        Ok((manifest, _)) => manifest.status != TerminalStatus::Succeeded,
    }
}

fn count_where(control: &runnel_duckdb::DuckDbControlStore, table: &str, predicate: &str) -> i64 {
    control
        .connection()
        .lock()
        .unwrap()
        .query_row(
            &format!("SELECT COUNT(*) FROM {table} WHERE {predicate}"),
            [],
            |row| row.get(0),
        )
        .unwrap()
}

#[test]
fn duckdb_append_accepts_added_optional_columns() {
    let workspace = Workspace::new("append-evolves");
    let database = workspace.dir.join("out.duckdb");
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(AtomicUsize::new(0));

    let first = load_items(&workspace, &database, "append", ITEMS_V1);
    let (manifest, _) = run_items(
        &first,
        &mut control,
        "run-1",
        &mut FakeHttp {
            requests: requests.clone(),
        },
    )
    .unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(count(&control, "runnel_items"), 3);
    let first_view = view_identity(&mut control, "items-pipeline", "items");

    // Run 2 adds one optional column: no DDL, its rows append to the same table.
    let second = load_items(&workspace, &database, "append", ITEMS_V2);
    let mut http = BodyHttp {
        requests: requests.clone(),
        body: r#"{"results":[{"id":4,"name":"four","note":"added"}]}"#,
    };
    let (manifest, _) = run_items(&second, &mut control, "run-2", &mut http).unwrap();
    assert_eq!(
        manifest.status,
        TerminalStatus::Succeeded,
        "{:?}",
        manifest.safe_error_code
    );
    assert_eq!(count(&control, "runnel_items"), 4);
    assert_eq!(
        count_where(
            &control,
            "runnel_items",
            "json_extract(_runnel_record_json, '$.note') IS NULL"
        ),
        3,
        "run 1's rows have no note"
    );
    assert_eq!(
        count_where(
            &control,
            "runnel_items",
            "json_extract(_runnel_record_json, '$.note') IS NOT NULL"
        ),
        1,
        "run 2's row carries the new column"
    );

    // The pointer's view moved to run 2's identity, shown additive by the core rule.
    let view = view_identity(&mut control, "items-pipeline", "items");
    assert_ne!(view, first_view);
    assert_eq!(
        view.schema,
        runnel_core::mapping::schema_document_identity(&items_v2_document()).unwrap()
    );
    assert!(
        runnel_core::commit::external_evolution_proof(
            &mut control,
            "items-pipeline",
            &first_view,
            &view,
            Duration::from_secs(1),
        )
        .unwrap()
        .is_some()
    );

    // The status path reports both runs.
    for run_id in ["run-1", "run-2"] {
        match runnel_core::commit::inspect_run_status(
            &mut control,
            "items-pipeline",
            run_id,
            Duration::from_secs(1),
        ) {
            Ok(Some(runnel_core::commit::RunInspection::Terminal(status))) => {
                assert_eq!(status.status, TerminalStatus::Succeeded, "{run_id}");
            }
            other => panic!("{run_id}: unexpected status {other:?}"),
        }
    }
}

#[test]
fn duckdb_append_refuses_type_change_and_required_columns() {
    let workspace = Workspace::new("append-refuses");
    let database = workspace.dir.join("out.duckdb");
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let fake = || FakeHttp {
        requests: requests.clone(),
    };

    let first = load_items(&workspace, &database, "append", ITEMS_V1);
    let (manifest, _) = run_items(&first, &mut control, "run-1", &mut fake()).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    let second = load_items(&workspace, &database, "append", ITEMS_V2);
    let (manifest, _) = run_items(&second, &mut control, "run-2", &mut fake()).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(count(&control, "runnel_items"), 6);
    let view = view_identity(&mut control, "items-pipeline", "items");

    // A retyped and a new required column are breaking changes of the schema: the run is refused
    // with that registered diagnostic before any write, and the table keeps its rows.
    let refused = [
        ("run-3", ITEMS_RETYPED, "a retyped column"),
        ("run-4", ITEMS_REQUIRED, "a new required column"),
    ];
    for (run_id, schema, what) in refused {
        let loaded = load_items(&workspace, &database, "append", schema);
        let (manifest, _) = run_items(&loaded, &mut control, run_id, &mut fake()).unwrap();
        assert_eq!(manifest.status, TerminalStatus::Failed, "{what}");
        assert_eq!(
            manifest.safe_error_code.as_deref(),
            Some("RNL-SCHEMA-DRIFT-BREAKING"),
            "{what}"
        );
        assert_eq!(count(&control, "runnel_items"), 6, "{what}");
        assert_eq!(
            view_identity(&mut control, "items-pipeline", "items"),
            view,
            "{what}"
        );
    }

    // A removed column is not refused under the default `removal: keep` of the schema drift
    // policy: the table keeps the column and the new rows carry null in it.
    let loaded = load_items(&workspace, &database, "append", ITEMS_V1);
    let (manifest, _) = run_items(&loaded, &mut control, "run-5", &mut fake()).unwrap();
    assert_eq!(
        manifest.status,
        TerminalStatus::Succeeded,
        "a removed column"
    );
    assert_eq!(count(&control, "runnel_items"), 9, "a removed column");
}

const ITEMS_NUMBER: &str = "  type: object\n  properties:\n    id: {type: integer}\n    name: {type: string}\n    note: {type: number}\n  required: [id, name]\n";
const ITEMS_INTEGER: &str = ITEMS_RETYPED;

/// What the runs of this thread noted since the last call: `(code, field, outcome)`.
fn noted_drift() -> Vec<(String, String, String)> {
    let mut all = runnel_core::schema_drift::take_applied();
    all.extend(runnel_core::schema_drift::take_refused());
    all.into_iter()
        .map(|d| (d.code.to_owned(), d.field, d.outcome.to_owned()))
        .collect()
}

fn drift(code: &str, field: &str, outcome: &str) -> (String, String, String) {
    (code.to_owned(), field.to_owned(), outcome.to_owned())
}

fn has_note_column(control: &runnel_duckdb::DuckDbControlStore) -> bool {
    let found: i64 = control
        .connection()
        .lock()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM information_schema.columns WHERE table_name = 'runnel_items' AND column_name = 'note'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    found == 1
}

fn run_failed(
    workspace: &Workspace,
    database: &std::path::Path,
    control: &mut runnel_duckdb::DuckDbControlStore,
    run_id: &str,
    schema: &str,
) -> bool {
    let loaded = load_items(workspace, database, "append", schema);
    let requests = Arc::new(AtomicUsize::new(0));
    let (manifest, _) = run_items(&loaded, control, run_id, &mut FakeHttp { requests }).unwrap();
    manifest.status == TerminalStatus::Failed
}

#[test]
fn duckdb_an_additive_change_is_applied_by_default_and_refused_when_the_policy_says() {
    let workspace = Workspace::new("drift-additive");
    let database = workspace.dir.join("out.duckdb");
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    assert!(!run_failed(
        &workspace,
        &database,
        &mut control,
        "run-1",
        ITEMS_V1
    ));
    let _ = noted_drift();

    let refusing = format!("{ITEMS_V2}schema_drift: {{additive: refuse}}\n");
    assert!(run_failed(
        &workspace,
        &database,
        &mut control,
        "run-2",
        &refusing
    ));
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-ADDITIVE", "note", "refused")]
    );
    assert_eq!(count(&control, "runnel_items"), 3);
    assert!(!has_note_column(&control));

    assert!(!run_failed(
        &workspace,
        &database,
        &mut control,
        "run-3",
        ITEMS_V2
    ));
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-ADDITIVE", "note", "applied")]
    );
    assert_eq!(count(&control, "runnel_items"), 6);
    assert!(has_note_column(&control));
}

#[test]
fn duckdb_a_removed_column_is_kept_by_default_and_refused_when_the_policy_says() {
    let workspace = Workspace::new("drift-removal");
    let database = workspace.dir.join("out.duckdb");
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    assert!(!run_failed(
        &workspace,
        &database,
        &mut control,
        "run-1",
        ITEMS_V2
    ));
    let _ = noted_drift();

    let refusing = format!("{ITEMS_V1}schema_drift: {{removal: refuse}}\n");
    assert!(run_failed(
        &workspace,
        &database,
        &mut control,
        "run-2",
        &refusing
    ));
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-REMOVAL", "note", "refused")]
    );
    assert_eq!(count(&control, "runnel_items"), 3);

    assert!(!run_failed(
        &workspace,
        &database,
        &mut control,
        "run-3",
        ITEMS_V1
    ));
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-REMOVAL", "note", "applied")]
    );
    assert_eq!(count(&control, "runnel_items"), 6);
    assert!(
        has_note_column(&control),
        "a kept column stays in the table"
    );
}

#[test]
fn duckdb_a_widening_is_refused_by_default_and_a_breaking_change_is_refused_under_every_policy() {
    let workspace = Workspace::new("drift-widening");
    let database = workspace.dir.join("out.duckdb");
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    assert!(!run_failed(
        &workspace,
        &database,
        &mut control,
        "run-1",
        ITEMS_INTEGER
    ));
    let _ = noted_drift();

    assert!(run_failed(
        &workspace,
        &database,
        &mut control,
        "run-2",
        ITEMS_NUMBER
    ));
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-WIDENING", "note", "refused")]
    );
    assert_eq!(count(&control, "runnel_items"), 3);

    // A string column that becomes an integer loses values: breaking, whatever the policy.
    let workspace = Workspace::new("drift-breaking");
    let database = workspace.dir.join("out.duckdb");
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    assert!(!run_failed(
        &workspace,
        &database,
        &mut control,
        "run-1",
        ITEMS_V2
    ));
    let _ = noted_drift();
    let everything = format!("{ITEMS_RETYPED}schema_drift: {{additive: apply, removal: keep}}\n");
    assert!(run_failed(
        &workspace,
        &database,
        &mut control,
        "run-2",
        &everything
    ));
    let refused = runnel_core::schema_drift::take_refused();
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert_eq!(refused[0].code, "RNL-SCHEMA-DRIFT-BREAKING");
    assert_eq!(refused[0].old_type.as_deref(), Some("string"));
    assert_eq!(refused[0].new_type.as_deref(), Some("integer"));
    assert_eq!(count(&control, "runnel_items"), 3);
}

/// The type of a column of the items table, as DuckDB spells it.
fn item_column_type(control: &runnel_duckdb::DuckDbControlStore, column: &str) -> String {
    control
        .connection()
        .lock()
        .unwrap()
        .query_row(
            "SELECT data_type FROM duckdb_columns() WHERE table_name = 'runnel_items' AND column_name = ?",
            [column],
            |row| row.get(0),
        )
        .unwrap()
}

/// The `id` and the `note` of every row of the items table, the note as text.
fn id_notes(control: &runnel_duckdb::DuckDbControlStore) -> Vec<(i64, Option<String>)> {
    let connection = control.connection();
    let connection = connection.lock().unwrap();
    let mut statement = connection
        .prepare("SELECT id, CAST(note AS VARCHAR) FROM runnel_items ORDER BY id")
        .unwrap();
    statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn notes(values: &[(i64, Option<&str>)]) -> Vec<(i64, Option<String>)> {
    values
        .iter()
        .map(|(id, note)| (*id, note.map(str::to_owned)))
        .collect()
}

const WITH_INTEGER_NOTES: &str =
    r#"{"results":[{"id":1,"name":"one","note":7},{"id":2,"name":"two","note":9}]}"#;
const WITH_FRACTION_NOTE: &str = r#"{"results":[{"id":3,"name":"three","note":2.5}]}"#;
const WITH_TEXT_NOTE: &str = r#"{"results":[{"id":3,"name":"three","note":"high"}]}"#;

/// Run the items pipeline once over a fixed body and say whether the run stopped without success.
fn run_body(
    workspace: &Workspace,
    database: &std::path::Path,
    control: &mut runnel_duckdb::DuckDbControlStore,
    write_mode: &str,
    run_id: &str,
    schema: &str,
    body: &'static str,
) -> bool {
    let loaded = load_items(workspace, database, write_mode, schema);
    let requests = Arc::new(AtomicUsize::new(0));
    // A destination that refuses the change ends the run with an error, not a failed manifest.
    stopped(run_items(
        &loaded,
        control,
        run_id,
        &mut BodyHttp { requests, body },
    ))
}

#[test]
fn duckdb_a_widening_retypes_the_column_when_the_policy_allows_and_keeps_the_rows() {
    let workspace = Workspace::new("drift-widen-apply");
    let database = workspace.dir.join("out.duckdb");
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    assert!(!run_body(
        &workspace,
        &database,
        &mut control,
        "append",
        "run-1",
        ITEMS_INTEGER,
        WITH_INTEGER_NOTES
    ));
    let _ = noted_drift();
    assert_eq!(item_column_type(&control, "note"), "BIGINT");

    // Refused by default: the column and the rows stay as they were.
    assert!(run_body(
        &workspace,
        &database,
        &mut control,
        "append",
        "run-2",
        ITEMS_NUMBER,
        WITH_FRACTION_NOTE
    ));
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-WIDENING", "note", "refused")]
    );
    assert_eq!(item_column_type(&control, "note"), "BIGINT");
    assert_eq!(id_notes(&control).len(), 2);

    let apply = format!("{ITEMS_NUMBER}schema_drift: {{widening: apply}}\n");
    assert!(!run_body(
        &workspace,
        &database,
        &mut control,
        "append",
        "run-3",
        &apply,
        WITH_FRACTION_NOTE
    ));
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-WIDENING", "note", "applied")]
    );
    assert_eq!(item_column_type(&control, "note"), "DOUBLE");
    assert_eq!(
        id_notes(&control),
        notes(&[(1, Some("7.0")), (2, Some("9.0")), (3, Some("2.5"))])
    );
}

#[test]
fn duckdb_an_integer_that_becomes_text_keeps_its_digits_and_the_rows_stay() {
    let workspace = Workspace::new("drift-widen-text");
    let database = workspace.dir.join("out.duckdb");
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    assert!(!run_body(
        &workspace,
        &database,
        &mut control,
        "append",
        "run-1",
        ITEMS_INTEGER,
        WITH_INTEGER_NOTES
    ));
    let _ = noted_drift();
    let apply = format!("{ITEMS_V2}schema_drift: {{widening: apply}}\n");
    assert!(!run_body(
        &workspace,
        &database,
        &mut control,
        "append",
        "run-2",
        &apply,
        WITH_TEXT_NOTE
    ));
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-WIDENING", "note", "applied")]
    );
    assert_eq!(item_column_type(&control, "note"), "VARCHAR");
    assert_eq!(
        id_notes(&control),
        notes(&[(1, Some("7")), (2, Some("9")), (3, Some("high"))])
    );
}

#[test]
fn duckdb_an_overwrite_takes_an_approved_widening_and_holds_only_the_last_run() {
    let workspace = Workspace::new("drift-widen-overwrite");
    let database = workspace.dir.join("out.duckdb");
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    assert!(!run_body(
        &workspace,
        &database,
        &mut control,
        "overwrite",
        "run-1",
        ITEMS_INTEGER,
        WITH_INTEGER_NOTES
    ));
    let _ = noted_drift();
    let apply = format!("{ITEMS_NUMBER}schema_drift: {{widening: apply}}\n");
    assert!(!run_body(
        &workspace,
        &database,
        &mut control,
        "overwrite",
        "run-2",
        &apply,
        WITH_FRACTION_NOTE
    ));
    assert_eq!(item_column_type(&control, "note"), "DOUBLE");
    assert_eq!(id_notes(&control), notes(&[(3, Some("2.5"))]));
}

#[test]
fn duckdb_a_widening_that_would_change_how_values_read_fails_and_changes_nothing() {
    let workspace = Workspace::new("drift-widen-conflict");
    let database = workspace.dir.join("out.duckdb");
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let decimal = "  type: object\n  properties:\n    id: {type: integer}\n    name: {type: string}\n    note: {type: number, format: decimal, x-runnel-precision: 10, x-runnel-scale: 2}\n  required: [id, name]\n";
    assert!(!run_body(
        &workspace,
        &database,
        &mut control,
        "append",
        "run-1",
        decimal,
        r#"{"results":[{"id":1,"name":"one","note":7.5}]}"#
    ));
    let _ = noted_drift();
    assert_eq!(item_column_type(&control, "note"), "DECIMAL(10,2)");

    // The drift check approves a decimal that becomes text; the destination does not apply it,
    // because the stored `7.50` would read differently from the `7.5` the source sends.
    let apply = format!("{ITEMS_V2}schema_drift: {{widening: apply}}\n");
    assert!(run_body(
        &workspace,
        &database,
        &mut control,
        "append",
        "run-2",
        &apply,
        WITH_TEXT_NOTE
    ));
    assert_eq!(item_column_type(&control, "note"), "DECIMAL(10,2)");
    assert_eq!(id_notes(&control), notes(&[(1, Some("7.50"))]));
}

#[test]
fn duckdb_evolved_run_recovers_after_a_crash() {
    let workspace = Workspace::new("evolved-crash");
    let database = workspace.dir.join("out.duckdb");
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let daily = |fail_on: Option<&str>| DailyHttp {
        requests: requests.clone(),
        fail_on: fail_on.map(str::to_owned),
        ahead_days: 0,
        tamper_on: None,
        empty: false,
        only_on: None,
    };

    // Run 1 commits day 1 and stops on day 2.
    let first = load_events(&workspace, &database, EVENTS_V1);
    assert!(stopped(run_events(
        &first,
        &mut control,
        "run-1",
        &mut daily(Some("2024-01-02"))
    )));
    assert_eq!(event_ids(&control), [1]);

    // Run 2 adds an optional column. Its first checkpoint (day 2) moves the view to
    // the new identity; it then stops on day 3, as a crash between two checkpoints.
    let second = load_events(&workspace, &database, EVENTS_V2);
    assert!(stopped(run_events(
        &second,
        &mut control,
        "run-2",
        &mut daily(Some("2024-01-03"))
    )));
    assert_eq!(event_ids(&control), [1, 2]);
    assert_eq!(
        view_identity(&mut control, "events-pipeline", "events").schema,
        runnel_core::mapping::schema_document_identity(&events_v2_document()).unwrap()
    );

    // A failed run id is terminal, so the restart is a new run. It resumes from the
    // committed cursor, and the rows are neither lost nor doubled.
    let (manifest, _) = run_events(&second, &mut control, "run-3", &mut daily(None)).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(event_ids(&control), [1, 2, 3, 4]);
    assert_eq!(count(&control, "runnel_events"), 4);
    assert_eq!(
        committed_cursor(&mut control).as_deref(),
        Some("2024-01-04")
    );
}

#[test]
fn external_evolution_needs_a_recorded_document() {
    let workspace = Workspace::new("evolution-unrecorded");
    let database = workspace.dir.join("out.duckdb");
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let requests = Arc::new(AtomicUsize::new(0));

    let first = load_items(&workspace, &database, "append", ITEMS_V1);
    run_items(
        &first,
        &mut control,
        "run-1",
        &mut FakeHttp {
            requests: requests.clone(),
        },
    )
    .unwrap();
    let view = view_identity(&mut control, "items-pipeline", "items");

    // A pointer written before schemas were recorded: the document of its view is absent.
    control
        .connection()
        .lock()
        .unwrap()
        .execute_batch(&format!(
            "DELETE FROM runnel_control_objects WHERE path = 'pipelines/items-pipeline/schemas/{}.json';",
            view.schema
        ))
        .unwrap();

    // The additive run is refused exactly as an identity mismatch, and the table is unchanged.
    let second = load_items(&workspace, &database, "append", ITEMS_V2);
    let (manifest, _) = run_items(
        &second,
        &mut control,
        "run-2",
        &mut FakeHttp {
            requests: requests.clone(),
        },
    )
    .unwrap();
    assert_eq!(manifest.status, TerminalStatus::Failed);
    assert_eq!(manifest.safe_error_code.as_deref(), Some("commit_failed"));
    assert_eq!(count(&control, "runnel_items"), 3);
    assert_eq!(view_identity(&mut control, "items-pipeline", "items"), view);
}

/// Serves the records every destination's conformance test uses.
struct ConformanceHttp;

impl HttpPort for ConformanceHttp {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(
                &serde_json::json!({"results": runnel_core::output_contract::conformance::records()}),
            )
            .unwrap(),
        })
    }
}

/// Every column of `table`, read back by name into no database's native types: instants as
/// microseconds since the epoch, JSON columns parsed.
fn normalized_rows(
    control: &runnel_duckdb::DuckDbControlStore,
    table: &str,
) -> Vec<runnel_core::output_contract::conformance::NormalizedRow> {
    use runnel_core::output_contract::{CONTROL_COLUMNS, LogicalType, PAYLOAD, conformance};
    let mut names = vec!["id".to_owned(), "name".to_owned()];
    let mut selects = vec!["id".to_owned(), "name".to_owned()];
    let mut kinds = vec![None, None];
    for column in std::iter::once(&PAYLOAD).chain(CONTROL_COLUMNS.iter()) {
        names.push(column.name.to_owned());
        selects.push(match column.logical_type {
            LogicalType::Timestamp => format!("epoch_us({})", column.name),
            LogicalType::Json => format!("CAST({} AS VARCHAR)", column.name),
            _ => column.name.to_owned(),
        });
        kinds.push(Some(column.logical_type));
    }
    let connection = control.connection();
    let connection = connection.lock().unwrap();
    let mut statement = connection
        .prepare(&format!(
            "SELECT {} FROM {table} ORDER BY id",
            selects.join(", ")
        ))
        .unwrap();
    let rows = statement
        .query_map([], |row| {
            let mut columns = Vec::new();
            for (position, name) in names.iter().enumerate() {
                let value: duckdb::types::Value = row.get(position)?;
                let value = match (value, kinds[position]) {
                    (duckdb::types::Value::Null, _) => serde_json::Value::Null,
                    (duckdb::types::Value::BigInt(number), _) => serde_json::json!(number),
                    (duckdb::types::Value::Text(text), Some(LogicalType::Json)) => {
                        serde_json::from_str(&text).unwrap()
                    }
                    (duckdb::types::Value::Text(text), _) => serde_json::Value::String(text),
                    (other, _) => panic!("column {name} read as {other:?}"),
                };
                columns.push((name.clone(), value));
            }
            Ok(conformance::normalized(columns))
        })
        .unwrap();
    rows.collect::<Result<_, _>>().unwrap()
}

#[test]
fn conforms_to_output_contract() {
    use runnel_core::output_contract::conformance;
    let workspace = Workspace::new("conformance");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load(&workspace, &database);
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let before = chrono::Utc::now().timestamp_micros();
    let (manifest, _) = runnel_duckdb::run_duckdb_with_ports(
        &loaded,
        "run-1",
        "attempt-run-1",
        "owner",
        &limits(),
        &mut control,
        &mut ConformanceHttp,
        &mut NoSecrets,
        &mut runnel_core::execution::SystemClock::default(),
        &NotCancelled,
        runnel_duckdb::duckdb_run_lease_policy(60).unwrap(),
    )
    .unwrap();
    let after = chrono::Utc::now().timestamp_micros();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    let facts = conformance::RunFacts {
        pipeline_id: "items-pipeline".to_owned(),
        run_id: "run-1".to_owned(),
        stream_key: loaded.plan.selected_stream_descriptors()[0]
            .stream_key
            .clone(),
        records: conformance::records(),
        record_offset: 0,
        not_before_micros: before,
        not_after_micros: after,
    };
    let rows = normalized_rows(&control, "runnel_items");
    conformance::verify(&facts, &rows).unwrap_or_else(|violation| panic!("{violation}"));
}

#[test]
fn a_retried_attempt_writes_the_raw_ids_of_a_run_that_was_not_retried() {
    let raw_ids = |attempt: &str| {
        let workspace = Workspace::new("conformance-retry");
        let database = workspace.dir.join("out.duckdb");
        let loaded = load(&workspace, &database);
        let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
        runnel_duckdb::run_duckdb_with_ports(
            &loaded,
            "run-1",
            attempt,
            "owner",
            &limits(),
            &mut control,
            &mut ConformanceHttp,
            &mut NoSecrets,
            &mut runnel_core::execution::SystemClock::default(),
            &NotCancelled,
            runnel_duckdb::duckdb_run_lease_policy(60).unwrap(),
        )
        .unwrap();
        normalized_rows(&control, "runnel_items")
            .into_iter()
            .map(|row| row.columns["_runnel_raw_id"].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(raw_ids("attempt-1"), raw_ids("attempt-2"));
}

#[test]
fn the_rows_of_every_checkpointed_unit_carry_their_own_contract_values() {
    let workspace = Workspace::new("checkpoint-contract");
    let database = workspace.dir.join("out.duckdb");
    let loaded = load_incremental(
        &workspace,
        &database,
        "commit_granularity: window\n",
        "incremental",
    )
    .unwrap();
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let mut http = DailyHttp {
        requests: Arc::new(std::sync::Mutex::new(Vec::new())),
        fail_on: None,
        ahead_days: 0,
        tamper_on: None,
        empty: false,
        only_on: None,
    };
    run_events(&loaded, &mut control, "run-1", &mut http).unwrap();
    let connection = control.connection();
    let connection = connection.lock().unwrap();
    let mut statement = connection
        .prepare("SELECT _runnel_raw_id, epoch_us(_runnel_loaded_at), _runnel_generation_id FROM runnel_events ORDER BY CAST(json_extract_string(_runnel_record_json, '$.id') AS BIGINT)")
        .unwrap();
    let rows: Vec<(String, i64, Option<i64>)> = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(rows.len(), 4);
    let ids: std::collections::BTreeSet<_> = rows.iter().map(|row| row.0.clone()).collect();
    assert_eq!(ids.len(), 4, "a raw id repeats: {rows:?}");
    assert!(rows.iter().all(|row| row.2.is_some()));
    // A later unit begins later: the instant never goes back as rows are read in order.
    assert!(
        rows.windows(2).all(|pair| pair[0].1 <= pair[1].1),
        "{rows:?}"
    );
}

// ---- The winner rule shared with the other deduplicating destinations ----

/// The fixture every deduplicating destination keeps: rows already committed, rows of the run, and
/// the rows that must remain, for each write mode with and without a cursor.
const WINNER_PARITY: &str =
    include_str!("../../../runnel/core/tests/fixtures/dedup/winner-parity.json");

/// A column the records of the fixture never carry. DuckDB deduplicates `append_deduped` only for an
/// incremental stream, and an incremental stream declares a cursor field; a stream "without a
/// cursor" declares this one, so that every row ranks as null, exactly as a stream with no cursor.
const PARITY_UNUSED_CURSOR: &str = "position_marker";

/// Answers every request with one fixed body, so the test chooses the records of a run.
struct ParityHttp {
    body: Vec<u8>,
}

impl HttpPort for ParityHttp {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: self.body.clone(),
        })
    }
}

/// The `incremental` block of a source stream that declares `field` as its cursor, read as a value
/// of `kind` (the fixture's kind: `date-time`, `date` or `integer`). One window runs from the start
/// to the clock, so a run reads its records once whatever their dates.
fn parity_incremental(kind: &str, field: &str) -> serde_json::Value {
    use serde_json::json;
    match kind {
        "date-time" => json!({
            "cursor_field": field,
            "format": "%Y-%m-%dT%H:%M:%S.%fZ",
            "read_formats": ["%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S.%f%z"],
            "start": {"datetime": "2024-01-01T00:00:00Z", "format": "%Y-%m-%dT%H:%M:%S%z"}
        }),
        "date" => json!({"cursor_field": field, "format": "%Y-%m-%d", "start": "2024-01-01"}),
        "integer" => json!({"type": "incrementing_count", "cursor_field": field}),
        other => panic!("the fixture declares a cursor kind this test does not know: {other}"),
    }
}

/// Run `rows` as one run of the `items` stream and say it succeeded.
fn parity_run(
    loaded: &runnel_core::ValidatedConfiguration,
    control: &mut runnel_duckdb::DuckDbControlStore,
    run_id: &str,
    rows: &serde_json::Value,
    label: &str,
) {
    let mut http = ParityHttp {
        body: serde_json::to_vec(&serde_json::json!({ "records": rows })).unwrap(),
    };
    let (manifest, _) = runnel_duckdb::run_duckdb_with_ports(
        loaded,
        run_id,
        &format!("attempt-{run_id}"),
        "owner",
        &limits(),
        control,
        &mut http,
        &mut NoSecrets,
        &mut runnel_core::execution::SystemClock::default(),
        &NotCancelled,
        runnel_duckdb::duckdb_run_lease_policy(60).unwrap(),
    )
    .unwrap_or_else(|failure| panic!("{label}: {run_id} failed: {failure:?}"));
    assert_eq!(
        manifest.status,
        TerminalStatus::Succeeded,
        "{label}: {run_id}"
    );
}

/// The `name` of every row that stays in a fresh table after the fixture's committed rows ran
/// (run 1) and then its current-run rows (run 2) in `write_mode`, sorted. With `with_cursor` the
/// stream declares the fixture's cursor field, a typed column of the fixture's schema; without it
/// the stream ranks nothing: a full refresh declares no cursor, and an incremental stream, which
/// always declares one, declares [`PARITY_UNUSED_CURSOR`].
fn parity_remaining(case: &serde_json::Value, write_mode: &str, with_cursor: bool) -> Vec<String> {
    use serde_json::json;
    let case_name = case["name"].as_str().expect("a case has a name");
    let field = case["cursor"]["field"]
        .as_str()
        .expect("a cursor has a field");
    let kind = case["cursor"]["kind"]
        .as_str()
        .expect("a cursor has a kind");
    let label = format!(
        "case {case_name}, mode {write_mode}, {}",
        if with_cursor {
            "with_cursor"
        } else {
            "without_cursor"
        }
    );
    let (sync_mode, incremental) = match (write_mode, with_cursor) {
        ("append_deduped", true) => ("incremental", Some(parity_incremental(kind, field))),
        ("append_deduped", false) => (
            "incremental",
            Some(parity_incremental("integer", PARITY_UNUSED_CURSOR)),
        ),
        ("overwrite_deduped", true) => ("full_refresh", Some(parity_incremental(kind, field))),
        ("overwrite_deduped", false) => ("full_refresh", None),
        other => panic!("the fixture has no winners for {other:?}"),
    };

    let workspace = Workspace::new("winner-parity");
    let database = workspace.dir.join("out.duckdb");
    runnel_duckdb::register().unwrap();
    let mut properties = serde_json::Map::new();
    properties.insert("id".to_owned(), json!({"type": "integer"}));
    properties.insert("name".to_owned(), json!({"type": "string"}));
    properties.insert(field.to_owned(), case["cursor"]["gcs_schema"].clone());
    properties.insert(
        PARITY_UNUSED_CURSOR.to_owned(),
        json!({"type": ["null", "integer"]}),
    );
    let mut stream = json!({
        "name": "items", "path": "items", "primary_key": ["id"], "records_path": ["records"],
        "schema": {"type": "object", "properties": properties.clone(), "additionalProperties": true}
    });
    if let Some(incremental) = incremental {
        stream["incremental"] = incremental;
    }
    let source = json!({"api_version": "runnel/v1", "kind": "manifest", "id": "fixture-source",
        "version": "0.1.0", "base_url": "https://example.invalid/",
        "config_schema": {"type": "object", "additionalProperties": false, "properties": {}},
        "check": {"stream_names": ["items"]},
        "streams": [stream]});
    let pipeline = json!({"id": "winner-parity",
        "streams": [{"name": "items", "sync_mode": sync_mode}], "config": {}});
    let destination = json!({"type": "duckdb", "path": database, "table_prefix": "runnel",
        "write_mode": write_mode,
        "schema": {"type": "object", "properties": properties}});
    let source_path = workspace.dir.join("source.json");
    let pipeline_path = workspace.dir.join("pipeline.json");
    let destination_path = workspace.dir.join("destination.json");
    for (path, value) in [
        (&source_path, source),
        (&pipeline_path, pipeline),
        (&destination_path, destination),
    ] {
        std::fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let loaded = fixture_pipeline::load(&source_path, &pipeline_path, &destination_path)
        .unwrap_or_else(|failure| panic!("{label}: configuration invalid: {failure:?}"));
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    for (run_id, key) in [("run-1", "committed"), ("run-2", "current_run")] {
        assert!(
            case[key].is_array(),
            "case {case_name}: {key} is a list of rows"
        );
        parity_run(&loaded, &mut control, run_id, &case[key], &label);
    }
    let connection = control.connection();
    let connection = connection.lock().unwrap();
    let mut names: Vec<String> = {
        let mut statement = connection
            .prepare("SELECT \"name\" FROM runnel_items")
            .unwrap();
        statement
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    names.sort();
    names
}

#[test]
fn the_winner_of_each_key_follows_the_shared_parity_fixture() {
    let fixture: serde_json::Value =
        serde_json::from_str(WINNER_PARITY).expect("the fixture is JSON");
    assert_eq!(fixture["primary_key"].as_str(), Some("id"));
    let cases = fixture["cases"].as_array().expect("the fixture has cases");
    assert!(!cases.is_empty(), "the fixture has cases");
    let mut mismatches = Vec::new();
    for case in cases {
        for write_mode in ["append_deduped", "overwrite_deduped"] {
            for (label, with_cursor) in [("with_cursor", true), ("without_cursor", false)] {
                let mut expected: Vec<String> = case["winners"][write_mode][label]
                    .as_array()
                    .unwrap_or_else(|| panic!("the fixture has winners for {write_mode} {label}"))
                    .iter()
                    .map(|name| name.as_str().expect("a winner is a name").to_owned())
                    .collect();
                expected.sort();
                let actual = parity_remaining(case, write_mode, with_cursor);
                if actual != expected {
                    mismatches.push(format!(
                        "case {}, mode {write_mode}, {label}:\n  actual   {actual:?}\n  expected {expected:?}",
                        case["name"].as_str().unwrap_or("?")
                    ));
                }
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "rows that remain differ from the fixture's winners:\n{}",
        mismatches.join("\n")
    );
}
