//! A BigQuery run stages its rows while the source is still being read.
use crate::fixture_connection;
use crate::tests::{FakeBigQueryAuth, FakeStorage};
use crate::*;
use runnel_core::commit::TerminalStatus;
use runnel_core::execution::{
    CancellationPort, Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits,
    NeverCancelled, SecretPort, SecretValue,
};
use runnel_gcp_auth::BigQueryAccessToken;
use runnel_gcs::GcsObjectStore;
use serde_json::json;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// What reached the source and the provider, in order.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
    SourcePage(usize),
    /// Rows in one streaming insert.
    Insert(usize),
    CreateTable(String),
    DeleteTable(String),
    Job,
}

type Log = Rc<RefCell<Vec<Event>>>;

/// A source of `pages` full pages of `rows_per_page` wide rows and a short last page, failing
/// with an HTTP error at page `fail_at`.
struct PagedSource {
    log: Log,
    pages: usize,
    rows_per_page: usize,
    fail_at: Option<usize>,
    served: usize,
}

impl HttpPort for PagedSource {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let page: usize = request
            .url
            .split("page=")
            .nth(1)
            .and_then(|page| page.split('&').next())
            .and_then(|page| page.parse().ok())
            .unwrap_or(1);
        self.log.borrow_mut().push(Event::SourcePage(page));
        if self.fail_at == Some(page) {
            return Ok(HttpResponse {
                status: 500,
                headers: BTreeMap::new(),
                body: Vec::new(),
            });
        }
        self.served += 1;
        let count = if page > self.pages {
            self.rows_per_page / 2
        } else {
            self.rows_per_page
        };
        let first = (page - 1) * self.rows_per_page;
        let items = (0..count)
            .map(|offset| json!({"id": first + offset, "name": "x".repeat(1500)}))
            .collect::<Vec<_>>();
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({ "items": items })).unwrap(),
        })
    }
}

struct Provider {
    log: Log,
    jobs: BTreeMap<String, String>,
    /// Raised by the first streaming insert, as an operator's cancel arriving mid-run.
    cancel_on_insert: Option<Arc<AtomicBool>>,
}

struct Signal(Arc<AtomicBool>);

impl CancellationPort for Signal {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

impl BigQueryHttpPort for Provider {
    fn send(
        &mut self,
        method: BigQueryHttpMethod,
        url: &str,
        _: &BigQueryAccessToken,
        body: Option<Vec<u8>>,
        _: Duration,
    ) -> Result<BigQueryHttpResponse, BigQueryApiError> {
        let ok = |body: serde_json::Value| BigQueryHttpResponse {
            status: 200,
            body: body.to_string().into_bytes(),
        };
        let json_body = || serde_json::from_slice::<serde_json::Value>(body.as_ref().unwrap());
        Ok(match (method, url) {
            (BigQueryHttpMethod::Post, url) if url.ends_with("/queries") => ok(json!({})),
            (BigQueryHttpMethod::Post, url) if url.ends_with("/insertAll") => {
                let rows = json_body().unwrap()["rows"].as_array().unwrap().len();
                self.log.borrow_mut().push(Event::Insert(rows));
                if let Some(cancel) = &self.cancel_on_insert {
                    cancel.store(true, Ordering::SeqCst);
                }
                ok(json!({"insertErrors": []}))
            }
            (BigQueryHttpMethod::Post, url) if url.ends_with("/tables") => {
                let table = json_body().unwrap();
                self.log.borrow_mut().push(Event::CreateTable(
                    table["tableReference"]["tableId"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                ));
                ok(table)
            }
            (BigQueryHttpMethod::Post, url) if url.ends_with("/jobs") => {
                self.log.borrow_mut().push(Event::Job);
                let job = json_body().unwrap();
                let job_id = job["jobReference"]["jobId"].as_str().unwrap().to_owned();
                self.jobs.insert(
                    job_id,
                    job["configuration"]["query"]["query"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                );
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
                match self.jobs.get(job_id) {
                    Some(query) => ok(json!({
                        "jobReference": {"projectId": "demo-project", "jobId": job_id, "location": "US"},
                        "configuration": {"query": {"query": query}},
                        "status": {"state": "DONE"},
                    })),
                    None => BigQueryHttpResponse {
                        status: 404,
                        body: Vec::new(),
                    },
                }
            }
            (BigQueryHttpMethod::Get, _) => BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
            (BigQueryHttpMethod::Delete, url) => {
                self.log.borrow_mut().push(Event::DeleteTable(
                    url.rsplit('/').next().unwrap().to_owned(),
                ));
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

struct TestClock(Duration);
impl Clock for TestClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-10-28T12:00:00Z")
            .unwrap()
            .to_utc()
    }
    fn elapsed(&self) -> Duration {
        self.0
    }
    fn sleep(&mut self, duration: Duration) {
        self.0 += duration;
    }
}

fn load(extra_destination: &str) -> runnel_core::ValidatedConfiguration {
    bigquery_control::register().unwrap();
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let root = std::env::temp_dir().join(format!(
        "runnel-bigquery-staging-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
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
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"name":{"type":"string"}}}}}]
        }"#,
    )
    .unwrap();
    std::fs::write(
        root.join("connection.yaml"),
        "id: test\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    )
    .unwrap();
    std::fs::write(
        root.join("destination.yaml"),
        format!("type: bigquery\nproject_id: demo-project\ndataset_id: analytics\nlocation: US\ntable_prefix: runnel\nwrite_mode: {extra_destination}\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {{type: integer}}\n    name: {{type: string}}\n"),
    )
    .unwrap();
    let loaded = fixture_connection::load(
        &root.join("manifest.json"),
        &root.join("connection.yaml"),
        &root.join("destination.yaml"),
    )
    .unwrap();
    std::fs::remove_dir_all(&root).unwrap();
    loaded
}

struct Run {
    events: Vec<Event>,
    result: Result<(runnel_core::commit::RunManifest, bool), runnel_core::commit::RunFailure>,
}

fn run(pages: usize, fail_at: Option<usize>, write_mode: &str) -> Run {
    run_cancellable(pages, fail_at, write_mode, None)
}

fn run_cancellable(
    pages: usize,
    fail_at: Option<usize>,
    write_mode: &str,
    cancel: Option<Arc<AtomicBool>>,
) -> Run {
    run_limited(pages, fail_at, write_mode, cancel, Limits::default(), 60)
}

/// A run whose source quotas are `limits` (retries are always off) and whose lease run
/// deadline is `run_deadline_seconds`.
fn run_limited(
    pages: usize,
    fail_at: Option<usize>,
    write_mode: &str,
    cancel: Option<Arc<AtomicBool>>,
    limits: Limits,
    run_deadline_seconds: u64,
) -> Run {
    let log = Log::default();
    let loaded = load(write_mode);
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let mut client = BigQueryRestClient::new(
        Provider {
            log: Rc::clone(&log),
            jobs: BTreeMap::new(),
            cancel_on_insert: cancel.clone(),
        },
        FakeBigQueryAuth,
    );
    let mut source = PagedSource {
        log: Rc::clone(&log),
        pages,
        rows_per_page: 100,
        fail_at,
        served: 0,
    };
    let result = run_bigquery_with_ports(
        &loaded,
        "example-bucket",
        "run-1",
        "attempt-1",
        "worker-1",
        &Limits {
            retries: 0,
            ..limits
        },
        &mut store,
        &mut source,
        &mut NoSecrets,
        &mut TestClock(Duration::ZERO),
        &Signal(cancel.unwrap_or_default()),
        bigquery_run_lease_policy(run_deadline_seconds).unwrap(),
        &mut client,
    );
    let events = log.borrow().clone();
    Run { events, result }
}

/// The attempt's staging table for the run's one stream.
fn staging_table() -> String {
    let loaded = load("append");
    bigquery_control::destination_config(&loaded)
        .unwrap()
        .staging_table_for_attempt("run-1", "attempt-1", "[null,\"items\"]")
        .unwrap()
}

fn inserted(events: &[Event]) -> Vec<usize> {
    events
        .iter()
        .filter_map(|event| match event {
            Event::Insert(rows) => Some(*rows),
            _ => None,
        })
        .collect()
}

fn position(events: &[Event], wanted: impl Fn(&Event) -> bool) -> Option<usize> {
    events.iter().position(wanted)
}

#[test]
fn rows_reach_staging_before_the_source_ends_and_every_row_is_published() {
    let run = run(30, None, "append");
    let (manifest, reused) = run.result.unwrap();
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    // 30 full pages of 100 rows and a last page of 50.
    assert_eq!(manifest.counts.records, 3_050);
    assert_eq!(inserted(&run.events).iter().sum::<usize>(), 3_050);

    let first_insert = position(&run.events, |event| matches!(event, Event::Insert(_))).unwrap();
    let last_page = run
        .events
        .iter()
        .rposition(|event| matches!(event, Event::SourcePage(_)))
        .unwrap();
    assert!(
        first_insert < last_page,
        "rows were staged before the last source page: {:?}",
        run.events
    );
    let job = position(&run.events, |event| *event == Event::Job).unwrap();
    assert!(
        job > last_page,
        "the publication job follows the whole source"
    );
    // The target table is created by the publication, after the source ended.
    let created = run
        .events
        .iter()
        .enumerate()
        .filter_map(|(index, event)| match event {
            Event::CreateTable(table) => Some((index, table.clone())),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(created.len(), 2, "one target and one staging table");
    let staging = staging_table();
    assert!(
        created
            .iter()
            .any(|(index, table)| *table == staging && *index < last_page)
    );
    assert!(
        created
            .iter()
            .any(|(index, table)| *table != staging && *index > last_page)
    );
}

#[test]
fn a_run_four_times_as_long_stages_the_same_sized_batches() {
    let short = inserted(&run(10, None, "append").events);
    let long = inserted(&run(40, None, "append").events);
    let largest = |batches: &[usize]| batches.iter().copied().max().unwrap();
    assert_eq!(
        largest(&short),
        largest(&long),
        "the rows held at once do not grow with the run"
    );
    assert!(long.len() >= 3 * short.len(), "{short:?} {long:?}");
    assert_eq!(short.iter().sum::<usize>(), 1_050);
    assert_eq!(long.iter().sum::<usize>(), 4_050);
}

#[test]
fn a_source_failure_after_staged_batches_publishes_nothing_and_deletes_the_staging_table() {
    let run = run(40, Some(25), "overwrite\nreject_empty_overwrite: false");
    let manifest = run.result.unwrap().0;
    assert_eq!(manifest.status, TerminalStatus::Failed);
    assert!(manifest.external_outputs.is_empty());
    assert!(
        !inserted(&run.events).is_empty(),
        "batches were staged first"
    );
    assert!(
        !run.events.contains(&Event::Job),
        "no query job, so the visible table is untouched"
    );
    let created = run
        .events
        .iter()
        .filter_map(|event| match event {
            Event::CreateTable(table) => Some(table.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        created.len(),
        1,
        "no target table is created before publication"
    );
    assert_eq!(created[0], staging_table());
    assert!(
        run.events.contains(&Event::DeleteTable(created[0].clone())),
        "the attempt's staging table is deleted: {:?}",
        run.events
    );
}

#[test]
fn a_committed_table_other_than_the_derived_target_is_refused_at_the_first_staged_batch() {
    use crate::bigquery_control::{BigQueryStreamCommit, BigQueryTableRef};
    use crate::tests::{status, test_manifest_inputs};
    use runnel_core::commit::{
        LeasePolicy, SourceSyncMode, WriteMode, claim_run_with_manifest_inputs,
    };
    use runnel_core::mapping::OutputIdentity;
    use std::collections::VecDeque;

    let loaded = load("append");
    let config = bigquery_control::destination_config(&loaded)
        .unwrap()
        .clone();
    let now = chrono::DateTime::parse_from_rfc3339("2026-10-28T11:00:00Z")
        .unwrap()
        .to_utc();
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let mut inputs = test_manifest_inputs();
    inputs.destination_type = "bigquery".into();
    inputs.destination_bucket.clear();
    let policy = LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "test",
        "run-legacy",
        "attempt-legacy",
        "worker-1",
        now,
        policy,
        Duration::from_secs(2),
        inputs,
    )
    .unwrap();
    // An earlier run committed this stream to a table of an older naming scheme.
    let (schema, format) = config.output_identity().unwrap();
    let legacy = BigQueryTableRef {
        project: "demo-project".into(),
        dataset: "analytics".into(),
        table: "runnel_legacyname".into(),
    };
    BigQueryRestClient::new(
        crate::tests::FakeBigQueryHttp {
            responses: VecDeque::from([
                crate::tests::ok(br#"{"jobReference":{"jobId":"runnel_job_legacy"}}"#.to_vec()),
                crate::tests::ok(br#"{"status":{"state":"DONE"}}"#.to_vec()),
                status(204),
            ]),
            ..Default::default()
        },
        FakeBigQueryAuth,
    )
    .execute_staged_query_and_commit(
        &mut store,
        BigQueryQueryExecution {
            connection_id: "test",
            run_id: "run-legacy",
            attempt_id: "attempt-legacy",
            owner: "worker-1",
            fence,
            pointer_generation: generation,
            now,
            project: "demo-project",
            dataset: "analytics",
            job_id: "runnel_job_legacy",
            location: "US",
            staging_tables: &["stage_legacy".to_owned()],
            query: "INSERT INTO `demo-project`.`analytics`.`runnel_legacyname` (`id`) SELECT `id` FROM `demo-project`.`analytics`.`stage_legacy`",
        },
        Default::default(),
        BTreeMap::from([(
            "[null,\"items\"]".to_owned(),
            BigQueryStreamCommit {
                source_schema_observation: None,
                identity: OutputIdentity { schema, format },
                target: legacy,
                mode: WriteMode::Append,
                source_mode: SourceSyncMode::FullRefresh,
                records: 1,
                windows_remaining: false,
                partition_states_evicted: 0,
            },
        )]),
        now,
        Duration::from_secs(3),
        Duration::from_millis(1),
        |_| {},
    )
    .unwrap();

    let log = Log::default();
    let mut client = BigQueryRestClient::new(
        Provider {
            log: Rc::clone(&log),
            jobs: BTreeMap::new(),
            cancel_on_insert: None,
        },
        FakeBigQueryAuth,
    );
    let mut source = PagedSource {
        log: Rc::clone(&log),
        pages: 30,
        rows_per_page: 100,
        fail_at: None,
        served: 0,
    };
    let failure = run_bigquery_with_ports(
        &loaded,
        "example-bucket",
        "run-next",
        "attempt-next",
        "worker-1",
        &Limits::default(),
        &mut store,
        &mut source,
        &mut NoSecrets,
        &mut TestClock(Duration::ZERO),
        &NeverCancelled,
        bigquery_run_lease_policy(60).unwrap(),
        &mut client,
    )
    .unwrap_err();
    assert!(
        matches!(
            failure,
            runnel_core::commit::RunFailure::Execution("RNL-BIGQUERY-TABLE-ADOPTION-REQUIRED")
        ),
        "{failure:?}"
    );
    // The refusal came with the first batch, before any table or row, and before the whole
    // source was read.
    let events = log.borrow();
    assert!(
        events
            .iter()
            .all(|event| matches!(event, Event::SourcePage(_))),
        "no provider effect: {events:?}"
    );
    assert!(source.served < 30, "the source was not read to its end");
}

#[test]
fn a_run_that_must_refuse_empty_overwrites_touches_bigquery_only_after_the_source_ends() {
    // `reject_empty_overwrite` promises that an empty stream is refused before any provider
    // request, which is known only at the end of the source: nothing is staged early.
    let guarded = run(30, None, "overwrite");
    let (manifest, _) = guarded.result.unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(manifest.counts.records, 3_050);
    let last_page = guarded
        .events
        .iter()
        .rposition(|event| matches!(event, Event::SourcePage(_)))
        .unwrap();
    assert!(
        guarded.events[..=last_page]
            .iter()
            .all(|event| matches!(event, Event::SourcePage(_))),
        "no provider request before the source ended: {:?}",
        guarded.events
    );
    assert_eq!(inserted(&guarded.events).iter().sum::<usize>(), 3_050);

    // The same run without the guard stages as it reads.
    let unguarded = run(30, None, "overwrite\nreject_empty_overwrite: false");
    let first_insert =
        position(&unguarded.events, |event| matches!(event, Event::Insert(_))).unwrap();
    assert!(first_insert < last_page);
}

#[test]
fn a_held_run_too_large_to_hold_is_refused_before_any_provider_request_and_the_unguarded_run_is_not()
 {
    // 600 pages of 100 rows of 1.5 KB text: about 60,000 rows, well past what a run that holds its
    // rows until the source ends may keep. The refusal comes with the source read only as far as
    // the bound, and nothing, not even a staging table, was asked of the provider.
    // The run's budget is an hour. The assertions are about the refusal and the publication, not
    // about how long they take. The 600-page read costs about 50 s on an idle machine, and the
    // staging deadline is measured in real time, so a budget near that cost fails under load.
    let quotas = Limits {
        pages: 1_000,
        requests: 1_000,
        total_bytes: 512 * 1024 * 1024,
        elapsed: Duration::from_secs(3_600),
        ..Limits::default()
    };
    let guarded = run_limited(
        600,
        None,
        "overwrite\nreject_empty_overwrite: true",
        None,
        quotas.clone(),
        3_600,
    );
    let (refused, _) = guarded.result.expect("a refused run records its outcome");
    assert_eq!(refused.status, TerminalStatus::Failed);
    assert_eq!(refused.safe_error_code.as_deref(), Some("execution_failed"));
    assert_eq!(refused.counts.records, 0, "nothing was published");
    assert!(
        guarded
            .events
            .iter()
            .all(|event| matches!(event, Event::SourcePage(_))),
        "no provider request: {:?}",
        guarded.events
    );
    let pages_read = guarded.events.len();
    assert!(
        pages_read < 600,
        "the source was read to its end: {pages_read} pages"
    );

    // The same stream without the guard stages as it reads and publishes every row.
    let unguarded = run_limited(
        600,
        None,
        "overwrite\nreject_empty_overwrite: false",
        None,
        quotas,
        3_600,
    );
    let (manifest, _) = unguarded.result.unwrap();
    assert_eq!(manifest.counts.records, 60_050);
    assert_eq!(inserted(&unguarded.events).iter().sum::<usize>(), 60_050);
}

#[test]
fn cancelling_after_batches_were_staged_publishes_nothing_and_deletes_the_staging_table() {
    let cancel = Arc::new(AtomicBool::new(false));
    let run = run_cancellable(
        40,
        None,
        "overwrite\nreject_empty_overwrite: false",
        Some(cancel),
    );
    let manifest = run.result.unwrap().0;
    assert_eq!(manifest.status, TerminalStatus::Cancelled);
    assert!(manifest.external_outputs.is_empty());
    assert_eq!(
        inserted(&run.events).len(),
        1,
        "the run stopped at the next page after the cancel: {:?}",
        run.events
    );
    assert!(!run.events.contains(&Event::Job));
    assert!(run.events.contains(&Event::DeleteTable(staging_table())));
}
