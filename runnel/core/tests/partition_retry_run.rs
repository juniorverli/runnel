//! `partition_retry` in runs (see `docs/architecture/survey-memos-retry-2026-11-21.md`): a child read
//! once per ended survey keeps the surveys whose survey_memos were not ready, or whose
//! file did not land, in an owed set in its cursor state, and later runs read them again until they
//! land or their retention ends. Each run here starts from the state the previous one returned, as
//! the next run starts from the committed pointer; a failed run returns none, as a run that fails or
//! dies commits none. The API, the file host and the clock are scripted.
mod common;
#[path = "../../../dev/test-fixtures/src/native.rs"]
mod native;

use chrono::{DateTime, TimeDelta, Utc};
use runnel_core::ValidatedConfiguration;
use runnel_core::execution::{
    Clock, ExecutionError, FileSinkProvider, HttpPort, HttpRequest, HttpResponse,
    HttpStreamResponse, Limits, RecordSink, RequestObserver, RetryAttempt, RetryReason,
    StatusClass,
};
use runnel_core::file_download::{
    CreatedFile, ExistingFile, FileCreate, FileObject, FileSink, FileSinkError,
};
use runnel_core::partition_retry::{decode_owed, owed_state_key};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{Cursor, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const START: &str = "2026-11-21T12:00:00Z";
const MEDIA: &str = "https://media.example.com";
const STREAM_KEY: &str = r#"[null,"survey_memos"]"#;
/// The files of the fixture bundle and where each lands in a copy: the manifest keeps its place
/// under `manifests/`, and the Connection document is written as `connections/connection.yaml`.
const FIXTURE_FILES: [(&str, &str); 2] = [
    (
        "manifests/memos/manifest.yaml",
        "manifests/memos/manifest.yaml",
    ),
    (
        "connections/survey-memos-retry-example/connection.yaml",
        "connections/connection.yaml",
    ),
];
/// The run's deadline leaves room for one file: the fixture's file timeout is 60 seconds.
const RUN_SECONDS: u64 = 900;
static NEXT: AtomicUsize = AtomicUsize::new(0);

/// A copy of the fixture with the connection edited.
fn documents(edits: &[(&str, &str)]) -> PathBuf {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/partition-retry");
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "partition-retry-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    for (from_fixture, to_copy) in FIXTURE_FILES {
        let mut text = std::fs::read_to_string(fixture.join(from_fixture)).unwrap();
        if to_copy.ends_with("connection.yaml") {
            for (from, to) in edits {
                assert!(text.contains(from), "no `{from}` in the fixture");
                text = text.replacen(from, to, 1);
            }
        }
        let target = dir.join(to_copy);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(&target, text).unwrap();
        // The fixture manifest is in the Airbyte declarative format: Runnel runs its conversion.
        native::nativize(&target);
    }
    dir.join("connections/connection.yaml")
}

fn load(path: &Path) -> ValidatedConfiguration {
    common::register_objects();
    runnel_core::load_connection(path, runnel_core::LoadScope::All, None)
        .unwrap_or_else(|error| panic!("{error}"))
}

/// What the API answers for one survey's survey_memos.
#[derive(Clone, Copy, Debug)]
enum SurveyMemos {
    /// 202 with no body: still being prepared.
    Preparing,
    Cold,
    /// One available memo, `r<survey>`, with a fresh presigned link.
    Ready,
    /// One memo that has no link yet.
    NoLink,
    /// 404: no longer held.
    Gone,
}

/// The scripted API and file host. `ended` lists the surveys and their end, the parent's
/// cursor; the API returns those that ended after `ended_after`.
#[derive(Default)]
struct World {
    ended: Mutex<Vec<(String, String)>>,
    survey_memos: Mutex<BTreeMap<String, SurveyMemos>>,
    /// The status the file host answers for a link, by `<memo>?sig=<n>`; 200 when absent.
    media_status: Mutex<BTreeMap<String, u16>>,
    /// SurveyMemos requests, by survey.
    listed: Mutex<BTreeMap<String, usize>>,
    /// File requests, each as `<memo>?sig=<n>`.
    media: Mutex<Vec<String>>,
    /// Requests of any kind.
    requests: AtomicUsize,
}

impl World {
    fn new() -> Arc<Self> {
        Arc::default()
    }

    fn end(&self, survey: &str, at: &str, survey_memos: SurveyMemos) {
        self.ended
            .lock()
            .unwrap()
            .push((survey.to_owned(), at.to_owned()));
        self.answer(survey, survey_memos);
    }

    fn answer(&self, survey: &str, survey_memos: SurveyMemos) {
        self.survey_memos
            .lock()
            .unwrap()
            .insert(survey.to_owned(), survey_memos);
    }

    fn listed(&self, survey: &str) -> usize {
        self.listed
            .lock()
            .unwrap()
            .get(survey)
            .copied()
            .unwrap_or(0)
    }

    fn media(&self) -> Vec<String> {
        self.media.lock().unwrap().clone()
    }

    fn api(&self, url: &url::Url) -> HttpResponse {
        let path = url.path();
        if path == "/surveys" {
            let after = url
                .query_pairs()
                .find(|(key, _)| key == "ended_after")
                .map(|(_, value)| value.into_owned())
                .unwrap_or_default();
            let after = DateTime::parse_from_rfc3339(&after).unwrap();
            let surveys = self
                .ended
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, end)| DateTime::parse_from_rfc3339(end).unwrap() > after)
                .map(|(id, end)| json!({"surveyId": id, "surveyEnd": end}))
                .collect::<Vec<_>>();
            return common::scripted::reply(200, json!({"surveys": surveys}));
        }
        let survey = path
            .strip_prefix("/surveys/")
            .and_then(|rest| rest.strip_suffix("/survey_memos"))
            .unwrap_or_else(|| panic!("unexpected request {path}"))
            .to_owned();
        let count = {
            let mut listed = self.listed.lock().unwrap();
            let count = listed.entry(survey.clone()).or_default();
            *count += 1;
            *count
        };
        let answer = match self.survey_memos.lock().unwrap()[&survey] {
            SurveyMemos::Cold if count == 1 => SurveyMemos::Preparing,
            SurveyMemos::Cold => SurveyMemos::Ready,
            answer => answer,
        };
        let memo = format!("r{}", survey.trim_start_matches('c'));
        let item = |link: Option<String>| {
            let mut item = json!({"id": memo, "surveyId": survey,
                "memoState": "READY", "startTime": "2026-11-21T11:00:00Z"});
            if let Some(link) = link {
                item["memoUri"] = json!(link);
            }
            item
        };
        match answer {
            SurveyMemos::Cold | SurveyMemos::Preparing => HttpResponse {
                status: 202,
                headers: BTreeMap::new(),
                body: Vec::new(),
            },
            SurveyMemos::Ready => common::scripted::reply(
                200,
                json!([item(Some(format!("{MEDIA}/{memo}?sig={count}")))]),
            ),
            SurveyMemos::NoLink => common::scripted::reply(200, json!([item(None)])),
            SurveyMemos::Gone => common::scripted::reply(404, json!({"code": "not.found"})),
        }
    }
}

#[derive(Clone)]
struct Network(Arc<World>);

impl HttpPort for Network {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.0.requests.fetch_add(1, Ordering::Relaxed);
        let url = url::Url::parse(&request.url).unwrap();
        assert_eq!(url.host_str(), Some("api.example.com"), "{url}");
        Ok(self.0.api(&url))
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        let Some(link) = request.url.strip_prefix(&format!("{MEDIA}/")) else {
            return self
                .send(request, max_bytes, timeout)
                .map(HttpStreamResponse::buffered);
        };
        self.0.requests.fetch_add(1, Ordering::Relaxed);
        self.0.media.lock().unwrap().push(link.to_owned());
        let status = self
            .0
            .media_status
            .lock()
            .unwrap()
            .get(link)
            .copied()
            .unwrap_or(200);
        let body = if status == 200 {
            format!("webm-{}", link.split('?').next().unwrap()).into_bytes()
        } else {
            Vec::new()
        };
        Ok(HttpStreamResponse {
            status,
            headers: BTreeMap::from([
                ("content-type".to_owned(), "audio/webm".to_owned()),
                ("content-length".to_owned(), body.len().to_string()),
            ]),
            body: Box::new(Cursor::new(body)),
        })
    }
}

/// The landed files, by name, shared by the runs of one test.
type Objects = Arc<Mutex<BTreeMap<String, Vec<u8>>>>;

struct MemoryFiles(Objects);

impl FileSink for MemoryFiles {
    fn existing(&mut self, name: &str) -> Result<Option<ExistingFile>, FileSinkError> {
        Ok(self.0.lock().unwrap().get(name).map(|bytes| ExistingFile {
            path: format!("mem://{name}"),
            generation: Some(1),
            bytes: bytes.len() as u64,
            sha256: Some(runnel_core::digest::sha256_hex(bytes)),
            content_type: Some("audio/webm".into()),
        }))
    }

    fn adopt(&mut self, file: &ExistingFile, _: u64) -> Result<FileObject, FileSinkError> {
        Ok(FileObject {
            path: file.path.clone(),
            generation: file.generation,
            bytes: file.bytes,
            sha256: file.sha256.clone().unwrap_or_default(),
            content_type: file.content_type.clone(),
        })
    }

    fn create(
        &mut self,
        request: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        let mut bytes = Vec::new();
        source
            .read_to_end(&mut bytes)
            .map_err(|_| FileSinkError::Source)?;
        let mut objects = self.0.lock().unwrap();
        if objects.contains_key(request.name) {
            return Err(FileSinkError::Exists);
        }
        objects.insert(request.name.to_owned(), bytes);
        Ok(CreatedFile {
            path: format!("mem://{}", request.name),
            generation: Some(1),
        })
    }

    fn seal(
        &mut self,
        created: &CreatedFile,
        sha256: &str,
        bytes: u64,
        content_type: &str,
    ) -> Result<FileObject, FileSinkError> {
        Ok(FileObject {
            path: created.path.clone(),
            generation: created.generation,
            bytes,
            sha256: sha256.to_owned(),
            content_type: Some(content_type.to_owned()),
        })
    }
}

struct Provider(Objects);

impl FileSinkProvider for Provider {
    fn open(&self, _: usize) -> Result<Box<dyn FileSink + Send>, FileSinkError> {
        Ok(Box::new(MemoryFiles(self.0.clone())))
    }
}

struct Destination {
    rows: Vec<Value>,
    objects: Objects,
    /// The page fails: the run dies after its files landed and before its commit.
    fail_page: bool,
}

impl RecordSink for Destination {
    fn file_sinks(&self) -> Option<Arc<dyn FileSinkProvider>> {
        Some(Arc::new(Provider(self.objects.clone())))
    }

    fn page(&mut self, _: usize, rows: &[Value]) -> Result<(), ExecutionError> {
        if self.fail_page && !rows.is_empty() {
            return Err(ExecutionError::Sink);
        }
        self.rows.extend_from_slice(rows);
        Ok(())
    }
}

/// The scripted clock of one run: `START` plus the run's offset, moving only when the run sleeps.
struct RunClock(DateTime<Utc>, Duration);

impl Clock for RunClock {
    fn now(&self) -> DateTime<Utc> {
        self.0 + chrono::Duration::from_std(self.1).unwrap()
    }
    fn elapsed(&self) -> Duration {
        self.1
    }
    fn sleep(&mut self, delay: Duration) {
        self.1 += delay;
    }
}

/// The committed cursor states the runs of one test hand on, and the files they landed.
struct Harness {
    world: Arc<World>,
    objects: Objects,
    state: BTreeMap<usize, Value>,
    limits: Limits,
}

struct Ran {
    rows: Vec<Value>,
    report: Value,
}

impl Harness {
    fn new(world: &Arc<World>) -> Self {
        Self {
            world: world.clone(),
            objects: Objects::default(),
            state: BTreeMap::new(),
            limits: Limits {
                elapsed: Duration::from_secs(RUN_SECONDS),
                ..Limits::default()
            },
        }
    }

    /// One run at `START` plus `after`. A run that succeeds hands its state on; one that fails
    /// hands on nothing.
    fn run_failing(
        &mut self,
        loaded: &ValidatedConfiguration,
        after: TimeDelta,
        fail_page: bool,
    ) -> Result<Ran, ExecutionError> {
        let start = DateTime::parse_from_rfc3339(START)
            .unwrap()
            .with_timezone(&Utc)
            + after;
        let mut destination = Destination {
            rows: Vec::new(),
            objects: self.objects.clone(),
            fail_page,
        };
        let outcome = loaded.plan.execute_from_state(
            &mut Network(self.world.clone()),
            &mut common::scripted::Secrets,
            &mut RunClock(start, Duration::ZERO),
            &mut destination,
            &self.limits,
            self.state.clone(),
        )?;
        for (index, value) in outcome.next_cursor_states {
            self.state.insert(index, value);
        }
        Ok(Ran {
            rows: destination.rows,
            report: serde_json::to_value(&outcome.report).unwrap(),
        })
    }

    fn run(&mut self, loaded: &ValidatedConfiguration, after: TimeDelta) -> Ran {
        self.run_failing(loaded, after, false)
            .unwrap_or_else(|error| panic!("the run fails: {error:?}"))
    }

    /// The owed set of the stream's state, as `(survey, attempts, reason)`.
    fn owed(&self) -> Vec<(String, u32, String)> {
        let key = owed_state_key(STREAM_KEY);
        self.state
            .values()
            .filter_map(|state| state.get(&key))
            .flat_map(|value| decode_owed(value).expect("a stored owed set"))
            .map(|entry| {
                (
                    entry.partition["survey_id"].as_str().unwrap().to_owned(),
                    entry.attempts,
                    entry.reason.as_str().to_owned(),
                )
            })
            .collect()
    }
}

impl Ran {
    /// The retry counts of the run, or `null` when the retry had nothing to report.
    fn retries(&self) -> &Value {
        self.report["partition_retries"]
            .as_object()
            .and_then(|streams| streams.values().next())
            .unwrap_or(&Value::Null)
    }

    fn statuses(&self) -> Vec<(String, String)> {
        self.rows
            .iter()
            .map(|row| {
                (
                    row["id"].as_str().unwrap().to_owned(),
                    row["_runnel_file_status"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    }
}

fn minutes(count: i64) -> TimeDelta {
    TimeDelta::minutes(count)
}

fn pair(id: &str, status: &str) -> (String, String) {
    (id.to_owned(), status.to_owned())
}

#[test]
fn owed_overflow_fails_run_without_advancing_committed_state() {
    let world = World::new();
    world.end("c1", "2026-11-21T11:40:00Z", SurveyMemos::Preparing);
    let loaded = load(&documents(&[(
        "max_retries_per_run: 50",
        "max_retries_per_run: 50\n      max_entries: 1",
    )]));
    let mut harness = Harness::new(&world);
    harness.run(&loaded, minutes(0));
    let committed = harness.state.clone();
    assert_eq!(harness.owed().len(), 1);

    world.end("c2", "2026-11-21T11:45:00Z", SurveyMemos::Preparing);
    assert!(matches!(
        harness.run_failing(&loaded, TimeDelta::seconds(30), false),
        Err(ExecutionError::Budget)
    ));
    assert_eq!(harness.state, committed);
}

#[test]
fn a_memo_that_answers_202_lands_once_on_a_later_run() {
    let world = World::new();
    world.end("c1", "2026-11-21T11:40:00Z", SurveyMemos::Preparing);
    world.end("c2", "2026-11-21T11:41:00Z", SurveyMemos::Ready);
    // No longer held: gone, never owed.
    world.end("c3", "2026-11-21T11:42:00Z", SurveyMemos::Gone);
    let loaded = load(&documents(&[]));
    let mut harness = Harness::new(&world);

    let first = harness.run(&loaded, minutes(0));
    assert_eq!(first.statuses(), [pair("r2", "stored")]);
    assert_eq!(
        harness.owed(),
        [("c1".to_owned(), 1, "not_ready".to_owned())]
    );
    assert_eq!(first.retries()["owed"], 1);
    assert_eq!(first.retries()["pending"], 1);

    // Thirty seconds on, c1 waits out its backoff: no request for it.
    let early = harness.run(&loaded, TimeDelta::seconds(30));
    assert!(early.rows.is_empty());
    assert_eq!(world.listed("c1"), 1);

    // Two minutes on, the memo is ready: the retry reads the list again and lands the file.
    world.answer("c1", SurveyMemos::Ready);
    let late = harness.run(&loaded, minutes(2));
    assert_eq!(late.statuses(), [pair("r1", "stored")]);
    assert_eq!(world.listed("c1"), 2);
    assert_eq!(late.retries()["retried"], 1);
    assert_eq!(late.retries()["landed_late"], 1);
    assert_eq!(late.retries()["pending"], 0);
    assert!(harness.owed().is_empty(), "the set is empty once it landed");
    assert!(
        harness
            .state
            .values()
            .all(|state| state.get(owed_state_key(STREAM_KEY)).is_none()),
        "an empty set is not stored"
    );

    // Later runs ask for c1 no more, and its file was fetched once.
    let after = harness.run(&loaded, minutes(30));
    assert!(after.rows.is_empty());
    assert_eq!(world.listed("c1"), 2);
    assert_eq!(world.listed("c3"), 1, "a gone survey is never asked again");
    assert_eq!(
        world
            .media()
            .iter()
            .filter(|link| link.starts_with("r1?"))
            .count(),
        1
    );
    let objects = harness.objects.lock().unwrap();
    let landed = objects
        .iter()
        .filter(|(name, _)| name.ends_with("/c1/r1.webm"))
        .map(|(_, bytes)| bytes.as_slice())
        .collect::<Vec<_>>();
    assert_eq!(landed, [&b"webm-r1"[..]], "one object for the memo");
}

#[test]
fn an_expired_link_on_a_retry_reads_the_survey_memos_list_again_for_a_fresh_one() {
    let world = World::new();
    world.end("c1", "2026-11-21T11:40:00Z", SurveyMemos::Ready);
    // The first link has expired by the time it is fetched.
    world
        .media_status
        .lock()
        .unwrap()
        .insert("r1?sig=1".into(), 403);
    let loaded = load(&documents(&[]));
    let mut harness = Harness::new(&world);

    let first = harness.run(&loaded, minutes(0));
    assert_eq!(first.statuses(), [pair("r1", "expired")]);
    assert_eq!(harness.owed(), [("c1".to_owned(), 1, "expired".to_owned())]);

    let retry = harness.run(&loaded, minutes(2));
    assert_eq!(retry.statuses(), [pair("r1", "stored")]);
    assert_eq!(
        world.listed("c1"),
        2,
        "the retry lists the survey_memos again"
    );
    assert_eq!(
        world.media(),
        ["r1?sig=1", "r1?sig=2"],
        "with the fresh link"
    );
    assert_eq!(retry.retries()["landed_late"], 1);
    assert!(harness.owed().is_empty());
}

#[test]
fn a_link_that_is_missing_at_first_is_asked_for_again() {
    let world = World::new();
    world.end("c1", "2026-11-21T11:40:00Z", SurveyMemos::NoLink);
    let loaded = load(&documents(&[]));
    let mut harness = Harness::new(&world);
    let first = harness.run(&loaded, minutes(0));
    assert_eq!(first.statuses(), [pair("r1", "skipped")]);
    assert_eq!(harness.owed(), [("c1".to_owned(), 1, "no_url".to_owned())]);
    world.answer("c1", SurveyMemos::Ready);
    let retry = harness.run(&loaded, minutes(2));
    assert_eq!(retry.statuses(), [pair("r1", "stored")]);
    assert!(harness.owed().is_empty());
}

#[test]
fn a_retry_that_still_has_no_link_does_not_emit_duplicate_skipped_rows() {
    let world = World::new();
    world.end("c1", "2026-11-21T11:40:00Z", SurveyMemos::NoLink);
    let loaded = load(&documents(&[]));
    let mut harness = Harness::new(&world);

    let first = harness.run(&loaded, minutes(0));
    assert_eq!(first.statuses(), [pair("r1", "skipped")]);
    assert_eq!(harness.owed(), [("c1".to_owned(), 1, "no_url".to_owned())]);

    // Second attempt still returns no_url: partition stays owed, but no duplicate skipped row is emitted.
    let second = harness.run(&loaded, minutes(2));
    assert!(second.rows.is_empty());
    assert_eq!(harness.owed(), [("c1".to_owned(), 2, "no_url".to_owned())]);

    // Third attempt resolves with a URL: emits the stored row and clears the owed partition.
    world.answer("c1", SurveyMemos::Ready);
    let third = harness.run(&loaded, minutes(10));
    assert_eq!(third.statuses(), [pair("r1", "stored")]);
    assert_eq!(third.retries()["landed_late"], 1);
    assert!(harness.owed().is_empty());
}

#[test]
fn a_partition_that_never_gets_a_link_gives_up_at_max_attempts() {
    let world = World::new();
    world.end("c1", "2026-11-21T11:40:00Z", SurveyMemos::NoLink);
    let loaded = load(&documents(&[(
        "max_retries_per_run: 50",
        "max_retries_per_run: 50\n      max_attempts: 3",
    )]));
    let mut harness = Harness::new(&world);

    let first = harness.run(&loaded, minutes(0));
    assert_eq!(first.statuses(), [pair("r1", "skipped")]);
    assert_eq!(harness.owed(), [("c1".to_owned(), 1, "no_url".to_owned())]);

    let second = harness.run(&loaded, minutes(2));
    assert!(second.rows.is_empty());
    assert_eq!(harness.owed(), [("c1".to_owned(), 2, "no_url".to_owned())]);

    // The third read is the last one the limit allows: the partition leaves the set.
    let third = harness.run(&loaded, minutes(10));
    assert!(third.rows.is_empty());
    assert!(harness.owed().is_empty());
    assert_eq!(third.retries()["dropped"]["attempts"], 1);
    assert_eq!(third.retries()["landed_late"], 0);

    // Nothing is read for it again, even when a link appears later.
    world.answer("c1", SurveyMemos::Ready);
    let fourth = harness.run(&loaded, minutes(30));
    assert!(fourth.rows.is_empty());
    assert!(harness.owed().is_empty());
}

#[test]
fn an_empty_existing_file_without_a_link_is_owed_instead_of_reused() {
    let world = World::new();
    world.end("c1", "2026-11-21T11:40:00Z", SurveyMemos::NoLink);
    let loaded = load(&documents(&[]));
    let mut harness = Harness::new(&world);
    let name = "raw/survey-memos-retry-example/_files/survey_memos/c1/r1.webm";
    harness
        .objects
        .lock()
        .unwrap()
        .insert(name.to_owned(), Vec::new());

    let first = harness.run(&loaded, minutes(0));
    assert_eq!(first.statuses(), [pair("r1", "skipped")]);
    assert_eq!(harness.owed(), [("c1".to_owned(), 1, "no_url".to_owned())]);
    assert!(world.media().is_empty());
    assert!(harness.objects.lock().unwrap()[name].is_empty());

    let expired = harness.run(&loaded, TimeDelta::hours(24));
    assert_eq!(expired.retries()["dropped"]["retention"], 1);
    assert!(harness.owed().is_empty());
    assert!(harness.objects.lock().unwrap()[name].is_empty());
}

#[test]
fn a_survey_with_no_memo_after_the_retention_is_dropped_with_its_reason() {
    let world = World::new();
    world.end("c1", "2026-11-21T11:40:00Z", SurveyMemos::Preparing);
    let loaded = load(&documents(&[]));
    let mut harness = Harness::new(&world);
    harness.run(&loaded, minutes(0));
    // Each retry that is still not ready backs off further and keeps counting.
    let second = harness.run(&loaded, minutes(1));
    assert_eq!(second.retries()["retried"], 1);
    assert_eq!(
        harness.owed(),
        [("c1".to_owned(), 2, "not_ready".to_owned())]
    );
    let third = harness.run(&loaded, minutes(2));
    assert_eq!(
        third.retries()["retried"],
        0,
        "not due before two more minutes"
    );
    assert_eq!(third.retries()["pending"], 1);
    harness.run(&loaded, minutes(3));
    assert_eq!(
        harness.owed(),
        [("c1".to_owned(), 3, "not_ready".to_owned())]
    );
    let listed = world.listed("c1");

    // A day after it was first seen, it is dropped before any request and counted.
    let expired = harness.run(&loaded, TimeDelta::hours(24));
    assert_eq!(
        world.listed("c1"),
        listed,
        "no request for a dropped survey"
    );
    assert_eq!(expired.retries()["dropped"]["retention"], 1);
    assert_eq!(expired.retries()["pending"], 0);
    assert!(harness.owed().is_empty());
    let again = harness.run(&loaded, TimeDelta::hours(25));
    assert!(again.retries().is_null());
    assert_eq!(world.listed("c1"), listed);
}

#[test]
fn a_run_that_dies_before_its_commit_keeps_the_owed_set_it_started_from() {
    let world = World::new();
    world.end("c1", "2026-11-21T11:40:00Z", SurveyMemos::Preparing);
    let loaded = load(&documents(&[]));
    let mut harness = Harness::new(&world);
    harness.run(&loaded, minutes(0));
    let committed = harness.state.clone();

    // The memo is ready: the retry lands the file, then the run dies before its commit.
    world.answer("c1", SurveyMemos::Ready);
    let error = harness
        .run_failing(&loaded, minutes(2), true)
        .err()
        .expect("the page fails");
    assert_eq!(error, ExecutionError::Sink);
    assert_eq!(harness.state, committed, "a failed run hands on nothing");
    assert_eq!(
        harness.owed(),
        [("c1".to_owned(), 1, "not_ready".to_owned())]
    );
    assert_eq!(world.media(), ["r1?sig=2"]);

    // The next run retries c1 from the set the last commit holds: the file is in place, so it is
    // reused with no file request, and the row lands once.
    let next = harness.run(&loaded, minutes(3));
    assert_eq!(next.statuses(), [pair("r1", "reused")]);
    assert_eq!(world.media(), ["r1?sig=2"], "the file was fetched once");
    assert_eq!(next.retries()["landed_late"], 1);
    assert!(harness.owed().is_empty());
    let after = harness.run(&loaded, minutes(10));
    assert!(after.rows.is_empty(), "no duplicate row");
}

#[test]
fn the_retry_pass_keeps_to_its_cap_and_to_the_request_budget() {
    let world = World::new();
    for (index, minute) in (1..=5).zip(40..) {
        world.end(
            &format!("c{index}"),
            &format!("2026-11-21T11:{minute}:00Z"),
            SurveyMemos::Preparing,
        );
    }
    let loaded = load(&documents(&[(
        "max_retries_per_run: 50",
        "max_retries_per_run: 2",
    )]));
    let mut harness = Harness::new(&world);
    let first = harness.run(&loaded, minutes(0));
    assert_eq!(first.retries()["owed"], 5);

    let capped = harness.run(&loaded, minutes(2));
    assert_eq!(capped.retries()["retried"], 2);
    assert_eq!(capped.retries()["postponed"], 3);
    assert_eq!(capped.retries()["pending"], 5);
    let asked = (1..=5)
        .filter(|index| world.listed(&format!("c{index}")) == 2)
        .count();
    assert_eq!(asked, 2, "two surveys were asked again");

    // A run whose request budget leaves too few requests for one retry and all the HTTP retries it
    // may need reads no owed partition, and still succeeds.
    let before = world.requests.load(Ordering::Relaxed);
    harness.limits.requests = 3;
    let tight = harness.run(&loaded, minutes(3));
    assert_eq!(
        world.requests.load(Ordering::Relaxed) - before,
        1,
        "the parent only"
    );
    assert_eq!(tight.retries()["retried"], 0);
    assert_eq!(tight.retries()["postponed"], 3);
    assert_eq!(harness.owed().len(), 5, "nothing is lost");
}

#[test]
fn removing_partition_retry_drops_the_committed_set_and_counts_it() {
    let world = World::new();
    world.end("c1", "2026-11-21T11:40:00Z", SurveyMemos::Preparing);
    let mut harness = Harness::new(&world);
    harness.run(&load(&documents(&[])), minutes(0));
    assert_eq!(harness.owed().len(), 1);
    let disabled = load(&documents(&[(
        "    partition_retry:\n      retention: PT24H\n      max_retries_per_run: 50\n",
        "",
    )]));
    let ran = harness.run(&disabled, minutes(5));
    assert_eq!(ran.retries()["dropped"]["disabled"], 1);
    assert!(harness.owed().is_empty());
    assert_eq!(world.listed("c1"), 1);
}

#[derive(Default)]
struct Recorder(Mutex<Vec<(String, &'static str, u64)>>);

impl RequestObserver for Recorder {
    fn attempt_finished(&self, _: &str, _: StatusClass, _: Duration) {}
    fn retry_scheduled(&self, _: &str, _: RetryReason, _: RetryAttempt) {}
    fn backoff_waited(&self, _: &str, _: Duration) {}
    fn partition_retries(&self, stream: &str, outcome: &'static str, count: u64) {
        self.0
            .lock()
            .unwrap()
            .push((stream.to_owned(), outcome, count));
    }
}

#[test]
fn the_metrics_count_each_retry_outcome_by_stream() {
    let world = World::new();
    world.end("c1", "2026-11-21T11:40:00Z", SurveyMemos::Preparing);
    let mut loaded = load(&documents(&[]));
    let recorder = Arc::new(Recorder::default());
    loaded
        .plan
        .set_request_observer(Some(recorder.clone() as Arc<dyn RequestObserver>));
    let mut harness = Harness::new(&world);
    harness.run(&loaded, minutes(0));
    world.answer("c1", SurveyMemos::Ready);
    harness.run(&loaded, minutes(2));
    assert_eq!(
        *recorder.0.lock().unwrap(),
        [
            ("survey_memos".to_owned(), "owed", 1),
            ("survey_memos".to_owned(), "retried", 1),
            ("survey_memos".to_owned(), "landed_late", 1),
        ]
    );
}

#[test]
fn partition_retry_is_refused_on_a_stream_it_does_not_cover() {
    common::register_objects();
    // A stream with no parent.
    let path = documents(&[("sync_mode: incremental", "sync_mode: full_refresh")]);
    let error = runnel_core::load_connection(&path, runnel_core::LoadScope::All, None)
        .err()
        .expect("refused")
        .to_string();
    assert!(
        error.contains("RNL-PARTITION-RETRY-UNSUPPORTED [connection]"),
        "{error}"
    );
    assert!(error.contains("/streams/0/partition_retry"), "{error}");
    let path = documents(&[("retention: PT24H", "retention: P30D")]);
    let error = runnel_core::load_connection(&path, runnel_core::LoadScope::All, None)
        .err()
        .expect("refused")
        .to_string();
    assert!(
        error.contains("RNL-PARTITION-RETRY-CONFIG-INVALID [connection]"),
        "{error}"
    );
    assert!(
        error.contains("/streams/0/partition_retry/retention"),
        "{error}"
    );
}

#[test]
fn cold_transcodes_are_reprobed_before_the_owed_ledger_can_overflow() {
    let loaded = load(&documents(&[
        (
            "retention: PT24H",
            "retention: PT24H\n      accepted_reprobe: PT2S",
        ),
        ("max_files_per_run: 100", "max_files_per_run: 300"),
    ]));
    let world = World::new();
    for number in 0..220 {
        world.end(
            &format!("cold-{number}"),
            "2026-11-21T11:40:00Z",
            SurveyMemos::Cold,
        );
    }
    world.end(
        "outside-retention",
        "2026-11-21T11:40:00Z",
        SurveyMemos::Preparing,
    );
    let mut harness = Harness::new(&world);
    harness.limits.requests = 1000;
    harness.limits.pages = 1000;
    let ran = harness.run(&loaded, TimeDelta::zero());
    assert_eq!(ran.rows.len(), 220);
    assert_eq!(world.media().len(), 220);
    assert_eq!(world.listed("outside-retention"), 2);
    assert_eq!(
        harness.owed(),
        [("outside-retention".into(), 1, "not_ready".into())]
    );
    assert_eq!(ran.retries()["pending"], 1);
    assert!(ran.retries()["dropped"].is_null());
}
