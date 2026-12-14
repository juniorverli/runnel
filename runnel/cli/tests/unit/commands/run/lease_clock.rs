//! The lease under a controlled clock. A run that dies holding its lease, a writer that outlives
//! its lease while another run takes over, a long run that renews, and a recovery that is itself
//! interrupted, each driven in the process on a clock the test sets, so no test waits for the 90 s
//! lease. The commit store is the in-memory `Store`; "dies" means every pointer write after a
//! chosen one changes nothing, which is what the store sees of a killed process.
//!
//! One wall-clock case remains in `tests/audit_regression/failures.rs`
//! (`full_every_killed_run_recovers_after_the_lease_without_loss`): it kills the real binary and waits
//! the real lease, which no clock injected here can replace.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
use super::*;
use runnel_core::commit::{
    CommitControlPort, CommitPointer, RunFailure, RunManifest, TerminalStatus,
};

/// The stream key of the first stream, as the commit pointer names it.
const ITEMS: &str = "[null,\"items\"]";

/// A clock the test moves. `sleep` moves it too, so a retry wait costs virtual time, never real time.
#[derive(Clone)]
struct Virtual(SharedTime);

impl Clock for Virtual {
    fn now(&self) -> DateTime<Utc> {
        *self.0.lock().unwrap()
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, duration: Duration) {
        *self.0.lock().unwrap() += chrono::Duration::from_std(duration).unwrap();
    }
    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        Some(Box::new(self.clone()))
    }
}

fn shared_time() -> SharedTime {
    std::sync::Arc::new(std::sync::Mutex::new(FixedClock.now()))
}

fn now_of(time: &SharedTime) -> DateTime<Utc> {
    *time.lock().unwrap()
}

/// Put the clock `seconds` after `origin`.
fn set_clock(time: &SharedTime, origin: DateTime<Utc>, seconds: i64) {
    *time.lock().unwrap() = origin + chrono::Duration::seconds(seconds);
}

/// The production object-run policy: a 90 s lease, renewed while the run works, 2 s of clock skew.
fn policy() -> runnel_core::commit::LeasePolicy {
    runnel_core::commit::gcs_run_lease_policy(600).unwrap()
}

/// A loaded pipeline of full-refresh append streams, one per name, each read by one request.
struct Project {
    _fixture: FixtureDir,
    loaded: runnel_core::ValidatedConfiguration,
}

fn project(names: &[&str]) -> Project {
    let fixture = FixtureDir::new();
    let streams: Vec<_> = names
        .iter()
        .map(|name| {
            serde_json::json!({
                "type":"DeclarativeStream", "name":name,
                "retriever":{"type":"SimpleRetriever",
                    "requester":{"type":"HttpRequester","url":format!("https://example.invalid/{name}")},
                    "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
                "schema_loader":{"type":"InlineSchemaLoader","schema":{
                    "type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}}
            })
        })
        .collect();
    let source = serde_json::json!({
        "type":"DeclarativeSource", "version":"7.28.0",
        "check":{"type":"CheckStream","stream_names":[names[0]]},
        "streams":streams
    });
    let source = fixture.write("manifest.json", &source.to_string());
    let pipeline_text = names
        .iter()
        .fold(String::from("id: synthetic\nstreams:\n"), |text, name| {
            text + &format!("  - name: {name}\n    sync_mode: full_refresh\n")
        });
    let pipeline = fixture.write("pipeline.yaml", &pipeline_text);
    let destination = fixture.write(
        "destination.yaml",
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n",
    );
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    Project {
        _fixture: fixture,
        loaded,
    }
}

fn one_row() -> HttpResponse {
    HttpResponse {
        status: 200,
        headers: Default::default(),
        body: br#"{"items":[{"id":1}]}"#.to_vec(),
    }
}

/// Every request answers one row.
struct Rows;
impl HttpPort for Rows {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert!(request.url.starts_with("https://example.invalid/"));
        Ok(one_row())
    }
}

/// A source that must not be reached: a refused run never extracts.
struct NoSource;
impl HttpPort for NoSource {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        panic!("a refused run must not reach the source")
    }
}

type Finished = Result<(RunManifest, bool), RunFailure>;

fn attempt(
    project: &Project,
    store: &Store,
    run: &str,
    attempt: &str,
    http: &mut impl HttpPort,
    time: &SharedTime,
) -> Finished {
    let mut control = store.clone();
    run_with_ports(
        &project.loaded,
        run,
        attempt,
        "test-worker",
        &Limits::default(),
        store.clone(),
        &mut control,
        http,
        &mut NoSecrets,
        &mut Virtual(time.clone()),
        &runnel_core::execution::NeverCancelled,
        policy(),
    )
}

#[track_caller]
fn assert_succeeded(result: &Finished, context: &str) {
    match result {
        Ok((manifest, false)) => assert_eq!(
            manifest.status,
            TerminalStatus::Succeeded,
            "{context}: {manifest:?}"
        ),
        Ok((_, true)) => panic!("{context}: the outcome was reused, not executed"),
        Err(failure) => panic!("{context}: the run failed with {}", failure.safe_code()),
    }
}

/// The run was refused because another one holds the pipeline.
#[track_caller]
fn assert_refused_as_active(result: &Finished, context: &str) {
    match result {
        Err(failure) => assert_eq!(failure.safe_code(), "pipeline_active", "{context}"),
        Ok((manifest, _)) => panic!("{context}: the run was admitted: {manifest:?}"),
    }
}

fn pointer(store: &Store) -> CommitPointer {
    let mut control = store.clone();
    serde_json::from_slice(
        &control
            .read(
                "pipelines/synthetic/commit-pointer.json",
                Duration::from_secs(5),
            )
            .unwrap()
            .unwrap()
            .bytes,
    )
    .unwrap()
}

fn view_objects(pointer: &CommitPointer, stream: &str) -> usize {
    pointer
        .streams
        .get(stream)
        .map_or(0, |view| view.objects.len())
}

/// From now on the store ignores every pointer write after the next `writes`: a dead process.
fn die_after(store: &Store, writes: usize) {
    let mut control = store.control.lock().unwrap();
    control.dead_after_cas = Some(control.cas_calls + writes);
}

fn revive(store: &Store) {
    store.control.lock().unwrap().dead_after_cas = None;
}

/// A run that dies right after its claim holds the pipeline until its lease ends: another run, with
/// the same key or another, is refused inside the lease and plus the tolerated skew, and after it
/// the same key completes, then a new key, with the view of the first run never touched in between.
#[cfg(feature = "airbyte-import")]
#[test]
fn a_run_that_dies_holding_the_lease_blocks_others_until_the_lease_and_skew_end() {
    let project = project(&["items"]);
    let store = Store::default();
    let time = shared_time();
    assert_succeeded(
        &attempt(&project, &store, "seed", "attempt-0", &mut Rows, &time),
        "the first run",
    );
    assert_eq!(view_objects(&pointer(&store), ITEMS), 1);

    let claimed_at = now_of(&time);
    die_after(&store, 1);
    let _ = attempt(&project, &store, "run-1", "attempt-1", &mut Rows, &time);
    revive(&store);
    let held = pointer(&store);
    assert!(
        held.active_run.is_some(),
        "the dead run still holds the lease"
    );
    assert_eq!(
        view_objects(&held, ITEMS),
        1,
        "the dead run published nothing"
    );

    // 90 s lease plus 2 s of tolerated skew: 91 s after the claim the lease still holds.
    for (seconds, run, key) in [
        (10, "run-1", "attempt-2"),
        (60, "run-2", "attempt-3"),
        (91, "run-1", "attempt-4"),
    ] {
        set_clock(&time, claimed_at, seconds);
        assert_refused_as_active(
            &attempt(&project, &store, run, key, &mut NoSource, &time),
            &format!("{seconds} s after the claim"),
        );
        assert_eq!(view_objects(&pointer(&store), ITEMS), 1);
    }

    // At 93 s it is over: the same key completes, and a new key follows.
    set_clock(&time, claimed_at, 93);
    assert_succeeded(
        &attempt(&project, &store, "run-1", "attempt-5", &mut Rows, &time),
        "the same key after the lease",
    );
    assert_eq!(view_objects(&pointer(&store), ITEMS), 2);
    assert_succeeded(
        &attempt(&project, &store, "run-2", "attempt-6", &mut Rows, &time),
        "a new key",
    );
    let end = pointer(&store);
    assert_eq!(view_objects(&end, ITEMS), 3);
    assert!(end.active_run.is_none());
}

/// The source of a run that is overtaken: while it reads, the clock moves past its lease and
/// another run takes over the pipeline and commits.
struct Overtaken<'a> {
    project: &'a Project,
    store: Store,
    time: SharedTime,
    claimed_at: DateTime<Utc>,
    takeover: Option<Finished>,
}

impl HttpPort for Overtaken<'_> {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        if self.takeover.is_none() {
            set_clock(&self.time, self.claimed_at, 100);
            let (project, store, time) = (self.project, self.store.clone(), self.time.clone());
            self.takeover = Some(attempt(
                project,
                &store,
                "run-2",
                "attempt-b",
                &mut Rows,
                &time,
            ));
        }
        Ok(one_row())
    }
}

/// A writer whose clock passes the end of its lease while it extracts, with another run taking over
/// and committing meanwhile, commits nothing when it resumes: the view stays the takeover's.
#[cfg(feature = "airbyte-import")]
#[test]
fn a_writer_overtaken_past_its_lease_commits_nothing_when_it_resumes() {
    let project = project(&["items"]);
    let store = Store::default();
    let time = shared_time();
    assert_succeeded(
        &attempt(&project, &store, "seed", "attempt-0", &mut Rows, &time),
        "the first run",
    );
    let mut zombie = Overtaken {
        project: &project,
        store: store.clone(),
        time: time.clone(),
        claimed_at: now_of(&time),
        takeover: None,
    };
    let result = attempt(&project, &store, "run-1", "attempt-a", &mut zombie, &time);

    let takeover = zombie
        .takeover
        .expect("the takeover ran while the writer extracted");
    assert_succeeded(&takeover, "the takeover");
    match &result {
        Err(failure) => assert_eq!(failure.safe_code(), "lease_lost"),
        Ok((manifest, _)) => assert_ne!(
            manifest.status,
            TerminalStatus::Succeeded,
            "the overtaken writer published: {manifest:?}"
        ),
    }
    let end = pointer(&store);
    // The first run's object and the takeover's: the overtaken writer added none.
    assert_eq!(view_objects(&end, ITEMS), 2);
    assert!(end.active_run.is_none(), "no lease is left behind");

    set_clock(&time, zombie.claimed_at, 200);
    assert_succeeded(
        &attempt(&project, &store, "run-3", "attempt-c", &mut Rows, &time),
        "a later run",
    );
    assert_eq!(view_objects(&pointer(&store), ITEMS), 3);
}

/// The source of a run that lasts longer than its lease: each request takes `step`, and at the
/// third a rival run asks for the pipeline.
struct SlowPages<'a> {
    project: &'a Project,
    store: Store,
    time: SharedTime,
    step: chrono::Duration,
    requests: usize,
    rival: Option<Finished>,
}

impl HttpPort for SlowPages<'_> {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.requests += 1;
        *self.time.lock().unwrap() += self.step;
        if self.requests == 3 {
            let (project, store, time) = (self.project, self.store.clone(), self.time.clone());
            self.rival = Some(attempt(
                project,
                &store,
                "rival",
                "attempt-r",
                &mut NoSource,
                &time,
            ));
        }
        Ok(one_row())
    }
}

/// A run of 140 s (four requests of 35 s) outlives the 90 s lease by renewing it: a rival at 105 s is
/// refused, and the long run commits every stream.
#[cfg(feature = "airbyte-import")]
#[test]
fn a_run_longer_than_the_lease_renews_it_and_keeps_others_out() {
    let project = project(&["s1", "s2", "s3", "s4"]);
    let store = Store::default();
    let time = shared_time();
    let started = now_of(&time);
    let mut source = SlowPages {
        project: &project,
        store: store.clone(),
        time: time.clone(),
        step: chrono::Duration::seconds(35),
        requests: 0,
        rival: None,
    };
    let result = attempt(&project, &store, "long", "attempt-l", &mut source, &time);

    assert_succeeded(&result, "the long run");
    assert!(
        now_of(&time) - started >= chrono::Duration::seconds(140),
        "the run took the clock past the lease"
    );
    let rival = source
        .rival
        .expect("the rival asked while the long run extracted");
    assert_refused_as_active(&rival, "the rival at 105 s");
    let end = pointer(&store);
    assert!(end.active_run.is_none());
    assert_eq!(end.streams.len(), 4);
    for stream in ["s1", "s2", "s3", "s4"] {
        assert_eq!(
            view_objects(&end, &format!("[null,\"{stream}\"]")),
            1,
            "{stream}"
        );
    }
}

/// Recovery that is itself interrupted. After the lease of a dead run, the next attempt dies right
/// after its first pointer write, which records the old attempt as ended and frees the lease; the
/// attempt after it runs at once, with no further wait, and completes the run.
#[cfg(feature = "airbyte-import")]
#[test]
fn a_recovery_interrupted_after_it_freed_the_lease_does_not_wait_again() {
    let project = project(&["items"]);
    let store = Store::default();
    let time = shared_time();
    assert_succeeded(
        &attempt(&project, &store, "seed", "attempt-0", &mut Rows, &time),
        "the first run",
    );
    let claimed_at = now_of(&time);
    die_after(&store, 1);
    let _ = attempt(&project, &store, "run-1", "attempt-1", &mut Rows, &time);
    revive(&store);

    set_clock(&time, claimed_at, 95);
    die_after(&store, 1);
    let _ = attempt(&project, &store, "run-1", "attempt-2", &mut Rows, &time);
    revive(&store);
    let freed = pointer(&store);
    assert!(
        freed.active_run.is_none(),
        "the recovery's first write freed the lease"
    );
    assert_eq!(view_objects(&freed, ITEMS), 1, "nothing was published");

    set_clock(&time, claimed_at, 96);
    assert_succeeded(
        &attempt(&project, &store, "run-1", "attempt-3", &mut Rows, &time),
        "the attempt after the interrupted recovery",
    );
    assert_eq!(view_objects(&pointer(&store), ITEMS), 2);
    assert_succeeded(
        &attempt(&project, &store, "run-2", "attempt-4", &mut Rows, &time),
        "a new key",
    );
    assert_eq!(view_objects(&pointer(&store), ITEMS), 3);
}
