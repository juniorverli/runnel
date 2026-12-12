//! A full refresh that continues: pages a run staged survive its end, the next attempt asks for
//! the page after the last one saved, and the published data is exactly the source's, once.
use super::*;
use crate::commit::{
    CommitError, CommitPointer, CommittedRun, LeasePolicy, RunInspection, TerminalStatus,
    VersionedObject,
};
use std::cell::RefCell;
use std::panic::{AssertUnwindSafe, catch_unwind};

const PAGES: usize = 6;
const PER_PAGE: u64 = 10;
const POINTER: &str = "connections/test/commit-pointer.json";

/// The objects every attempt staged, by path: what a reader of the bucket would find.
type Storage = Rc<RefCell<BTreeMap<String, Vec<u64>>>>;

/// The generated identity (`_runnel_raw_id`) each record id was mapped to, last write wins.
type RawIds = Rc<RefCell<BTreeMap<u64, String>>>;

thread_local! {
    static RAW_IDS: RawIds = RawIds::default();
}

/// A source of `PAGES` pages of `PER_PAGE` records, paginated by an `after` token.
struct Source {
    /// The `after` token of each request, in order (`None` for the first page).
    tokens: Vec<Option<String>>,
    /// A request that panics (an instance that stopped) or answers with a status.
    panic_on: Option<usize>,
    status_from: Option<(usize, u16)>,
    served: usize,
}

impl Source {
    fn new() -> Self {
        Self {
            tokens: Vec::new(),
            panic_on: None,
            status_from: None,
            served: 0,
        }
    }

    fn crashing_on(mut self, request: usize) -> Self {
        self.panic_on = Some(request);
        self
    }

    fn failing_from(mut self, request: usize, status: u16) -> Self {
        self.status_from = Some((request, status));
        self
    }
}

impl HttpPort for Source {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let token = url::Url::parse(&request.url)
            .unwrap()
            .query_pairs()
            .find(|(key, _)| key == "after")
            .map(|(_, value)| value.into_owned());
        let number = self.tokens.len();
        self.tokens.push(token.clone());
        if self.panic_on == Some(number) {
            panic!("the instance stopped");
        }
        if let Some((from, status)) = self.status_from
            && number >= from
        {
            self.served += 1;
            return Ok(HttpResponse {
                status,
                headers: BTreeMap::new(),
                body: b"{}".to_vec(),
            });
        }
        let page = token.as_deref().map_or(0, |token| {
            token.trim_start_matches('t').parse::<usize>().unwrap()
        });
        let items: Vec<Value> = (0..PER_PAGE)
            .map(|offset| json!({"id": page as u64 * PER_PAGE + offset}))
            .collect();
        let next = (page + 1 < PAGES).then(|| format!("t{}", page + 1));
        self.served += 1;
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({"items": items, "next": next})).unwrap(),
        })
    }
}

/// Stages every page as one object, as a sink that confirms pages does.
struct PageSink {
    run: String,
    attempt: String,
    storage: Storage,
    buffered: Vec<u64>,
    parts: usize,
    /// Objects handed over by `take_confirmed_page_objects` (the final output excludes them).
    confirms: bool,
    fail_take_on: Option<usize>,
    takes: usize,
}

impl PageSink {
    fn new(run: &str, attempt: &str, storage: &Storage) -> Self {
        Self {
            run: run.into(),
            attempt: attempt.into(),
            storage: Rc::clone(storage),
            buffered: Vec::new(),
            parts: 0,
            confirms: true,
            fail_take_on: None,
            takes: 0,
        }
    }

    fn stage(&mut self) -> Option<crate::commit::ObjectRef> {
        if self.buffered.is_empty() {
            return None;
        }
        let path = format!(
            "staging/test/{}/{}/stream-00000/part-{:05}.avro",
            self.run, self.attempt, self.parts
        );
        self.parts += 1;
        let ids = std::mem::take(&mut self.buffered);
        let object = crate::commit::ObjectRef {
            path: path.clone(),
            generation: 1,
            sha256: "c".repeat(64),
            bytes: ids.len() as u64 * 10,
            records: ids.len() as u64,
        };
        self.storage.borrow_mut().insert(path, ids);
        Some(object)
    }
}

impl RecordSink for PageSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        RAW_IDS.with(|raw| {
            for record in records {
                if let Some(identity) = record.get("_runnel_raw_id").and_then(Value::as_str) {
                    raw.borrow_mut()
                        .insert(record["id"].as_u64().unwrap(), identity.to_owned());
                }
            }
        });
        self.buffered
            .extend(records.iter().map(|record| record["id"].as_u64().unwrap()));
        Ok(())
    }

    fn confirms_pages(&self) -> bool {
        self.confirms
    }

    fn take_confirmed_page_objects(
        &mut self,
        _: usize,
    ) -> Result<Option<Vec<crate::commit::ObjectRef>>> {
        self.takes += 1;
        if self.fail_take_on == Some(self.takes) {
            return Err(ExecutionError::Sink);
        }
        Ok(Some(self.stage().into_iter().collect()))
    }
}

impl CompletingRecordSink for PageSink {
    fn finish(mut self) -> Result<Vec<crate::commit::ObjectRef>> {
        Ok(self.stage().into_iter().collect())
    }
}

/// A clock the test moves between attempts; elapsed time is per attempt.
#[derive(Clone)]
struct Clockwork {
    seconds: Rc<Cell<i64>>,
    elapsed: Duration,
}

impl Clock for Clockwork {
    fn now(&self) -> DateTime<Utc> {
        parse_datetime("2026-09-27T00:00:00Z").unwrap()
            + chrono::Duration::seconds(self.seconds.get())
    }
    fn elapsed(&self) -> Duration {
        self.elapsed
    }
    fn sleep(&mut self, duration: Duration) {
        self.elapsed += duration;
    }
}

/// A control store that can refuse the n-th write to a path.
#[derive(Default)]
struct Store {
    inner: CommitStore,
    /// Fail the `n`-th compare-and-swap (1-based) of a path containing the text, and the
    /// `count - 1` ones after it.
    fail_cas: Option<(String, usize, usize)>,
    cas_seen: usize,
    /// Refuse to create any object whose path contains the text.
    fail_create: Option<String>,
}

impl crate::commit::CommitControlPort for Store {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> std::result::Result<Option<VersionedObject>, CommitError> {
        self.inner.read(path, timeout)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<u64, CommitError> {
        if self
            .fail_create
            .as_deref()
            .is_some_and(|needle| path.contains(needle))
        {
            return Err(CommitError::StoreFailure);
        }
        self.inner.create_immutable(path, bytes, timeout)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<crate::commit::CasResult, CommitError> {
        if let Some((needle, nth, count)) = &self.fail_cas
            && path.contains(needle.as_str())
        {
            self.cas_seen += 1;
            if (*nth..nth + count).contains(&self.cas_seen) {
                return Err(CommitError::StoreFailure);
            }
        }
        self.inner.compare_and_swap(path, expected, bytes, timeout)
    }
    fn verify_output(
        &mut self,
        object: &crate::commit::ObjectRef,
        timeout: Duration,
    ) -> std::result::Result<(), CommitError> {
        self.inner.verify_output(object, timeout)
    }
}

struct Harness {
    plan: ExecutionPlan,
    control: Store,
    storage: Storage,
    clock: Rc<Cell<i64>>,
}

fn policy() -> LeasePolicy {
    LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap()
}

fn cursor_plan(mode: WriteMode, resume: bool, mutate: impl FnOnce(&mut Value)) -> ExecutionPlan {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{"type":"CursorPagination","cursor_value":"{{ response.next }}"},
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"after"}
    });
    mutate(&mut source);
    let schema = json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}});
    let mapper = crate::mapping::Mapper::compile(&schema, "avro").unwrap();
    let mut plan = compile_with_mapper(
        &source,
        &connection,
        Some(mapper),
        Some(DestinationConfig {
            date_partitioning: None,
            bucket: "test-bucket".into(),
            prefix: String::new(),
            format: DestinationFormat::Avro,
            write_mode: mode,
            schema,
            stream_schemas: Default::default(),
            stream_overrides: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: crate::execution::Compression::Default,
            reject_empty_overwrite: false,
        }),
    )
    .unwrap();
    if resume {
        plan.set_continuation(ContinuationPolicy::from_seconds(3600))
            .unwrap();
    }
    plan
}

impl Harness {
    fn new(mode: WriteMode) -> Self {
        Self::with_plan(cursor_plan(mode, true, |_| {}))
    }

    fn with_plan(plan: ExecutionPlan) -> Self {
        Self {
            plan,
            control: Store::default(),
            storage: Storage::default(),
            clock: Rc::new(Cell::new(0)),
        }
    }

    fn clock(&self) -> Clockwork {
        Clockwork {
            seconds: Rc::clone(&self.clock),
            elapsed: Duration::ZERO,
        }
    }

    fn advance(&self, seconds: i64) {
        self.clock.set(self.clock.get() + seconds);
    }

    fn attempt_with(
        &mut self,
        run: &str,
        attempt: &str,
        http: &mut Source,
        sink: PageSink,
    ) -> std::result::Result<CommittedExecution, CommittedExecutionError> {
        let mut clock = self.clock();
        self.plan.execute_and_commit_selected_streams(
            &mut self.control,
            "test",
            run.into(),
            attempt.into(),
            "worker",
            policy(),
            &NeverCancelled,
            http,
            &mut Secrets::default(),
            &mut clock,
            sink,
            &Limits::default(),
            &BTreeMap::new(),
        )
    }

    fn attempt(
        &mut self,
        run: &str,
        attempt: &str,
        http: &mut Source,
    ) -> std::result::Result<CommittedExecution, CommittedExecutionError> {
        let sink = PageSink::new(run, attempt, &self.storage);
        self.attempt_with(run, attempt, http, sink)
    }

    /// The attempt's instance stops mid-run: no outcome is written, the lease just lapses.
    fn crash(&mut self, run: &str, attempt: &str, http: &mut Source) {
        let outcome = catch_unwind(AssertUnwindSafe(|| self.attempt(run, attempt, http)));
        assert!(outcome.is_err(), "the attempt should have been stopped");
        self.advance(3600 / 2);
        let after_expiry = self.clock().now() + chrono::Duration::seconds(300);
        crate::commit::recover_expired_run(
            &mut self.control,
            "test",
            after_expiry,
            Duration::from_secs(1),
        )
        .unwrap();
    }

    /// The stream's key in the pointer.
    fn key(&self) -> String {
        self.plan.selected_stream_keys()[0].clone()
    }

    fn pointer(&self) -> CommitPointer {
        serde_json::from_slice(&self.control.inner.objects[POINTER].bytes).unwrap()
    }

    /// The ids of the published view, in object order.
    fn published(&self) -> Vec<u64> {
        let storage = self.storage.borrow();
        self.pointer().streams[&self.key()]
            .objects
            .iter()
            .flat_map(|object| storage[&object.path].clone())
            .collect()
    }

    fn history_of(&self, run: &str) -> Vec<CommittedRun> {
        self.pointer()
            .history
            .into_iter()
            .filter(|entry| entry.run_id == run)
            .collect()
    }
}

fn all_ids() -> Vec<u64> {
    (0..PAGES as u64 * PER_PAGE).collect()
}

fn token(number: usize) -> Option<String> {
    Some(format!("t{number}"))
}

#[test]
fn a_crash_after_confirmed_pages_resumes_at_the_next_token_and_publishes_each_page_once() {
    let mut harness = Harness::new(WriteMode::Overwrite);
    // An earlier generation is visible, and stays so while the replacement is paused.
    harness
        .attempt("run-0", "attempt-0", &mut Source::new())
        .unwrap();
    let before = harness.pointer().streams[&harness.key()].clone();
    assert_eq!(harness.published(), all_ids());

    // Pages 0 to 2 are read; the fourth request (page 3) stops the instance.
    let mut first = Source::new().crashing_on(3);
    harness.crash("run-1", "attempt-a", &mut first);
    assert_eq!(first.tokens, [None, token(1), token(2), token(3)]);
    assert_eq!(
        harness.pointer().streams[&harness.key()],
        before,
        "the previous generation stays visible until the replacement completes"
    );
    assert!(harness.pointer().active_run.is_none());
    assert!(
        harness.history_of("run-1").is_empty(),
        "nothing of the paused replacement was published"
    );

    // The same run, a new attempt: it starts after the last page saved, not at the first.
    let mut second = Source::new();
    let done = harness.attempt("run-1", "attempt-b", &mut second).unwrap();
    assert_eq!(second.tokens, [token(3), token(4), token(5)]);
    assert_eq!(
        harness.published(),
        all_ids(),
        "exact data, every page once"
    );
    let report = &done.outcome.continuation.streams[&harness.key()];
    assert_eq!(report.restart_reason, None);
    assert!(report.resumed);
    assert_eq!(
        (report.carried_pages, report.carried_records),
        (3, 3 * PER_PAGE)
    );
    assert_eq!(report.attempts, 2);

    let pointer = harness.pointer();
    assert!(
        pointer.continuations.is_empty(),
        "the publication ends the generation"
    );
    assert_eq!(
        pointer.schema_version,
        crate::commit::POINTER_SCHEMA_VERSION
    );
    // The pages of both attempts are the view, each under the attempt that staged it.
    let paths: Vec<_> = pointer.streams[&harness.key()]
        .objects
        .iter()
        .map(|object| object.path.split('/').nth(3).unwrap().to_owned())
        .collect();
    assert_eq!(
        paths,
        [
            "attempt-a",
            "attempt-a",
            "attempt-a",
            "attempt-b",
            "attempt-b",
            "attempt-b"
        ]
    );
    // Each attempt kept its own outcome: the crashed one expired, the second succeeded.
    let manifest = crate::commit::read_run_manifest(
        &mut harness.control,
        "test",
        "run-1",
        Duration::from_secs(1),
    )
    .unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(manifest.attempt_id, "attempt-b");
    assert_eq!(manifest.counts.records, all_ids().len() as u64);
    assert_eq!(manifest.outputs.len(), 6);
    // The durable manifest says the run continued, with counters and nothing else.
    let summary = &manifest.continuation[&harness.key()];
    assert!(summary.resumed);
    assert_eq!(
        (
            summary.carried_pages,
            summary.carried_records,
            summary.attempts
        ),
        (3, 30, 2)
    );
    let encoded = serde_json::to_string(&manifest).unwrap();
    assert!(
        !encoded.contains("\"t3\""),
        "no pagination token in the manifest"
    );
    // The run before it started a generation of its own, and carried nothing.
    let first = crate::commit::read_run_manifest(
        &mut harness.control,
        "test",
        "run-0",
        Duration::from_secs(1),
    )
    .unwrap();
    let fresh = &first.continuation[&harness.key()];
    assert!(!fresh.resumed && fresh.carried_pages == 0 && fresh.attempts == 1);
}

#[test]
fn a_transient_source_failure_continues_in_a_later_run_without_rewriting_history() {
    let mut harness = Harness::new(WriteMode::Append);
    // Pages 0 to 2 read, then the source answers 503 until the retries are spent.
    let mut first = Source::new().failing_from(3, 503);
    let failure = harness.attempt("run-1", "attempt-a", &mut first);
    assert!(matches!(
        failure,
        Err(CommittedExecutionError::Execution(_))
    ));
    let failed = crate::commit::read_run_manifest(
        &mut harness.control,
        "test",
        "run-1",
        Duration::from_secs(1),
    )
    .unwrap();
    assert_eq!(failed.status, TerminalStatus::Failed);
    assert!(
        harness.pointer().streams.is_empty(),
        "nothing was published by the failed run"
    );

    // Between the attempts, garbage collection finds the confirmed pages live and the
    // unconfirmed rest not.
    let listed: Vec<_> = harness
        .storage
        .borrow()
        .keys()
        .map(|path| crate::commit::StagedListing {
            path: path.clone(),
            generation: 1,
            updated_at: harness.clock().now() - chrono::Duration::hours(3),
            bytes: 1,
        })
        .collect();
    assert_eq!(listed.len(), 3);
    let soon = harness.clock().now() + chrono::Duration::seconds(60);
    let garbage = crate::commit::unreferenced_staging(
        &mut harness.control,
        "test",
        &listed,
        soon,
        Duration::from_secs(60),
        Duration::from_secs(1),
    )
    .unwrap();
    assert!(
        garbage.is_empty(),
        "live continuation keeps its pages: {garbage:?}"
    );

    harness.advance(120);
    let mut second = Source::new();
    harness.attempt("run-2", "attempt-a", &mut second).unwrap();
    assert_eq!(second.tokens, [token(3), token(4), token(5)]);
    assert_eq!(harness.published(), all_ids());

    // The failed run still reports its own failure; the second run reports its success.
    let failed = crate::commit::read_run_manifest(
        &mut harness.control,
        "test",
        "run-1",
        Duration::from_secs(1),
    )
    .unwrap();
    assert_eq!(failed.status, TerminalStatus::Failed);
    let succeeded = crate::commit::read_run_manifest(
        &mut harness.control,
        "test",
        "run-2",
        Duration::from_secs(1),
    )
    .unwrap();
    assert_eq!(succeeded.status, TerminalStatus::Succeeded);
    assert_eq!(succeeded.outputs.len(), 6);
    assert!(matches!(
        crate::commit::inspect_run_status(
            &mut harness.control,
            "test",
            "run-2",
            Duration::from_secs(1)
        ),
        Ok(Some(RunInspection::Terminal(_)))
    ));
}

#[test]
fn authentication_failures_never_continue() {
    let mut harness = Harness::new(WriteMode::Append);
    let mut first = Source::new().failing_from(3, 401);
    assert!(harness.attempt("run-1", "attempt-a", &mut first).is_err());

    harness.advance(120);
    let mut second = Source::new();
    let done = harness.attempt("run-2", "attempt-a", &mut second).unwrap();
    assert_eq!(
        second.tokens[0], None,
        "the next run starts from the first page"
    );
    assert_eq!(
        harness.published(),
        all_ids(),
        "no page twice, none of the abandoned ones"
    );
    let report = done.outcome.continuation.streams.values().next().unwrap();
    assert!(!report.resumed);
    assert_eq!(
        report.restart_reason,
        Some(crate::commit::RestartReason::Closed)
    );
    assert_eq!(report.carried_pages, 0);
}

#[test]
fn an_expired_position_restarts_from_the_first_page_and_says_so() {
    let mut harness = Harness::new(WriteMode::Append);
    let mut first = Source::new().failing_from(3, 503);
    assert!(harness.attempt("run-1", "attempt-a", &mut first).is_err());

    harness.advance(2 * 3600);
    let mut second = Source::new();
    let done = harness.attempt("run-2", "attempt-a", &mut second).unwrap();
    assert_eq!(second.tokens[0], None);
    assert_eq!(second.tokens.len(), PAGES);
    assert_eq!(harness.published(), all_ids());
    let report = done.outcome.continuation.streams.values().next().unwrap();
    assert_eq!(
        report.restart_reason,
        Some(crate::commit::RestartReason::Expired)
    );
}

#[test]
fn a_changed_configuration_never_continues_the_old_pages() {
    let mut harness = Harness::new(WriteMode::Append);
    let mut first = Source::new().failing_from(3, 503);
    assert!(harness.attempt("run-1", "attempt-a", &mut first).is_err());

    harness.advance(120);
    harness.plan.manifest_inputs.destination_semantic_sha256 = "9".repeat(64);
    let mut second = Source::new();
    let done = harness.attempt("run-2", "attempt-a", &mut second).unwrap();
    assert_eq!(second.tokens[0], None);
    assert_eq!(harness.published(), all_ids());
    let report = done.outcome.continuation.streams.values().next().unwrap();
    assert_eq!(
        report.restart_reason,
        Some(crate::commit::RestartReason::Mismatch)
    );
}

#[test]
fn a_failure_while_saving_a_page_leaves_the_previous_page_authoritative() {
    let mut harness = Harness::new(WriteMode::Append);
    // The record is created, then moved forward after page 0 and after page 1; the write that
    // would save page 1 is the one refused.
    harness.control.fail_cas = Some(("/continuations/".into(), 3, 1));
    let mut first = Source::new();
    assert!(harness.attempt("run-1", "attempt-a", &mut first).is_err());
    assert_eq!(first.tokens, [None, token(1)], "page 2 was never asked for");
    // Page 1's object exists in the bucket but no record names it.
    assert_eq!(harness.storage.borrow().len(), 2);

    harness.control.fail_cas = None;
    harness.advance(120);
    let mut second = Source::new();
    let done = harness.attempt("run-2", "attempt-a", &mut second).unwrap();
    assert_eq!(
        second.tokens[0],
        token(1),
        "it starts after the last page that was saved"
    );
    assert_eq!(
        harness.published(),
        all_ids(),
        "the unsaved page is read again, not skipped"
    );
    let report = done.outcome.continuation.streams.values().next().unwrap();
    assert_eq!(report.carried_pages, 1);
    let pointer = harness.pointer();
    let carried = pointer.streams[&harness.key()]
        .objects
        .iter()
        .filter(|object| object.path.contains("/run-1/"))
        .count();
    assert_eq!(carried, 1, "only the one saved page of the first attempt");
}

#[test]
fn a_failed_final_publication_keeps_the_old_generation_and_never_exposes_partial_pages() {
    let mut harness = Harness::new(WriteMode::Overwrite);
    harness
        .attempt("run-0", "attempt-0", &mut Source::new())
        .unwrap();
    let before = harness.pointer().streams[&harness.key()].clone();

    // Every page is read and saved; writing the commit's own record then fails.
    harness.control.fail_create = Some("commits/test/".into());
    let failure = harness.attempt("run-1", "attempt-a", &mut Source::new());
    assert!(matches!(
        failure,
        Err(CommittedExecutionError::Commit(CommitError::StoreFailure))
    ));
    assert_eq!(
        harness.pointer().streams[&harness.key()],
        before,
        "readers still see the previous complete generation"
    );
    assert!(harness.pointer().active_run.is_none());

    // The failure is the commit's, which a retry would repeat or not: either way the next run
    // publishes exactly the source's data, once, and never an object of the failed attempt that
    // no record names.
    harness.control.fail_create = None;
    harness.advance(120);
    let mut again = Source::new();
    harness.attempt("run-2", "attempt-a", &mut again).unwrap();
    assert_eq!(harness.published(), all_ids());
    let pointer = harness.pointer();
    let own_scope = |object: &crate::commit::ObjectRef| object.path.contains("/run-2/");
    let published = &pointer.streams[&harness.key()].objects;
    let stale = published.iter().filter(|object| !own_scope(object)).count();
    let carried = again.tokens.first() != Some(&None);
    assert!(
        (carried && stale > 0) || (!carried && stale == 0),
        "pages of the failed run are published only when the run continued them"
    );
}

#[test]
fn a_resumed_attempt_numbers_the_records_it_maps_after_the_ones_it_carried() {
    // Each record's generated identity derives from its position in the stream, so a resume that
    // restarted the numbering would give the later pages the identities of the earlier ones.
    let metadata_plan = || {
        let mut plan = cursor_plan(WriteMode::Append, true, |_| {});
        let schema =
            json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}});
        plan.mapper = Some(crate::mapping::Mapper::compile_with_metadata(&schema, "avro").unwrap());
        plan
    };
    let identities = |interrupted: bool| {
        RAW_IDS.with(|raw| raw.borrow_mut().clear());
        let mut harness = Harness::with_plan(metadata_plan());
        if interrupted {
            let mut first = Source::new().failing_from(3, 503);
            assert!(harness.attempt("run-1", "attempt-a", &mut first).is_err());
            let mut second = Source::new();
            harness.attempt("run-2", "attempt-a", &mut second).unwrap();
            assert_eq!(second.tokens[0], token(3));
        } else {
            harness
                .attempt("run-1", "attempt-a", &mut Source::new())
                .unwrap();
        }
        assert_eq!(harness.published(), all_ids());
        RAW_IDS.with(|raw| raw.borrow().clone())
    };
    let straight = identities(false);
    assert_eq!(straight.len(), all_ids().len());
    assert_eq!(
        straight.values().collect::<BTreeSet<_>>().len(),
        straight.len(),
        "every record has an identity of its own"
    );
    let resumed = identities(true);
    // Carried rows keep the identity originally extracted by run-1. New rows belong to
    // run-2 and continue the ordinal after the carried rows rather than restarting it.
    for id in 0..30 {
        assert_eq!(resumed[&id], straight[&id]);
    }
    let plan = metadata_plan();
    let context = crate::mapping::RecordContext {
        connection_id: "test".into(),
        stream_key: plan.selected_stream_keys[0].clone(),
        record_offset: 0,
        run_id: "run-2".into(),
        attempt_id: "attempt-a".into(),
        generation_id: 1,
        extracted_at: parse_datetime("2026-09-27T00:00:00Z").unwrap(),
        loaded_at: parse_datetime("2026-09-27T00:00:00Z").unwrap(),
    };
    for id in 30..60 {
        let mapped = plan
            .mapper
            .as_ref()
            .unwrap()
            .map_record_with_context(0, id as usize, &json!({"id":id}), &context, &[])
            .unwrap();
        assert_eq!(resumed[&id], mapped["_runnel_raw_id"].as_str().unwrap());
    }
    assert_eq!(
        resumed.values().collect::<BTreeSet<_>>().len(),
        resumed.len()
    );
}

#[test]
fn a_failed_final_pointer_write_keeps_the_old_view_and_the_saved_pages_for_the_next_run() {
    let mut harness = Harness::new(WriteMode::Overwrite);
    harness
        .attempt("run-0", "attempt-0", &mut Source::new())
        .unwrap();
    let before = harness.pointer().streams[&harness.key()].clone();

    // The first run's pointer writes: its claim (1), the generation's registration (2), then
    // the publication (3 and 4: the write and its retry). A refused write is read back and, with
    // the generation unchanged, reported as not applied without a rebase. Only the publication is
    // refused: the failed-run write that follows (5) must land to release the lease.
    harness.control.fail_cas = Some(("commit-pointer.json".into(), 3, 2));
    harness.control.cas_seen = 0;
    let failure = harness.attempt("run-1", "attempt-a", &mut Source::new());
    assert!(failure.is_err(), "the publication did not land");
    assert_eq!(harness.pointer().streams[&harness.key()], before);
    assert_eq!(
        harness.pointer().continuations.len(),
        1,
        "the generation is still registered"
    );

    harness.control.fail_cas = None;
    harness.advance(120);
    let mut next = Source::new();
    harness.attempt("run-2", "attempt-a", &mut next).unwrap();
    assert_eq!(harness.published(), all_ids());
    assert!(harness.pointer().continuations.is_empty());
}

#[test]
fn a_run_without_the_opt_in_stages_and_writes_exactly_what_it_always_did() {
    let mut harness = Harness::with_plan(cursor_plan(WriteMode::Append, false, |_| {}));
    let mut http = Source::new().failing_from(3, 503);
    assert!(harness.attempt("run-1", "attempt-a", &mut http).is_err());
    assert!(
        !harness
            .control
            .inner
            .objects
            .keys()
            .any(|path| path.contains("continuation")),
        "nothing about a continuation was written"
    );
    harness.advance(120);
    let mut again = Source::new();
    harness.attempt("run-2", "attempt-a", &mut again).unwrap();
    assert_eq!(again.tokens[0], None, "a failed run starts over, as before");
    assert_eq!(harness.published(), all_ids());
    assert_eq!(
        harness.pointer().schema_version,
        crate::commit::POINTER_SCHEMA_VERSION
    );
}

#[test]
fn a_sink_that_cannot_confirm_pages_is_refused_before_any_request_or_claim() {
    let mut harness = Harness::new(WriteMode::Append);
    let mut http = Source::new();
    let mut sink = PageSink::new("run-1", "attempt-a", &harness.storage);
    sink.confirms = false;
    let result = harness.attempt_with("run-1", "attempt-a", &mut http, sink);
    assert!(matches!(
        result,
        Err(CommittedExecutionError::Execution(
            ExecutionError::Configuration
        ))
    ));
    assert!(http.tokens.is_empty());
    assert!(
        harness.control.inner.objects.is_empty(),
        "no lease was claimed"
    );
}

#[test]
fn only_a_selection_a_continuation_supports_may_opt_in() {
    let supported = |mutate: &dyn Fn(&mut Value)| {
        let mut plan = cursor_plan(WriteMode::Append, false, |source| mutate(source));
        plan.set_continuation(ContinuationPolicy::from_seconds(3600))
    };
    assert!(supported(&|_| {}).is_ok());
    // Page counts, offsets and RequestPath tokens are not tokens a resume can ask for.
    for paginator in [
        json!({"type":"DefaultPaginator","pagination_strategy":{"type":"PageIncrement","page_size":10},
               "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}}),
        json!({"type":"DefaultPaginator","pagination_strategy":{"type":"OffsetIncrement","page_size":10},
               "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"offset"}}),
        json!({"type":"DefaultPaginator","pagination_strategy":{"type":"CursorPagination","cursor_value":"{{ response.next }}"},
               "page_token_option":{"type":"RequestPath"}}),
    ] {
        let reason =
            supported(&|source| source["streams"][0]["retriever"]["paginator"] = paginator.clone());
        assert!(reason.is_err(), "{paginator}");
    }
    // No paginator at all.
    assert!(
        supported(&|source| {
            source["streams"][0]["retriever"]
                .as_object_mut()
                .unwrap()
                .remove("paginator");
        })
        .is_err()
    );
    // A deduplicated write mode.
    let mut dedup = cursor_plan(WriteMode::Append, false, |_| {});
    dedup.destination.as_mut().unwrap().write_mode = WriteMode::AppendDeduped;
    assert!(
        dedup
            .set_continuation(ContinuationPolicy::from_seconds(3600))
            .is_err()
    );
    assert!(
        !dedup.resumes_full_refresh(),
        "a refused opt-in leaves the plan as it was"
    );
    // Two selected streams.
    let (mut source, mut connection) = documents();
    source["streams"] = json!([stream("items"), stream("other")]);
    connection["streams"] = json!([
        {"name":"items","sync_mode":"full_refresh"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);
    let mut two = compile(&source, &connection).unwrap();
    two.destination = cursor_plan(WriteMode::Append, false, |_| {}).destination;
    assert!(
        two.set_continuation(ContinuationPolicy::from_seconds(3600))
            .is_err()
    );
    // An age outside what a connection may ask for is no policy.
    assert!(ContinuationPolicy::from_seconds(59).is_none());
    assert!(ContinuationPolicy::from_seconds(604_801).is_none());
}

#[test]
fn only_failures_a_retry_would_not_repeat_let_the_next_attempt_continue() {
    let transient = SourceHttpDiagnostic {
        status: Some(503),
        category: SourceHttpFailureCategory::TransientError,
        action: SourceHttpAction::Retry,
        attempts: 3,
        retry_exhausted: true,
        stop_reason: None,
        request_id: None,
    };
    let config = SourceHttpDiagnostic {
        status: Some(401),
        category: SourceHttpFailureCategory::ConfigError,
        action: SourceHttpAction::Fail,
        attempts: 1,
        retry_exhausted: false,
        stop_reason: None,
        request_id: None,
    };
    for error in [
        ExecutionError::Cancelled,
        ExecutionError::Deadline,
        ExecutionError::Lease,
        ExecutionError::WaitExceedsBudget,
        ExecutionError::Http,
        ExecutionError::SourceHttp(transient),
    ] {
        assert!(error.allows_continuation(), "{error}");
    }
    for error in [
        ExecutionError::SourceHttp(config),
        ExecutionError::Configuration,
        ExecutionError::Secret,
        ExecutionError::Budget,
        ExecutionError::Sink,
        ExecutionError::Response,
        ExecutionError::OAuthTokenEndpoint,
        ExecutionError::CheckpointCommit,
    ] {
        assert!(!error.allows_continuation(), "{error}");
    }
}

#[test]
fn r6_6_ignored_resumed_token_page_fails_without_publishing() {
    let plan = cursor_plan(WriteMode::Overwrite, true, |source| {
        source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
            "type": "DefaultErrorHandler",
            "response_filters": [
                {"type": "HttpResponseFilter", "http_codes": [404], "action": "IGNORE"}
            ]
        });
    });
    let mut harness = Harness::with_plan(plan);
    harness
        .attempt("run-0", "attempt-0", &mut Source::new())
        .unwrap();
    let before = harness.pointer().streams[&harness.key()].clone();

    let mut first = Source::new().crashing_on(3);
    harness.crash("run-1", "attempt-a", &mut first);
    assert_eq!(first.tokens, [None, token(1), token(2), token(3)]);

    // On resume, the first HTTP request carries the saved token `t3`. An IGNORE response on
    // this resumed follow-up page must fail instead of publishing the carried prefix.
    let mut second = Source::new().failing_from(0, 404);
    let result = harness.attempt("run-1", "attempt-b", &mut second);
    assert_eq!(second.tokens, [token(3)]);
    let err = match result {
        Err(err) => err,
        Ok(_) => panic!("expected IncompletePagination on resumed IGNORE, got Ok"),
    };
    assert!(
        matches!(
            err,
            CommittedExecutionError::Execution(ExecutionError::IncompletePagination)
        ),
        "expected IncompletePagination on resumed IGNORE, got {err:?}"
    );
    assert_eq!(
        harness.pointer().streams[&harness.key()],
        before,
        "the previous committed view must stay intact"
    );
    assert!(
        harness.history_of("run-1").is_empty(),
        "a failed resumed attempt must not publish a partial view"
    );
}
