//! A repair run end to end: the runner reads the windows of an explicit range, keeps the rows of each
//! window, commits one window at a time through the control store and never moves the live cursor.
//! The commit rules are proved at the commit level (`commit/repair_commit`); these tests prove that
//! the runner reaches them in the right order.
use super::*;
use crate::commit::{CommitPointer, RepairDedup, RepairStatus};
use crate::execution::{RepairRequest, RepairRunOutcome};
use std::cell::RefCell;

const POINTER_PATH: &str = "pipelines/test/commit-pointer.json";

/// A clock that stands at one instant: the lease is never renewed, and only the tests move time.
struct At(DateTime<Utc>);
impl Clock for At {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}

fn clock_at(at: &str) -> At {
    At(parse_datetime(at).unwrap())
}

fn policy() -> crate::commit::LeasePolicy {
    crate::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap()
}

fn plan() -> ExecutionPlan {
    plan_with(|_| {})
}

fn plan_with(mutate: impl FnOnce(&mut Value)) -> ExecutionPlan {
    plan_with_mode(WriteMode::Append, default_schema(), mutate)
}

/// The columns of the plan's output: an id and the cursor, which is no typed column.
fn default_schema() -> Value {
    json!({"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string"}}})
}

fn plan_with_mode(
    write_mode: WriteMode,
    schema: Value,
    mutate: impl FnOnce(&mut Value),
) -> ExecutionPlan {
    let (mut source, pipeline) = documents();
    source["streams"][0]["cursor_sync"] = json!({
        "type":"DatetimeCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "cursor_granularity":"P1D","step":"P2D","start_datetime":"2026-09-01",
        "end_datetime":"2026-09-10",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    source["streams"][0]["primary_key"] = json!("id");
    mutate(&mut source);
    plan_in_mode(source, pipeline, write_mode, schema)
}

/// The plan of `source` read incrementally into Avro objects, with the identities a live run gives.
fn plan_over(source: Value, pipeline: Value) -> ExecutionPlan {
    plan_in_mode(source, pipeline, WriteMode::Append, default_schema())
}

fn plan_in_mode(
    source: Value,
    mut pipeline: Value,
    write_mode: WriteMode,
    schema: Value,
) -> ExecutionPlan {
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let mapper = crate::mapping::Mapper::compile(&schema, "avro").unwrap();
    let mut plan = compile_with_mapper(
        &source,
        &pipeline,
        Some(mapper.clone()),
        Some(DestinationConfig {
            date_partitioning: None,
            bucket: "test-bucket".into(),
            prefix: "".into(),
            format: DestinationFormat::Avro,
            write_mode,
            schema: mapper.format_schema().clone(),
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
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "fixture".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
    });
    plan
}

/// The source: one row per day of the window it is asked for, as `rows` says, and a record the
/// test adds for a window start (`extra`). `panic_at` stops the process at a window's request.
struct RepairHttp {
    requested: Vec<(String, String)>,
    /// Added to every id, so a row of the repair differs from the live row of the same day.
    variant: i64,
    /// Windows (by start) that return nothing.
    quiet: Vec<&'static str>,
    extra: BTreeMap<&'static str, Vec<Value>>,
    panic_at: Option<&'static str>,
    /// The days (first and last, both included) the source has no row for.
    gap: Option<(i64, i64)>,
}
impl RepairHttp {
    fn new(variant: i64) -> Self {
        Self {
            requested: Vec::new(),
            variant,
            quiet: Vec::new(),
            extra: BTreeMap::new(),
            panic_at: None,
            gap: None,
        }
    }
}
fn day_number(day: &str) -> i64 {
    day[8..].parse().unwrap()
}
impl HttpPort for RepairHttp {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let url = url::Url::parse(&request.url).unwrap();
        let query = url.query_pairs().collect::<BTreeMap<_, _>>();
        let (start, end) = (query["start"].to_string(), query["end"].to_string());
        self.requested.push((start.clone(), end.clone()));
        if self.panic_at == Some(start.as_str()) {
            panic!("simulated process loss at the request of {start}");
        }
        let mut items = Vec::new();
        if !self.quiet.contains(&start.as_str()) {
            for day in day_number(&start)..=day_number(&end) {
                if self
                    .gap
                    .is_some_and(|(first, last)| (first..=last).contains(&day))
                {
                    continue;
                }
                items.push(
                    json!({"id": day * 10 + self.variant, "date": format!("2026-09-{day:02}")}),
                );
            }
        }
        if let Some(extra) = self.extra.get(start.as_str()) {
            items.extend(extra.iter().cloned());
        }
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({ "items": items })).unwrap(),
        })
    }
}

/// An object sink that stages what it is handed as one object per checkpoint, as the object
/// destinations do, and counts what the runner tells it about publication.
struct RepairSink {
    run: String,
    attempt: String,
    part: usize,
    pending: Vec<Value>,
    staged: Rc<RefCell<BTreeMap<String, Vec<u8>>>>,
    shared_staged: Option<SharedStaged>,
    published: Rc<Cell<usize>>,
    views: Rc<Cell<usize>>,
    checkpoints: bool,
    /// The declared columns of a destination whose storage returns every declared column and
    /// reads a date-time back as the UTC instant, as the Parquet reader does.
    storage_columns: Option<Value>,
    /// A sink that holds each window and merges it into the committed view by key (the cursor
    /// greatest, a tie to the row read last), as the sink of an `append_deduped` stream does.
    merging: bool,
}
impl RepairSink {
    fn new(run: &str, attempt: &str, staged: &Rc<RefCell<BTreeMap<String, Vec<u8>>>>) -> Self {
        Self {
            run: run.into(),
            attempt: attempt.into(),
            part: 0,
            pending: Vec::new(),
            staged: staged.clone(),
            shared_staged: None,
            published: Rc::new(Cell::new(0)),
            views: Rc::new(Cell::new(0)),
            checkpoints: true,
            storage_columns: None,
            merging: false,
        }
    }

    fn reading_like_storage(mut self, schema: &Value) -> Self {
        self.storage_columns = Some(schema["properties"].clone());
        self
    }

    fn with_shared(
        mut self,
        shared: &std::sync::Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>,
    ) -> Self {
        self.shared_staged = Some(shared.clone());
        self
    }

    fn stage(&mut self) -> Vec<crate::commit::ObjectRef> {
        use sha2::Digest;
        if self.pending.is_empty() {
            return Vec::new();
        }
        let records = self.pending.len() as u64;
        let bytes = serde_json::to_vec(&std::mem::take(&mut self.pending)).unwrap();
        let path = format!(
            "staging/test/{}/{}/stream-00000/part-{:05}.avro",
            self.run, self.attempt, self.part
        );
        self.part += 1;
        let object = crate::commit::ObjectRef {
            path: path.clone(),
            generation: self.part as u64,
            sha256: hex::encode(sha2::Sha256::digest(&bytes)),
            bytes: bytes.len() as u64,
            records,
        };
        if let Some(shared) = &self.shared_staged {
            shared.lock().unwrap().insert(path.clone(), bytes.clone());
        }
        assert!(self.staged.borrow_mut().insert(path, bytes).is_none());
        vec![object]
    }
}
impl RecordSink for RepairSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        self.pending.extend_from_slice(records);
        Ok(())
    }
    fn wants_checkpoints(&self) -> bool {
        self.checkpoints
    }
    fn take_checkpoint_objects(
        &mut self,
        _: usize,
    ) -> Result<Option<Vec<crate::commit::ObjectRef>>> {
        Ok(Some(self.stage()))
    }
    fn repair_rewrite_rows(
        &mut self,
        _: usize,
        rows: &[Value],
    ) -> Result<Vec<crate::commit::ObjectRef>> {
        self.pending.extend_from_slice(rows);
        Ok(self.stage())
    }
    fn repair_merges_window(&self) -> bool {
        self.merging
    }
    fn merge_repair_window(
        &mut self,
        _: usize,
        input: crate::dedup::DeduplicationInput,
        _: &mut dyn crate::execution::DeduplicationProgress,
    ) -> Result<Vec<crate::commit::ObjectRef>> {
        // One row for each id: the greatest date wins, and on a tie the row that came later.
        let mut merged: BTreeMap<i64, Value> = BTreeMap::new();
        let mut keep = |row: Value| -> Result<()> {
            let id = row["id"].as_i64().ok_or(ExecutionError::Sink)?;
            let newer = merged
                .get(&id)
                .is_none_or(|held| row["date"].as_str() >= held["date"].as_str());
            if newer {
                merged.insert(id, row);
            }
            Ok(())
        };
        for bytes in input.committed_objects.into_values().flatten() {
            let rows: Vec<Value> =
                serde_json::from_slice(&bytes).map_err(|_| ExecutionError::Sink)?;
            for row in rows {
                keep(row)?;
            }
        }
        for row in std::mem::take(&mut self.pending) {
            keep(row)?;
        }
        self.pending = merged.into_values().collect();
        Ok(self.stage())
    }
    fn checkpoint_published(&mut self, _: usize) {
        self.published.set(self.published.get() + 1);
    }
    fn publish_checkpoint_view(
        &mut self,
        _: usize,
        _: &mut dyn crate::commit::CommitControlPort,
        _: Duration,
    ) {
        self.views.set(self.views.get() + 1);
    }
    fn visit_committed_rows(
        &mut self,
        object: &crate::execution::CommittedObject<'_>,
        on_rows: &mut dyn FnMut(&[Value]) -> Result<()>,
    ) -> Result<()> {
        let mut rows: Vec<Value> =
            serde_json::from_slice(object.bytes).map_err(|_| ExecutionError::Sink)?;
        if let Some(columns) = &self.storage_columns {
            for row in &mut rows {
                let Some(row) = row.as_object_mut() else {
                    continue;
                };
                for (name, column) in columns.as_object().into_iter().flatten() {
                    let value = row.entry(name.clone()).or_insert(Value::Null);
                    if column["format"] == "date-time"
                        && let Some(text) = value.as_str()
                        && let Ok(at) = chrono::DateTime::parse_from_rfc3339(text)
                    {
                        *value = Value::String(
                            at.with_timezone(&Utc)
                                .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
                        );
                    }
                }
            }
        }
        on_rows(&rows)
    }
}
impl CompletingRecordSink for RepairSink {
    fn finish(mut self) -> Result<Vec<crate::commit::ObjectRef>> {
        Ok(self.stage())
    }
}

type Staged = Rc<RefCell<BTreeMap<String, Vec<u8>>>>;

fn pointer_of(store: &CommitStore) -> CommitPointer {
    crate::commit::decode_pointer(&store.objects[POINTER_PATH].bytes).unwrap()
}

/// The live run that gives the stream its cursor and its view: the days 1 to 10 of September,
/// except the days 3 to 8 that the repairs of `RANGE` replace. A repair of those days finds nothing
/// of them in the view, so its windows are added as they are read.
fn seeded(plan: &ExecutionPlan, staged: &Staged) -> DedupStore {
    seeded_days(plan, staged, Some((3, 8)))
}

/// The live run that gives the stream its cursor and its view: the days 1 to 10 of September,
/// without the days of `gap` when it is given.
fn seeded_days(plan: &ExecutionPlan, staged: &Staged, gap: Option<(i64, i64)>) -> DedupStore {
    let mut http = RepairHttp::new(0);
    http.gap = gap;
    seeded_from(plan, staged, &mut http)
}

fn seeded_from(plan: &ExecutionPlan, staged: &Staged, http: &mut impl HttpPort) -> DedupStore {
    let mut store = DedupStore {
        inner: CommitStore::default(),
        staged: SharedStaged::default(),
        fail_deletes: false,
    };
    let shared = store.staged.clone();
    plan.execute_and_commit_selected_streams(
        &mut store,
        "test",
        "live-1".into(),
        "live-1".into(),
        "live-worker",
        policy(),
        &NeverCancelled,
        http,
        &mut Secrets::default(),
        &mut clock_at("2026-09-27T00:00:00Z"),
        RepairSink::new("live-1", "live-1", staged).with_shared(&shared),
        &Limits::default(),
        &BTreeMap::new(),
    )
    .unwrap();
    store
}

fn resolve(
    plan: &ExecutionPlan,
    store: &CommitStore,
    from: &str,
    to: &str,
) -> crate::execution::RepairResolution {
    resolve_stream(plan, store, "items", from, to)
}

fn resolve_stream(
    plan: &ExecutionPlan,
    store: &CommitStore,
    stream: &str,
    from: &str,
    to: &str,
) -> crate::execution::RepairResolution {
    plan.resolve_repair(
        &RepairRequest {
            pipeline_id: "test",
            stream,
            from,
            to,
            step: "P2D",
            dedup: RepairDedup::Replace,
            allow_before_start_date: false,
            destination_supported: true,
            now: parse_datetime("2026-09-27T00:00:00Z").unwrap(),
        },
        Some(&pointer_of(store)),
    )
    .unwrap()
}

type RepairResult =
    std::result::Result<RepairRunOutcome, crate::execution::CommittedExecutionError>;

/// One run of the repair of `[from, to)`: resolve against the pointer as it is, then run.
#[allow(clippy::too_many_arguments)]
fn run_repair(
    plan: &mut ExecutionPlan,
    store: &mut DedupStore,
    http: &mut impl HttpPort,
    staged: &Staged,
    attempt: &str,
    at: &str,
    range: (&str, &str),
    checkpoints: bool,
) -> (RepairResult, Rc<Cell<usize>>, Rc<Cell<usize>>) {
    run_repair_of(
        plan,
        store,
        "items",
        http,
        staged,
        attempt,
        at,
        range,
        checkpoints,
    )
}

#[allow(clippy::too_many_arguments)]
fn run_repair_of(
    plan: &mut ExecutionPlan,
    store: &mut DedupStore,
    stream: &str,
    http: &mut impl HttpPort,
    staged: &Staged,
    attempt: &str,
    at: &str,
    (from, to): (&str, &str),
    checkpoints: bool,
) -> (RepairResult, Rc<Cell<usize>>, Rc<Cell<usize>>) {
    let resolution = resolve_stream(plan, store, stream, from, to);
    let run_id = resolution.run_id.clone().unwrap_or_default();
    plan.set_repair(resolution);
    let mut sink = RepairSink::new(&run_id, attempt, staged).with_shared(&store.staged);
    sink.checkpoints = checkpoints;
    let (published, views) = (sink.published.clone(), sink.views.clone());
    let result = plan.execute_repair_and_commit(
        store,
        "test",
        attempt.into(),
        "repair-worker",
        policy(),
        &NeverCancelled,
        http,
        &mut Secrets::default(),
        &mut clock_at(at),
        sink,
        &Limits::default(),
        &BTreeMap::new(),
        &[],
    );
    (result, published, views)
}

const NOW: &str = "2026-09-27T00:00:00Z";
const RANGE: (&str, &str) = ("2026-09-03", "2026-09-09");

fn rows_of(pointer: &CommitPointer, staged: &Staged, only_repair: bool) -> Vec<Value> {
    let key = &pointer_key(pointer);
    pointer.streams[key]
        .objects
        .iter()
        .filter(|object| !only_repair || object.path.contains("/repair-"))
        .flat_map(|object| {
            serde_json::from_slice::<Vec<Value>>(&staged.borrow()[&object.path]).unwrap()
        })
        .collect()
}

fn pointer_key(pointer: &CommitPointer) -> String {
    pointer.streams.keys().next().unwrap().clone()
}

fn dates(rows: &[Value]) -> Vec<&str> {
    rows.iter()
        .map(|row| row["date"].as_str().unwrap())
        .collect()
}

#[test]
fn a_repair_reads_its_windows_from_the_range_and_not_from_the_configuration() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded(&plan, &staged);
    let before = pointer_of(&store);
    let key = pointer_key(&before);
    let mut http = RepairHttp::new(1);
    let (result, published, views) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a1", NOW, RANGE, true,
    );
    let RepairRunOutcome::Ran(done) = result.unwrap() else {
        panic!("a run")
    };
    // The configuration says 2026-09-01 to 2026-09-10 with a lookback of nothing; the windows are the
    // range's, cut by the step, each with its end one granularity before the next begins.
    assert_eq!(
        http.requested,
        [
            ("2026-09-03".to_owned(), "2026-09-04".to_owned()),
            ("2026-09-05".to_owned(), "2026-09-06".to_owned()),
            ("2026-09-07".to_owned(), "2026-09-08".to_owned()),
        ]
    );
    let report = done.outcome.report.repair.clone().unwrap();
    assert_eq!((report.windows, report.counts.rows_written), (3, 6));
    assert_eq!(report.run_id, "repair-r1-1");
    let after = pointer_of(&store);
    // R1: the live cursor is byte for byte what the live run left, and so is the view's identity.
    assert_eq!(
        serde_json::to_vec(&after.cursor_states).unwrap(),
        serde_json::to_vec(&before.cursor_states).unwrap()
    );
    assert_eq!(after.cursor_states[&key].value, json!("2026-09-10"));
    assert_eq!(after.streams[&key].identity, before.streams[&key].identity);
    assert!(!after.streams[&key].identity_reset);
    assert!(after.active_run.is_none());
    // One object per window, in order, each holding the rows of its window only.
    let repair_rows = rows_of(&after, &staged, true);
    assert_eq!(
        dates(&repair_rows),
        [
            "2026-09-03",
            "2026-09-04",
            "2026-09-05",
            "2026-09-06",
            "2026-09-07",
            "2026-09-08"
        ]
    );
    assert_eq!(
        after.streams[&key].objects.len(),
        before.streams[&key].objects.len() + 3
    );
    let entry = &after.repairs.as_ref().unwrap().entries["r1"];
    assert_eq!(entry.status, RepairStatus::Complete);
    assert_eq!(entry.windows_committed, 3);
    assert_eq!(entry.counts.rows_written, 6);
    // Each window that wrote an object was published, as a live checkpoint is.
    assert_eq!((published.get(), views.get()), (3, 3));
    // The history holds an entry under the repair for each window's swap and one for the run's own
    // terminal commit; the live run's entries carry no repair.
    let repair_runs = after
        .history
        .iter()
        .filter(|run| run.repair_id.as_deref() == Some("r1"))
        .count();
    assert_eq!(repair_runs, 4);
    assert!(
        after
            .history
            .iter()
            .filter(|run| run.repair_id.is_none())
            .all(|run| run.run_id == "live-1")
    );
}

#[test]
fn quiet_windows_ride_on_the_next_commit_and_a_quiet_tail_on_the_last() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded(&plan, &staged);
    let mut http = RepairHttp::new(1);
    http.quiet = vec!["2026-09-05", "2026-09-07"];
    let writes_before = store.cas_calls;
    let (result, published, _) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a1", NOW, RANGE, true,
    );
    let RepairRunOutcome::Ran(done) = result.unwrap() else {
        panic!("a run")
    };
    let after = pointer_of(&store);
    let entry = &after.repairs.as_ref().unwrap().entries["r1"];
    // Three windows were read and one wrote rows: the other two are carried by a progress swap after
    // the last window, so the pointer is written four times (the claim, the window, the progress swap
    // and the run's terminal commit), not once per window.
    assert_eq!(done.outcome.report.repair.as_ref().unwrap().windows, 3);
    assert_eq!(entry.windows_committed, 3);
    assert_eq!(entry.status, RepairStatus::Complete);
    assert_eq!(published.get(), 1);
    assert_eq!(store.cas_calls - writes_before, 4);
}

#[test]
fn rows_outside_the_range_are_counted_and_rows_of_other_windows_are_left_to_them() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded(&plan, &staged);
    let mut http = RepairHttp::new(1);
    // The first window's response carries a record before the range, one after it, and the first record
    // of the second window; the source ignores both bounds for them.
    http.extra.insert(
        "2026-09-03",
        vec![
            json!({"id": 901, "date": "2026-08-15"}),
            json!({"id": 902, "date": "2026-09-12"}),
            json!({"id": 903, "date": "2026-09-05"}),
        ],
    );
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a1", NOW, RANGE, true,
    );
    let RepairRunOutcome::Ran(done) = result.unwrap() else {
        panic!("a run")
    };
    let after = pointer_of(&store);
    let rows = rows_of(&after, &staged, true);
    assert!(rows.iter().all(|row| row["id"].as_i64().unwrap() < 900));
    assert_eq!(rows.len(), 6);
    let entry = &after.repairs.as_ref().unwrap().entries["r1"];
    // Only what lies outside the whole range counts; the record of another window is not a loss.
    assert_eq!(entry.counts.rows_outside_range, 2);
    assert_eq!(entry.counts.rows_written, 6);
    assert_eq!(
        done.outcome
            .report
            .repair
            .as_ref()
            .unwrap()
            .counts
            .rows_outside_range,
        2
    );
}

#[test]
fn a_record_without_a_cursor_value_fails_its_window_and_keeps_the_windows_before_it() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded(&plan, &staged);
    let mut http = RepairHttp::new(1);
    http.extra
        .insert("2026-09-05", vec![json!({"id": 777, "date": null})]);
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a1", NOW, RANGE, true,
    );
    let Err(crate::execution::CommittedExecutionError::Execution(error)) = result else {
        panic!("the window fails")
    };
    assert_eq!(error.code(), "RNL-REPAIR-CURSOR-MISSING");
    let after = pointer_of(&store);
    let entry = &after.repairs.as_ref().unwrap().entries["r1"];
    // The first window is committed; the second is not, and the lease is released.
    assert_eq!(entry.status, RepairStatus::Open);
    assert_eq!(entry.windows_committed, 1);
    assert_eq!(
        entry.done_through,
        parse_datetime("2026-09-05T00:00:00Z").unwrap()
    );
    assert!(after.active_run.is_none());
    assert_eq!(
        dates(&rows_of(&after, &staged, true)),
        ["2026-09-03", "2026-09-04"]
    );

    // The source is fixed: the next run continues at the second window and each row is in the view once.
    let mut fixed = RepairHttp::new(1);
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut fixed, &staged, "a2", NOW, RANGE, true,
    );
    result.unwrap();
    assert_eq!(
        fixed
            .requested
            .iter()
            .map(|(start, _)| start.as_str())
            .collect::<Vec<_>>(),
        ["2026-09-05", "2026-09-07"]
    );
    let after = pointer_of(&store);
    assert_eq!(
        dates(&rows_of(&after, &staged, true)),
        [
            "2026-09-03",
            "2026-09-04",
            "2026-09-05",
            "2026-09-06",
            "2026-09-07",
            "2026-09-08"
        ]
    );
    let entry = &after.repairs.as_ref().unwrap().entries["r1"];
    assert_eq!((entry.runs, entry.status), (2, RepairStatus::Complete));
}

#[test]
fn a_process_lost_between_windows_resumes_at_the_first_window_it_did_not_commit() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded(&plan, &staged);
    let before = pointer_of(&store);
    let mut lost = RepairHttp::new(1);
    lost.panic_at = Some("2026-09-07");
    let crash = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_repair(
            &mut plan, &mut store, &mut lost, &staged, "a1", NOW, RANGE, true,
        )
    }));
    assert!(
        crash.is_err(),
        "the fixture stops the runner at the third window"
    );
    let crashed = pointer_of(&store);
    assert!(crashed.active_run.as_ref().unwrap().repair_id.is_some());
    assert_eq!(
        crashed.repairs.as_ref().unwrap().entries["r1"].windows_committed,
        2
    );
    // The lease expires, its attempt is ended, and the same command continues.
    let retry_at = "2026-09-27T00:01:01Z";
    let expired = crate::commit::recover_expired_run(
        &mut store,
        "test",
        parse_datetime(retry_at).unwrap(),
        Duration::from_secs(1),
    )
    .unwrap()
    .unwrap();
    assert!(expired.ended_by_expiry);
    let mut http = RepairHttp::new(1);
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a2", retry_at, RANGE, true,
    );
    result.unwrap();
    assert_eq!(
        http.requested,
        [("2026-09-07".to_owned(), "2026-09-08".to_owned())],
        "only the window that was not committed is read again"
    );
    let after = pointer_of(&store);
    let key = pointer_key(&after);
    // L-1: each row of each window is in the view once, and the live cursor was never touched.
    assert_eq!(
        dates(&rows_of(&after, &staged, true)),
        [
            "2026-09-03",
            "2026-09-04",
            "2026-09-05",
            "2026-09-06",
            "2026-09-07",
            "2026-09-08"
        ]
    );
    assert_eq!(after.cursor_states[&key], before.cursor_states[&key]);
    let entry = &after.repairs.as_ref().unwrap().entries["r1"];
    assert_eq!((entry.runs, entry.status), (2, RepairStatus::Complete));
}

#[test]
fn a_live_run_that_asked_for_the_pipeline_is_served_at_the_next_window_boundary() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded(&plan, &staged);
    let before = pointer_of(&store);
    // The live run asked half an hour after the repair's claim: the repair reads its first window,
    // commits it, and ends there; the request is a result, not an error.
    crate::commit::write_yield_request(
        &mut store,
        "test",
        "r1",
        parse_datetime("2026-09-27T00:30:00Z").unwrap(),
        Duration::from_secs(1),
    )
    .unwrap();
    let mut http = RepairHttp::new(1);
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a1", NOW, RANGE, true,
    );
    let RepairRunOutcome::Ran(done) = result.unwrap() else {
        panic!("a run")
    };
    assert_eq!(
        http.requested,
        [("2026-09-03".to_owned(), "2026-09-04".to_owned())],
        "the first window is always read, and no other"
    );
    let report = done.outcome.report.repair.clone().unwrap();
    assert_eq!(report.stopped, Some(crate::execution::RepairStop::Yield));
    assert_eq!((report.windows, report.counts.rows_written), (1, 2));
    assert!(done.outcome.report.windows_remaining);
    let after = pointer_of(&store);
    let key = pointer_key(&after);
    assert!(after.active_run.is_none(), "the lease is released");
    let entry = &after.repairs.as_ref().unwrap().entries["r1"];
    assert_eq!(
        (entry.status, entry.windows_committed),
        (RepairStatus::Open, 1)
    );
    assert_eq!(
        serde_json::to_vec(&after.cursor_states).unwrap(),
        serde_json::to_vec(&before.cursor_states).unwrap()
    );
    assert_eq!(
        dates(&rows_of(&after, &staged, true)),
        ["2026-09-03", "2026-09-04"]
    );
    // The same command later continues after the committed window. The request is older than that
    // run's claim, so it is not asked to yield again.
    let mut http = RepairHttp::new(1);
    let (result, _, _) = run_repair(
        &mut plan,
        &mut store,
        &mut http,
        &staged,
        "a2",
        "2026-09-27T01:00:00Z",
        RANGE,
        true,
    );
    let RepairRunOutcome::Ran(done) = result.unwrap() else {
        panic!("a run")
    };
    assert_eq!(done.outcome.report.repair.as_ref().unwrap().stopped, None);
    assert_eq!(
        http.requested,
        [
            ("2026-09-05".to_owned(), "2026-09-06".to_owned()),
            ("2026-09-07".to_owned(), "2026-09-08".to_owned()),
        ]
    );
    let after = pointer_of(&store);
    let entry = &after.repairs.as_ref().unwrap().entries["r1"];
    assert_eq!((entry.status, entry.runs), (RepairStatus::Complete, 2));
    assert_eq!(after.cursor_states[&key], before.cursor_states[&key]);
}

#[test]
fn a_complete_repair_is_answered_without_a_request_or_a_write() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded(&plan, &staged);
    let mut http = RepairHttp::new(1);
    run_repair(
        &mut plan, &mut store, &mut http, &staged, "a1", NOW, RANGE, true,
    )
    .0
    .unwrap();
    let before = store.objects[POINTER_PATH].clone();
    let mut again = RepairHttp::new(1);
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut again, &staged, "a2", NOW, RANGE, true,
    );
    assert!(matches!(
        result.unwrap(),
        RepairRunOutcome::AlreadyComplete { id } if id == "r1"
    ));
    assert!(again.requested.is_empty());
    assert_eq!(store.objects[POINTER_PATH], before);
}

#[test]
fn a_sink_that_cannot_commit_window_by_window_is_refused_before_the_claim() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded(&plan, &staged);
    let before = store.objects[POINTER_PATH].clone();
    let mut http = RepairHttp::new(1);
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a1", NOW, RANGE, false,
    );
    assert!(matches!(
        result,
        Err(crate::execution::CommittedExecutionError::Execution(
            ExecutionError::Configuration
        ))
    ));
    assert!(http.requested.is_empty());
    assert_eq!(store.objects[POINTER_PATH], before, "no lease was taken");
}

#[test]
fn a_run_that_derives_another_run_id_than_the_resolution_refuses_the_claim() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded(&plan, &staged);
    // The resolution is made, then another repair of the pipeline is created first.
    let stale = resolve(&plan, &store, RANGE.0, RANGE.1);
    let mut other = RepairHttp::new(1);
    run_repair(
        &mut plan,
        &mut store,
        &mut other,
        &staged,
        "a1",
        NOW,
        ("2026-09-01", "2026-09-03"),
        true,
    )
    .0
    .unwrap();
    let before = store.objects[POINTER_PATH].clone();
    plan.set_repair(stale);
    let mut http = RepairHttp::new(1);
    let result = plan.execute_repair_and_commit(
        &mut store,
        "test",
        "a2".into(),
        "repair-worker",
        policy(),
        &NeverCancelled,
        &mut http,
        &mut Secrets::default(),
        &mut clock_at(NOW),
        RepairSink::new("repair-r1-1", "a2", &staged),
        &Limits::default(),
        &BTreeMap::new(),
        &[],
    );
    assert!(matches!(
        result,
        Err(crate::execution::CommittedExecutionError::Commit(
            crate::commit::CommitError::ConcurrentModification
        ))
    ));
    assert!(http.requested.is_empty());
    assert_eq!(store.objects[POINTER_PATH], before);
}

#[test]
fn a_window_the_source_splits_after_a_delivered_page_fails_and_commits_nothing() {
    // The live read refuses this on every path (the halves would deliver the first page twice); a repair
    // reads its windows through the same code, so it refuses it too, and its remedy is a shorter --step.
    let mut plan = plan_with(|source| {
        source["streams"][0]["reader"]["paging_rule"] = paginator("PageNumberPaging");
        source["streams"][0]["reader"]["window_split"] = json!({"type":"WindowSplit"});
        source["streams"][0]["reader"]["request"]["error_rules"] = json!({
            "type":"ErrorRules",
            "max_retries":0,
            "response_rules":[{"type":"ResponseRule","http_codes":[400],"action":"SPLIT_REQUEST_WINDOW"}]
        });
    });
    let staged = Staged::default();
    let mut store = CommitStore::default();
    // The live run: five windows of one record each, a page shorter than the page size.
    let mut live = Http::new(
        (1..=5)
            .map(|n| {
                (
                    200,
                    json!({"items":[{"id": n, "date": format!("2026-09-{:02}", n * 2 - 1)}]}),
                )
            })
            .collect(),
    );
    plan.execute_and_commit_selected_streams(
        &mut store,
        "test",
        "live-1".into(),
        "live-1".into(),
        "live-worker",
        policy(),
        &NeverCancelled,
        &mut live,
        &mut Secrets::default(),
        &mut clock_at(NOW),
        RepairSink::new("live-1", "live-1", &staged),
        &Limits::default(),
        &BTreeMap::new(),
    )
    .unwrap();
    let resolution = resolve(&plan, &store, RANGE.0, RANGE.1);
    let run_id = resolution.run_id.clone().unwrap();
    plan.set_repair(resolution);
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":11,"date":"2026-09-03"},{"id":12,"date":"2026-09-04"}]}),
        ),
        (400, json!({"error":"window too large"})),
    ]);
    let result = plan.execute_repair_and_commit(
        &mut store,
        "test",
        "a1".into(),
        "repair-worker",
        policy(),
        &NeverCancelled,
        &mut http,
        &mut Secrets::default(),
        &mut clock_at(NOW),
        RepairSink::new(&run_id, "a1", &staged),
        &Limits::default(),
        &BTreeMap::new(),
        &[],
    );
    let Err(crate::execution::CommittedExecutionError::Execution(error)) = result else {
        panic!("the split after a delivered page fails the run")
    };
    assert!(matches!(
        error.primary_error(),
        ExecutionError::RequestWindowSplitAfterDelivery
    ));
    assert_eq!(http.requests.len(), 2, "the halves were not read");
    let after = pointer_of(&store);
    let entry = &after.repairs.as_ref().unwrap().entries["r1"];
    assert_eq!(
        (entry.windows_committed, entry.status),
        (0, RepairStatus::Open)
    );
    assert!(rows_of(&after, &staged, true).is_empty());
    assert!(after.active_run.is_none());
}

type SharedStaged = std::sync::Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>;

/// A `CommitStore` that also serves staged objects from `staged` through `read_output`, for
/// end-to-end deduplication tests in memory.
struct DedupStore {
    inner: CommitStore,
    staged: SharedStaged,
    /// Every delete of an object fails, as a store that is down for deletes does.
    fail_deletes: bool,
}

impl std::ops::Deref for DedupStore {
    type Target = CommitStore;
    fn deref(&self) -> &CommitStore {
        &self.inner
    }
}

impl std::ops::DerefMut for DedupStore {
    fn deref_mut(&mut self) -> &mut CommitStore {
        &mut self.inner
    }
}

impl crate::commit::CommitControlPort for DedupStore {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> std::result::Result<Option<crate::commit::VersionedObject>, crate::commit::CommitError>
    {
        self.inner.read(path, timeout)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<u64, crate::commit::CommitError> {
        self.inner.create_immutable(path, bytes, timeout)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<crate::commit::CasResult, crate::commit::CommitError> {
        self.inner
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }
    fn verify_output(
        &mut self,
        object: &crate::commit::ObjectRef,
        timeout: Duration,
    ) -> std::result::Result<(), crate::commit::CommitError> {
        self.inner.verify_output(object, timeout)
    }
    fn read_output(
        &mut self,
        object: &crate::commit::ObjectRef,
        max_bytes: usize,
        _: Duration,
    ) -> std::result::Result<Vec<u8>, crate::commit::CommitError> {
        match self.staged.lock().unwrap().get(&object.path) {
            Some(bytes) if bytes.len() <= max_bytes => Ok(bytes.clone()),
            _ => Err(crate::commit::CommitError::StoreFailure),
        }
    }
    fn collects_objects(&self) -> bool {
        true
    }
    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        _: Duration,
    ) -> std::result::Result<bool, crate::commit::CommitError> {
        if self.fail_deletes {
            return Err(crate::commit::CommitError::StoreFailure);
        }
        let mut staged = self.staged.lock().unwrap();
        // Every staged object of these tests has the generation its writer counted from 1.
        let _ = generation;
        Ok(staged.remove(path).is_some())
    }
}

fn parquet_plan_with(mutate: impl FnOnce(&mut Value)) -> ExecutionPlan {
    parquet_plan_over(
        mutate,
        json!({
            "type": "object",
            "properties": {
                "id": {"type": ["integer", "null"]},
                "date": {"type": "string"},
                "val": {"type": "string"}
            }
        }),
    )
}

fn parquet_plan_over(mutate: impl FnOnce(&mut Value), schema: Value) -> ExecutionPlan {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["cursor_sync"] = json!({
        "type":"DatetimeCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "cursor_granularity":"P1D","step":"P2D","start_datetime":"2026-09-01",
        "end_datetime":"2026-09-10",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    source["streams"][0]["primary_key"] = json!("id");
    mutate(&mut source);
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let mapper = crate::mapping::Mapper::compile(&schema, "parquet").unwrap();
    let mut plan = compile_with_mapper(
        &source,
        &pipeline,
        Some(mapper.clone()),
        Some(DestinationConfig {
            date_partitioning: None,
            bucket: "test-bucket".into(),
            prefix: "".into(),
            format: DestinationFormat::Parquet,
            write_mode: WriteMode::Append,
            schema: mapper.format_schema().clone(),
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
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "fixture".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
    });
    plan
}

fn seeded_parquet(
    plan: &ExecutionPlan,
    staged: &Staged,
    shared: &SharedStaged,
    initial_rows: Vec<Value>,
) -> DedupStore {
    let mut store = DedupStore {
        inner: CommitStore::default(),
        staged: shared.clone(),
        fail_deletes: false,
    };
    let mut live = Http::new(vec![
        (200, json!({"items": initial_rows})),
        (200, json!({"items": []})),
        (200, json!({"items": []})),
        (200, json!({"items": []})),
        (
            200,
            json!({"items": [{"id": 999, "date": "2026-09-10", "val": "tail"}]}),
        ),
    ]);
    plan.execute_and_commit_selected_streams(
        &mut store,
        "test",
        "live-1".into(),
        "live-1".into(),
        "live-worker",
        policy(),
        &NeverCancelled,
        &mut live,
        &mut Secrets::default(),
        &mut clock_at(NOW),
        RepairSink::new("live-1", "live-1", staged).with_shared(shared),
        &Limits::default(),
        &BTreeMap::new(),
    )
    .unwrap();
    store
}

#[test]
fn skip_existing_writes_only_new_keys_dedups_within_window_and_counts_existing_without_key() {
    let mut plan = parquet_plan_with(|_| {});
    let staged = Staged::default();
    let shared = SharedStaged::default();
    let initial: Vec<Value> = (1..=4)
        .map(|id| json!({"id": id, "date": "2026-09-03", "val": "old"}))
        .chain(std::iter::once(
            json!({"id": null, "date": "2026-09-03", "val": "no-key"}),
        ))
        .collect();
    let mut store = seeded_parquet(&plan, &staged, &shared, initial);
    let pointer = pointer_of(&store.inner);
    let resolution = plan
        .resolve_repair(
            &RepairRequest {
                pipeline_id: "test",
                stream: "items",
                from: "2026-09-03",
                to: "2026-09-05",
                step: "P2D",
                dedup: RepairDedup::SkipExisting,
                allow_before_start_date: false,
                destination_supported: true,
                now: parse_datetime(NOW).unwrap(),
            },
            Some(&pointer),
        )
        .unwrap();
    let run_id = resolution.run_id.clone().unwrap();
    plan.set_repair(resolution);

    // 4 existing (1..=4), 2 new (5, 6), plus a duplicate of 5 inside the same window.
    let mut http = Http::new(vec![(
        200,
        json!({"items": [
            {"id": 1, "date": "2026-09-03", "val": "changed-but-skipped"},
            {"id": 2, "date": "2026-09-03", "val": "old"},
            {"id": 3, "date": "2026-09-04", "val": "old"},
            {"id": 4, "date": "2026-09-04", "val": "old"},
            {"id": 5, "date": "2026-09-03", "val": "new-a"},
            {"id": 5, "date": "2026-09-04", "val": "new-dup"},
            {"id": 6, "date": "2026-09-04", "val": "new-b"}
        ]}),
    )]);
    let RepairRunOutcome::Ran(committed) = plan
        .execute_repair_and_commit(
            &mut store,
            "test",
            "a1".into(),
            "repair-worker",
            policy(),
            &NeverCancelled,
            &mut http,
            &mut Secrets::default(),
            &mut clock_at(NOW),
            RepairSink::new(&run_id, "a1", &staged).with_shared(&shared),
            &Limits::default(),
            &BTreeMap::new(),
            &[],
        )
        .unwrap()
    else {
        panic!("expected a repair run");
    };
    let report = committed.outcome.report.repair.unwrap();
    assert_eq!(report.counts.rows_written, 2);
    assert_eq!(report.counts.rows_skipped_existing, 5);
    assert_eq!(report.counts.existing_rows_without_key, 1);

    let after = pointer_of(&store.inner);
    let entry = &after.repairs.as_ref().unwrap().entries["r1"];
    assert_eq!(entry.status, RepairStatus::Complete);
    assert_eq!(entry.counts.rows_written, 2);
    assert_eq!(entry.counts.rows_skipped_existing, 5);
    assert_eq!(entry.counts.existing_rows_without_key, 1);
    let written = rows_of(&after, &staged, true);
    assert_eq!(written.len(), 2);
    assert_eq!(written[0]["id"], 5);
    assert_eq!(written[1]["id"], 6);
}

#[test]
fn when_changed_skips_identical_content_and_writes_changed_rows() {
    let mut plan = parquet_plan_with(|_| {});
    let staged = Staged::default();
    let shared = SharedStaged::default();
    let initial = vec![
        json!({"id": 1, "date": "2026-09-03", "val": "same"}),
        json!({"id": 2, "date": "2026-09-03", "val": "old"}),
    ];
    let mut store = seeded_parquet(&plan, &staged, &shared, initial);
    let pointer = pointer_of(&store.inner);
    let resolution = plan
        .resolve_repair(
            &RepairRequest {
                pipeline_id: "test",
                stream: "items",
                from: "2026-09-03",
                to: "2026-09-05",
                step: "P2D",
                dedup: RepairDedup::WhenChanged,
                allow_before_start_date: false,
                destination_supported: true,
                now: parse_datetime(NOW).unwrap(),
            },
            Some(&pointer),
        )
        .unwrap();
    let run_id = resolution.run_id.clone().unwrap();
    plan.set_repair(resolution);

    // Row 1 is unchanged (only _runnel_* metadata differs on re-extraction), row 2 changed, row 3 is new.
    let mut http = Http::new(vec![(
        200,
        json!({"items": [
            {"id": 1, "date": "2026-09-03", "val": "same"},
            {"id": 2, "date": "2026-09-03", "val": "updated"},
            {"id": 3, "date": "2026-09-04", "val": "brand-new"}
        ]}),
    )]);
    let RepairRunOutcome::Ran(committed) = plan
        .execute_repair_and_commit(
            &mut store,
            "test",
            "a1".into(),
            "repair-worker",
            policy(),
            &NeverCancelled,
            &mut http,
            &mut Secrets::default(),
            &mut clock_at(NOW),
            RepairSink::new(&run_id, "a1", &staged).with_shared(&shared),
            &Limits::default(),
            &BTreeMap::new(),
            &[],
        )
        .unwrap()
    else {
        panic!("expected a repair run");
    };
    let report = committed.outcome.report.repair.unwrap();
    assert_eq!(report.counts.rows_written, 2);
    assert_eq!(report.counts.rows_skipped_unchanged, 1);

    let after = pointer_of(&store.inner);
    let written = rows_of(&after, &staged, true);
    assert_eq!(written.len(), 2);
    assert_eq!(written[0]["id"], 2);
    assert_eq!(written[0]["val"], "updated");
    assert_eq!(written[1]["id"], 3);
}

/// A repair of `[2026-09-03, 2026-09-05)` with `dedup` over a Parquet view whose storage returns what
/// `reading_like_storage` says, with `initial` committed and `again` read from the source. Returns
/// what the repair reported.
fn repair_over_storage_like_view(
    schema: &Value,
    key: &str,
    dedup: RepairDedup,
    initial: Vec<Value>,
    again: Vec<Value>,
) -> crate::commit::RepairCounts {
    let mut plan = parquet_plan_over(
        |source| source["streams"][0]["primary_key"] = json!(key),
        schema.clone(),
    );
    let staged = Staged::default();
    let shared = SharedStaged::default();
    let mut store = seeded_parquet(&plan, &staged, &shared, initial);
    let pointer = pointer_of(&store.inner);
    let resolution = plan
        .resolve_repair(
            &RepairRequest {
                pipeline_id: "test",
                stream: "items",
                from: "2026-09-03",
                to: "2026-09-05",
                step: "P2D",
                dedup,
                allow_before_start_date: false,
                destination_supported: true,
                now: parse_datetime(NOW).unwrap(),
            },
            Some(&pointer),
        )
        .unwrap();
    let run_id = resolution.run_id.clone().unwrap();
    plan.set_repair(resolution);
    let mut http = Http::new(vec![(200, json!({ "items": again }))]);
    let RepairRunOutcome::Ran(committed) = plan
        .execute_repair_and_commit(
            &mut store,
            "test",
            "a1".into(),
            "repair-worker",
            policy(),
            &NeverCancelled,
            &mut http,
            &mut Secrets::default(),
            &mut clock_at(NOW),
            RepairSink::new(&run_id, "a1", &staged)
                .with_shared(&shared)
                .reading_like_storage(schema),
            &Limits::default(),
            &BTreeMap::new(),
            &[],
        )
        .unwrap()
    else {
        panic!("expected a repair run");
    };
    committed.outcome.report.repair.unwrap().counts
}

#[test]
fn a_date_time_key_written_with_an_offset_is_the_key_storage_returns_as_a_utc_instant() {
    // The row is committed with `+01:00`; storage keeps the instant and reads it back as UTC.
    let schema = json!({
        "type": "object",
        "properties": {
            "stamp": {"type": "string", "format": "date-time"},
            "date": {"type": "string"},
            "val": {"type": "string"}
        }
    });
    let row = json!({"stamp": "2026-09-03T09:00:00+01:00", "date": "2026-09-03", "val": "a"});
    let counts = repair_over_storage_like_view(
        &schema,
        "stamp",
        RepairDedup::SkipExisting,
        vec![row.clone()],
        vec![row],
    );
    assert_eq!(
        (counts.rows_written, counts.rows_skipped_existing),
        (0, 1),
        "the same instant is the same key: {counts:?}"
    );
}

#[test]
fn an_optional_column_the_source_leaves_out_is_the_null_storage_returns() {
    let schema = json!({
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "date": {"type": "string"},
            "note": {"type": ["string", "null"]}
        }
    });
    let row = json!({"id": 7, "date": "2026-09-03"});
    let counts = repair_over_storage_like_view(
        &schema,
        "id",
        RepairDedup::WhenChanged,
        vec![row.clone()],
        vec![row],
    );
    assert_eq!(
        (counts.rows_written, counts.rows_skipped_unchanged),
        (0, 1),
        "an absent optional column and a stored null are the same content: {counts:?}"
    );
}

#[test]
fn repair_dedup_memory_budget_fails_naming_folder_and_commits_nothing() {
    let mut plan = parquet_plan_with(|_| {});
    let staged = Staged::default();
    let shared = SharedStaged::default();
    let initial: Vec<Value> = (1..=300)
        .map(|id| json!({"id": id, "date": "2026-09-03", "val": "v"}))
        .collect();
    let mut store = seeded_parquet(&plan, &staged, &shared, initial);
    let pointer = pointer_of(&store.inner);
    let resolution = plan
        .resolve_repair(
            &RepairRequest {
                pipeline_id: "test",
                stream: "items",
                from: "2026-09-03",
                to: "2026-09-05",
                step: "P2D",
                dedup: RepairDedup::SkipExisting,
                allow_before_start_date: false,
                destination_supported: true,
                now: parse_datetime(NOW).unwrap(),
            },
            Some(&pointer),
        )
        .unwrap();
    let run_id = resolution.run_id.clone().unwrap();
    plan.set_repair(resolution);

    let mut http = Http::new(vec![(
        200,
        json!({"items": [{"id": 301, "date": "2026-09-03", "val": "new"}]}),
    )]);
    // 300 existing rows * 48 bytes = 14,400 bytes; 10 KiB fits the 1-row response and mapped
    // record, while failing the folder's key-set charge with RNL-REPAIR-DEDUP-MEMORY.
    plan.shared_memory = Some(crate::execution::MemoryBudget::new(10 * 1024));
    let result = plan.execute_repair_and_commit(
        &mut store,
        "test",
        "a1".into(),
        "repair-worker",
        policy(),
        &NeverCancelled,
        &mut http,
        &mut Secrets::default(),
        &mut clock_at(NOW),
        RepairSink::new(&run_id, "a1", &staged).with_shared(&shared),
        &Limits::default(),
        &BTreeMap::new(),
        &[],
    );
    let error = match result {
        Err(crate::execution::CommittedExecutionError::Execution(error)) => error,
        Err(other) => panic!("expected RepairDedupMemory error, got commit error: {other:?}"),
        Ok(_) => panic!("expected RepairDedupMemory error, got Ok"),
    };
    assert_eq!(error.code(), "RNL-REPAIR-DEDUP-MEMORY");
    assert!(
        error.to_string().contains("items"),
        "error message should name the folder/stream: {error}"
    );
    let after = pointer_of(&store.inner);
    assert!(rows_of(&after, &staged, true).is_empty());
    let entry = &after.repairs.as_ref().unwrap().entries["r1"];
    assert_eq!(entry.windows_committed, 0);
}

#[test]
fn repair_dedup_missing_primary_key_in_new_row_fails_and_commits_nothing() {
    let mut plan = parquet_plan_with(|_| {});
    let staged = Staged::default();
    let shared = SharedStaged::default();
    let mut store = seeded_parquet(
        &plan,
        &staged,
        &shared,
        vec![json!({"id": 1, "date": "2026-09-03", "val": "v"})],
    );
    let pointer = pointer_of(&store.inner);
    let resolution = plan
        .resolve_repair(
            &RepairRequest {
                pipeline_id: "test",
                stream: "items",
                from: "2026-09-03",
                to: "2026-09-05",
                step: "P2D",
                dedup: RepairDedup::SkipExisting,
                allow_before_start_date: false,
                destination_supported: true,
                now: parse_datetime(NOW).unwrap(),
            },
            Some(&pointer),
        )
        .unwrap();
    let run_id = resolution.run_id.clone().unwrap();
    plan.set_repair(resolution);

    let mut http = Http::new(vec![(
        200,
        json!({"items": [{"id": null, "date": "2026-09-03", "val": "missing-key"}]}),
    )]);
    let result = plan.execute_repair_and_commit(
        &mut store,
        "test",
        "a1".into(),
        "repair-worker",
        policy(),
        &NeverCancelled,
        &mut http,
        &mut Secrets::default(),
        &mut clock_at(NOW),
        RepairSink::new(&run_id, "a1", &staged).with_shared(&shared),
        &Limits::default(),
        &BTreeMap::new(),
        &[],
    );
    let Err(crate::execution::CommittedExecutionError::Execution(error)) = result else {
        panic!("expected primary key missing error");
    };
    assert_eq!(error.code(), crate::dedup::PRIMARY_KEY_MISSING_CODE);
    let after = pointer_of(&store.inner);
    assert!(rows_of(&after, &staged, true).is_empty());
}

/// Shared handle to one `DedupStore` so two threads (repair and live run) can contend on the
/// same pipeline lease and yield request.
#[derive(Clone)]
struct SharedCommitStore(std::sync::Arc<std::sync::Mutex<DedupStore>>);

impl crate::commit::CommitControlPort for SharedCommitStore {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> std::result::Result<Option<crate::commit::VersionedObject>, crate::commit::CommitError>
    {
        self.0.lock().unwrap().read(path, timeout)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<u64, crate::commit::CommitError> {
        self.0
            .lock()
            .unwrap()
            .create_immutable(path, bytes, timeout)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<crate::commit::CasResult, crate::commit::CommitError> {
        self.0
            .lock()
            .unwrap()
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }
    fn verify_output(
        &mut self,
        object: &crate::commit::ObjectRef,
        timeout: Duration,
    ) -> std::result::Result<(), crate::commit::CommitError> {
        self.0.lock().unwrap().verify_output(object, timeout)
    }
    fn read_output(
        &mut self,
        object: &crate::commit::ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> std::result::Result<Vec<u8>, crate::commit::CommitError> {
        self.0
            .lock()
            .unwrap()
            .read_output(object, max_bytes, timeout)
    }
    fn collects_objects(&self) -> bool {
        true
    }
    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> std::result::Result<bool, crate::commit::CommitError> {
        self.0
            .lock()
            .unwrap()
            .delete_object_generation(path, generation, timeout)
    }
}

#[test]
fn a_live_run_and_a_repair_interleave_through_the_yield_request_without_losing_a_window() {
    use std::sync::{Arc, Barrier, Mutex};

    let mut repair_plan = plan();
    let staged = Staged::default();
    let initial_store = seeded(&repair_plan, &staged);
    let shared_staged = initial_store.staged.clone();
    let shared_store = SharedCommitStore(Arc::new(Mutex::new(initial_store)));

    // Live plan extends end_datetime to 2026-09-12 so the live run has a new window [11, 12]
    // after the seeded live cursor at 2026-09-10.
    let live_plan = plan_with(|source| {
        source["streams"][0]["cursor_sync"]["end_datetime"] = json!("2026-09-12");
    });

    let pointer_before = pointer_of(&shared_store.0.lock().unwrap());
    let resolution = repair_plan
        .resolve_repair(
            &RepairRequest {
                pipeline_id: "test",
                stream: "items",
                from: RANGE.0,
                to: RANGE.1,
                step: "P2D",
                dedup: RepairDedup::Replace,
                allow_before_start_date: false,
                destination_supported: true,
                now: parse_datetime(NOW).unwrap(),
            },
            Some(&pointer_before),
        )
        .unwrap();
    let run_id_1 = resolution.run_id.clone().unwrap();
    repair_plan.set_repair(resolution);

    let repair_in_window_1 = Arc::new(Barrier::new(2));
    let live_yield_written = Arc::new(Barrier::new(2));

    struct BarrierHttp {
        inner: RepairHttp,
        entered: Arc<Barrier>,
        proceed: Arc<Barrier>,
        tripped: bool,
    }
    impl HttpPort for BarrierHttp {
        fn send(
            &mut self,
            request: &HttpRequest,
            max: usize,
            timeout: Duration,
        ) -> Result<HttpResponse> {
            if !self.tripped {
                self.tripped = true;
                self.entered.wait();
                self.proceed.wait();
            }
            self.inner.send(request, max, timeout)
        }
    }

    let store_for_live = shared_store.clone();
    let entered = repair_in_window_1.clone();
    let proceed = live_yield_written.clone();
    let live_thread = std::thread::spawn(move || {
        // Wait until the repair holds the lease and is inside window 1.
        entered.wait();
        let mut live_store = store_for_live;
        let mut live_http = RepairHttp::new(0);
        let live_staged = Staged::default();
        let first_attempt = live_plan.execute_and_commit_selected_streams(
            &mut live_store,
            "test",
            "live-2".into(),
            "live-2-a1".into(),
            "live-worker",
            policy(),
            &NeverCancelled,
            &mut live_http,
            &mut Secrets::default(),
            // Later than repair's claim so the yield request is newer than the repair claim.
            &mut clock_at("2026-09-27T00:00:10Z"),
            RepairSink::new("live-2", "live-2-a1", &live_staged),
            &Limits::default(),
            &BTreeMap::new(),
        );
        assert!(
            matches!(
                first_attempt,
                Err(crate::execution::CommittedExecutionError::Commit(
                    crate::commit::CommitError::LeaseAlreadyHeld
                ))
            ),
            "live run must see LeaseAlreadyHeld while repair holds the lease"
        );
        // The live claim wrote the yield request; release the repair so it commits window 1 and yields.
        proceed.wait();
        live_plan
    });

    let mut repair_http = BarrierHttp {
        inner: RepairHttp::new(1),
        entered: repair_in_window_1,
        proceed: live_yield_written,
        tripped: false,
    };
    let mut repair_store = shared_store.clone();
    let RepairRunOutcome::Ran(first_repair) = repair_plan
        .execute_repair_and_commit(
            &mut repair_store,
            "test",
            "a1".into(),
            "repair-worker",
            policy(),
            &NeverCancelled,
            &mut repair_http,
            &mut Secrets::default(),
            &mut clock_at(NOW),
            RepairSink::new(&run_id_1, "a1", &staged).with_shared(&shared_staged),
            &Limits::default(),
            &BTreeMap::new(),
            &[],
        )
        .unwrap()
    else {
        panic!("expected repair run 1");
    };
    let live_plan = live_thread.join().unwrap();

    // Repair committed window 1 [03, 05) and yielded cleanly without touching the live cursor.
    let r1_report = first_repair.outcome.report.repair.unwrap();
    assert_eq!(r1_report.stopped, Some(crate::execution::RepairStop::Yield));
    assert_eq!(r1_report.windows, 1);
    let after_yield = pointer_of(&shared_store.0.lock().unwrap());
    assert!(after_yield.active_run.is_none());
    assert_eq!(after_yield.cursor_states, pointer_before.cursor_states);
    assert_eq!(
        after_yield.repairs.as_ref().unwrap().entries["r1"].done_through,
        parse_datetime("2026-09-05T00:00:00Z").unwrap()
    );

    // Now the live run takes the free lease and commits the new live window [11, 12].
    let mut live_http = RepairHttp::new(0);
    live_plan
        .execute_and_commit_selected_streams(
            &mut repair_store,
            "test",
            "live-2".into(),
            "live-2-a2".into(),
            "live-worker",
            policy(),
            &NeverCancelled,
            &mut live_http,
            &mut Secrets::default(),
            &mut clock_at("2026-09-27T00:00:20Z"),
            RepairSink::new("live-2", "live-2-a2", &staged).with_shared(&shared_staged),
            &Limits::default(),
            &BTreeMap::new(),
        )
        .unwrap();
    let after_live = pointer_of(&shared_store.0.lock().unwrap());
    let stream_key = pointer_key(&after_live);
    assert_eq!(
        after_live.cursor_states[&stream_key].value,
        json!("2026-09-12"),
        "live run advanced the live cursor to 2026-09-12"
    );

    // The yield request is now satisfied; repair resumes at 2026-09-05 and finishes [05, 09).
    let resolution_2 = repair_plan
        .resolve_repair(
            &RepairRequest {
                pipeline_id: "test",
                stream: "items",
                from: RANGE.0,
                to: RANGE.1,
                step: "P2D",
                dedup: RepairDedup::Replace,
                allow_before_start_date: false,
                destination_supported: true,
                now: parse_datetime("2026-09-27T00:00:30Z").unwrap(),
            },
            Some(&after_live),
        )
        .unwrap();
    let run_id_2 = resolution_2.run_id.clone().unwrap();
    repair_plan.set_repair(resolution_2);
    let mut resume_http = RepairHttp::new(1);
    let RepairRunOutcome::Ran(second_repair) = repair_plan
        .execute_repair_and_commit(
            &mut repair_store,
            "test",
            "a2".into(),
            "repair-worker",
            policy(),
            &NeverCancelled,
            &mut resume_http,
            &mut Secrets::default(),
            &mut clock_at("2026-09-27T00:00:30Z"),
            RepairSink::new(&run_id_2, "a2", &staged).with_shared(&shared_staged),
            &Limits::default(),
            &BTreeMap::new(),
            &[],
        )
        .unwrap()
    else {
        panic!("expected repair run 2");
    };
    let r2_report = second_repair.outcome.report.repair.unwrap();
    assert_eq!(r2_report.windows, 2);
    assert_eq!(r2_report.stopped, None);

    let final_pointer = pointer_of(&shared_store.0.lock().unwrap());
    // Live cursor stayed at what the live run wrote (2026-09-12).
    assert_eq!(
        final_pointer.cursor_states[&stream_key].value,
        json!("2026-09-12")
    );
    // Repair is complete, with all 3 windows [03, 09) committed once and zero lost windows.
    let entry = &final_pointer.repairs.as_ref().unwrap().entries["r1"];
    assert_eq!(entry.status, RepairStatus::Complete);
    assert_eq!(entry.windows_committed, 3);
    assert_eq!(
        dates(&rows_of(&final_pointer, &staged, true)),
        [
            "2026-09-03",
            "2026-09-04",
            "2026-09-05",
            "2026-09-06",
            "2026-09-07",
            "2026-09-08",
        ]
    );
    // Every live row (1..=12) is present once in the non-repair objects of the view.
    let live_rows = rows_of(&final_pointer, &staged, false);
    let mut live_dates = dates(&live_rows);
    live_dates.sort();
    live_dates.dedup();
    assert!(live_dates.contains(&"2026-09-11"));
    assert!(live_dates.contains(&"2026-09-12"));
}

/// The paths of the objects the pointer's view names, in view order.
fn view_paths(pointer: &CommitPointer) -> Vec<String> {
    pointer.streams[&pointer_key(pointer)]
        .objects
        .iter()
        .map(|object| object.path.clone())
        .collect()
}

/// `(day, id)` of every row the view holds, sorted.
fn view_rows(pointer: &CommitPointer, staged: &Staged) -> Vec<(String, i64)> {
    let mut rows = rows_of(pointer, staged, false)
        .iter()
        .map(|row| {
            (
                row["date"].as_str().unwrap().to_owned(),
                row["id"].as_i64().unwrap(),
            )
        })
        .collect::<Vec<_>>();
    rows.sort();
    rows
}

/// The view a replacing repair of days 3 to 8 leaves over a live view of days 1 to 10: the repair's
/// rows (ids ending in 1) for its days, the live rows (ids ending in 0) for the others, one row a day.
fn replaced_view() -> Vec<(String, i64)> {
    (1..=10_i64)
        .map(|day| {
            let id = if (3..=8).contains(&day) {
                day * 10 + 1
            } else {
                day * 10
            };
            (format!("2026-09-{day:02}"), id)
        })
        .collect()
}

fn superseded_record(store: &DedupStore) -> crate::commit::SupersededRecord {
    serde_json::from_slice(&store.objects[&crate::commit::repair_superseded_path("test")].bytes)
        .unwrap()
}

#[test]
fn a_replacing_repair_leaves_one_copy_of_each_row_and_deletes_what_it_superseded() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded_days(&plan, &staged, None);
    let before = pointer_of(&store);
    let seeded_paths = view_paths(&before);
    assert_eq!(view_rows(&before, &staged).len(), 10, "the live rows");
    let mut http = RepairHttp::new(1);
    let (result, _, views) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a1", NOW, RANGE, true,
    );
    let RepairRunOutcome::Ran(done) = result.unwrap() else {
        panic!("a run")
    };
    assert_eq!(done.outcome.report.repair.as_ref().unwrap().windows, 3);
    let after = pointer_of(&store);
    // The days of the range hold the repair's rows and no other, the rest of the view is what it was,
    // and no day has a second copy.
    assert_eq!(view_rows(&after, &staged), replaced_view());
    // The live cursor is what it was (R1), and each window was published.
    assert_eq!(
        serde_json::to_vec(&after.cursor_states).unwrap(),
        serde_json::to_vec(&before.cursor_states).unwrap()
    );
    assert_eq!(views.get(), 3);
    // What the swaps removed is deleted from storage, and what the view names is there.
    let held = view_paths(&after);
    let storage = store.staged.lock().unwrap();
    for path in &seeded_paths {
        assert_eq!(
            storage.contains_key(path),
            held.contains(path),
            "{path} is in storage exactly when the view names it"
        );
    }
    assert!(held.iter().all(|path| storage.contains_key(path)));
    drop(storage);
    assert!(superseded_record(&store).objects.is_empty());
    let entry = &after.repairs.as_ref().unwrap().entries["r1"];
    assert_eq!(
        (
            entry.status,
            entry.windows_committed,
            entry.counts.rows_written
        ),
        (RepairStatus::Complete, 3, 6)
    );
}

#[test]
fn a_delete_that_fails_after_the_commit_leaves_the_objects_for_the_next_settle() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded_days(&plan, &staged, None);
    store.fail_deletes = true;
    let mut http = RepairHttp::new(1);
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a1", NOW, RANGE, true,
    );
    // The repair is whole and its view has one copy of each row: only the clean-up is left.
    result.unwrap();
    let after = pointer_of(&store);
    assert_eq!(view_rows(&after, &staged), replaced_view());
    assert_eq!(
        after.repairs.as_ref().unwrap().entries["r1"].status,
        RepairStatus::Complete
    );
    let pending = superseded_record(&store).objects;
    assert!(
        !pending.is_empty(),
        "the objects it superseded are recorded"
    );
    let held = view_paths(&after);
    {
        let storage = store.staged.lock().unwrap();
        for object in &pending {
            assert!(storage.contains_key(&object.path), "not deleted yet");
            assert!(!held.contains(&object.path), "and not in the view");
        }
    }
    // The store answers again: settling deletes them and empties the record.
    store.fail_deletes = false;
    let settled =
        crate::commit::settle_superseded(&mut store, "test", Duration::from_secs(1)).unwrap();
    assert_eq!(settled.deleted as usize, pending.len());
    assert_eq!(settled.still_in_view, 0);
    let storage = store.staged.lock().unwrap();
    assert!(
        pending
            .iter()
            .all(|object| !storage.contains_key(&object.path))
    );
    drop(storage);
    assert!(superseded_record(&store).objects.is_empty());
}

#[test]
fn a_resumed_replacing_repair_deletes_what_the_window_before_it_superseded() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded_days(&plan, &staged, None);
    // The first run's deletes all fail and its source stops at the third window: its two committed
    // windows leave superseded objects behind and the repair is open.
    store.fail_deletes = true;
    let mut failing = RepairHttp::new(1);
    failing.panic_at = Some("2026-09-07");
    let crash = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_repair(
            &mut plan,
            &mut store,
            &mut failing,
            &staged,
            "a1",
            NOW,
            RANGE,
            true,
        )
    }));
    assert!(
        crash.is_err(),
        "the fixture stops the runner at the third window"
    );
    let pending = superseded_record(&store).objects;
    assert!(!pending.is_empty());
    // The lease expires; the same command continues once the store deletes again, and the first
    // thing it does is delete what the earlier windows superseded.
    let retry_at = "2026-09-27T00:01:01Z";
    crate::commit::recover_expired_run(
        &mut store,
        "test",
        parse_datetime(retry_at).unwrap(),
        Duration::from_secs(1),
    )
    .unwrap()
    .unwrap();
    store.fail_deletes = false;
    let mut http = RepairHttp::new(1);
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a2", retry_at, RANGE, true,
    );
    result.unwrap();
    assert_eq!(
        http.requested,
        [("2026-09-07".to_owned(), "2026-09-08".to_owned())],
        "only the window that was not committed is read again"
    );
    let after = pointer_of(&store);
    assert_eq!(view_rows(&after, &staged), replaced_view());
    let storage = store.staged.lock().unwrap();
    let held = view_paths(&after);
    assert!(
        pending
            .iter()
            .all(|object| held.contains(&object.path) || !storage.contains_key(&object.path))
    );
    drop(storage);
    assert!(superseded_record(&store).objects.is_empty());
}

#[test]
fn a_source_failure_leaves_the_view_and_the_period_as_they_were() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded_days(&plan, &staged, None);
    let before = pointer_of(&store);
    let resolution = resolve(&plan, &store, RANGE.0, RANGE.1);
    let run_id = resolution.run_id.clone().unwrap();
    plan.set_repair(resolution);
    // The source fails on the first window, before it returned a row of the period.
    let mut http = Http::new(vec![(400, json!({"error": "unavailable"}))]);
    let shared = store.staged.clone();
    let result = plan.execute_repair_and_commit(
        &mut store,
        "test",
        "a1".into(),
        "repair-worker",
        policy(),
        &NeverCancelled,
        &mut http,
        &mut Secrets::default(),
        &mut clock_at(NOW),
        RepairSink::new(&run_id, "a1", &staged).with_shared(&shared),
        &Limits::default(),
        &BTreeMap::new(),
        &[],
    );
    assert!(result.is_err(), "the window fails");
    let after = pointer_of(&store);
    assert_eq!(
        view_paths(&after),
        view_paths(&before),
        "the view is untouched"
    );
    assert_eq!(
        view_rows(&after, &staged),
        view_rows(&before, &staged),
        "the period still holds its rows"
    );
    let storage = shared.lock().unwrap();
    assert!(
        view_paths(&before)
            .iter()
            .all(|path| storage.contains_key(path))
    );
    assert!(
        !store
            .objects
            .contains_key(&crate::commit::repair_superseded_path("test")),
        "nothing was recorded for deletion"
    );
    assert_eq!(
        after.repairs.as_ref().unwrap().entries["r1"].windows_committed,
        0
    );
}

#[test]
fn a_window_that_read_no_row_replaces_nothing() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded_days(&plan, &staged, None);
    let before = pointer_of(&store);
    let mut http = RepairHttp::new(1);
    // The source answers every window with no row at all.
    http.quiet = vec!["2026-09-03", "2026-09-05", "2026-09-07"];
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a1", NOW, RANGE, true,
    );
    result.unwrap();
    let after = pointer_of(&store);
    assert_eq!(view_paths(&after), view_paths(&before));
    assert_eq!(view_rows(&after, &staged), view_rows(&before, &staged));
    assert_eq!(
        after.repairs.as_ref().unwrap().entries["r1"].status,
        RepairStatus::Complete
    );
}

// ---- Streams with partitions and asynchronous jobs --------------------------------------------

fn tenant_key(tenant: &str) -> String {
    super::super::cursor::partition_state_key(json!({"tenant":tenant}).as_object().unwrap())
        .unwrap()
}

/// The two tenants in the order a repair reads them: the order of their keys.
fn tenants_in_key_order() -> [&'static str; 2] {
    let mut tenants = ["a", "b"];
    tenants.sort_by_key(|tenant| tenant_key(tenant));
    tenants
}

fn tenant_code(tenant: &str) -> i64 {
    if tenant == "a" { 1 } else { 2 }
}

/// The source of a stream with two partitions: one row per day of the window it is asked for and
/// of the tenant it is asked for, the tenant in the id (`day * 100 + tenant * 10 + variant`).
struct TenantHttp {
    /// (tenant, start, end) of each request, in order.
    requested: Vec<(String, String, String)>,
    variant: i64,
    /// The request at which the process is lost: a tenant and a window start.
    panic_at: Option<(&'static str, &'static str)>,
    /// The last day the source holds a row of a tenant for, when it is not the end of the month.
    through: BTreeMap<&'static str, i64>,
}
impl TenantHttp {
    fn new(variant: i64) -> Self {
        Self {
            requested: Vec::new(),
            variant,
            panic_at: None,
            through: BTreeMap::new(),
        }
    }

    /// The live run's source, which holds rows of `tenant` through `day` only (`0`: none), so the
    /// view has no row of that tenant after the live run's cursor for it.
    fn live_through(tenant: &'static str, day: i64) -> Self {
        let mut http = Self::new(0);
        http.through.insert(tenant, day);
        http
    }

    fn windows_of(&self, tenant: &str) -> Vec<(String, String)> {
        self.requested
            .iter()
            .filter(|request| request.0 == tenant)
            .map(|request| (request.1.clone(), request.2.clone()))
            .collect()
    }
}
impl HttpPort for TenantHttp {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let url = url::Url::parse(&request.url).unwrap();
        let query = url.query_pairs().collect::<BTreeMap<_, _>>();
        let tenant = query["tenant"].to_string();
        let (start, end) = (query["start"].to_string(), query["end"].to_string());
        self.requested
            .push((tenant.clone(), start.clone(), end.clone()));
        if self.panic_at == Some((tenant.as_str(), start.as_str())) {
            panic!("simulated process loss at the request of {tenant} from {start}");
        }
        let items: Vec<Value> = (day_number(&start)..=day_number(&end))
            .filter(|day| {
                self.through
                    .get(tenant.as_str())
                    .is_none_or(|last| day <= last)
            })
            .map(|day| {
                json!({
                    "id": day * 100 + tenant_code(&tenant) * 10 + self.variant,
                    "date": format!("2026-09-{day:02}")
                })
            })
            .collect();
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({ "items": items })).unwrap(),
        })
    }
}

fn partitioned_plan(shared_cursor: bool) -> ExecutionPlan {
    plan_with(|source| {
        source["streams"][0]["reader"]["partition_by"] = json!({
            "type":"ListPartitions","values":["a","b"],"cursor_field":"tenant",
            "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"tenant"}
        });
        if shared_cursor {
            source["streams"][0]["cursor_sync"]["global_substream_cursor"] = json!(true);
        }
    })
}

/// Moves, adds (`Some`) or removes (`None`) one partition's live cursor, as a live run that stopped
/// earlier on it, or has not read it, would have.
fn put_partition_cursor(store: &mut CommitStore, tenant: &str, value: Option<&str>) {
    let mut pointer = pointer_of(store);
    let key = pointer_key(&pointer);
    let states = pointer
        .cursor_states
        .get_mut(&key)
        .unwrap()
        .value
        .as_object_mut()
        .unwrap();
    match value {
        Some(value) => {
            states.insert(tenant_key(tenant), json!(value));
        }
        None => {
            states.remove(&tenant_key(tenant));
        }
    }
    store.objects.get_mut(POINTER_PATH).unwrap().bytes = serde_json::to_vec(&pointer).unwrap();
}

/// The windows of the fixture's range, as the requests carry them.
const WINDOWS: [(&str, &str); 3] = [
    ("2026-09-03", "2026-09-04"),
    ("2026-09-05", "2026-09-06"),
    ("2026-09-07", "2026-09-08"),
];

fn request_of(tenant: &str, window: (&str, &str)) -> (String, String, String) {
    (tenant.to_owned(), window.0.to_owned(), window.1.to_owned())
}

/// What the view holds of `tenant`: `(day, variant)` of each row, the variant being the last digit
/// of the id (0 for the live run's rows, 1 for the repair's), sorted.
fn view_of_tenant(rows: &[Value], tenant: &str) -> Vec<(i64, i64)> {
    let mut view = rows
        .iter()
        .filter(|row| (row["id"].as_i64().unwrap() / 10) % 10 == tenant_code(tenant))
        .map(|row| {
            let id = row["id"].as_i64().unwrap();
            assert_eq!(
                row["date"].as_str().unwrap(),
                format!("2026-09-{:02}", id / 100)
            );
            (id / 100, id % 10)
        })
        .collect::<Vec<_>>();
    view.sort_unstable();
    view
}

/// The view a replacing repair leaves of one tenant: the live run's rows of days 1 to `live`, and
/// for each day of `repaired` the source's row in place of the live one (or alone, after `live`).
fn replaced_tenant_view(live: i64, repaired: std::ops::RangeInclusive<i64>) -> Vec<(i64, i64)> {
    let replaced = repaired.clone();
    let mut view: Vec<(i64, i64)> = (1..=live)
        .filter(|day| !replaced.contains(day))
        .map(|day| (day, 0))
        .chain(repaired.map(|day| (day, 1)))
        .collect();
    view.sort_unstable();
    view
}

#[test]
fn a_stream_with_partitions_is_repaired_one_window_at_a_time_through_every_partition() {
    let mut plan = partitioned_plan(false);
    let staged = Staged::default();
    // The live run stopped on tenant b four days before it did on tenant a: its rows end at the
    // 6th, and so does its cursor.
    let mut store = seeded_from(&plan, &staged, &mut TenantHttp::live_through("b", 6));
    let before = pointer_of(&store);
    let key = pointer_key(&before);
    let mut http = TenantHttp::new(1);
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a1", NOW, RANGE, true,
    );
    let RepairRunOutcome::Ran(done) = result.unwrap() else {
        panic!("a run")
    };
    // A window is read through every partition, in the order of their keys, before the next window.
    // Tenant b is read as far as its own cursor, one day on (the rows dated at the cursor are read
    // again), so it takes no part in the last window.
    let [first, second] = tenants_in_key_order();
    let expected: Vec<_> = WINDOWS
        .iter()
        .flat_map(|window| {
            [first, second]
                .into_iter()
                .filter(move |tenant| !(*tenant == "b" && window.0 == "2026-09-07"))
                .map(move |tenant| request_of(tenant, *window))
        })
        .collect();
    assert_eq!(http.requested, expected);
    let report = done.outcome.report.repair.clone().unwrap();
    // One commit unit for each window, whatever the number of partitions; b's four rows, a's six.
    assert_eq!((report.windows, report.counts.rows_written), (3, 10));
    let after = pointer_of(&store);
    // The period ends with exactly the source's rows: one row a day of each partition, the live
    // run's rows of those days gone, the rows outside the period as they were.
    let rows = rows_of(&after, &staged, false);
    assert_eq!(view_of_tenant(&rows, "a"), replaced_tenant_view(10, 3..=8));
    assert_eq!(view_of_tenant(&rows, "b"), replaced_tenant_view(6, 3..=6));
    // R1: no live cursor moved, and the entry is complete through the range.
    assert_eq!(
        serde_json::to_vec(&after.cursor_states).unwrap(),
        serde_json::to_vec(&before.cursor_states).unwrap()
    );
    assert_eq!(after.streams[&key].identity, before.streams[&key].identity);
    let entry = &after.repairs.as_ref().unwrap().entries["r1"];
    assert_eq!(entry.status, RepairStatus::Complete);
    assert_eq!(entry.windows_committed, 3);
    assert_eq!(entry.done_through, entry.to);
}

#[test]
fn a_partition_the_live_run_has_not_read_is_left_to_the_live_run() {
    let mut plan = partitioned_plan(false);
    let staged = Staged::default();
    // The live run has not read tenant b: the view holds no row of it, and it has no cursor.
    let mut store = seeded_from(&plan, &staged, &mut TenantHttp::live_through("b", 0));
    put_partition_cursor(&mut store, "b", None);
    let mut http = TenantHttp::new(1);
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a1", NOW, RANGE, true,
    );
    result.unwrap();
    assert!(http.windows_of("b").is_empty());
    assert_eq!(http.windows_of("a").len(), 3);
    let after = pointer_of(&store);
    let rows = rows_of(&after, &staged, false);
    assert_eq!(view_of_tenant(&rows, "a"), replaced_tenant_view(10, 3..=8));
    assert!(
        view_of_tenant(&rows, "b").is_empty(),
        "left to the live run"
    );
    assert_eq!(
        after.repairs.as_ref().unwrap().entries["r1"].status,
        RepairStatus::Complete
    );
}

#[test]
fn a_stream_with_one_cursor_for_every_partition_is_repaired_through_the_range_in_each() {
    let mut plan = partitioned_plan(true);
    let staged = Staged::default();
    let mut store = seeded_from(&plan, &staged, &mut TenantHttp::new(0));
    let before = pointer_of(&store);
    let key = pointer_key(&before);
    assert_eq!(before.cursor_states[&key].value, json!("2026-09-10"));
    let mut http = TenantHttp::new(1);
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a1", NOW, RANGE, true,
    );
    let RepairRunOutcome::Ran(done) = result.unwrap() else {
        panic!("a run")
    };
    for tenant in ["a", "b"] {
        assert_eq!(http.windows_of(tenant).len(), 3, "{tenant}");
    }
    let report = done.outcome.report.repair.clone().unwrap();
    assert_eq!((report.windows, report.counts.rows_written), (3, 12));
    let after = pointer_of(&store);
    let rows = rows_of(&after, &staged, false);
    for tenant in ["a", "b"] {
        assert_eq!(
            view_of_tenant(&rows, tenant),
            replaced_tenant_view(10, 3..=8),
            "{tenant}: the period holds the source's rows and no other"
        );
    }
    assert_eq!(after.cursor_states[&key], before.cursor_states[&key]);
    assert_eq!(
        after.repairs.as_ref().unwrap().entries["r1"].status,
        RepairStatus::Complete
    );
}

#[test]
fn a_process_lost_inside_a_window_resumes_at_that_window_for_every_partition() {
    let mut plan = partitioned_plan(true);
    let staged = Staged::default();
    let mut store = seeded_from(&plan, &staged, &mut TenantHttp::new(0));
    let before = pointer_of(&store);
    let [first, second] = tenants_in_key_order();
    let mut lost = TenantHttp::new(1);
    lost.panic_at = Some((second, "2026-09-07"));
    let crash = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_repair(
            &mut plan, &mut store, &mut lost, &staged, "a1", NOW, RANGE, true,
        )
    }));
    assert!(
        crash.is_err(),
        "the fixture stops the runner in the third window"
    );
    let crashed = pointer_of(&store);
    // The first partition's rows of the third window were staged, and nothing of the window was
    // committed: the entry stands at the end of the second window.
    let entry = &crashed.repairs.as_ref().unwrap().entries["r1"];
    assert_eq!(entry.windows_committed, 2);
    assert_eq!(entry.done_through, parse_datetime("2026-09-07").unwrap());
    let retry_at = "2026-09-27T00:01:01Z";
    let expired = crate::commit::recover_expired_run(
        &mut store,
        "test",
        parse_datetime(retry_at).unwrap(),
        Duration::from_secs(1),
    )
    .unwrap()
    .unwrap();
    assert!(expired.ended_by_expiry);
    let mut http = TenantHttp::new(1);
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a2", retry_at, RANGE, true,
    );
    result.unwrap();
    assert_eq!(
        http.requested,
        [
            request_of(first, WINDOWS[2]),
            request_of(second, WINDOWS[2])
        ],
        "only the window that was not committed is read again, through every partition"
    );
    let after = pointer_of(&store);
    let rows = rows_of(&after, &staged, false);
    for tenant in [first, second] {
        assert_eq!(
            view_of_tenant(&rows, tenant),
            replaced_tenant_view(10, 3..=8),
            "{tenant}: each row of each window is in the view once, and the period holds only the source's"
        );
    }
    let key = pointer_key(&after);
    assert_eq!(after.cursor_states[&key], before.cursor_states[&key]);
    let entry = &after.repairs.as_ref().unwrap().entries["r1"];
    assert_eq!((entry.runs, entry.status), (2, RepairStatus::Complete));
}

#[test]
fn a_partition_that_appears_between_two_runs_is_read_in_every_later_window() {
    let mut plan = partitioned_plan(false);
    let staged = Staged::default();
    // Tenant b has no cursor when the repair starts: the live run has not read it, and the view
    // holds no row of it.
    let mut store = seeded_from(&plan, &staged, &mut TenantHttp::live_through("b", 0));
    put_partition_cursor(&mut store, "b", None);
    let mut lost = TenantHttp::new(1);
    lost.panic_at = Some(("a", "2026-09-05"));
    let crash = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_repair(
            &mut plan, &mut store, &mut lost, &staged, "a1", NOW, RANGE, true,
        )
    }));
    assert!(
        crash.is_err(),
        "the fixture stops the runner in the second window"
    );
    assert_eq!(
        pointer_of(&store).repairs.as_ref().unwrap().entries["r1"].windows_committed,
        1
    );
    // The live run reads tenant b meanwhile, and its cursor appears.
    put_partition_cursor(&mut store, "b", Some("2026-09-10"));
    let retry_at = "2026-09-27T00:01:01Z";
    crate::commit::recover_expired_run(
        &mut store,
        "test",
        parse_datetime(retry_at).unwrap(),
        Duration::from_secs(1),
    )
    .unwrap()
    .unwrap();
    let mut http = TenantHttp::new(1);
    let (result, _, _) = run_repair(
        &mut plan, &mut store, &mut http, &staged, "a2", retry_at, RANGE, true,
    );
    result.unwrap();
    // Not in the first window, which was committed without it, but in every one after it.
    assert_eq!(
        http.windows_of("b"),
        [
            (WINDOWS[1].0.to_owned(), WINDOWS[1].1.to_owned()),
            (WINDOWS[2].0.to_owned(), WINDOWS[2].1.to_owned())
        ]
    );
    assert_eq!(http.windows_of("a").len(), 2);
    let after = pointer_of(&store);
    let rows = rows_of(&after, &staged, false);
    assert_eq!(view_of_tenant(&rows, "a"), replaced_tenant_view(10, 3..=8));
    assert_eq!(view_of_tenant(&rows, "b"), replaced_tenant_view(0, 5..=8));
    assert_eq!(
        after.repairs.as_ref().unwrap().entries["r1"].status,
        RepairStatus::Complete
    );
}

/// The source of an asynchronous job stream: a request creates a job for the window it carries, a
/// poll finds it done and the download holds one row per day of that window.
struct JobHttp {
    /// The `since` and `until` of each job created, in order.
    created: Vec<(String, String)>,
    variant: i64,
}
impl HttpPort for JobHttp {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let reply = |body: Value| HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&body).unwrap(),
        };
        if request.method == HttpMethod::Post {
            let body: Value = serde_json::from_slice(request.body.as_ref().unwrap()).unwrap();
            self.created.push((
                body["since"].as_str().unwrap().to_owned(),
                body["until"].as_str().unwrap().to_owned(),
            ));
            return Ok(reply(json!({"id": format!("job-{}", self.created.len())})));
        }
        if request
            .url
            .starts_with("https://api.example.invalid/exports/")
        {
            return Ok(reply(
                json!({"status":"DONE","download_url":"https://files.example.invalid/export.json"}),
            ));
        }
        let (since, until) = self.created.last().expect("a job was created").clone();
        let records: Vec<Value> = (day_number(&since)..=day_number(&until))
            .map(|day| json!({"id": day * 10 + self.variant, "date": format!("2026-09-{day:02}")}))
            .collect();
        Ok(reply(json!({ "records": records })))
    }
}

fn job_plan() -> ExecutionPlan {
    let (mut source, pipeline) = async_documents();
    source["streams"][0]["cursor_sync"] = json!({
        "type":"DatetimeCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "cursor_granularity":"P1D","step":"P2D","start_datetime":"2026-09-01",
        "end_datetime":"2026-09-10"
    });
    source["streams"][0]["primary_key"] = json!("id");
    source["streams"][0]["reader"]["creation_request"]["request_body_json"] = json!({
        "since":"{{ stream_interval.start_time }}","until":"{{ stream_interval.end_time }}"
    });
    plan_over(source, pipeline)
}

#[test]
fn an_asynchronous_job_stream_is_repaired_with_one_job_per_window_and_its_cursor_stays() {
    let mut plan = job_plan();
    let staged = Staged::default();
    let mut store = seeded_from(
        &plan,
        &staged,
        &mut JobHttp {
            created: Vec::new(),
            variant: 0,
        },
    );
    let before = pointer_of(&store);
    let key = pointer_key(&before);
    let mut http = JobHttp {
        created: Vec::new(),
        variant: 1,
    };
    let (result, _, _) = run_repair_of(
        &mut plan, &mut store, "exports", &mut http, &staged, "a1", NOW, RANGE, true,
    );
    let RepairRunOutcome::Ran(done) = result.unwrap() else {
        panic!("a run")
    };
    // Each window is one job, created with the window's own bounds.
    assert_eq!(
        http.created,
        [
            ("2026-09-03".to_owned(), "2026-09-04".to_owned()),
            ("2026-09-05".to_owned(), "2026-09-06".to_owned()),
            ("2026-09-07".to_owned(), "2026-09-08".to_owned()),
        ]
    );
    let report = done.outcome.report.repair.clone().unwrap();
    assert_eq!((report.windows, report.counts.rows_written), (3, 6));
    let after = pointer_of(&store);
    assert_eq!(after.cursor_states[&key], before.cursor_states[&key]);
    // The period ends with exactly the source's rows: one a day, the live run's of those days gone.
    let mut view = rows_of(&after, &staged, false)
        .iter()
        .map(|row| {
            (
                row["id"].as_i64().unwrap() / 10,
                row["id"].as_i64().unwrap() % 10,
            )
        })
        .collect::<Vec<_>>();
    view.sort_unstable();
    assert_eq!(view, replaced_tenant_view(10, 3..=8));
    assert_eq!(
        after.repairs.as_ref().unwrap().entries["r1"].status,
        RepairStatus::Complete
    );
}

// ---- A repair of a view that `runnel-ops migrate` moved to the current output contract ----

/// What the migration of an object destination writes its new parts with: the staged objects of
/// these tests, which a repair reads and deletes through the same two maps.
struct MigratedParts {
    staged: Staged,
    shared: SharedStaged,
}

impl crate::execution::ObjectPort for MigratedParts {
    fn put(&mut self, path: &str, data: Vec<u8>, _: Duration) -> Result<u64> {
        self.shared
            .lock()
            .unwrap()
            .insert(path.to_owned(), data.clone());
        self.staged.borrow_mut().insert(path.to_owned(), data);
        Ok(1)
    }
}

/// The identity document a destination written under contract version 2 recorded for a stream
/// whose document is `current` today: the inverse of `migrate_identity_document`.
fn written_under_version_two(current: &Value, step: &crate::commit::Step) -> Value {
    match current {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, inner)| {
                    let rewritten = match (key.as_str(), inner) {
                        ("mapping_policy", Value::String(policy))
                            if policy.starts_with(step.policy.1) =>
                        {
                            let mut rest = policy[step.policy.1.len()..].to_owned();
                            for (old, new) in step.renames {
                                rest = rest.replace(new, old);
                            }
                            Value::String(format!("{}{rest}", step.policy.0))
                        }
                        _ => written_under_version_two(inner, step),
                    };
                    (key.clone(), rewritten)
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| written_under_version_two(item, step))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Make the view a live run committed the view of a destination written under contract version 2,
/// then migrate it with the product's own migration: every part is written again under its
/// `contract-3-` name, the moved-part records are written, the pointer is published with the new
/// parts and the new identity, and the old parts are deleted. Returns the paths of the parts before
/// and after, in view order.
fn migrate_the_view(store: &mut DedupStore, staged: &Staged) -> (Vec<String>, Vec<String>) {
    const T: Duration = Duration::from_secs(5);
    let step = crate::commit::step_from(2).expect("a step starts at version 2");
    let mut pointer = pointer_of(store);
    let key = pointer_key(&pointer);
    let old_paths = view_paths(&pointer);
    // The recorded document of the identity the live run wrote is the document of version 3 that the
    // migration produces from the document of version 2: write that one down, and let the view say
    // it was written under it.
    let current = pointer.streams[&key].identity.clone();
    let document = crate::commit::read_schema_document(store, "test", &current.schema, T)
        .unwrap()
        .expect("the live run recorded the schema document of its identity");
    let old_document = written_under_version_two(&document, step);
    assert_eq!(
        crate::commit::migrate_identity_document(&old_document, step),
        Some(document),
        "the document of version 2 migrates to the one the live run wrote"
    );
    let old_identity = crate::mapping::OutputIdentity {
        schema: crate::mapping::schema_document_identity(&old_document).unwrap(),
        format: current.format.clone(),
    };
    crate::commit::record_output_schema(store, "test", &old_identity, &old_document, T).unwrap();
    pointer.streams.get_mut(&key).unwrap().identity = old_identity;
    store.inner.generation += 1;
    let generation = store.inner.generation;
    store.inner.objects.insert(
        POINTER_PATH.to_owned(),
        crate::commit::VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation,
        },
    );

    let mut parts = MigratedParts {
        staged: staged.clone(),
        shared: store.staged.clone(),
    };
    // The rewrite keeps the rows: the parts of these tests hold no retired column.
    let mut rewrite = |_: &str,
                       bytes: &[u8],
                       _: &crate::commit::Step|
     -> std::result::Result<(Vec<u8>, u64), crate::commit::CommitError> {
        let rows: Vec<Value> = serde_json::from_slice(bytes)
            .map_err(|_| crate::commit::CommitError::InvalidPreparedOutput)?;
        Ok((bytes.to_vec(), rows.len() as u64))
    };
    let report = crate::commit::migrate_object_streams(
        store,
        &mut parts,
        "test",
        step,
        &mut rewrite,
        false,
        T,
    )
    .unwrap();
    assert_eq!(report.streams.len(), 1);
    let moved = &report.streams[0];
    assert!(!moved.already_current, "{moved:?}");
    assert_eq!(
        (moved.parts_rewritten, moved.parts_deleted),
        (old_paths.len() as u64, old_paths.len() as u64)
    );
    let new_paths = view_paths(&pointer_of(store));
    assert_eq!(new_paths.len(), old_paths.len());
    assert!(
        new_paths
            .iter()
            .all(|path| path.contains("/contract-3-part-")),
        "{new_paths:?}"
    );
    (old_paths, new_paths)
}

/// The days of the live run, each with the id the live source gives it.
fn live_view() -> Vec<(String, i64)> {
    (1..=10_i64)
        .map(|day| (format!("2026-09-{day:02}"), day * 10))
        .collect()
}

#[test]
fn a_replacing_repair_of_a_migrated_view_replaces_its_period_and_deletes_the_parts_it_superseded() {
    let mut plan = plan();
    let staged = Staged::default();
    let mut store = seeded_days(&plan, &staged, None);
    let (old_paths, migrated) = migrate_the_view(&mut store, &staged);
    let before = pointer_of(&store);
    assert_eq!(view_rows(&before, &staged), live_view());
    {
        let storage = store.staged.lock().unwrap();
        assert!(
            old_paths.iter().all(|path| !storage.contains_key(path)),
            "the migration deleted the parts it replaced"
        );
        assert!(migrated.iter().all(|path| storage.contains_key(path)));
    }

    // The range cuts two parts of the view: the period of its first window holds the rows of
    // days 4 and 5, so the parts of days 3 and 4 and of days 5 and 6 are mixed and are rewritten.
    let mut http = RepairHttp::new(1);
    let (result, _, _) = run_repair(
        &mut plan,
        &mut store,
        &mut http,
        &staged,
        "a1",
        NOW,
        ("2026-09-04", "2026-09-08"),
        true,
    );
    let RepairRunOutcome::Ran(done) = result.unwrap() else {
        panic!("a run")
    };
    let report = done.outcome.report.repair.clone().unwrap();
    assert_eq!((report.windows, report.counts.rows_removed), (2, 4));
    let after = pointer_of(&store);
    // The period holds the source's rows and no other; the days around it are what they were, one
    // row a day.
    let expected: Vec<(String, i64)> = (1..=10_i64)
        .map(|day| {
            let id = if (4..=7).contains(&day) {
                day * 10 + 1
            } else {
                day * 10
            };
            (format!("2026-09-{day:02}"), id)
        })
        .collect();
    assert_eq!(view_rows(&after, &staged), expected);
    // The live cursor is what it was, and the repair is whole.
    assert_eq!(
        serde_json::to_vec(&after.cursor_states).unwrap(),
        serde_json::to_vec(&before.cursor_states).unwrap()
    );
    assert_eq!(
        after.repairs.as_ref().unwrap().entries["r1"].status,
        RepairStatus::Complete
    );
    // A migrated part that holds no row of the period stays in the view under its migrated name; the
    // ones that held rows of it left the view and were deleted at the location the view named.
    let held = view_paths(&after);
    assert!(
        migrated.iter().any(|path| !held.contains(path)),
        "the period's rows were in migrated parts, which the commit removed from the view"
    );
    {
        let storage = store.staged.lock().unwrap();
        for path in &migrated {
            assert_eq!(
                storage.contains_key(path),
                held.contains(path),
                "{path} is in storage exactly when the view names it"
            );
        }
        assert!(held.iter().all(|path| storage.contains_key(path)));
    }
    assert!(superseded_record(&store).objects.is_empty());
    // The record of each move is still where the migration wrote it: a repair neither reads nor
    // removes it, and the part it names is the part the pointer held after the migration.
    for (old, new) in old_paths.iter().zip(&migrated) {
        let record =
            crate::commit::read_moved_part(&mut store, "test", 3, old, Duration::from_secs(5))
                .unwrap()
                .expect("the record of the move");
        assert_eq!(&record.new.path, new);
    }
}

#[test]
fn a_repair_of_an_append_deduped_stream_merges_into_a_migrated_view_by_key() {
    let typed = || {
        json!({
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "date": {"type": "string", "format": "date"}
            }
        })
    };
    let live_plan = plan_with_mode(WriteMode::Append, typed(), |_| {});
    let mut plan = plan_with_mode(WriteMode::AppendDeduped, typed(), |_| {});
    let staged = Staged::default();
    let mut store = seeded_days(&live_plan, &staged, None);
    let (_, migrated) = migrate_the_view(&mut store, &staged);
    let before = pointer_of(&store);
    assert_eq!(view_rows(&before, &staged), live_view());

    // The source returns new keys for days 3 to 8, and the live row of day 5 again (the same key and
    // cursor): the merge keeps one row for it, and every row of the migrated parts that the window
    // does not name.
    let mut http = RepairHttp::new(1);
    http.extra
        .insert("2026-09-05", vec![json!({"id": 50, "date": "2026-09-05"})]);
    let resolution = plan
        .resolve_repair(
            &RepairRequest {
                pipeline_id: "test",
                stream: "items",
                from: RANGE.0,
                to: RANGE.1,
                step: "P2D",
                dedup: RepairDedup::Merge,
                allow_before_start_date: false,
                destination_supported: true,
                now: parse_datetime(NOW).unwrap(),
            },
            Some(&before),
        )
        .unwrap();
    let run_id = resolution.run_id.clone().unwrap_or_default();
    plan.set_repair(resolution);
    let mut sink = RepairSink::new(&run_id, "a1", &staged).with_shared(&store.staged);
    sink.merging = true;
    let result = plan.execute_repair_and_commit(
        &mut store,
        "test",
        "a1".into(),
        "repair-worker",
        policy(),
        &NeverCancelled,
        &mut http,
        &mut Secrets::default(),
        &mut clock_at(NOW),
        sink,
        &Limits::default(),
        &BTreeMap::new(),
        &[],
    );
    let RepairRunOutcome::Ran(done) = result.unwrap() else {
        panic!("a run")
    };
    assert_eq!(done.outcome.report.repair.as_ref().unwrap().windows, 3);
    let after = pointer_of(&store);
    let mut expected = live_view();
    expected.extend((3..=8_i64).map(|day| (format!("2026-09-{day:02}"), day * 10 + 1)));
    expected.sort();
    assert_eq!(
        view_rows(&after, &staged),
        expected,
        "one row for each key: the live rows of the migrated parts and the repair's"
    );
    // The live cursor is what it was, and the merged view replaced the migrated parts in it.
    assert_eq!(
        serde_json::to_vec(&after.cursor_states).unwrap(),
        serde_json::to_vec(&before.cursor_states).unwrap()
    );
    let held = view_paths(&after);
    assert!(held.iter().all(|path| !migrated.contains(path)), "{held:?}");
    // A repair of an `append_deduped` stream deletes no object: the migrated parts are out of the
    // view and still stored, as the history that names them expects.
    let storage = store.staged.lock().unwrap();
    assert!(migrated.iter().all(|path| storage.contains_key(path)));
    assert!(held.iter().all(|path| storage.contains_key(path)));
    drop(storage);
    assert_eq!(
        after.repairs.as_ref().unwrap().entries["r1"].status,
        RepairStatus::Complete
    );
}
