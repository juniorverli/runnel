//! The partitions of one parent window, read at once and stopped between two of them.
//!
//! A child stream of an incremental parent reads the partitions of one parent window, then
//! commits the window. With `partition_concurrency` above one the partitions of a window are read
//! by workers and still reach the sink in order, and the state a run leaves is the one a serial
//! read leaves. A run that must stop before the window closes (its soft stop, its requests limit)
//! commits the partitions it read in full, and the next run reads only the rest.
use super::*;
use crate::execution::ResourceLimits;

/// The parent lists the items `first..=last` in its one window; the child answers one record
/// (`100 + item`) for each item it is asked about. Every request moves the shared clock on by
/// `each`; a child request stays in flight a moment so concurrent partitions overlap.
#[derive(Clone)]
struct Children {
    /// The parent lists the items `first..=last`.
    first: u32,
    last: u32,
    /// The item whose child read answers 400.
    fail_on: Option<u32>,
    paths: Arc<Mutex<Vec<String>>>,
    active: Arc<AtomicUsize>,
    maximum: Arc<AtomicUsize>,
    clock: Arc<Mutex<Duration>>,
    each: Duration,
}

impl Children {
    fn new(each: Duration) -> Self {
        Self {
            first: 1,
            last: 6,
            fail_on: None,
            paths: Arc::default(),
            active: Arc::default(),
            maximum: Arc::default(),
            clock: Arc::new(Mutex::new(Duration::ZERO)),
            each,
        }
    }

    fn failing_on(item: u32) -> Self {
        Self {
            fail_on: Some(item),
            ..Self::new(Duration::ZERO)
        }
    }

    /// The path of each request, in the order the requests were sent.
    fn paths(&self) -> Vec<String> {
        self.paths
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The items the child was read for, in the order the requests were sent.
    fn items(&self) -> Vec<u32> {
        self.paths()
            .iter()
            .filter_map(|path| path.rsplit_once("/child/"))
            .map(|(_, item)| item.parse().unwrap())
            .collect()
    }
}

impl HttpPort for Children {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let path = request.url.split('?').next().unwrap_or_default().to_owned();
        self.paths
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(path.clone());
        *self
            .clock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) += self.each;
        let item = path
            .rsplit_once("/child/")
            .map(|(_, item)| item.parse::<u32>().unwrap());
        let (status, body) = match item {
            None => (
                200,
                json!({"items": (self.first..=self.last)
                    .map(|id| json!({"id": id, "date": "2026-09-01"}))
                    .collect::<Vec<_>>()}),
            ),
            Some(item) => {
                let active = self.active.fetch_add(1, Ordering::AcqRel) + 1;
                self.maximum.fetch_max(active, Ordering::AcqRel);
                std::thread::sleep(Duration::from_millis(30));
                self.active.fetch_sub(1, Ordering::AcqRel);
                if self.fail_on == Some(item) {
                    (400, json!({"error": "refused"}))
                } else {
                    (
                        200,
                        json!({"items": [{"id": 100 + item, "date": "2026-09-01"}]}),
                    )
                }
            }
        };
        Ok(HttpResponse {
            status,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&body).unwrap(),
        })
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

/// What the sink was given: the ids written, the checkpoints committed and the partial windows
/// the runner reported.
#[derive(Default)]
struct Recording {
    ids: Vec<u64>,
    checkpoints: Vec<Value>,
    /// `(committed, remaining)` of each window committed in part.
    partial: Vec<(usize, usize)>,
}

impl RecordSink for Recording {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        self.ids
            .extend(records.iter().map(|record| record["id"].as_u64().unwrap()));
        Ok(())
    }
    fn wants_checkpoints(&self) -> bool {
        true
    }
    fn checkpoint(
        &mut self,
        _: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
        _: Option<u64>,
    ) -> Result<Option<u64>> {
        self.checkpoints.push(checkpoint.value.clone());
        Ok(None)
    }
    fn window_committed_partially(&mut self, _: usize, committed: usize, remaining: usize) {
        self.partial.push((committed, remaining));
    }
}

/// A stream `child` read once for every item of the incremental stream `parents`, in one parent
/// window, with up to `pool` partitions read at once. `limits` is the pipeline's `limits` block.
fn window_plan(pool: u64, limits: Option<Value>) -> ExecutionPlan {
    let (mut source, mut pipeline) = documents();
    let cursor = json!({
        "type":"DatetimeCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01",
        "end_datetime":"2026-09-04",
        "step":"P4D",
        "cursor_granularity":"P1D",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    let mut parent = stream("parents");
    parent["schema_source"]["schema"]["properties"]["date"] = json!({"type":"string"});
    parent["cursor_sync"] = cursor.clone();
    let mut child = stream("child");
    child["reader"]["request"]["path"] = json!("child/{{ stream_partition['item_id'] }}");
    child["schema_source"]["schema"]["properties"]["date"] = json!({"type":"string"});
    child["cursor_sync"] = cursor;
    child["reader"]["partition_concurrency"] = json!(pool);
    child["reader"]["partition_by"] = json!({
        "type":"ParentPartitions",
        "parent_links":[{
            "type":"ParentLink",
            "stream":parent.clone(),
            "parent_key":"id",
            "partition_field":"item_id",
            "incremental_dependency":true
        }]
    });
    source["check"]["stream_names"] = json!(["child"]);
    source["streams"] = json!([parent, child]);
    pipeline["streams"] = json!([{"name":"child","sync_mode":"incremental"}]);
    let mut plan = compile(&source, &pipeline).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "test".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
    });
    if let Some(limits) = limits {
        plan.set_interval_policy(&json!({ "limits": limits }));
    }
    plan
}

/// One run of `plan` from `states` (the committed state of an earlier run, or none), the clock
/// at zero, with a deadline of 100 seconds.
fn run_window(
    plan: &ExecutionPlan,
    http: &Children,
    limits: &Limits,
    states: BTreeMap<usize, Value>,
) -> (Result<ExecutionOutcome>, Recording) {
    *http
        .clock
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Duration::ZERO;
    let mut clock = SharedTime(Arc::clone(&http.clock));
    let mut http = http.clone();
    let mut sink = Recording::default();
    let result = plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut clock,
        &mut sink,
        limits,
        Mode::Extract,
        &BTreeMap::new(),
        states,
        true,
        None,
        None,
    );
    (result, sink)
}

fn deadline_of_100_seconds() -> Limits {
    Limits {
        elapsed: Duration::from_secs(100),
        ..Limits::default()
    }
}

const WHOLE_WINDOW: [u64; 6] = [101, 102, 103, 104, 105, 106];

#[test]
fn the_partitions_of_a_window_are_read_at_once_and_end_as_a_serial_read_does() {
    let (serial_http, pooled_http) = (Children::new(Duration::ZERO), Children::new(Duration::ZERO));
    let (serial, serial_sink) = run_window(
        &window_plan(1, None),
        &serial_http,
        &Limits::default(),
        BTreeMap::new(),
    );
    let (pooled, pooled_sink) = run_window(
        &window_plan(4, None),
        &pooled_http,
        &Limits::default(),
        BTreeMap::new(),
    );
    assert_eq!(serial_http.maximum.load(Ordering::Acquire), 1);
    assert!(
        pooled_http.maximum.load(Ordering::Acquire) > 1,
        "the partitions of the window were read in turn"
    );
    assert_eq!(serial_sink.ids, WHOLE_WINDOW);
    assert_eq!(pooled_sink.ids, serial_sink.ids, "records out of order");
    let (serial, pooled) = (serial.unwrap(), pooled.unwrap());
    assert!(!serial.next_cursor_states.is_empty());
    assert_eq!(pooled.next_cursor_states, serial.next_cursor_states);
    assert_eq!(
        pooled_sink.checkpoints, serial_sink.checkpoints,
        "the window is committed once, as a serial read commits it"
    );
    assert_eq!(pooled.report.partitions, serial.report.partitions);
    assert_eq!(pooled.report.requests, serial.report.requests);
    assert_eq!(pooled.report.records, serial.report.records);
    assert!(pooled_sink.partial.is_empty() && serial_sink.partial.is_empty());
}

#[test]
fn a_window_is_committed_only_when_every_partition_of_it_was_read() {
    let http = Children::failing_on(4);
    let (result, sink) = run_window(
        &window_plan(2, None),
        &http,
        &Limits::default(),
        BTreeMap::new(),
    );
    assert!(result.is_err(), "the failed partition ends the run");
    // Items 1 and 2 were the first batch; 3 was read with 4 and reaches the sink before it.
    assert_eq!(sink.ids, [101, 102, 103]);
    assert!(
        sink.checkpoints.is_empty(),
        "a window that did not close was committed: {:?}",
        sink.checkpoints
    );
    assert!(
        !http.items().contains(&5),
        "a partition after the failed one was read: {:?}",
        http.items()
    );
}

#[test]
fn a_run_after_a_failed_window_reads_the_window_again_and_loses_nothing() {
    let plan = window_plan(2, None);
    let (failed, first) = run_window(
        &plan,
        &Children::failing_on(4),
        &Limits::default(),
        BTreeMap::new(),
    );
    assert!(failed.is_err());
    // Nothing was committed, so the next run starts from the same state.
    let (resumed, second) = run_window(
        &plan,
        &Children::new(Duration::ZERO),
        &Limits::default(),
        BTreeMap::new(),
    );
    let resumed = resumed.unwrap();
    assert_eq!(second.ids, WHOLE_WINDOW);
    for id in &first.ids {
        assert!(second.ids.contains(id), "{id} was read before and lost");
    }
    let (whole, _) = run_window(
        &window_plan(1, None),
        &Children::new(Duration::ZERO),
        &Limits::default(),
        BTreeMap::new(),
    );
    assert_eq!(
        resumed.next_cursor_states,
        whole.unwrap().next_cursor_states
    );
}

#[test]
fn the_workers_of_a_window_spend_one_request_budget() {
    let limits = Limits {
        requests: 4,
        ..Limits::default()
    };
    let http = Children::new(Duration::ZERO);
    let (_, sink) = run_window(&window_plan(4, None), &http, &limits, BTreeMap::new());
    let requests = http.paths().len();
    assert!(
        requests <= 4,
        "{requests} requests were sent against a budget of 4"
    );
    // The parent's request and at least one child were sent, and not every partition was read.
    assert!(sink.ids.len() < WHOLE_WINDOW.len(), "{:?}", sink.ids);
}

#[test]
fn a_run_that_reaches_its_request_limit_commits_the_partitions_it_read_and_the_next_reads_the_rest()
{
    for pool in [1, 2] {
        let plan = window_plan(pool, None);
        let limits = Limits {
            requests: 3,
            ..Limits::default()
        };
        // One request for the parent's window and two for the first two partitions.
        let http = Children::new(Duration::ZERO);
        let (first, first_sink) = run_window(&plan, &http, &limits, BTreeMap::new());
        let first = first.unwrap_or_else(|error| panic!("pool {pool}: {error:?}"));
        assert_eq!(first_sink.ids, [101, 102], "pool {pool}");
        assert_eq!(first_sink.partial, [(2, 4)], "pool {pool}");
        assert!(first.report.windows_remaining, "pool {pool}");
        let (_, whole_sink) = run_window(
            &window_plan(1, None),
            &Children::new(Duration::ZERO),
            &Limits::default(),
            BTreeMap::new(),
        );
        assert_eq!(whole_sink.ids, WHOLE_WINDOW);

        let rest_http = Children::new(Duration::ZERO);
        let (rest, rest_sink) = run_window(
            &plan,
            &rest_http,
            &Limits::default(),
            first.next_cursor_states.clone(),
        );
        rest.unwrap();
        let mut read = rest_http.items();
        read.sort_unstable();
        assert_eq!(
            read,
            [3, 4, 5, 6],
            "pool {pool}: a committed partition was read again"
        );
        assert_eq!(rest_sink.ids, [103, 104, 105, 106], "pool {pool}");
        assert!(rest_sink.partial.is_empty(), "pool {pool}");
        let mut every = first_sink.ids.clone();
        every.extend(&rest_sink.ids);
        assert_eq!(every, whole_sink.ids, "pool {pool}");
    }
}

#[test]
fn a_soft_stop_commits_the_partitions_read_and_the_next_run_reads_only_the_rest() {
    for pool in [1, 2] {
        // The soft stop is half of the 100 s deadline and every request takes 20 s: the parent's
        // request and two partitions use 60 s.
        let plan = window_plan(pool, Some(json!({"soft_stop": 0.5})));
        let http = Children::new(Duration::from_secs(20));
        let (first, first_sink) =
            run_window(&plan, &http, &deadline_of_100_seconds(), BTreeMap::new());
        let first = first.unwrap_or_else(|error| panic!("pool {pool}: {error:?}"));
        assert_eq!(first_sink.ids, [101, 102], "pool {pool}");
        assert_eq!(first_sink.partial, [(2, 4)], "pool {pool}");
        assert_eq!(first_sink.checkpoints.len(), 1, "pool {pool}");
        assert!(first.report.windows_remaining, "pool {pool}");

        let whole_http = Children::new(Duration::ZERO);
        let (whole, whole_sink) = run_window(
            &window_plan(1, None),
            &whole_http,
            &Limits::default(),
            BTreeMap::new(),
        );
        let whole = whole.unwrap();
        assert_ne!(
            first.next_cursor_states, whole.next_cursor_states,
            "pool {pool}: the window was committed as closed"
        );

        let rest_http = Children::new(Duration::ZERO);
        let (rest, rest_sink) = run_window(
            &plan,
            &rest_http,
            &deadline_of_100_seconds(),
            first.next_cursor_states.clone(),
        );
        let rest = rest.unwrap();
        let mut read = rest_http.items();
        read.sort_unstable();
        assert_eq!(read, [3, 4, 5, 6], "pool {pool}");
        assert_eq!(rest_sink.ids, [103, 104, 105, 106], "pool {pool}");
        assert!(rest_sink.partial.is_empty(), "pool {pool}");
        let mut every = first_sink.ids.clone();
        every.extend(&rest_sink.ids);
        assert_eq!(every, whole_sink.ids, "pool {pool}");
        assert_eq!(
            rest.next_cursor_states, whole.next_cursor_states,
            "pool {pool}: the state of a window read in two runs is the one of a read in one"
        );
    }
}

#[test]
fn a_parent_row_added_after_the_committed_partitions_joins_the_rest_of_the_window() {
    let plan = window_plan(1, Some(json!({"soft_stop": 0.5})));
    let (first, first_sink) = run_window(
        &plan,
        &Children::new(Duration::from_secs(20)),
        &deadline_of_100_seconds(),
        BTreeMap::new(),
    );
    let first = first.unwrap();
    assert_eq!(first_sink.partial, [(2, 4)]);
    // The parent now lists a seventh item. The first two partitions are the ones the earlier run
    // committed, so the window goes on from the third.
    let http = Children {
        last: 7,
        ..Children::new(Duration::ZERO)
    };
    let (rest, rest_sink) = run_window(
        &plan,
        &http,
        &Limits::default(),
        first.next_cursor_states.clone(),
    );
    rest.unwrap();
    assert_eq!(http.items(), [3, 4, 5, 6, 7]);
    assert_eq!(rest_sink.ids, [103, 104, 105, 106, 107]);
}

#[test]
fn a_window_whose_first_partitions_are_not_the_committed_ones_is_read_in_full_again() {
    let plan = window_plan(1, Some(json!({"soft_stop": 0.5})));
    let (first, first_sink) = run_window(
        &plan,
        &Children::new(Duration::from_secs(20)),
        &deadline_of_100_seconds(),
        BTreeMap::new(),
    );
    let first = first.unwrap();
    assert_eq!(first_sink.ids, [101, 102]);
    // Items 1 and 2 left the parent before the next run: its window starts with item 3. Skipping
    // two partitions would lose items 3 and 4, so the progress is dropped and all four are read.
    let http = Children {
        first: 3,
        ..Children::new(Duration::ZERO)
    };
    let (rest, rest_sink) = run_window(
        &plan,
        &http,
        &Limits::default(),
        first.next_cursor_states.clone(),
    );
    rest.unwrap();
    assert_eq!(http.items(), [3, 4, 5, 6]);
    assert_eq!(rest_sink.ids, [103, 104, 105, 106]);
}

#[test]
fn a_step_cursor_and_landed_files_do_not_make_a_stream_read_its_partitions_in_turn() {
    let mut plan = window_plan(4, None);
    plan.set_file_landing(crate::execution::FileLanding::new(
        "pipeline",
        BTreeMap::from([(1, child_files())]),
    ));
    let child = plan.streams.get(1).expect("the child stream is compiled");
    assert!(
        child
            .cursor
            .as_ref()
            .is_some_and(|cursor| cursor.step.is_some())
    );
    assert_eq!(plan.partition_pool(1, child), 4);
}

/// A files block for the child stream: one download in flight, in chunks of 256 KiB.
fn child_files() -> crate::execution::StreamFiles {
    let config = crate::files::FilesConfig::parse(
        &json!({
            "allowed_origins": ["https://files.example.com"],
            "content_types": ["audio/ogg"],
            "max_file_bytes": 16 * 1024 * 1024,
            "max_run_bytes": 1024 * 1024 * 1024,
            "max_files_per_run": 1000,
            "concurrency": 1,
            "upload_chunk_bytes": 262_144,
            "timeouts": {"first_byte_seconds": 5, "idle_seconds": 5, "file_seconds": 30}
        }),
        "/streams/1/files",
    )
    .unwrap();
    let uploader = crate::files::FileUploader::parse(
        &json!({
            "type": "FileUploader",
            "request": {"type": "Request", "url_base": "{{ download_target }}", "http_method": "GET"},
            "download_target_extractor": {"type": "PathExtractor", "field_path": ["file", "url"]},
            "filename_extractor": "{{ record.id }}.bin"
        }),
        "/streams/1/file_uploader",
    )
    .unwrap();
    crate::execution::StreamFiles::new(
        "child_files",
        config,
        uploader,
        crate::insecure_http::InsecureHttpHosts::none(),
        None,
    )
    .unwrap()
}

/// A memory budget of 4 MiB with batches and records small enough for it.
fn four_mebibytes() -> ResourceLimits {
    ResourceLimits {
        memory_bytes: 4 * 1024 * 1024,
        batch_bytes: 64 * 1024,
        record_bytes: 64 * 1024,
        parent_cache_bytes: 1024 * 1024,
        ..ResourceLimits::default()
    }
}

#[test]
fn a_memory_limit_that_cannot_hold_every_workers_downloads_is_refused_before_a_request() {
    let landing =
        || crate::execution::FileLanding::new("pipeline", BTreeMap::from([(1, child_files())]));
    // One worker holds a chunk and its buffers (about 1.3 MiB): the limit has room for it.
    let mut serial = window_plan(1, None);
    serial.set_file_landing(landing());
    serial.set_resources(four_mebibytes()).unwrap();
    // Four workers hold four of them: the same limit has not.
    let mut pooled = window_plan(4, None);
    pooled.set_file_landing(landing());
    let refused = pooled.set_resources(four_mebibytes());
    assert_eq!(refused.err(), Some(ExecutionError::FilePoolMemory));
    // The refusal left the limits the plan had; a limit with room for all four is accepted.
    assert_eq!(pooled.resources(), ResourceLimits::default());
    let roomy = ResourceLimits {
        memory_bytes: 16 * 1024 * 1024,
        ..four_mebibytes()
    };
    pooled.set_resources(roomy).unwrap();
    assert_eq!(pooled.resources(), roomy);
}
