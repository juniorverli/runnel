//! The soft stop (`limits.soft_stop`): a stream whose run used the share of its deadline the field
//! names opens no new request window. The run keeps the windows it read in full, ends the stream
//! at the end of the last of them and reports `windows_remaining`; with the soft stop off it reads
//! on until the deadline refuses it, as before.
use super::*;

/// Every request takes `each` of the run's clock, so a run's elapsed time is a count of requests.
struct Timed {
    inner: Http,
    clock: Arc<Mutex<Duration>>,
    each: Duration,
}
impl HttpPort for Timed {
    fn send(
        &mut self,
        request: &HttpRequest,
        attempt: usize,
        timeout: Duration,
    ) -> Result<HttpResponse> {
        *self
            .clock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) += self.each;
        self.inner.send(request, attempt, timeout)
    }
}

/// What the sink was told: the ids written, the checkpoints committed, the streams that left
/// windows and the streams that stopped at their soft stop with the windows each left.
#[derive(Default)]
struct Reporting {
    checkpoints: bool,
    ids: Vec<u64>,
    committed: Vec<String>,
    remaining: Vec<usize>,
    stopped: Vec<(usize, usize)>,
}
impl RecordSink for Reporting {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        self.ids
            .extend(records.iter().map(|record| record["id"].as_u64().unwrap()));
        Ok(())
    }
    fn wants_checkpoints(&self) -> bool {
        self.checkpoints
    }
    fn checkpoint(
        &mut self,
        _: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
        _: Option<u64>,
    ) -> Result<Option<u64>> {
        self.committed
            .push(checkpoint.value.as_str().unwrap().to_owned());
        Ok(None)
    }
    fn windows_remaining(&mut self, stream_index: usize) {
        self.remaining.push(stream_index);
    }
    fn soft_stopped(&mut self, stream_index: usize, windows_left: usize) {
        self.stopped.push((stream_index, windows_left));
    }
}

/// A stream of one-day windows from 1 to 6 September, one record dated in each.
fn soft_stop_plan(limits: Option<Value>) -> ExecutionPlan {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["schema_source"]["schema"]["properties"]["date"] =
        json!({"type":"string"});
    source["streams"][0]["cursor_sync"] = json!({
        "type":"DatetimeCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "cursor_granularity":"P1D","step":"P1D","start_datetime":"2026-09-01",
        "end_datetime":"2026-09-06",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let mut plan = compile(&source, &pipeline).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "test".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
        accepts: None,
    });
    if let Some(limits) = limits {
        plan.set_interval_policy(&json!({ "limits": limits }));
    }
    plan
}

/// A run with a deadline of 100 s whose every request takes `request_seconds`, over `plan`.
fn run_for(
    plan: &ExecutionPlan,
    checkpoints: bool,
    request_seconds: u64,
) -> (Result<ExecutionOutcome>, Reporting, usize) {
    let clock = Arc::new(Mutex::new(Duration::ZERO));
    let mut http = Timed {
        inner: Http::new(
            (1..=6)
                .map(|day| {
                    (
                        200,
                        json!({"items":[{"id":day,"date":format!("2026-09-0{day}")}]}),
                    )
                })
                .collect(),
        ),
        clock: Arc::clone(&clock),
        each: Duration::from_secs(request_seconds),
    };
    let mut sink = Reporting {
        checkpoints,
        ..Reporting::default()
    };
    let limits = Limits {
        elapsed: Duration::from_secs(100),
        ..Limits::default()
    };
    let result = plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut SharedTime(clock),
        &mut sink,
        &limits,
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );
    let requests = http.inner.requests.len();
    (result, sink, requests)
}

#[test]
fn a_run_at_its_soft_stop_ends_the_stream_after_the_last_window_it_read_in_full() {
    // 30 s a window against a deadline of 100 s: the soft stop (80 s) is passed after the third.
    let (result, sink, requests) = run_for(&soft_stop_plan(None), false, 30);
    let outcome = result.expect("the run ends at its soft stop, not at its deadline");
    assert_eq!(requests, 3);
    assert_eq!(sink.ids, [1, 2, 3]);
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-03"));
    assert!(outcome.report.windows_remaining);
    assert_eq!(sink.remaining, [0]);
    assert_eq!(sink.stopped.len(), 1);
    assert_eq!(sink.stopped[0].0, 0);
    assert!(sink.stopped[0].1 >= 2, "{:?}", sink.stopped);
}

#[test]
fn a_checkpointed_stream_stops_at_its_soft_stop_with_every_window_it_read_committed() {
    let (result, sink, requests) = run_for(&soft_stop_plan(None), true, 30);
    let outcome = result.expect("the run ends at its soft stop, not at its deadline");
    assert_eq!(requests, 3);
    assert_eq!(sink.ids, [1, 2, 3]);
    assert_eq!(sink.committed, ["2026-09-01", "2026-09-02", "2026-09-03"]);
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-03"));
    assert!(outcome.report.windows_remaining);
    assert_eq!(sink.stopped.len(), 1);
}

#[test]
fn a_stream_always_reads_one_window_before_it_may_stop() {
    // The first window alone takes 85 s, past the soft stop: it is read in full and the stream
    // ends there, so the next run starts past the cursor this one began from.
    let (result, sink, requests) = run_for(&soft_stop_plan(None), false, 85);
    let outcome = result.expect("the run ends at its soft stop");
    assert_eq!(requests, 1);
    assert_eq!(sink.ids, [1]);
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-01"));
    assert!(outcome.report.windows_remaining);
}

#[test]
fn a_soft_stop_of_one_reads_on_until_the_deadline_as_before() {
    let plan = soft_stop_plan(Some(json!({"soft_stop": 1})));
    assert_eq!(plan.soft_stop(), 1.0);
    let (result, sink, requests) = run_for(&plan, false, 30);
    assert!(result.is_err(), "the deadline ends the run");
    assert!(requests >= 3, "{requests}");
    assert!(sink.stopped.is_empty());
    assert!(sink.remaining.is_empty());
}

#[test]
fn the_soft_stop_of_a_pipeline_comes_from_its_limits() {
    assert_eq!(
        soft_stop_plan(None).soft_stop(),
        crate::execution::DEFAULT_SOFT_STOP
    );
    assert_eq!(
        soft_stop_plan(Some(json!({"soft_stop": 0.5}))).soft_stop(),
        0.5
    );
    // 0.5 of 100 s is passed after the second window of 30 s.
    let (result, sink, requests) =
        run_for(&soft_stop_plan(Some(json!({"soft_stop": 0.5}))), false, 30);
    result.expect("the run ends at its soft stop");
    assert_eq!(requests, 2);
    assert_eq!(sink.ids, [1, 2]);
}
