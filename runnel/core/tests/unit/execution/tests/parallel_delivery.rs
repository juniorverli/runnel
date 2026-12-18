use super::*;
use std::sync::{Condvar, atomic::AtomicBool};

#[derive(Default)]
struct Progress {
    checkpoints: Vec<String>,
    later_started: bool,
    later_released: bool,
    early_checkpoint: bool,
}

#[derive(Clone)]
struct GatedWindows {
    progress: Arc<(Mutex<Progress>, Condvar)>,
    calls: Arc<Mutex<Vec<String>>>,
    fail_earlier: bool,
    empty: bool,
}

impl HttpPort for GatedWindows {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let day = request
            .url
            .split("start=")
            .nth(1)
            .unwrap()
            .split('&')
            .next()
            .unwrap()
            .to_owned();
        self.calls.lock().unwrap().push(day.clone());
        let (state, changed) = &*self.progress;
        if day == "2026-09-03" {
            let mut state = state.lock().unwrap();
            state.later_started = true;
            changed.notify_all();
            if !self.fail_earlier {
                let (mut state, timeout) = changed
                    .wait_timeout_while(state, Duration::from_secs(3), |state| {
                        !state.checkpoints.iter().any(|day| day == "2026-09-02")
                    })
                    .unwrap();
                if timeout.timed_out() {
                    return Err(ExecutionError::Http);
                }
                state.later_released = true;
            } else {
                state.later_released = true;
                changed.notify_all();
            }
        } else if day == "2026-09-02" {
            let state = state.lock().unwrap();
            let (_state, timeout) = changed
                .wait_timeout_while(state, Duration::from_secs(3), |state| {
                    if self.fail_earlier {
                        !state.later_released
                    } else {
                        !state.later_started
                    }
                })
                .unwrap();
            if timeout.timed_out() {
                return Err(ExecutionError::Http);
            }
        }
        Ok(HttpResponse {
            status: if self.fail_earlier && day == "2026-09-02" {
                400
            } else {
                200
            },
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&if self.empty {
                json!({"items":[]})
            } else {
                json!({"items":[{"id":day[8..].parse::<u64>().unwrap(),"date":day}]})
            })
            .unwrap(),
        })
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

struct CheckpointSink {
    progress: Arc<(Mutex<Progress>, Condvar)>,
    ids: Vec<u64>,
}
impl RecordSink for CheckpointSink {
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
        let (state, changed) = &*self.progress;
        let mut state = state.lock().unwrap();
        let day = checkpoint.value.as_str().unwrap().to_owned();
        if day == "2026-09-02" {
            state.early_checkpoint = state.later_started && !state.later_released;
        }
        state.checkpoints.push(day);
        changed.notify_all();
        Ok(None)
    }
}

fn overlapping_window_plan(has_end_option: bool) -> ExecutionPlan {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["schema_source"]["schema"]["properties"]["date"] =
        json!({"type":"string"});
    source["streams"][0]["cursor_sync"] = json!({
        "type":"DatetimeCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01",
        "end_datetime":"2026-09-26",
        "step":"P1D",
        "cursor_granularity":"PT0S",
        "lookback_window":"P2D",
        "start_time_option":{
            "type":"RequestOption", "inject_into":"request_parameter", "field_name":"start"
        },
        "end_time_option":{
            "type":"RequestOption", "inject_into":"request_parameter", "field_name":"end"
        }
    });
    if !has_end_option {
        source["streams"][0]["cursor_sync"]
            .as_object_mut()
            .unwrap()
            .remove("end_time_option");
    }
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let mut plan = compile(&source, &pipeline).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "test".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
        accepts: None,
    });
    plan
}

fn checkpoint_during_an_overlapping_window(first_rows: Value) -> (Vec<String>, Vec<u64>) {
    let plan = overlapping_window_plan(true);
    let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
    let mut sink = CheckpointSink {
        progress: Arc::clone(&progress),
        ids: Vec::new(),
    };
    let mut http = Http::new(vec![(200, json!({"items": first_rows})), (403, json!({}))]);
    let error = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::from([(0, json!("2026-09-25"))]),
            true,
            None,
            None,
        )
        .err()
        .unwrap();
    assert_eq!(error.source_http_diagnostic().unwrap().status, Some(403));
    assert_eq!(http.requests.len(), 2);
    for (request, expected_start, expected_end) in [
        (&http.requests[0], "2026-09-23", "2026-09-24"),
        (&http.requests[1], "2026-09-24", "2026-09-25"),
    ] {
        let url = url::Url::parse(&request.url).unwrap();
        let query = url.query_pairs().collect::<BTreeMap<_, _>>();
        assert_eq!(
            query.get("start").map(|value| value.as_ref()),
            Some(expected_start)
        );
        assert_eq!(
            query.get("end").map(|value| value.as_ref()),
            Some(expected_end)
        );
    }
    let checkpoints = progress.0.lock().unwrap().checkpoints.clone();
    (checkpoints, sink.ids)
}

#[test]
fn a_timestamp_less_row_in_an_overlap_preserves_the_prior_checkpoint() {
    let (checkpoints, ids) = checkpoint_during_an_overlapping_window(json!([{"id":1}]));
    assert_eq!(ids, [1]);
    assert!(
        checkpoints.is_empty(),
        "unexpected checkpoints: {checkpoints:?}"
    );
}

#[test]
fn an_empty_overlap_window_never_checkpoints_before_prior_state() {
    let (checkpoints, ids) = checkpoint_during_an_overlapping_window(json!([]));
    assert!(ids.is_empty());
    assert!(
        checkpoints.is_empty(),
        "unexpected checkpoints: {checkpoints:?}"
    );
}

#[test]
fn a_record_beyond_the_window_never_checkpoints_before_a_following_failure() {
    let (checkpoints, ids) =
        checkpoint_during_an_overlapping_window(json!([{"id":1,"date":"2026-09-26"}]));
    assert_eq!(ids, [1]);
    assert!(
        checkpoints.is_empty(),
        "unexpected checkpoints: {checkpoints:?}"
    );
}

#[test]
fn an_unbounded_end_checkpoints_an_observed_cursor_after_an_empty_overlap() {
    let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
    let mut sink = CheckpointSink {
        progress: Arc::clone(&progress),
        ids: Vec::new(),
    };
    let mut http = Http::new(vec![
        (200, json!({"items":[]})),
        (200, json!({"items":[{"id":1,"date":"2026-09-25"}]})),
        (403, json!({})),
    ]);
    let error = overlapping_window_plan(false)
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::from([(0, json!("2026-09-25"))]),
            true,
            None,
            None,
        )
        .err()
        .unwrap();
    assert_eq!(error.source_http_diagnostic().unwrap().status, Some(403));
    assert_eq!(http.requests.len(), 3);
    assert_eq!(sink.ids, [1]);
    assert_eq!(progress.0.lock().unwrap().checkpoints, ["2026-09-25"]);
}

#[test]
fn overlap_checkpoint_compares_datetime_instants_instead_of_offset_text() {
    for (saved, lookback, step, expected_start, expected_end, expected_checkpoints) in [
        (
            "2026-09-24T23:30:00-0200",
            "PT2H",
            "PT1H",
            "2026-09-24T23:30:00+0000",
            "2026-09-25T00:30:00+0000",
            Vec::<String>::new(),
        ),
        (
            "2026-09-25T02:00:00+0200",
            "PT1H",
            "PT2H",
            "2026-09-24T23:00:00+0000",
            "2026-09-25T01:00:00+0000",
            vec!["2026-09-25T01:00:00+0000".to_owned()],
        ),
    ] {
        let (mut source, mut pipeline) = documents();
        source["streams"][0]["cursor_sync"] = json!({
            "type":"DatetimeCursor", "cursor_field":"date",
            "datetime_format":"%Y-%m-%dT%H:%M:%S%z",
            "start_datetime":"2026-09-23T00:00:00+0000",
            "end_datetime":"2026-09-26T00:00:00+0000",
            "step":step, "cursor_granularity":"PT0S", "lookback_window":lookback,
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
        let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
        let mut sink = CheckpointSink {
            progress: Arc::clone(&progress),
            ids: Vec::new(),
        };
        let mut http = Http::new(vec![(200, json!({"items":[]})), (403, json!({}))]);
        let error = plan
            .execute_with_cursor_state(
                &mut http,
                &mut Secrets::default(),
                &mut Time::default(),
                &mut sink,
                &Limits::default(),
                Mode::Extract,
                &BTreeMap::new(),
                BTreeMap::from([(0, json!(saved))]),
                true,
                None,
                None,
            )
            .err()
            .unwrap();
        assert_eq!(error.source_http_diagnostic().unwrap().status, Some(403));
        assert_eq!(http.requests.len(), 2);
        let url = url::Url::parse(&http.requests[0].url).unwrap();
        let query = url.query_pairs().collect::<BTreeMap<_, _>>();
        assert_eq!(
            query.get("start").map(|value| value.as_ref()),
            Some(expected_start)
        );
        assert_eq!(
            query.get("end").map(|value| value.as_ref()),
            Some(expected_end)
        );
        assert_eq!(
            progress.0.lock().unwrap().checkpoints,
            expected_checkpoints,
            "{saved}"
        );
    }
}

fn checkpoint_plan() -> ExecutionPlan {
    checkpoint_plan_to("2026-09-03")
}

fn checkpoint_plan_to(end: &str) -> ExecutionPlan {
    checkpoint_plan_with_pages(end, false)
}

fn checkpoint_plan_with_pages(end: &str, paginated: bool) -> ExecutionPlan {
    checkpoint_plan_with_options(end, paginated, None)
}

fn checkpoint_plan_with_options(
    end: &str,
    paginated: bool,
    lookback: Option<&str>,
) -> ExecutionPlan {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["schema_source"]["schema"]["properties"]["date"] =
        json!({"type":"string"});
    source["streams"][0]["cursor_sync"] = json!({
        "type":"DatetimeCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "cursor_granularity":"P1D","step":"P1D","start_datetime":"2026-09-01","end_datetime":end,
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    if let Some(lookback) = lookback {
        source["streams"][0]["cursor_sync"]["lookback_window"] = json!(lookback);
    }
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":2});
    if paginated {
        source["streams"][0]["reader"]["paging_rule"] = json!({
            "type":"Paginator","paging_mode":{"type":"PageNumberPaging","page_size":1,"start_from_page":1,"inject_on_first_request":true},
            "paging_token":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}
        });
    }
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let mut plan = compile(&source, &pipeline).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "test".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
        accepts: None,
    });
    plan
}

#[test]
fn an_invalid_prior_window_checkpoint_fails_before_any_request_or_checkpoint() {
    let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
    let mut sink = CheckpointSink {
        progress: Arc::clone(&progress),
        ids: Vec::new(),
    };
    let mut http = Http::new(vec![]);
    let result = checkpoint_plan().execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::from([(0, json!("not a date"))]),
        true,
        None,
        None,
    );
    assert!(result.is_err());
    assert!(http.requests.is_empty());
    assert!(progress.0.lock().unwrap().checkpoints.is_empty());
}

#[test]
fn checkpoint_resume_after_the_configured_end_does_not_reopen_an_old_window() {
    let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
    let mut sink = CheckpointSink {
        progress: Arc::clone(&progress),
        ids: Vec::new(),
    };
    let mut http = Http::new(vec![]);
    let result = checkpoint_plan()
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::from([(0, json!("2026-09-28"))]),
            true,
            None,
            None,
        )
        .unwrap();
    assert!(http.requests.is_empty());
    assert!(progress.0.lock().unwrap().checkpoints.is_empty());
    assert!(result.next_cursor_states.is_empty());
    assert!(!result.report.windows_remaining);
}

fn coarse_window_plan(step: &str) -> ExecutionPlan {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["cursor_sync"] = json!({
        "type":"DatetimeCursor", "cursor_field":"date", "datetime_format":"%Y-%m-%d",
        "cursor_datetime_formats":["%Y-%m-%dT%H:%M:%SZ"],
        "start_datetime":"2026-09-23", "end_datetime":"2026-09-27",
        "step":step, "cursor_granularity":"PT0S", "lookback_window":"PT1H",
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
    plan
}

#[test]
fn a_truncated_window_end_cannot_report_progress_past_the_saved_cursor() {
    let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
    let mut sink = CheckpointSink {
        progress: Arc::clone(&progress),
        ids: Vec::new(),
    };
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    let limits = Limits {
        partitions: 1,
        ..Limits::default()
    };
    let result = coarse_window_plan("PT2H").execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &limits,
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::from([(0, json!("2026-09-25T12:30:00Z"))]),
        true,
        None,
        None,
    );
    assert_eq!(result.err(), Some(ExecutionError::CheckpointNoProgress));
    assert!(http.requests.is_empty());
    assert!(progress.0.lock().unwrap().checkpoints.is_empty());
}

#[test]
fn a_bounded_window_clamps_a_record_beyond_its_formatted_end() {
    let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
    let mut sink = CheckpointSink {
        progress: Arc::clone(&progress),
        ids: Vec::new(),
    };
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1,"date":"2026-09-27"}]}))]);
    let limits = Limits {
        partitions: 1,
        ..Limits::default()
    };
    let outcome = coarse_window_plan("PT18H")
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &limits,
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::from([(0, json!("2026-09-25T12:30:00Z"))]),
            true,
            None,
            None,
        )
        .unwrap();
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-26"));
    assert!(outcome.report.windows_remaining);
    assert_eq!(sink.ids, [1]);
    assert!(progress.0.lock().unwrap().checkpoints.is_empty());
}

#[derive(Clone)]
struct FailSecondPage;
impl HttpPort for FailSecondPage {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let url = url::Url::parse(&request.url).unwrap();
        let query = url.query_pairs().collect::<BTreeMap<_, _>>();
        let day = query["start"].as_ref();
        let second = query.get("page").is_some_and(|page| page == "2");
        Ok(HttpResponse {
            status: if day == "2026-09-02" && second {
                403
            } else {
                200
            },
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&if second {
                json!({"items":[]})
            } else {
                json!({"items":[{"id":day[8..].parse::<u64>().unwrap(),"date":day}]})
            })
            .unwrap(),
        })
    }
    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

#[test]
fn a_partly_staged_failed_window_keeps_the_previous_checkpoint_and_http_cause() {
    let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
    let mut sink = CheckpointSink {
        progress: Arc::clone(&progress),
        ids: Vec::new(),
    };
    let error = checkpoint_plan_with_pages("2026-09-03", true)
        .execute_with_cursor_state(
            &mut FailSecondPage,
            &mut Secrets::default(),
            &mut SharedTime(Arc::default()),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .err()
        .unwrap();
    assert_eq!(error.source_http_diagnostic().unwrap().status, Some(403));
    assert_eq!(sink.ids, [1, 2]);
    assert_eq!(progress.0.lock().unwrap().checkpoints, ["2026-09-01"]);
}

#[test]
fn an_early_parallel_window_checkpoints_before_a_later_request_is_released() {
    let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
    let mut sink = CheckpointSink {
        progress: Arc::clone(&progress),
        ids: Vec::new(),
    };
    let mut http = GatedWindows {
        progress: Arc::clone(&progress),
        calls: Arc::default(),
        fail_earlier: false,
        empty: false,
    };
    let outcome = checkpoint_plan()
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut SharedTime(Arc::default()),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .unwrap();
    let state = progress.0.lock().unwrap();
    assert!(state.early_checkpoint);
    assert_eq!(
        state.checkpoints,
        ["2026-09-01", "2026-09-02", "2026-09-03"]
    );
    assert_eq!(sink.ids, [1, 2, 3]);
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-03"));
}

#[test]
fn a_later_finished_window_never_checkpoints_across_a_failed_gap() {
    let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
    let mut sink = CheckpointSink {
        progress: Arc::clone(&progress),
        ids: Vec::new(),
    };
    let mut http = GatedWindows {
        progress: Arc::clone(&progress),
        calls: Arc::default(),
        fail_earlier: true,
        empty: false,
    };
    let result = checkpoint_plan().execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut SharedTime(Arc::default()),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );
    assert!(result.is_err());
    assert_eq!(progress.0.lock().unwrap().checkpoints, ["2026-09-01"]);
    assert_eq!(sink.ids, [1]);
}

#[test]
fn parallel_empty_overlap_does_not_checkpoint_across_a_failed_gap() {
    let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
    let mut sink = CheckpointSink {
        progress: Arc::clone(&progress),
        ids: Vec::new(),
    };
    let mut http = GatedWindows {
        progress: Arc::clone(&progress),
        calls: Arc::default(),
        fail_earlier: true,
        empty: true,
    };
    let result = checkpoint_plan_with_options("2026-09-03", false, Some("P1D"))
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut SharedTime(Arc::default()),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::from([(0, json!("2026-09-02"))]),
            true,
            None,
            None,
        );
    assert!(result.is_err());
    let state = progress.0.lock().unwrap();
    assert!(
        state.later_released,
        "the later request was released before the gap failed"
    );
    assert!(state.checkpoints.is_empty(), "{:?}", state.checkpoints);
    assert!(sink.ids.is_empty());
}

#[derive(Clone)]
struct StopFlag(Arc<AtomicBool>);
impl CancellationPort for StopFlag {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
    fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

struct LosingLease(Arc<AtomicBool>);
impl LeaseSupervisor for LosingLease {
    fn before_effect(&mut self, _: DateTime<Utc>) -> Result<()> {
        if self.0.load(Ordering::Acquire) {
            Err(ExecutionError::Lease)
        } else {
            Ok(())
        }
    }
    fn bound_timeout(&self, _: DateTime<Utc>, timeout: Duration) -> Result<Duration> {
        if self.0.load(Ordering::Acquire) {
            Err(ExecutionError::Lease)
        } else {
            Ok(timeout)
        }
    }
    fn record_secret_versions(
        &mut self,
        _: &BTreeMap<String, String>,
        _: DateTime<Utc>,
    ) -> Result<()> {
        Ok(())
    }
}

struct ControlSink {
    inner: CheckpointSink,
    failure: ExecutionError,
    cancel: StopFlag,
    lost: Arc<AtomicBool>,
    clock: Arc<Mutex<Duration>>,
}
impl RecordSink for ControlSink {
    fn page(&mut self, index: usize, records: &[Value]) -> Result<()> {
        self.inner.page(index, records)?;
        if records.iter().any(|record| record["id"] == 2) {
            match self.failure {
                ExecutionError::Cancelled => self.cancel.0.store(true, Ordering::Release),
                ExecutionError::Lease => self.lost.store(true, Ordering::Release),
                ExecutionError::Deadline => *self.clock.lock().unwrap() = Duration::from_secs(60),
                _ => unreachable!(),
            }
        }
        Ok(())
    }
    fn wants_checkpoints(&self) -> bool {
        true
    }
    fn checkpoint(
        &mut self,
        index: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
        generation: Option<u64>,
    ) -> Result<Option<u64>> {
        self.inner.checkpoint(index, checkpoint, generation)
    }
}

#[test]
fn parallel_delivery_stops_before_checkpoint_or_another_batch_on_run_control_failure() {
    for failure in [
        ExecutionError::Cancelled,
        ExecutionError::Deadline,
        ExecutionError::Lease,
    ] {
        let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
        let cancel = StopFlag(Arc::default());
        let lost = Arc::new(AtomicBool::new(false));
        let clock = Arc::new(Mutex::new(Duration::ZERO));
        let mut sink = ControlSink {
            inner: CheckpointSink {
                progress: Arc::clone(&progress),
                ids: Vec::new(),
            },
            failure: failure.clone(),
            cancel: cancel.clone(),
            lost: Arc::clone(&lost),
            clock: Arc::clone(&clock),
        };
        let mut http = DailyWindows {
            days: Arc::default(),
            active: Arc::default(),
            maximum: Arc::default(),
            fail_on: None,
        };
        let result = checkpoint_plan_to("2026-09-06").execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut SharedTime(clock),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            Some(&mut LosingLease(lost)),
            Some(&cancel),
        );
        assert_eq!(result.err(), Some(failure));
        assert_eq!(progress.0.lock().unwrap().checkpoints, ["2026-09-01"]);
        assert_eq!(sink.inner.ids, [1, 2]);
        assert!(
            http.days
                .lock()
                .unwrap()
                .iter()
                .all(|day| day.as_str() <= "2026-09-03")
        );
        assert_eq!(http.active.load(Ordering::Acquire), 0);
    }
}

#[test]
fn stream_workers_do_not_nest_window_pools_or_exceed_shared_response_limits() {
    let (mut source, mut pipeline) = documents();
    let mut first = stream("items");
    first["schema_source"]["schema"]["properties"]["date"] = json!({"type":"string"});
    first["cursor_sync"] = json!({
        "type":"DatetimeCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "cursor_granularity":"P1D","step":"P1D","start_datetime":"2026-09-01","end_datetime":"2026-09-06",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    let mut second = first.clone();
    second["name"] = json!("other");
    second["reader"]["request"]["path"] = json!("other");
    source["streams"] = json!([first, second]);
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":2});
    pipeline["streams"] = json!([
        {"name":"items","sync_mode":"incremental"},
        {"name":"other","sync_mode":"incremental"}
    ]);
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = DailyWindows {
        days: Arc::default(),
        active: Arc::default(),
        maximum: Arc::default(),
        fail_on: None,
    };
    let limits = Limits {
        response_bytes: 128,
        total_bytes: 700,
        ..Limits::default()
    };
    let mut sink = Sink::default();
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut SharedTime(Arc::default()),
            &mut sink,
            &limits,
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .unwrap();
    assert_eq!(http.maximum.load(Ordering::Acquire), 2);
    assert_eq!(http.active.load(Ordering::Acquire), 0);
    assert_eq!(outcome.report.requests, 12);
    assert!(outcome.report.response_bytes <= limits.total_bytes);
    assert_eq!(sink_ids(&sink), [1, 2, 3, 4, 5, 6, 1, 2, 3, 4, 5, 6]);
}

#[test]
fn a_split_base_window_checkpoints_only_after_both_halves_are_complete() {
    let (mut source, mut pipeline) = splitting_source("2026-09-01", "2026-09-04", "P4D");
    source["streams"][0]["schema_source"]["schema"]["properties"]["date"] =
        json!({"type":"string"});
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let mut plan = compile(&source, &pipeline).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "test".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
        accepts: None,
    });
    for fail in [false, true] {
        let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
        let mut sink = CheckpointSink {
            progress: Arc::clone(&progress),
            ids: Vec::new(),
        };
        let mut http = Http::new(vec![
            (400, json!({"error":"window too large"})),
            (200, json!({"items":[{"id":1,"date":"2026-09-01"}]})),
            if fail {
                (403, json!({"error":"window failed"}))
            } else {
                (200, json!({"items":[{"id":2,"date":"2026-09-03"}]}))
            },
        ]);
        let outcome = plan.execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        );
        let completed = &progress.0.lock().unwrap().checkpoints;
        if fail {
            assert!(outcome.is_err());
            assert!(completed.is_empty());
        } else {
            assert!(outcome.is_ok(), "{:?}", outcome.err());
            assert_eq!(completed, &["2026-09-04"]);
            assert_eq!(sink.ids, [1, 2]);
        }
    }
}

#[test]
fn checkpointed_append_refuses_a_split_that_would_replay_staged_pages() {
    let (mut source, mut pipeline) = splitting_source("2026-09-01", "2026-09-04", "P4D");
    source["streams"][0]["schema_source"]["schema"]["properties"]["date"] =
        json!({"type":"string"});
    source["streams"][0]["reader"]["paging_rule"] = paginator("PageNumberPaging");
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let plan = compile(&source, &pipeline).unwrap();
    let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
    let mut sink = CheckpointSink {
        progress: Arc::clone(&progress),
        ids: Vec::new(),
    };
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":1,"date":"2026-09-01"},{"id":2,"date":"2026-09-02"}]}),
        ),
        (400, json!({"error":"window too large"})),
    ]);
    let error = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .err()
        .expect("split with staged pages must be refused");
    assert!(matches!(
        error.primary_error(),
        ExecutionError::RequestWindowSplitAfterDelivery
    ));
    assert_eq!(http.requests.len(), 2);
    assert_eq!(sink.ids, [1, 2]);
    assert!(progress.0.lock().unwrap().checkpoints.is_empty());
}

/// The refusal ends the run at the window that was split. The windows read before it keep the
/// checkpoint they already published, so the next run starts after them; the refused window
/// publishes none and is read again from its start.
#[test]
fn a_refused_split_leaves_the_checkpoints_of_the_windows_read_before_it() {
    let (mut source, mut pipeline) = splitting_source("2026-09-01", "2026-09-08", "P4D");
    source["streams"][0]["schema_source"]["schema"]["properties"]["date"] =
        json!({"type":"string"});
    source["streams"][0]["reader"]["paging_rule"] = paginator("PageNumberPaging");
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let mut plan = compile(&source, &pipeline).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "test".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
        accepts: None,
    });
    let progress = Arc::new((Mutex::new(Progress::default()), Condvar::new()));
    let mut sink = CheckpointSink {
        progress: Arc::clone(&progress),
        ids: Vec::new(),
    };
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":1,"date":"2026-09-01"},{"id":2,"date":"2026-09-02"}]}),
        ),
        (200, json!({"items":[]})),
        (
            200,
            json!({"items":[{"id":3,"date":"2026-09-05"},{"id":4,"date":"2026-09-06"}]}),
        ),
        (400, json!({"error":"window too large"})),
    ]);
    let error = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .err()
        .expect("the second window is split after a delivered page");
    assert!(
        matches!(
            error.primary_error(),
            ExecutionError::RequestWindowSplitAfterDelivery
        ),
        "{error:?}"
    );
    assert_eq!(http.requests.len(), 4, "the halves were read");
    assert_eq!(sink.ids, [1, 2, 3, 4]);
    assert_eq!(progress.0.lock().unwrap().checkpoints, ["2026-09-04"]);
}
