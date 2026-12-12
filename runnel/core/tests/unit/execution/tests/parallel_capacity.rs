use super::*;
use crate::execution::{budget::BudgetState, concurrency::RunUsage, runner::Runner};
use serde_json::Map;
use std::sync::atomic::AtomicBool;

#[derive(Clone, Copy, Debug)]
enum ExpireDuring {
    Capacity,
    ApiBudget,
}

struct RefreshClock {
    usage: Arc<RunUsage>,
    elapsed: Duration,
    admission_reads: AtomicUsize,
    armed: bool,
    expire_during: ExpireDuring,
}

impl Clock for RefreshClock {
    fn now(&self) -> DateTime<Utc> {
        parse_datetime("2026-09-27T00:00:00Z").unwrap()
            + chrono::Duration::from_std(self.current_elapsed()).unwrap()
    }

    fn elapsed(&self) -> Duration {
        if self.armed {
            let reads = self.admission_reads.fetch_add(1, Ordering::AcqRel);
            assert!(
                reads < 100,
                "refresh must release capacity before token HTTP"
            );
            if matches!(self.expire_during, ExpireDuring::Capacity) && reads == 2 {
                // authorize reads once; then the first admission attempt cannot
                // fit. Settle the peer only at the second admission boundary.
                self.usage.release_response_capacity(256);
                self.usage.settle_response_reservation();
                return Duration::ZERO;
            }
        }
        self.current_elapsed()
    }

    fn sleep(&mut self, duration: Duration) {
        self.elapsed += duration;
    }
}

impl RefreshClock {
    fn current_elapsed(&self) -> Duration {
        if self.armed
            && matches!(self.expire_during, ExpireDuring::Capacity)
            && self.admission_reads.load(Ordering::Acquire) > 2
        {
            Duration::from_secs(61)
        } else {
            self.elapsed
        }
    }
}

struct RefreshHttp {
    usage: Arc<RunUsage>,
    grants: usize,
    token_bytes: usize,
    bearers: Vec<String>,
}

impl HttpPort for RefreshHttp {
    fn send(&mut self, request: &HttpRequest, cap: usize, _: Duration) -> Result<HttpResponse> {
        let body = if request.url == "https://auth.example.invalid/token" {
            self.grants += 1;
            assert!(self.grants <= 2, "only one replacement grant is allowed");
            // At the provider boundary only this auth response is reserved:
            // the expired data caller must have returned its own grant first.
            assert_eq!(self.usage.response_bytes(), self.token_bytes + cap);
            let body = serde_json::to_vec(&json!({
                "access_token":if self.grants == 1 { "ORIGINAL" } else { "REPLACEMENT" },
                "expires_in":120,
            }))
            .unwrap();
            self.token_bytes += body.len();
            body
        } else {
            self.bearers.push(request.headers["authorization"].clone());
            vec![b' '; 48]
        };
        assert!(body.len() <= cap);
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body,
        })
    }
}

#[test]
fn ordinary_data_refreshes_expired_tokens_after_capacity_and_api_budget_waits() {
    for expire_during in [ExpireDuring::Capacity, ExpireDuring::ApiBudget] {
        let (mut source, mut connection) = documents();
        source["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
            "type":"OAuthAuthenticator",
            "client_id":"{{ config['client_id'] }}",
            "client_secret":"{{ config['client_secret'] }}",
            "refresh_token":"{{ config['refresh_token'] }}",
            "token_refresh_endpoint":"https://auth.example.invalid/token",
        });
        connection["secrets"] = json!({
            "client_id":"projects/test/secrets/client-id/versions/1",
            "client_secret":"projects/test/secrets/client-secret/versions/1",
            "refresh_token":"projects/test/secrets/refresh-token/versions/1",
        });
        source["api_budget"] = json!({
            "type":"HTTPAPIBudget",
            "policies":[{"type":"FixedWindowCallRatePolicy","period":"PT90S","call_limit":1,"matchers":[]}]
        });
        let plan = compile(&source, &connection).unwrap();
        let usage = Arc::new(RunUsage::default());
        let mut clock = RefreshClock {
            usage: Arc::clone(&usage),
            elapsed: Duration::ZERO,
            admission_reads: AtomicUsize::new(0),
            armed: false,
            expire_during,
        };
        let mut http = RefreshHttp {
            usage: Arc::clone(&usage),
            grants: 0,
            token_bytes: 0,
            bearers: Vec::new(),
        };
        let stream = plan
            .execution_stream(0, &BTreeMap::new(), clock.now())
            .clone();
        let budget = Arc::new(Mutex::new(BudgetState::new(
            plan.budget.as_ref(),
            Duration::ZERO,
        )));
        let limits = Limits {
            response_bytes: 256,
            total_bytes: 512,
            requests: 3,
            elapsed: Duration::from_secs(300),
            ..Limits::default()
        };
        let mut sink = Sink::default();
        let mut pins = BTreeMap::new();
        let mut runner = data_runner(
            &plan,
            &mut http,
            &mut clock,
            &mut sink,
            &limits,
            Arc::clone(&usage),
            &mut pins,
        );
        runner.config = Map::from_iter([
            ("client_id".into(), json!("CLIENT")),
            ("client_secret".into(), json!("SECRET")),
            ("refresh_token".into(), json!("REFRESH")),
        ]);
        runner.budget = Arc::clone(&budget);
        runner
            .authorize(stream.auth.as_ref(), &mut request())
            .unwrap();
        match expire_during {
            ExpireDuring::Capacity => {
                assert_eq!(usage.reserve_response_capacity(256, 512), Ok(256))
            }
            ExpireDuring::ApiBudget => assert_eq!(
                budget.lock().unwrap().try_acquire_call(
                    plan.budget.as_ref(),
                    &request(),
                    Duration::ZERO
                ),
                None
            ),
        }
        runner.clock.armed = true;
        runner.send_stream_request(&stream, request()).unwrap();
        assert_eq!(runner.report.requests, 3, "{expire_during:?}");
        assert_eq!(runner.report.retries, 0);
        assert_eq!(runner.http.grants, 2);
        assert_eq!(runner.http.bearers, ["Bearer REPLACEMENT"]);
        let expected_bytes = runner.http.token_bytes + 48;
        assert_eq!(runner.report.response_bytes, expected_bytes);
        assert_eq!(usage.requests(), 3);
        assert_eq!(usage.response_bytes(), expected_bytes);
        let remaining = 512 - expected_bytes;
        assert_eq!(
            usage.reserve_response_capacity_or_wait(512, 512),
            Ok(Some(remaining)),
            "no stale reservation after {expire_during:?}"
        );
        usage.release_response_capacity(remaining);
        usage.settle_response_reservation();
        assert_eq!(usage.response_bytes(), expected_bytes);
    }
}

#[derive(Default)]
struct Exact48State {
    caps: Vec<usize>,
    first_started: bool,
    peer_admission_observed: bool,
}

type Exact48Gate = Arc<(Mutex<Exact48State>, std::sync::Condvar)>;

struct Exact48Http {
    gate: Exact48Gate,
    first: bool,
}

impl HttpPort for Exact48Http {
    fn send(&mut self, _: &HttpRequest, cap: usize, _: Duration) -> Result<HttpResponse> {
        let (state, changed) = &*self.gate;
        let mut state = state.lock().unwrap();
        state.caps.push(cap);
        if self.first {
            state.first_started = true;
            changed.notify_all();
            let (next, timeout) = changed
                .wait_timeout_while(state, Duration::from_secs(2), |state| {
                    !state.peer_admission_observed
                })
                .unwrap();
            state = next;
            assert!(
                !timeout.timed_out(),
                "peer must reach admission before the first response settles"
            );
        } else if cap < 48 {
            // The old partial grant must fail promptly and release the first
            // caller too, rather than turning a failed regression into a hang.
            state.peer_admission_observed = true;
            changed.notify_all();
            return Err(ExecutionError::HttpResponseBudget { status: 200 });
        }
        drop(state);
        let mut body = serde_json::to_vec(&json!({"items":[{"id":1}]})).unwrap();
        body.resize(48, b' ');
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body,
        })
    }
}

struct Exact48AdmissionClock {
    gate: Exact48Gate,
    reads: AtomicUsize,
}

impl Clock for Exact48AdmissionClock {
    fn now(&self) -> DateTime<Utc> {
        parse_datetime("2026-09-27T00:00:00Z").unwrap()
    }

    fn elapsed(&self) -> Duration {
        // This ordinary caller has no auth or API wait: each read while its
        // peer holds the only grant is another capacity admission attempt.
        // Observe two refused attempts before allowing the response to settle.
        if self.reads.fetch_add(1, Ordering::AcqRel) == 2 {
            let (state, changed) = &*self.gate;
            state.lock().unwrap().peer_admission_observed = true;
            changed.notify_all();
        }
        Duration::ZERO
    }

    fn sleep(&mut self, _: Duration) {}
}

fn data_runner<'a, H: HttpPort, C: Clock>(
    plan: &'a ExecutionPlan,
    http: &'a mut H,
    clock: &'a mut C,
    sink: &'a mut Sink,
    limits: &'a Limits,
    usage: Arc<RunUsage>,
    pins: &'a mut BTreeMap<String, String>,
) -> Runner<'a, 'a, 'a, H, C, Sink> {
    Runner {
        plan,
        http,
        now: clock.now(),
        clock,
        sink,
        limits,
        mode: Mode::Extract,
        start: Duration::ZERO,
        config: Map::new(),
        report: ExecutionReport::default(),
        usage,
        retry_delay: Arc::new(Mutex::new(Duration::ZERO)),
        budget: Arc::new(Mutex::new(BudgetState::new(
            plan.budget.as_ref(),
            Duration::ZERO,
        ))),
        cursor_states: BTreeMap::new(),
        cursor_candidates: BTreeMap::new(),
        discovered_schemas: BTreeMap::new(),
        mapped_record_ordinals: BTreeMap::new(),
        sample_max_records: None,
        sample_records_taken: 0,
        sample_truncated: false,
        sample_compute_cursor: false,
        record_contexts: Default::default(),
        resolved_partition_keys: BTreeMap::new(),
        async_cleanup_requests: Vec::new(),
        tokens: Default::default(),
        lease_supervisor: None,
        cancellation: None,
        secrets: None,
        pinned: pins,
        cursor_boundary: None,
        defer_mapping: false,
        parallel_worker: false,
        window_workers: Vec::new(),
        parent_records: BTreeMap::new(),
        parent_consumers: BTreeMap::new(),
        incremental_parents: BTreeMap::new(),
        continuations: Default::default(),
        repair_dedup: None,
        repair_source_count: None,
    }
}

#[test]
fn two_48_byte_responses_fit_a_96_byte_run_with_a_64_byte_response_cap() {
    let plan = two_concurrent_streams();
    let limits = Limits {
        response_bytes: 64,
        total_bytes: 96,
        retries: 0,
        ..Limits::default()
    };
    let usage = Arc::new(RunUsage::default());
    let gate = Exact48Gate::default();
    let reports = std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            let mut http = Exact48Http {
                gate: Arc::clone(&gate),
                first: true,
            };
            let mut clock = Time::default();
            let mut sink = Sink::default();
            let mut pins = BTreeMap::new();
            let stream = plan
                .execution_stream(0, &BTreeMap::new(), clock.now())
                .clone();
            let mut runner = data_runner(
                &plan,
                &mut http,
                &mut clock,
                &mut sink,
                &limits,
                Arc::clone(&usage),
                &mut pins,
            );
            let response = runner.send_stream_request(&stream, request()).unwrap();
            assert_eq!(response.body.len(), 48);
            assert_eq!(
                serde_json::from_slice::<Value>(&response.body).unwrap()["items"][0]["id"],
                1
            );
            runner.report
        });
        let (state, changed) = &*gate;
        let (state, timeout) = changed
            .wait_timeout_while(state.lock().unwrap(), Duration::from_secs(2), |state| {
                !state.first_started
            })
            .unwrap();
        assert!(
            !timeout.timed_out(),
            "first HTTP response must be in flight"
        );
        drop(state);
        let peer = scope.spawn(|| {
            let mut http = Exact48Http {
                gate: Arc::clone(&gate),
                first: false,
            };
            let mut clock = Exact48AdmissionClock {
                gate: Arc::clone(&gate),
                reads: AtomicUsize::new(0),
            };
            let mut sink = Sink::default();
            let mut pins = BTreeMap::new();
            let stream = plan
                .execution_stream(1, &BTreeMap::new(), clock.now())
                .clone();
            let mut runner = data_runner(
                &plan,
                &mut http,
                &mut clock,
                &mut sink,
                &limits,
                Arc::clone(&usage),
                &mut pins,
            );
            let response = runner.send_stream_request(&stream, request()).unwrap();
            assert_eq!(response.body.len(), 48);
            assert_eq!(
                serde_json::from_slice::<Value>(&response.body).unwrap()["items"][0]["id"],
                1
            );
            runner.report
        });
        [first.join().unwrap(), peer.join().unwrap()]
    });
    assert_eq!(
        reports.iter().map(|report| report.requests).sum::<usize>(),
        2
    );
    assert_eq!(
        reports
            .iter()
            .map(|report| report.response_bytes)
            .sum::<usize>(),
        96
    );
    assert_eq!(usage.requests(), 2);
    assert_eq!(usage.response_bytes(), 96);
    assert_eq!(gate.0.lock().unwrap().caps, [64, 48]);
    assert!(gate.0.lock().unwrap().peer_admission_observed);
    assert_eq!(
        usage.reserve_response_capacity_or_wait(64, 96),
        Err(ExecutionError::Budget)
    );
}

#[derive(Clone, Default)]
struct PlanExact48Http(Arc<Mutex<Vec<usize>>>);

impl HttpPort for PlanExact48Http {
    fn send(&mut self, _: &HttpRequest, cap: usize, _: Duration) -> Result<HttpResponse> {
        self.0.lock().unwrap().push(cap);
        if cap < 48 {
            return Err(ExecutionError::HttpResponseBudget { status: 200 });
        }
        let mut body = serde_json::to_vec(&json!({"items":[{"id":1}]})).unwrap();
        body.resize(48, b' ');
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body,
        })
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

#[test]
fn two_48_byte_streams_deliver_records_within_the_96_byte_plan_budget() {
    let mut http = PlanExact48Http::default();
    let mut sink = Sink::default();
    let outcome = two_concurrent_streams()
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut SharedTime(Arc::default()),
            &mut sink,
            &Limits {
                response_bytes: 64,
                total_bytes: 96,
                ..Limits::default()
            },
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .unwrap();
    assert_eq!(outcome.report.requests, 2);
    assert_eq!(outcome.report.response_bytes, 96);
    assert_eq!(sink_ids(&sink), [1, 1]);
    assert_eq!(*http.0.lock().unwrap(), [64, 48]);
}

#[derive(Clone, Copy, Debug)]
pub(in crate::execution) enum Transition {
    Cancel,
    Deadline,
    Lease,
    Shrink,
    Quota,
    TokenExpired,
}

pub(in crate::execution) struct GrantClock {
    usage: Arc<RunUsage>,
    reads: AtomicUsize,
    changed: Arc<AtomicBool>,
    transition: Transition,
}

impl Clock for GrantClock {
    fn now(&self) -> DateTime<Utc> {
        parse_datetime("2026-09-27T00:00:00Z").unwrap()
            + chrono::Duration::seconds(
                if matches!(self.transition, Transition::TokenExpired)
                    && self.changed.load(Ordering::Acquire)
                {
                    20
                } else {
                    0
                },
            )
    }

    fn elapsed(&self) -> Duration {
        // The first capacity attempt cannot fit. The next check returns its
        // old observation, but settles a peer and changes control at the grant.
        if self.reads.fetch_add(1, Ordering::AcqRel) == 1 {
            self.usage.release_response_capacity(16);
            self.usage.settle_response_reservation();
            self.changed.store(true, Ordering::Release);
            return Duration::ZERO;
        }
        if self.changed.load(Ordering::Acquire) {
            match self.transition {
                Transition::Deadline => Duration::from_secs(60),
                Transition::Shrink => Duration::from_secs(20),
                _ => Duration::ZERO,
            }
        } else {
            Duration::ZERO
        }
    }

    fn sleep(&mut self, _: Duration) {}
}

impl GrantClock {
    pub(in crate::execution) fn before_async_start(&self) {
        // bounded_send snapshots its starting time before its first capacity
        // attempt; exclude that read from the controlled admission sequence.
        self.reads.store(usize::MAX, Ordering::Release);
    }
}

pub(in crate::execution) struct GrantControl {
    changed: Arc<AtomicBool>,
    transition: Transition,
    usage: Arc<RunUsage>,
}

impl CancellationPort for GrantControl {
    fn is_cancelled(&self) -> bool {
        if matches!(self.transition, Transition::Quota) && self.changed.load(Ordering::Acquire) {
            let _ = self.usage.reserve_request(1);
        }
        matches!(self.transition, Transition::Cancel) && self.changed.load(Ordering::Acquire)
    }
}

impl LeaseSupervisor for GrantControl {
    fn before_effect(&mut self, _: DateTime<Utc>) -> Result<()> {
        if matches!(self.transition, Transition::Lease) && self.changed.load(Ordering::Acquire) {
            Err(ExecutionError::Lease)
        } else {
            Ok(())
        }
    }

    fn bound_timeout(&self, _: DateTime<Utc>, timeout: Duration) -> Result<Duration> {
        Ok(timeout)
    }

    fn record_secret_versions(
        &mut self,
        _: &BTreeMap<String, String>,
        _: DateTime<Utc>,
    ) -> Result<()> {
        Ok(())
    }
}

#[derive(Default)]
pub(in crate::execution) struct DispatchHttp {
    pub(in crate::execution) calls: Vec<(usize, Duration)>,
}

impl HttpPort for DispatchHttp {
    fn send(&mut self, _: &HttpRequest, cap: usize, timeout: Duration) -> Result<HttpResponse> {
        self.calls.push((cap, timeout));
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: vec![b' '; 48],
        })
    }
}

pub(in crate::execution) fn request() -> HttpRequest {
    HttpRequest {
        url: "https://example.invalid/items".into(),
        method: HttpMethod::Get,
        headers: BTreeMap::new(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    }
}

pub(in crate::execution) fn grant_fixture(
    transition: Transition,
    dispatch: impl FnOnce(
        &mut DispatchHttp,
        &mut GrantClock,
        &GrantControl,
        &mut GrantControl,
        &Arc<RunUsage>,
        &Limits,
    ) -> Result<ExecutionReport>,
) {
    let usage = Arc::new(RunUsage::default());
    assert_eq!(usage.reserve_response_capacity(64, 96), Ok(64));
    let changed = Arc::new(AtomicBool::new(false));
    let mut clock = GrantClock {
        usage: Arc::clone(&usage),
        reads: AtomicUsize::new(0),
        changed: Arc::clone(&changed),
        transition,
    };
    let cancellation = GrantControl {
        changed: Arc::clone(&changed),
        transition,
        usage: Arc::clone(&usage),
    };
    let mut lease = GrantControl {
        changed,
        transition,
        usage: Arc::clone(&usage),
    };
    let mut http = DispatchHttp::default();
    let limits = Limits {
        response_bytes: 64,
        total_bytes: 96,
        requests: if matches!(transition, Transition::Quota) {
            1
        } else {
            100
        },
        ..Limits::default()
    };
    let result = dispatch(
        &mut http,
        &mut clock,
        &cancellation,
        &mut lease,
        &usage,
        &limits,
    );
    if matches!(transition, Transition::Shrink) {
        let report = result.unwrap();
        assert_eq!(report.requests, 1);
        assert_eq!(report.response_bytes, 48);
        assert_eq!(http.calls, [(48, Duration::from_secs(40))]);
        assert_eq!(usage.response_bytes(), 96);
        assert_eq!(usage.requests(), 1);
    } else {
        let expected = match transition {
            Transition::Cancel => ExecutionError::Cancelled,
            Transition::Deadline => ExecutionError::Deadline,
            Transition::Lease => ExecutionError::Lease,
            Transition::Quota => ExecutionError::Budget,
            Transition::TokenExpired => ExecutionError::AsyncTokenExpired,
            Transition::Shrink => unreachable!(),
        };
        assert_eq!(result.err(), Some(expected), "{transition:?}");
        assert!(http.calls.is_empty(), "{transition:?}");
        assert_eq!(
            usage.requests(),
            usize::from(matches!(transition, Transition::Quota))
        );
        assert_eq!(usage.response_bytes(), 48);
        // A refused dispatch must leave neither reserved bytes nor a phantom
        // unsettled peer that turns a real exhaustion into an endless wait.
        assert_eq!(
            usage.reserve_response_capacity_or_wait(64, 96),
            Ok(Some(48))
        );
        usage.settle_response_reservation();
        assert_eq!(
            usage.reserve_response_capacity_or_wait(64, 96),
            Err(ExecutionError::Budget)
        );
    }
}

#[test]
fn data_and_auth_dispatch_refresh_bounds_after_a_capacity_grant() {
    for auth in [false, true] {
        for transition in [
            Transition::Cancel,
            Transition::Deadline,
            Transition::Lease,
            Transition::Shrink,
            Transition::Quota,
        ] {
            grant_fixture(
                transition,
                |http, clock, cancellation, lease, usage, limits| {
                    let (mut source, connection) = documents();
                    source["api_budget"] = json!({
                        "type":"HTTPAPIBudget",
                        "policies":[{"type":"FixedWindowCallRatePolicy","period":"PT10S","call_limit":1,"matchers":[]}]
                    });
                    let plan = compile(&source, &connection).unwrap();
                    let stream = plan
                        .execution_stream(0, &BTreeMap::new(), clock.now())
                        .clone();
                    let budget = Arc::new(Mutex::new(BudgetState::new(
                        plan.budget.as_ref(),
                        Duration::ZERO,
                    )));
                    let mut sink = Sink::default();
                    let mut pins = BTreeMap::new();
                    let mut runner = Runner {
                        plan: &plan,
                        http,
                        now: clock.now(),
                        clock,
                        sink: &mut sink,
                        limits,
                        mode: Mode::Extract,
                        start: Duration::ZERO,
                        config: Map::new(),
                        report: ExecutionReport::default(),
                        usage: Arc::clone(usage),
                        retry_delay: Arc::new(Mutex::new(Duration::ZERO)),
                        budget: Arc::clone(&budget),
                        cursor_states: BTreeMap::new(),
                        cursor_candidates: BTreeMap::new(),
                        discovered_schemas: BTreeMap::new(),
                        mapped_record_ordinals: BTreeMap::new(),
                        record_contexts: Default::default(),
                        resolved_partition_keys: BTreeMap::new(),
                        async_cleanup_requests: Vec::new(),
                        sample_max_records: None,
                        sample_records_taken: 0,
                        sample_truncated: false,
                        sample_compute_cursor: false,
                        tokens: Default::default(),
                        lease_supervisor: Some(lease),
                        cancellation: Some(cancellation),
                        secrets: None,
                        pinned: &mut pins,
                        cursor_boundary: None,
                        defer_mapping: false,
                        parallel_worker: false,
                        window_workers: Vec::new(),
                        parent_records: BTreeMap::new(),
                        parent_consumers: BTreeMap::new(),
                        incremental_parents: BTreeMap::new(),
                        continuations: Default::default(),
                        repair_dedup: None,
                        repair_source_count: None,
                    };
                    let result = if auth {
                        runner
                            .auth_send(&request(), ExecutionError::OAuthTokenEndpoint)
                            .map(|_| ())
                    } else {
                        runner.send_stream_request(&stream, request()).map(|_| ())
                    };
                    if result.is_err() {
                        assert_eq!(runner.report.requests, 0);
                    }
                    result?;
                    if !auth {
                        // The sent call belongs to the window at actual dispatch,
                        // rather than a stale permit obtained before the byte wait.
                        assert_eq!(
                            budget.lock().unwrap().try_acquire_call(
                                plan.budget.as_ref(),
                                &request(),
                                Duration::from_secs(20)
                            ),
                            Some(Duration::from_secs(10))
                        );
                    }
                    Ok(runner.report)
                },
            );
        }
    }
}
