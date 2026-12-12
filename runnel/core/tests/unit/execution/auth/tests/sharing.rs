//! Cross-plan and concurrent authentication effects through the public execution path.
use super::*;
use std::sync::{
    Arc, Condvar, Mutex,
    atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering},
};

#[test]
fn delegated_authentication_never_reuses_an_unrelated_outer_provider_token() {
    let (mut source, mut connection) = documents(refresh_grant(), GRANT_SECRETS);
    let cursor = json!({"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2026-09-01"});
    let mut full = stream("items", &json!({"type":"NoAuth"}));
    full["incremental_sync"] = cursor.clone();
    let mut incremental = stream("items", &refresh_grant());
    incremental["incremental_sync"] = cursor;
    source["streams"][0] = json!({"type":"StateDelegatingStream","name":"items","full_refresh_stream":full,"incremental_stream":incremental});
    let mut second_auth = refresh_grant();
    second_auth["token_refresh_endpoint"] = json!("https://second-auth.example.invalid/token");
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("other", &second_auth));
    connection["streams"] = json!([{"name":"items","sync_mode":"incremental"},{"name":"other","sync_mode":"full_refresh"}]);
    let plan = compile(&source, &connection).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            token("FIRST-PROVIDER", json!(3600)),
            page(1),
            token("SECOND-PROVIDER", json!(3600)),
            page(2),
        ],
    );
    plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut clock.clone(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Read,
        &BTreeMap::new(),
        BTreeMap::from([(0, json!("2026-09-20"))]),
        true,
        None,
        None,
    )
    .unwrap();
    assert_eq!(
        http.authorization(),
        [
            None,
            Some("Bearer FIRST-PROVIDER"),
            None,
            Some("Bearer SECOND-PROVIDER")
        ]
    );
    assert!(
        http.sent[2]
            .url
            .starts_with("https://second-auth.example.invalid/")
    );
}

#[derive(Clone, Default)]
struct SharedClock {
    now: Arc<AtomicI64>,
    elapsed: Arc<AtomicU64>,
}
impl Clock for SharedClock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp(BASE + self.now.load(Ordering::Acquire), 0).unwrap()
    }
    fn elapsed(&self) -> Duration {
        Duration::from_secs(self.elapsed.load(Ordering::Acquire))
    }
    fn sleep(&mut self, d: Duration) {
        self.now.fetch_add(d.as_secs() as i64, Ordering::AcqRel);
        self.elapsed.fetch_add(d.as_secs(), Ordering::AcqRel);
    }
    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        Some(Box::new(self.clone()))
    }
}

#[derive(Default)]
struct Calls {
    grants: usize,
    pages: usize,
    arrivals: usize,
    headers: Vec<String>,
}
#[derive(Clone)]
struct SharedHttp {
    calls: Arc<(Mutex<Calls>, Condvar)>,
    clock: SharedClock,
    expire_after_pair: bool,
}
impl HttpPort for SharedHttp {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let (state, changed) = &*self.calls;
        let mut calls = state.lock().unwrap();
        let body = if request.url.starts_with("https://auth.example.invalid/") {
            calls.grants += 1;
            json!({"access_token":format!("SHARED-{}", calls.grants),"expires_in":120})
        } else {
            calls.pages += 1;
            calls.arrivals += 1;
            calls.headers.push(request.headers["authorization"].clone());
            // Window execution probes its first window before it starts the pool.
            let pair = if self.expire_after_pair {
                (calls.arrivals - 1).div_ceil(2) * 2 + 1
            } else {
                calls.arrivals.div_ceil(2) * 2
            };
            changed.notify_all();
            while calls.arrivals < pair {
                let (next, timeout) = changed.wait_timeout(calls, Duration::from_secs(2)).unwrap();
                calls = next;
                if timeout.timed_out() {
                    return Err(ExecutionError::Http);
                }
            }
            if self.expire_after_pair && calls.arrivals == 3 {
                self.clock.now.store(120, Ordering::Release);
            }
            json!({"items":[{"id":calls.pages}]})
        };
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&body).unwrap(),
        })
    }
    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

#[test]
fn parallel_streams_share_one_token_and_keep_the_three_request_budget() {
    let (mut source, connection) = documents(refresh_grant(), GRANT_SECRETS);
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("other", &refresh_grant()));
    source["check"]["stream_names"] = json!(["items", "other"]);
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":2});
    let plan = compile(&source, &connection).unwrap();
    let clock = SharedClock::default();
    let mut http = SharedHttp {
        calls: Arc::new((Mutex::new(Calls::default()), Condvar::new())),
        clock: clock.clone(),
        expire_after_pair: false,
    };
    let outcome = plan
        .execute(
            &mut http,
            &mut Secrets::default(),
            &mut clock.clone(),
            &mut Sink::default(),
            &Limits {
                requests: 3,
                ..Limits::default()
            },
            Mode::Check,
            &BTreeMap::new(),
        )
        .unwrap();
    let calls = http.calls.0.lock().unwrap();
    assert_eq!(
        (calls.grants, calls.pages, outcome.report.requests),
        (1, 2, 3)
    );
    assert_eq!(calls.headers, ["Bearer SHARED-1", "Bearer SHARED-1"]);
}

#[test]
fn parallel_windows_share_initial_and_expired_token_acquisitions() {
    let (mut source, mut connection) = documents(refresh_grant(), GRANT_SECRETS);
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "cursor_granularity":"P1D","step":"P1D","start_datetime":"2026-09-01","end_datetime":"2026-09-05",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":2});
    connection["streams"][0]["sync_mode"] = json!("incremental");
    let plan = compile(&source, &connection).unwrap();
    let clock = SharedClock::default();
    let mut http = SharedHttp {
        calls: Arc::new((Mutex::new(Calls::default()), Condvar::new())),
        clock: clock.clone(),
        expire_after_pair: true,
    };
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut clock.clone(),
            &mut Sink::default(),
            &Limits {
                requests: 7,
                ..Limits::default()
            },
            Mode::Read,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .unwrap_or_else(|error| {
            let calls = http.calls.0.lock().unwrap();
            panic!(
                "{error:?}: grants={} pages={} arrivals={} headers={:?}",
                calls.grants, calls.pages, calls.arrivals, calls.headers
            );
        });
    let calls = http.calls.0.lock().unwrap();
    assert_eq!(
        (calls.grants, calls.pages, outcome.report.requests),
        (2, 5, 7)
    );
    assert_eq!(
        calls.headers,
        [
            "Bearer SHARED-1",
            "Bearer SHARED-1",
            "Bearer SHARED-1",
            "Bearer SHARED-2",
            "Bearer SHARED-2"
        ]
    );
}

#[test]
fn token_waiters_observe_cancellation_deadline_and_lease_loss_before_any_provider_call() {
    use crate::execution::{
        CancellationPort, LeaseSupervisor, budget::BudgetState, concurrency::RunUsage,
        runner::Runner,
    };
    struct WaitClock {
        expired: bool,
        checks: AtomicUsize,
    }
    impl Clock for WaitClock {
        fn now(&self) -> DateTime<Utc> {
            DateTime::from_timestamp(BASE, 0).unwrap()
        }
        fn elapsed(&self) -> Duration {
            Duration::from_secs(if self.expired {
                self.checks.fetch_add(1, Ordering::AcqRel) as u64
            } else {
                0
            })
        }
        fn sleep(&mut self, _: Duration) {
            panic!("token wait must not consume simulated API backoff");
        }
    }
    struct Cancel(AtomicUsize);
    impl CancellationPort for Cancel {
        fn is_cancelled(&self) -> bool {
            self.0.fetch_add(1, Ordering::AcqRel) > 0
        }
    }
    struct LostLease(usize);
    impl LeaseSupervisor for LostLease {
        fn before_effect(&mut self, _: DateTime<Utc>) -> Result<()> {
            self.0 += 1;
            if self.0 > 1 {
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
    let plan = plan(refresh_grant(), GRANT_SECRETS);
    let auth = plan.streams[0].auth.as_ref().unwrap();
    let id = auth.token_id().unwrap();
    for stop in 0..3 {
        let cache = TokenCache::default();
        let super::super::cache::Acquisition::Fetch(_owner) =
            cache.acquire(id, DateTime::UNIX_EPOCH).unwrap()
        else {
            panic!("owner")
        };
        let mut clock = WaitClock {
            expired: stop == 1,
            checks: AtomicUsize::new(0),
        };
        let mut http = Http::new(&TestClock::default(), vec![]);
        let mut sink = Sink::default();
        let mut pins = BTreeMap::new();
        let limits = Limits {
            elapsed: Duration::from_secs(1),
            ..Limits::default()
        };
        let cancel = Cancel(AtomicUsize::new(0));
        let mut lease = LostLease(0);
        let mut runner = Runner {
            plan: &plan,
            http: &mut http,
            clock: &mut clock,
            sink: &mut sink,
            limits: &limits,
            mode: Mode::Read,
            start: Duration::ZERO,
            now: DateTime::from_timestamp(BASE, 0).unwrap(),
            config: Map::new(),
            report: Default::default(),
            usage: Arc::new(RunUsage::default()),
            retry_delay: Arc::new(Mutex::new(Duration::ZERO)),
            budget: Arc::new(Mutex::new(BudgetState::new(None, Duration::ZERO))),
            cursor_states: Default::default(),
            cursor_candidates: Default::default(),
            discovered_schemas: Default::default(),
            mapped_record_ordinals: Default::default(),
            record_contexts: Default::default(),
            resolved_partition_keys: Default::default(),
            async_cleanup_requests: Default::default(),
            sample_max_records: None,
            sample_records_taken: 0,
            sample_truncated: false,
            sample_compute_cursor: false,
            tokens: cache,
            lease_supervisor: if stop == 2 { Some(&mut lease) } else { None },
            cancellation: if stop == 0 { Some(&cancel) } else { None },
            secrets: None,
            pinned: &mut pins,
            cursor_boundary: None,
            defer_mapping: false,
            parallel_worker: true,
            window_workers: Vec::new(),
            parent_records: Default::default(),
            parent_consumers: Default::default(),
            incremental_parents: Default::default(),
            continuations: Default::default(),
            repair_dedup: None,
            repair_source_count: None,
        };
        let mut request = HttpRequest {
            url: "https://api.example.invalid/items".into(),
            method: HttpMethod::Get,
            headers: BTreeMap::new(),
            body: None,
            json_rpc_id: None,
            transport: Default::default(),
        };
        let error = runner.authorize(Some(auth), &mut request).err().unwrap();
        assert_eq!(
            error,
            [
                ExecutionError::Cancelled,
                ExecutionError::Deadline,
                ExecutionError::Lease
            ][stop]
        );
        assert_eq!(runner.report.requests, 0);
        assert!(http.sent.is_empty());
    }
}

#[test]
fn matching_nested_declarations_reuse_tokens_but_same_provider_distinct_scopes_do_not() {
    for distinct in [false, true] {
        let (mut source, mut connection) = documents(refresh_grant(), GRANT_SECRETS);
        let mut full = stream("items", &json!({"type":"NoAuth"}));
        full["incremental_sync"] = json!({"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2026-09-01"});
        let mut incremental = full.clone();
        incremental["retriever"]["requester"]["authenticator"] = refresh_grant();
        source["streams"][0] = json!({"type":"StateDelegatingStream","name":"items","full_refresh_stream":full,"incremental_stream":incremental});
        let mut other = refresh_grant();
        if distinct {
            other["scopes"] = json!(["different-scope"]);
        }
        source["streams"]
            .as_array_mut()
            .unwrap()
            .push(stream("other", &other));
        connection["streams"] = json!([{"name":"items","sync_mode":"incremental"},{"name":"other","sync_mode":"full_refresh"}]);
        let plan = compile(&source, &connection).unwrap();
        let clock = TestClock::default();
        let mut replies = vec![token("NESTED", json!(3600)), page(1)];
        if distinct {
            replies.push(token("OTHER-SCOPE", json!(3600)));
        }
        replies.push(page(2));
        let mut http = Http::new(&clock, replies);
        plan.execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut clock.clone(),
            &mut Sink::default(),
            &Limits::default(),
            Mode::Read,
            &BTreeMap::new(),
            BTreeMap::from([(0, json!("2026-09-20"))]),
            true,
            None,
            None,
        )
        .unwrap();
        assert_eq!(http.sent.len(), if distinct { 4 } else { 3 });
        assert_eq!(
            http.authorization().last().copied().flatten(),
            Some(if distinct {
                "Bearer OTHER-SCOPE"
            } else {
                "Bearer NESTED"
            })
        );
        if distinct {
            assert!(
                http.form(2)
                    .contains(&("scopes".into(), "different-scope".into()))
            );
        }
    }
}

#[test]
fn a_late_401_reuses_the_newer_peer_token_without_a_third_provider_grant() {
    #[derive(Default)]
    struct State {
        grants: usize,
        other_started: bool,
        newer_used: bool,
        headers: Vec<String>,
    }
    #[derive(Clone, Default)]
    struct Port(Arc<(Mutex<State>, Condvar)>);
    impl HttpPort for Port {
        fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
            let (state, changed) = &*self.0;
            let mut state = state.lock().unwrap();
            let (status, body) = if request.url.starts_with("https://auth.example.invalid/") {
                state.grants += 1;
                (
                    200,
                    json!({"access_token":format!("GEN-{}",state.grants),"expires_in":3600}),
                )
            } else {
                let header = request.headers["authorization"].clone();
                state.headers.push(header.clone());
                if header == "Bearer GEN-1" {
                    if request.url.ends_with("/other") {
                        state.other_started = true;
                        changed.notify_all();
                    }
                    while if request.url.ends_with("/other") {
                        !state.newer_used
                    } else {
                        !state.other_started
                    } {
                        let (next, timed) =
                            changed.wait_timeout(state, Duration::from_secs(2)).unwrap();
                        state = next;
                        if timed.timed_out() {
                            return Err(ExecutionError::Http);
                        }
                    }
                    (401, json!({"error":"expired"}))
                } else {
                    assert_eq!(header, "Bearer GEN-2");
                    if request.url.ends_with("/items") {
                        state.newer_used = true;
                        changed.notify_all();
                    }
                    (200, json!({"items":[{"id":1}]}))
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
    let (mut source, connection) = documents(refresh_grant(), GRANT_SECRETS);
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("other", &refresh_grant()));
    for stream in source["streams"].as_array_mut().unwrap() {
        stream["retriever"]["requester"]["error_handler"] = json!({"type":"DefaultErrorHandler","response_filters":[{"type":"HttpResponseFilter","http_codes":[401],"action":"REFRESH_TOKEN_THEN_RETRY"}]});
    }
    source["check"]["stream_names"] = json!(["items", "other"]);
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":2});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Port::default();
    let outcome = plan
        .execute(
            &mut http,
            &mut Secrets::default(),
            &mut SharedClock::default(),
            &mut Sink::default(),
            &Limits {
                requests: 6,
                ..Limits::default()
            },
            Mode::Check,
            &BTreeMap::new(),
        )
        .unwrap();
    let state = http.0.0.lock().unwrap();
    assert_eq!(state.grants, 2);
    assert_eq!(
        state
            .headers
            .iter()
            .filter(|s| *s == "Bearer GEN-1")
            .count(),
        2
    );
    assert_eq!(
        state
            .headers
            .iter()
            .filter(|s| *s == "Bearer GEN-2")
            .count(),
        2
    );
    assert_eq!(outcome.report.requests, 6);
}

#[test]
fn overlapping_session_acquisitions_use_one_login_and_two_parallel_data_requests() {
    #[derive(Default)]
    struct State {
        clock_forks: usize,
        http_forks: usize,
        now_checks: [usize; 2],
        logins: usize,
        arrivals: usize,
        headers: Vec<String>,
    }
    type Shared = Arc<(Mutex<State>, Condvar)>;
    #[derive(Clone)]
    struct ClockPort {
        shared: Shared,
        worker: Option<usize>,
    }
    impl Clock for ClockPort {
        fn now(&self) -> DateTime<Utc> {
            if let Some(worker) = self.worker {
                let mut state = self.shared.0.lock().unwrap();
                state.now_checks[worker] += 1;
                self.shared.1.notify_all();
            }
            DateTime::from_timestamp(BASE, 0).unwrap()
        }
        fn elapsed(&self) -> Duration {
            Duration::ZERO
        }
        fn sleep(&mut self, _: Duration) {
            panic!("the successful fixture needs no retry");
        }
        fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
            let mut state = self.shared.0.lock().unwrap();
            let worker = state.clock_forks;
            state.clock_forks += 1;
            Some(Box::new(Self {
                shared: self.shared.clone(),
                worker: Some(worker),
            }))
        }
    }
    #[derive(Clone)]
    struct Port {
        shared: Shared,
        worker: Option<usize>,
    }
    impl HttpPort for Port {
        fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
            let (state, changed) = &*self.shared;
            let mut state = state.lock().unwrap();
            let body = if request.url == "https://auth.example.invalid/login" {
                state.logins += 1;
                let peer = 1 - self.worker.expect("login runs on a stream worker");
                // The peer's second acquisition clock check follows its bounded cache wait.
                // Keep the login in flight until that peer has tried to acquire this session.
                while state.now_checks[peer] < 2 {
                    let (next, timeout) =
                        changed.wait_timeout(state, Duration::from_secs(2)).unwrap();
                    state = next;
                    assert!(
                        !timeout.timed_out(),
                        "peer must contend for the in-flight login"
                    );
                }
                json!({"token":"SHARED-SESSION"})
            } else {
                state.arrivals += 1;
                state.headers.push(request.headers["authorization"].clone());
                changed.notify_all();
                while state.arrivals < 2 {
                    let (next, timeout) =
                        changed.wait_timeout(state, Duration::from_secs(2)).unwrap();
                    state = next;
                    assert!(!timeout.timed_out(), "both data calls must overlap");
                }
                json!({"items":[{"id":state.arrivals}]})
            };
            Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: serde_json::to_vec(&body).unwrap(),
            })
        }
        fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
            let mut state = self.shared.0.lock().unwrap();
            let worker = state.http_forks;
            state.http_forks += 1;
            Some(Box::new(Self {
                shared: self.shared.clone(),
                worker: Some(worker),
            }))
        }
    }
    let session = json!({"type":"SessionTokenAuthenticator","login_requester":{"type":"HttpRequester","url":"https://auth.example.invalid/login"},"session_token_path":["token"],"expiration_duration":"PT2M","request_authentication":{"type":"Bearer"}});
    let (mut source, connection) = documents(session.clone(), &[]);
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("other", &session));
    source["check"]["stream_names"] = json!(["items", "other"]);
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":2});
    let plan = compile(&source, &connection).unwrap();
    let shared = Shared::default();
    let outcome = plan
        .execute(
            &mut Port {
                shared: shared.clone(),
                worker: None,
            },
            &mut Secrets::default(),
            &mut ClockPort {
                shared: shared.clone(),
                worker: None,
            },
            &mut Sink::default(),
            &Limits {
                requests: 3,
                ..Limits::default()
            },
            Mode::Check,
            &BTreeMap::new(),
        )
        .unwrap();
    let state = shared.0.lock().unwrap();
    assert_eq!(
        (state.logins, state.arrivals, outcome.report.requests),
        (1, 2, 3)
    );
    assert_eq!(
        state.headers,
        ["Bearer SHARED-SESSION", "Bearer SHARED-SESSION"]
    );
}
