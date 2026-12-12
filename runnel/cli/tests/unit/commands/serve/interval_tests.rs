use super::super::{RunRunner, RunSlots, ServeArgs, execute_run_http, resolve_run_idempotency_key};
use super::*;
use crate::commands::resources::ResourceArgs;
use hyper::header::HeaderMap;
use runnel_runtime::invocation::{chained_run_id, logical_run_id};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Condvar, Mutex};

const WAIT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct FakeClockState {
    now: Duration,
    waiter_target: Option<Duration>,
    active_runs: usize,
    completed_runs: usize,
    ticks_handled: usize,
}

struct FakeClock {
    state: Mutex<FakeClockState>,
    cv: Condvar,
}

impl FakeClock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(FakeClockState::default()),
            cv: Condvar::new(),
        })
    }

    fn wait_for<T>(
        &self,
        mut check: impl FnMut(&FakeClockState) -> Option<T>,
        description: &str,
    ) -> T {
        let mut guard = self.state.lock().unwrap();
        let started = Instant::now();
        loop {
            if let Some(value) = check(&guard) {
                return value;
            }
            let elapsed = started.elapsed();
            assert!(
                elapsed < WAIT_TIMEOUT,
                "FakeClock timed out waiting for {description}"
            );
            let (next, _) = self.cv.wait_timeout(guard, WAIT_TIMEOUT - elapsed).unwrap();
            guard = next;
        }
    }

    fn wait_for_sleep_at(&self, expected: Duration) {
        self.wait_for(
            |state| (state.waiter_target == Some(expected)).then_some(()),
            &format!("sleep at {expected:?}"),
        );
    }

    fn advance_to(&self, target: Duration) {
        let mut guard = self.state.lock().unwrap();
        guard.now = guard.now.max(target);
        self.cv.notify_all();
    }

    fn wake(&self) {
        let _guard = self.state.lock().unwrap();
        self.cv.notify_all();
    }

    fn wait_runs_finished(&self, expected_completed: usize) {
        self.wait_for(
            |state| {
                (state.completed_runs >= expected_completed && state.active_runs == 0).then_some(())
            },
            &format!("{expected_completed} finished runs"),
        );
    }

    /// Wait until `expected_ticks` ticks are handled and no run is going.
    fn wait_handled_and_idle(&self, expected_ticks: usize) {
        self.wait_for(
            |state| (state.ticks_handled >= expected_ticks && state.active_runs == 0).then_some(()),
            &format!("{expected_ticks} handled ticks with no run going"),
        );
    }

    fn wait_ticks_handled(&self, expected_ticks: usize) {
        self.wait_for(
            |state| (state.ticks_handled >= expected_ticks).then_some(()),
            &format!("{expected_ticks} handled ticks"),
        );
    }
}

impl ServeClock for FakeClock {
    fn elapsed(&self) -> Duration {
        self.state.lock().unwrap().now
    }

    fn sleep_until(&self, deadline: Duration, stopping: &AtomicBool) -> bool {
        let mut guard = self.state.lock().unwrap();
        loop {
            if stopping.load(Ordering::SeqCst) {
                guard.waiter_target = None;
                self.cv.notify_all();
                return false;
            }
            if guard.now >= deadline {
                guard.waiter_target = None;
                self.cv.notify_all();
                return true;
            }
            guard.waiter_target = Some(deadline);
            self.cv.notify_all();
            guard = self.cv.wait(guard).unwrap();
        }
    }

    fn on_run_started(&self) {
        let mut guard = self.state.lock().unwrap();
        guard.active_runs += 1;
        self.cv.notify_all();
    }

    fn on_run_finished(&self) {
        let mut guard = self.state.lock().unwrap();
        guard.active_runs -= 1;
        guard.completed_runs += 1;
        self.cv.notify_all();
    }

    fn on_tick_handled(&self) {
        let mut guard = self.state.lock().unwrap();
        guard.ticks_handled += 1;
        self.cv.notify_all();
    }
}

fn test_serve_args() -> ServeArgs {
    ServeArgs {
        serve_project: None,
        connection: Some("connection.yaml".into()),
        bind: Some("127.0.0.1".into()),
        port: 8080,
        max_active_runs: 1,
        resources: ResourceArgs::default(),
        webhook: Default::default(),
    }
}

fn scheduler_headers(schedule_time: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("X-CloudScheduler", "true".parse().unwrap());
    headers.insert(
        "X-CloudScheduler-ScheduleTime",
        schedule_time.parse().unwrap(),
    );
    headers
}

fn header_idempotency_key(headers: &HeaderMap) -> String {
    resolve_run_idempotency_key(headers).unwrap()
}

#[test]
fn scheduled_interval_30_runs_twice_at_0_and_30s_with_chained_keys() {
    let policy = IntervalPolicy::new("orders".into(), 30, 60);
    let jitter = connection_jitter("orders", 30);
    assert!(jitter < Duration::from_secs(5));

    let slots = Arc::new(RunSlots::new(1));
    let stopping = Arc::new(AtomicBool::new(false));
    let clock = FakeClock::new();
    let recorded = Arc::new(Mutex::new(Vec::<(String, Duration)>::new()));

    let clock_runner = Arc::clone(&clock);
    let recorded_runner = Arc::clone(&recorded);
    let runner: Arc<RunRunner> = Arc::new(move |key, _| {
        let mut calls = recorded_runner.lock().unwrap();
        let n = calls.len() + 1;
        calls.push((key.to_owned(), clock_runner.elapsed()));
        (
            200,
            serde_json::to_vec(&json!({
                "run_id": format!("run-{n}"),
                "status": "succeeded",
                "reused": false
            }))
            .unwrap(),
        )
    });

    let headers = scheduler_headers("2026-09-28T12:00:00Z");
    let key = header_idempotency_key(&headers);
    assert_eq!(key, "scheduler:2026-09-28T12:00:00Z");

    let handle = {
        let policy = policy.clone();
        let slots = Arc::clone(&slots);
        let stopping = Arc::clone(&stopping);
        let clock = Arc::clone(&clock);
        let runner = Arc::clone(&runner);
        thread::spawn(move || {
            execute_run_http(
                true,
                &key,
                &test_serve_args(),
                &slots,
                &runner,
                Some(&policy),
                &stopping,
                clock.as_ref(),
                None,
            )
        })
    };

    clock.wait_for_sleep_at(jitter);
    clock.advance_to(jitter);
    clock.wait_runs_finished(1);

    clock.wait_for_sleep_at(jitter + Duration::from_secs(30));
    clock.advance_to(jitter + Duration::from_secs(30));
    clock.wait_runs_finished(2);

    let (status, body) = handle.join().unwrap();
    assert_eq!(status, 200);
    assert!(
        slots.try_acquire().is_some(),
        "run slot must be free when the answer is sent"
    );

    let answer: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        answer,
        json!({
            "runs": [
                { "run_id": "run-1", "status": "succeeded", "idle": false, "reused": false },
                { "run_id": "run-2", "status": "succeeded", "idle": false, "reused": false }
            ],
            "skipped": 0
        })
    );

    let calls = recorded.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0, "scheduler:2026-09-28T12:00:00Z");
    assert_eq!(calls[0].1, jitter);
    assert_eq!(calls[1].0, "scheduler:2026-09-28T12:00:00Z:2");
    assert_eq!(calls[1].1, jitter + Duration::from_secs(30));
}

#[test]
fn run_longer_than_interval_skips_second_start_and_logs_event() {
    let policy = IntervalPolicy::new("orders".into(), 30, 60);
    let jitter = connection_jitter("orders", 30);

    let slots = Arc::new(RunSlots::new(1));
    let stopping = Arc::new(AtomicBool::new(false));
    let clock = FakeClock::new();
    let events = Arc::new(Mutex::new(Vec::<Value>::new()));
    let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);

    let runner: Arc<RunRunner> = Arc::new(move |_, _| {
        started_tx.send(()).unwrap();
        release_rx.lock().unwrap().recv().unwrap();
        (
            200,
            serde_json::to_vec(&json!({
                "run_id": "run-slow",
                "status": "succeeded",
                "reused": false
            }))
            .unwrap(),
        )
    });

    let events_obs = Arc::clone(&events);
    let observer = Arc::new(move |event: &Value| {
        events_obs.lock().unwrap().push(event.clone());
    });

    let key = header_idempotency_key(&scheduler_headers("2026-09-28T12:01:00Z"));
    let handle = {
        let policy = policy.clone();
        let slots = Arc::clone(&slots);
        let stopping = Arc::clone(&stopping);
        let clock = Arc::clone(&clock);
        let runner = Arc::clone(&runner);
        thread::spawn(move || {
            execute_run_http(
                true,
                &key,
                &test_serve_args(),
                &slots,
                &runner,
                Some(&policy),
                &stopping,
                clock.as_ref(),
                Some(observer.as_ref()),
            )
        })
    };

    clock.wait_for_sleep_at(jitter);
    clock.advance_to(jitter);
    started_rx.recv_timeout(WAIT_TIMEOUT).unwrap();
    assert!(
        slots.try_acquire().is_none(),
        "run slot must be held while run 0 is still executing"
    );

    clock.wait_for_sleep_at(jitter + Duration::from_secs(30));
    clock.advance_to(jitter + Duration::from_secs(30));
    clock.wait_ticks_handled(2);

    // Run 0 runs 40 seconds (> 30s interval) and completes afterwards.
    clock.advance_to(jitter + Duration::from_secs(40));
    release_tx.send(()).unwrap();

    let (status, body) = handle.join().unwrap();
    assert_eq!(status, 200);
    assert!(
        slots.try_acquire().is_some(),
        "run slot must be free when the answer is sent"
    );

    let answer: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        answer,
        json!({
            "runs": [
                { "run_id": "run-slow", "status": "succeeded", "idle": false, "reused": false }
            ],
            "skipped": 1
        })
    );

    let logged = events.lock().unwrap();
    assert_eq!(logged.len(), 1);
    assert_eq!(
        logged[0],
        json!({
            "severity": "INFO",
            "message": "runnel_serve_interval_skipped",
            "connection_id": "orders",
            "start_index": 1
        })
    );
    assert!(logged[0].get("run_id").is_none());
}

#[test]
fn sigterm_after_first_run_stops_further_starts() {
    let policy = IntervalPolicy::new("orders".into(), 30, 60);
    let jitter = connection_jitter("orders", 30);

    let slots = Arc::new(RunSlots::new(1));
    let stopping = Arc::new(AtomicBool::new(false));
    let clock = FakeClock::new();
    let calls = Arc::new(Mutex::new(Vec::<String>::new()));

    let calls_runner = Arc::clone(&calls);
    let runner: Arc<RunRunner> = Arc::new(move |key, _| {
        calls_runner.lock().unwrap().push(key.to_owned());
        (
            200,
            br#"{"run_id":"run-1","status":"succeeded","reused":false}"#.to_vec(),
        )
    });

    let key = header_idempotency_key(&scheduler_headers("2026-09-28T12:02:00Z"));
    let handle = {
        let policy = policy.clone();
        let slots = Arc::clone(&slots);
        let stopping = Arc::clone(&stopping);
        let clock = Arc::clone(&clock);
        let runner = Arc::clone(&runner);
        thread::spawn(move || {
            execute_run_http(
                true,
                &key,
                &test_serve_args(),
                &slots,
                &runner,
                Some(&policy),
                &stopping,
                clock.as_ref(),
                None,
            )
        })
    };

    clock.wait_for_sleep_at(jitter);
    clock.advance_to(jitter);
    clock.wait_runs_finished(1);

    clock.wait_for_sleep_at(jitter + Duration::from_secs(30));
    stopping.store(true, Ordering::SeqCst);
    clock.wake();

    let (status, body) = handle.join().unwrap();
    assert_eq!(status, 200);
    assert!(slots.try_acquire().is_some());
    assert_eq!(
        calls.lock().unwrap().as_slice(),
        ["scheduler:2026-09-28T12:02:00Z"]
    );
    let answer: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        answer,
        json!({
            "runs": [
                { "run_id": "run-1", "status": "succeeded", "idle": false, "reused": false }
            ],
            "skipped": 0
        })
    );
}

#[test]
fn sigterm_during_in_flight_run_waits_for_completion_without_next_start() {
    let policy = IntervalPolicy::new("orders".into(), 30, 60);
    let jitter = connection_jitter("orders", 30);

    let slots = Arc::new(RunSlots::new(1));
    let stopping = Arc::new(AtomicBool::new(false));
    let clock = FakeClock::new();
    let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    let calls = Arc::new(Mutex::new(Vec::<String>::new()));

    let calls_runner = Arc::clone(&calls);
    let runner: Arc<RunRunner> = Arc::new(move |key, _| {
        calls_runner.lock().unwrap().push(key.to_owned());
        started_tx.send(()).unwrap();
        release_rx.lock().unwrap().recv().unwrap();
        (
            502,
            br#"{"code":"execution_cancelled","run_id":"run-1","status":"cancelled","reused":false}"#
                .to_vec(),
        )
    });

    let key = header_idempotency_key(&scheduler_headers("2026-09-28T12:03:00Z"));
    let handle = {
        let policy = policy.clone();
        let slots = Arc::clone(&slots);
        let stopping = Arc::clone(&stopping);
        let clock = Arc::clone(&clock);
        let runner = Arc::clone(&runner);
        thread::spawn(move || {
            execute_run_http(
                true,
                &key,
                &test_serve_args(),
                &slots,
                &runner,
                Some(&policy),
                &stopping,
                clock.as_ref(),
                None,
            )
        })
    };

    clock.wait_for_sleep_at(jitter);
    clock.advance_to(jitter);
    started_rx.recv_timeout(WAIT_TIMEOUT).unwrap();
    clock.wait_for_sleep_at(jitter + Duration::from_secs(30));

    stopping.store(true, Ordering::SeqCst);
    clock.wake();
    release_tx.send(()).unwrap();

    let (status, body) = handle.join().unwrap();
    assert_eq!(status, 502);
    assert!(slots.try_acquire().is_some());
    assert_eq!(calls.lock().unwrap().len(), 1);
    let answer: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        answer,
        json!({
            "runs": [
                { "run_id": "run-1", "status": "cancelled", "idle": false, "reused": false }
            ],
            "skipped": 0
        })
    );
}

#[test]
fn failed_run_answers_502_and_lists_both_runs() {
    let policy = IntervalPolicy::new("orders".into(), 30, 60);
    let jitter = connection_jitter("orders", 30);

    let slots = Arc::new(RunSlots::new(1));
    let stopping = Arc::new(AtomicBool::new(false));
    let clock = FakeClock::new();

    let runner: Arc<RunRunner> = Arc::new(|key, _| {
        if key.ends_with(":2") {
            (
                502,
                br#"{"code":"execution_failed","run_id":"run-2","status":"failed","reused":false}"#
                    .to_vec(),
            )
        } else {
            (
                200,
                br#"{"run_id":"run-1","status":"succeeded","reused":false}"#.to_vec(),
            )
        }
    });

    let key = header_idempotency_key(&scheduler_headers("2026-09-28T12:04:00Z"));
    let handle = {
        let policy = policy.clone();
        let slots = Arc::clone(&slots);
        let stopping = Arc::clone(&stopping);
        let clock = Arc::clone(&clock);
        let runner = Arc::clone(&runner);
        thread::spawn(move || {
            execute_run_http(
                true,
                &key,
                &test_serve_args(),
                &slots,
                &runner,
                Some(&policy),
                &stopping,
                clock.as_ref(),
                None,
            )
        })
    };

    clock.wait_for_sleep_at(jitter);
    clock.advance_to(jitter);
    clock.wait_runs_finished(1);

    clock.wait_for_sleep_at(jitter + Duration::from_secs(30));
    clock.advance_to(jitter + Duration::from_secs(30));
    clock.wait_runs_finished(2);

    let (status, body) = handle.join().unwrap();
    assert_eq!(status, 502);
    assert!(slots.try_acquire().is_some());

    let answer: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        answer,
        json!({
            "runs": [
                { "run_id": "run-1", "status": "succeeded", "idle": false, "reused": false },
                { "run_id": "run-2", "status": "failed", "idle": false, "reused": false }
            ],
            "skipped": 0
        })
    );
}

#[test]
fn connection_active_refusal_counts_as_skipped_not_failed() {
    let policy = IntervalPolicy::new("orders".into(), 30, 60);
    let jitter = connection_jitter("orders", 30);

    let slots = Arc::new(RunSlots::new(1));
    let stopping = Arc::new(AtomicBool::new(false));
    let clock = FakeClock::new();

    let runner: Arc<RunRunner> = Arc::new(|key, _| {
        if key.ends_with(":2") {
            (
                200,
                br#"{"run_id":"run-2","status":"succeeded","idle":true,"reused":false}"#.to_vec(),
            )
        } else {
            (
                502,
                br#"{"code":"connection_active","run_id":"held-by-peer"}"#.to_vec(),
            )
        }
    });

    let key = header_idempotency_key(&scheduler_headers("2026-09-28T12:05:00Z"));
    let handle = {
        let policy = policy.clone();
        let slots = Arc::clone(&slots);
        let stopping = Arc::clone(&stopping);
        let clock = Arc::clone(&clock);
        let runner = Arc::clone(&runner);
        thread::spawn(move || {
            execute_run_http(
                true,
                &key,
                &test_serve_args(),
                &slots,
                &runner,
                Some(&policy),
                &stopping,
                clock.as_ref(),
                None,
            )
        })
    };

    clock.wait_for_sleep_at(jitter);
    clock.advance_to(jitter);
    clock.wait_runs_finished(1);

    clock.wait_for_sleep_at(jitter + Duration::from_secs(30));
    clock.advance_to(jitter + Duration::from_secs(30));
    clock.wait_runs_finished(2);

    let (status, body) = handle.join().unwrap();
    assert_eq!(status, 200);
    assert!(slots.try_acquire().is_some());

    let answer: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        answer,
        json!({
            "runs": [
                { "run_id": "run-2", "status": "succeeded", "idle": true, "reused": false }
            ],
            "skipped": 1
        })
    );
}

#[test]
fn jitter_is_deterministic_per_connection_bounded_and_differs_across_connections() {
    assert_eq!(
        connection_jitter("orders", 30),
        connection_jitter("orders", 30)
    );
    let distinct: BTreeSet<u128> = (0..10)
        .map(|i| connection_jitter(&format!("connection-{i}"), 30).as_millis())
        .collect();
    assert!(
        distinct.len() > 1,
        "jitter must vary across connections: {distinct:?}"
    );

    for interval in [1, 2, 3, 5, 10, 12, 15, 20, 30, 60, 120] {
        let cap_ms = 5_000u128.min(u128::from(interval) * 1_000 / 4);
        for i in 0..50 {
            let jitter = connection_jitter(&format!("conn-{i}"), interval);
            assert!(
                jitter.as_millis() < cap_ms,
                "jitter {jitter:?} exceeded cap {cap_ms} ms for interval {interval}"
            );
        }
    }
}

#[test]
fn redelivery_returns_finished_runs_reused_and_runs_idle_runs_again() {
    let policy = IntervalPolicy::new("orders".into(), 30, 60);
    let jitter = connection_jitter("orders", 30);
    let schedule_time = "2026-09-28T12:06:00Z";
    let key = header_idempotency_key(&scheduler_headers(schedule_time));

    let slots = Arc::new(RunSlots::new(1));
    let stopping = Arc::new(AtomicBool::new(false));

    // Stored outcomes keyed by logical_run_id (only non-idle finished runs store outcomes).
    let store = Arc::new(Mutex::new(BTreeMap::<String, Value>::new()));
    let exec_counts = Arc::new(Mutex::new(BTreeMap::<String, usize>::new()));

    let store_runner = Arc::clone(&store);
    let exec_runner = Arc::clone(&exec_counts);
    let runner: Arc<RunRunner> = Arc::new(move |idempotency_key, _| {
        let run_id = logical_run_id("orders", idempotency_key);
        if let Some(stored) = store_runner.lock().unwrap().get(&run_id).cloned() {
            let mut reused = stored;
            reused["reused"] = json!(true);
            return (200, serde_json::to_vec(&reused).unwrap());
        }
        *exec_runner
            .lock()
            .unwrap()
            .entry(idempotency_key.to_owned())
            .or_default() += 1;
        let is_idle = idempotency_key.ends_with(":2");
        let outcome = json!({
            "run_id": run_id,
            "status": "succeeded",
            "idle": is_idle,
            "reused": false
        });
        if !is_idle {
            store_runner.lock().unwrap().insert(run_id, outcome.clone());
        }
        (200, serde_json::to_vec(&outcome).unwrap())
    });

    let deliver = |clock: Arc<FakeClock>| {
        let policy = policy.clone();
        let slots = Arc::clone(&slots);
        let stopping = Arc::clone(&stopping);
        let runner = Arc::clone(&runner);
        let clock_thread = Arc::clone(&clock);
        let key = key.clone();
        let handle = thread::spawn(move || {
            execute_run_http(
                true,
                &key,
                &test_serve_args(),
                &slots,
                &runner,
                Some(&policy),
                &stopping,
                clock_thread.as_ref(),
                None,
            )
        });
        clock.wait_for_sleep_at(jitter);
        clock.advance_to(jitter);
        clock.wait_runs_finished(1);
        clock.wait_for_sleep_at(jitter + Duration::from_secs(30));
        clock.advance_to(jitter + Duration::from_secs(30));
        clock.wait_runs_finished(2);
        handle.join().unwrap()
    };

    let (s1, b1) = deliver(FakeClock::new());
    let (s2, b2) = deliver(FakeClock::new());
    assert_eq!((s1, s2), (200, 200));
    assert!(slots.try_acquire().is_some());

    let expected_r1 = chained_run_id("orders", &key, 1);
    let expected_r2 = chained_run_id("orders", &key, 2);
    assert_ne!(expected_r1, expected_r2);

    let first: Value = serde_json::from_slice(&b1).unwrap();
    let second: Value = serde_json::from_slice(&b2).unwrap();
    assert_eq!(
        first,
        json!({
            "runs": [
                { "run_id": expected_r1, "status": "succeeded", "idle": false, "reused": false },
                { "run_id": expected_r2, "status": "succeeded", "idle": true, "reused": false }
            ],
            "skipped": 0
        })
    );
    assert_eq!(
        second,
        json!({
            "runs": [
                { "run_id": expected_r1, "status": "succeeded", "idle": false, "reused": true },
                { "run_id": expected_r2, "status": "succeeded", "idle": true, "reused": false }
            ],
            "skipped": 0
        })
    );

    let counts = exec_counts.lock().unwrap();
    assert_eq!(counts.get(&key).copied(), Some(1));
    assert_eq!(counts.get(&format!("{key}:2")).copied(), Some(2));
}

#[test]
fn deadline_stops_loop_and_busy_slot_on_first_start_answers_503_and_unscheduled_runs_once() {
    // 1. Busy slot at start 0 returns 503 service_busy without calling runner.
    let policy = IntervalPolicy::new("orders".into(), 30, 60);
    let jitter = connection_jitter("orders", 30);
    let slots = RunSlots::new(1);
    let held = slots.try_acquire().unwrap();
    let stopping = AtomicBool::new(false);
    let clock = FakeClock::new();
    let runner: Arc<RunRunner> = Arc::new(|_, _| panic!("must not start while slot is held"));

    let busy_res = std::thread::scope(|scope| {
        let h = scope.spawn(|| {
            execute_run_http(
                true,
                "scheduler:2026-09-28T12:07:00Z",
                &test_serve_args(),
                &slots,
                &runner,
                Some(&policy),
                &stopping,
                clock.as_ref(),
                None,
            )
        });
        clock.wait_for_sleep_at(jitter);
        clock.advance_to(jitter);
        h.join().unwrap()
    });
    assert_eq!(busy_res.0, 503);
    assert_eq!(busy_res.1, br#"{"code":"service_busy"}"#);
    drop(held);

    // 2. Manual unscheduled request runs only once even when IntervalPolicy is configured.
    let calls = Arc::new(Mutex::new(0usize));
    let calls_ref = Arc::clone(&calls);
    let once_runner: Arc<RunRunner> = Arc::new(move |key, _| {
        *calls_ref.lock().unwrap() += 1;
        (
            200,
            format!(r#"{{"run_id":"{key}","status":"succeeded"}}"#).into_bytes(),
        )
    });
    let (status, _) = execute_run_http(
        false,
        "manual-1",
        &test_serve_args(),
        &slots,
        &once_runner,
        Some(&policy),
        &stopping,
        FakeClock::new().as_ref(),
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(*calls.lock().unwrap(), 1);
    assert!(slots.try_acquire().is_some());

    // 3. Request deadline stops loop before start 2 (jitter + 60s > 45s).
    let mut short_policy = IntervalPolicy::new("orders".into(), 30, 900);
    short_policy.request_deadline = Duration::from_secs(45);
    let clock = FakeClock::new();
    let deadline_calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let deadline_ref = Arc::clone(&deadline_calls);
    let deadline_runner: Arc<RunRunner> = Arc::new(move |key, _| {
        deadline_ref.lock().unwrap().push(key.to_owned());
        (
            200,
            format!(r#"{{"run_id":"{key}","status":"succeeded"}}"#).into_bytes(),
        )
    });
    std::thread::scope(|scope| {
        let h = scope.spawn(|| {
            execute_run_http(
                true,
                "scheduler:2026-09-28T12:08:00Z",
                &test_serve_args(),
                &slots,
                &deadline_runner,
                Some(&short_policy),
                &stopping,
                clock.as_ref(),
                None,
            )
        });
        clock.wait_for_sleep_at(jitter);
        clock.advance_to(jitter);
        clock.wait_runs_finished(1);
        clock.wait_for_sleep_at(jitter + Duration::from_secs(30));
        clock.advance_to(jitter + Duration::from_secs(30));
        clock.wait_runs_finished(2);
        let (st, b) = h.join().unwrap();
        assert_eq!(st, 200);
        let parsed: Value = serde_json::from_slice(&b).unwrap();
        assert_eq!(parsed["runs"].as_array().unwrap().len(), 2);
        assert_eq!(parsed["skipped"], 0);
    });
    assert_eq!(deadline_calls.lock().unwrap().len(), 2);
}

/// The trace context of the request reaches every interval worker and the run child each starts.
#[cfg(feature = "otel")]
#[test]
fn interval_workers_continue_the_trace_of_the_request() {
    use opentelemetry::trace::TraceContextExt;
    const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let policy = IntervalPolicy::new("orders".into(), 30, 60);
    let jitter = connection_jitter("orders", 30);
    let slots = Arc::new(RunSlots::new(1));
    let stopping = Arc::new(AtomicBool::new(false));
    let clock = FakeClock::new();
    let seen = Arc::new(Mutex::new(Vec::<(String, Option<String>)>::new()));
    let seen_runner = Arc::clone(&seen);
    let runner: Arc<RunRunner> = Arc::new(move |_, _| {
        let context = opentelemetry::Context::current();
        let trace_id = context.span().span_context().trace_id().to_string();
        // What the run child is started with: the environment of its command.
        let mut command = std::process::Command::new("runnel");
        crate::commands::telemetry::trace_context::configure_child(&mut command);
        let traceparent = command
            .get_envs()
            .find(|(name, _)| *name == "RUNNEL_TRACEPARENT")
            .and_then(|(_, value)| value.map(|value| value.to_string_lossy().into_owned()));
        seen_runner.lock().unwrap().push((trace_id, traceparent));
        (
            200,
            br#"{"run_id":"r","status":"succeeded","reused":false}"#.to_vec(),
        )
    });
    let request_context =
        crate::commands::telemetry::trace_context::remote_context(Some(PARENT), None);
    let handle = {
        let policy = policy.clone();
        let slots = Arc::clone(&slots);
        let stopping = Arc::clone(&stopping);
        let clock = Arc::clone(&clock);
        thread::spawn(move || {
            // As the server does on the thread that runs the request.
            let _trace_context = request_context.attach();
            execute_run_http(
                true,
                "scheduler:2026-09-28T12:00:00Z",
                &test_serve_args(),
                &slots,
                &runner,
                Some(&policy),
                &stopping,
                clock.as_ref(),
                None,
            )
        })
    };
    clock.wait_for_sleep_at(jitter);
    clock.advance_to(jitter);
    clock.wait_runs_finished(1);
    clock.wait_for_sleep_at(jitter + Duration::from_secs(30));
    clock.advance_to(jitter + Duration::from_secs(30));
    clock.wait_runs_finished(2);
    assert_eq!(handle.join().unwrap().0, 200);
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    for (trace_id, traceparent) in seen.iter() {
        assert_eq!(trace_id, "4bf92f3577b34da6a3ce929d0e0e4736");
        // The child continues the trace: same trace id, the request's span as its parent.
        assert_eq!(traceparent.as_deref(), Some(PARENT));
    }
}

#[test]
fn failure_streak_backoff_skips_ticks_exponentially_and_resets_on_success() {
    use super::FailureBackoffPolicy;

    let policy = IntervalPolicy::new("orders".into(), 10, 60)
        .with_failure_backoff(Some(FailureBackoffPolicy::new(Duration::from_secs(20))));
    let jitter = connection_jitter("orders", 10);

    let slots = Arc::new(RunSlots::new(1));
    let stopping = Arc::new(AtomicBool::new(false));
    let clock = FakeClock::new();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let events = Arc::new(Mutex::new(Vec::new()));

    let runner_calls = Arc::clone(&calls);
    let runner: Arc<RunRunner> = Arc::new(move |_, _| {
        let n = runner_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if n <= 2 {
            (
                502,
                format!(r#"{{"code":"execution_failed","run_id":"run-{n}","status":"failed"}}"#)
                    .into_bytes(),
            )
        } else {
            (
                200,
                format!(r#"{{"run_id":"run-{n}","status":"succeeded","reused":false}}"#)
                    .into_bytes(),
            )
        }
    });

    let key = header_idempotency_key(&scheduler_headers("2026-09-28T12:00:00Z"));
    let handle = {
        let policy = policy.clone();
        let slots = Arc::clone(&slots);
        let stopping = Arc::clone(&stopping);
        let clock = Arc::clone(&clock);
        let events = Arc::clone(&events);
        thread::spawn(move || {
            let observer = move |ev: &Value| events.lock().unwrap().push(ev.clone());
            execute_run_http(
                true,
                &key,
                &test_serve_args(),
                &slots,
                &runner,
                Some(&policy),
                &stopping,
                clock.as_ref(),
                Some(&observer),
            )
        })
    };

    // Tick 0 (t = jitter): fails (#1) -> backoff 10s (until jitter + 10s)
    clock.wait_for_sleep_at(jitter);
    clock.advance_to(jitter);
    clock.wait_runs_finished(1);

    // Tick 1 (t = jitter + 10s): elapsed == backoff_until (not <), so runs (#2) -> fails -> backoff 20s (until jitter + 30s)
    clock.wait_for_sleep_at(jitter + Duration::from_secs(10));
    clock.advance_to(jitter + Duration::from_secs(10));
    clock.wait_runs_finished(2);

    // Tick 2 (t = jitter + 20s): elapsed < jitter + 30s -> skipped by backoff!
    clock.wait_for_sleep_at(jitter + Duration::from_secs(20));
    clock.advance_to(jitter + Duration::from_secs(20));

    // Tick 3 (t = jitter + 30s): elapsed == backoff_until -> runs (#3) -> succeeds -> resets streak!
    clock.wait_for_sleep_at(jitter + Duration::from_secs(30));
    clock.advance_to(jitter + Duration::from_secs(30));
    clock.wait_runs_finished(3);

    // Tick 4 (t = jitter + 40s): runs (#4) -> succeeds (streak stayed 0)
    clock.wait_for_sleep_at(jitter + Duration::from_secs(40));
    clock.advance_to(jitter + Duration::from_secs(40));
    clock.wait_runs_finished(4);

    // Tick 5 (t = jitter + 50s): runs (#5) -> succeeds
    clock.wait_for_sleep_at(jitter + Duration::from_secs(50));
    clock.advance_to(jitter + Duration::from_secs(50));
    clock.wait_runs_finished(5);

    let (status, body) = handle.join().unwrap();
    assert_eq!(status, 502);
    let answer: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(answer["skipped"], 1);
    assert_eq!(answer["runs"].as_array().unwrap().len(), 5);
    assert_eq!(calls.load(Ordering::SeqCst), 5);

    let logged = events.lock().unwrap();
    assert_eq!(logged.len(), 1);
    assert_eq!(logged[0]["message"], "runnel_serve_backoff_skipped");
    assert_eq!(logged[0]["failure_streak"], 2);
    assert_eq!(logged[0]["backoff_seconds"], 20);
}

#[test]
fn one_second_interval_never_overlaps_a_run_still_going() {
    let policy = IntervalPolicy::new("orders".into(), 1, 60);
    let jitter = connection_jitter("orders", 1);

    let slots = Arc::new(RunSlots::new(4));
    let stopping = Arc::new(AtomicBool::new(false));
    let clock = FakeClock::new();
    let running = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let peak = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);

    let running_runner = Arc::clone(&running);
    let peak_runner = Arc::clone(&peak);
    let runner: Arc<RunRunner> = Arc::new(move |_, _| {
        let now_running = running_runner.fetch_add(1, Ordering::SeqCst) + 1;
        peak_runner.fetch_max(now_running, Ordering::SeqCst);
        started_tx.send(()).unwrap();
        release_rx.lock().unwrap().recv().unwrap();
        running_runner.fetch_sub(1, Ordering::SeqCst);
        (
            200,
            br#"{"run_id":"run-1","status":"succeeded","reused":false}"#.to_vec(),
        )
    });

    let key = header_idempotency_key(&scheduler_headers("2026-09-28T12:10:00Z"));
    let handle = {
        let policy = policy.clone();
        let slots = Arc::clone(&slots);
        let stopping = Arc::clone(&stopping);
        let clock = Arc::clone(&clock);
        let runner = Arc::clone(&runner);
        thread::spawn(move || {
            execute_run_http(
                true,
                &key,
                &test_serve_args(),
                &slots,
                &runner,
                Some(&policy),
                &stopping,
                clock.as_ref(),
                None,
            )
        })
    };

    // Start 0 is still going when starts 1 and 2 fall due: both are skipped, none overlaps it.
    clock.wait_for_sleep_at(jitter);
    clock.advance_to(jitter);
    started_rx.recv_timeout(WAIT_TIMEOUT).unwrap();
    for start in 1u64..=2 {
        clock.wait_for_sleep_at(jitter + Duration::from_secs(start));
        clock.advance_to(jitter + Duration::from_secs(start));
        clock.wait_ticks_handled(start as usize + 1);
    }
    release_tx.send(()).unwrap();
    clock.wait_runs_finished(1);

    // Start 3 finds the run over and runs again.
    clock.wait_for_sleep_at(jitter + Duration::from_secs(3));
    clock.advance_to(jitter + Duration::from_secs(3));
    started_rx.recv_timeout(WAIT_TIMEOUT).unwrap();
    clock.wait_ticks_handled(4);
    release_tx.send(()).unwrap();
    clock.wait_runs_finished(2);

    stopping.store(true, Ordering::SeqCst);
    clock.wake();
    let (status, body) = handle.join().unwrap();
    assert_eq!(status, 200);
    assert_eq!(peak.load(Ordering::SeqCst), 1, "one run at a time");
    let answer: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(answer["runs"].as_array().unwrap().len(), 2);
    assert_eq!(answer["skipped"], 2);
}

#[test]
fn one_second_failures_back_off_instead_of_retrying_every_tick() {
    use super::FailureBackoffPolicy;

    let policy = IntervalPolicy::new("orders".into(), 1, 60)
        .with_failure_backoff(Some(FailureBackoffPolicy::default()));
    let jitter = connection_jitter("orders", 1);

    let slots = Arc::new(RunSlots::new(1));
    let stopping = Arc::new(AtomicBool::new(false));
    let clock = FakeClock::new();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let events = Arc::new(Mutex::new(Vec::new()));

    let runner_calls = Arc::clone(&calls);
    let runner: Arc<RunRunner> = Arc::new(move |_, _| {
        runner_calls.fetch_add(1, Ordering::SeqCst);
        (
            502,
            br#"{"code":"execution_failed","status":"failed"}"#.to_vec(),
        )
    });

    let key = header_idempotency_key(&scheduler_headers("2026-09-28T12:11:00Z"));
    let handle = {
        let policy = policy.clone();
        let slots = Arc::clone(&slots);
        let stopping = Arc::clone(&stopping);
        let clock = Arc::clone(&clock);
        let events = Arc::clone(&events);
        thread::spawn(move || {
            let observer = move |ev: &Value| events.lock().unwrap().push(ev.clone());
            execute_run_http(
                true,
                &key,
                &test_serve_args(),
                &slots,
                &runner,
                Some(&policy),
                &stopping,
                clock.as_ref(),
                Some(&observer),
            )
        })
    };

    // Sixty one-second ticks, every run failing at once. Runs fall on ticks 0, 1, 3, 7, 15 and 31:
    // each failure doubles the wait, and the ticks inside a wait are skipped.
    for tick in 0..60u64 {
        let at = jitter + Duration::from_secs(tick);
        clock.wait_for_sleep_at(at);
        clock.advance_to(at);
        clock.wait_handled_and_idle(tick as usize + 1);
    }
    let (status, body) = handle.join().unwrap();
    assert_eq!(status, 502);
    assert_eq!(calls.load(Ordering::SeqCst), 6);
    let answer: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(answer["runs"].as_array().unwrap().len(), 6);
    assert_eq!(answer["skipped"], 54);

    let logged = events.lock().unwrap();
    assert_eq!(logged.len(), 54);
    assert!(
        logged
            .iter()
            .all(|event| event["message"] == "runnel_serve_backoff_skipped")
    );
    assert_eq!(logged[0]["failure_streak"], 2);
    assert_eq!(logged[0]["backoff_seconds"], 2);
}

#[test]
fn failure_backoff_setting_defaults_caps_and_turns_off() {
    use super::{FailureBackoffPolicy, failure_backoff_from_setting};

    assert_eq!(
        FailureBackoffPolicy::default().max_backoff,
        Duration::from_secs(300)
    );
    assert_eq!(
        failure_backoff_from_setting(None),
        Some(FailureBackoffPolicy::default())
    );
    assert_eq!(
        failure_backoff_from_setting(Some("not a number")),
        Some(FailureBackoffPolicy::default())
    );
    assert_eq!(failure_backoff_from_setting(Some("0")), None);
    assert_eq!(
        failure_backoff_from_setting(Some(" 45 ")),
        Some(FailureBackoffPolicy::new(Duration::from_secs(45)))
    );
    assert_eq!(
        failure_backoff_from_setting(Some("86400")),
        Some(FailureBackoffPolicy::new(Duration::from_secs(3_600)))
    );
}
