use super::*;
use std::sync::Mutex;
use std::sync::atomic::AtomicU32;

const INTERVAL: Duration = Duration::from_secs(3600);

fn policy() -> MaintenancePolicy {
    MaintenancePolicy {
        pipeline_id: "example-pipeline".to_owned(),
        config: MaintenanceConfig {
            interval: INTERVAL,
            min_age: Duration::from_secs(1800),
            time_budget: Duration::from_secs(300),
        },
    }
}

/// A pass that counts its calls and returns a fixed summary.
#[derive(Default)]
struct CountingPass {
    calls: AtomicU32,
    summary: PassSummary,
}

impl MaintenancePass for CountingPass {
    fn run(&self, _: &MaintenanceConfig, _: &AtomicBool) -> PassSummary {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.summary.clone()
    }
}

/// A clock that jumps to each deadline it is asked to wait for.
struct JumpClock {
    now: Mutex<Duration>,
    deadlines: Mutex<Vec<Duration>>,
}

impl JumpClock {
    fn new() -> Self {
        Self {
            now: Mutex::new(Duration::ZERO),
            deadlines: Mutex::new(Vec::new()),
        }
    }
}

impl ServeClock for JumpClock {
    fn elapsed(&self) -> Duration {
        *self.now.lock().unwrap()
    }

    fn sleep_until(&self, deadline: Duration, stopping: &AtomicBool) -> bool {
        if stopping.load(Ordering::SeqCst) {
            return false;
        }
        self.deadlines.lock().unwrap().push(deadline);
        let mut now = self.now.lock().unwrap();
        *now = (*now).max(deadline);
        true
    }
}

/// Run the loop until `ticks` outcomes were seen, then stop it.
fn run(
    slots: &RunSlots,
    pass: &dyn MaintenancePass,
    clock: &JumpClock,
    ticks: usize,
) -> Vec<TickOutcome> {
    let stopping = AtomicBool::new(false);
    let mut seen = Vec::new();
    run_loop(&policy(), slots, pass, clock, &stopping, &mut |outcome| {
        seen.push(outcome.clone());
        if seen.len() == ticks {
            stopping.store(true, Ordering::SeqCst);
        }
    });
    seen
}

#[test]
fn the_first_tick_waits_one_interval_plus_the_pipeline_jitter_and_later_ones_follow_the_interval() {
    let clock = JumpClock::new();
    let pass = CountingPass::default();
    run(&RunSlots::new(1), &pass, &clock, 3);
    let jitter = pipeline_jitter("example-pipeline", INTERVAL.as_secs());
    assert!(jitter < Duration::from_secs(5));
    let deadlines = clock.deadlines.lock().unwrap().clone();
    assert_eq!(
        deadlines,
        [
            INTERVAL + jitter,
            INTERVAL * 2 + jitter,
            INTERVAL * 3 + jitter
        ]
    );
    assert_eq!(pass.calls.load(Ordering::SeqCst), 3);
}

#[test]
fn a_tick_is_skipped_while_a_run_holds_a_slot_and_runs_once_it_is_back() {
    let slots = RunSlots::new(1);
    let clock = JumpClock::new();
    let pass = CountingPass::default();
    let held = slots.try_acquire().unwrap();
    let stopping = AtomicBool::new(false);
    let mut seen = Vec::new();
    run_loop(
        &policy(),
        &slots,
        &pass,
        &clock,
        &stopping,
        &mut |outcome| {
            seen.push(outcome.clone());
            if seen.len() == 2 {
                stopping.store(true, Ordering::SeqCst);
            }
        },
    );
    // The slot stays held for both ticks, so both are skipped and the pass never runs.
    assert_eq!(
        seen,
        [TickOutcome::SkippedRunActive, TickOutcome::SkippedRunActive]
    );
    assert_eq!(pass.calls.load(Ordering::SeqCst), 0);
    drop(held);
    let seen = run(&slots, &pass, &JumpClock::new(), 1);
    assert!(matches!(seen[..], [TickOutcome::Ran(_)]));
    assert_eq!(pass.calls.load(Ordering::SeqCst), 1);
}

#[test]
fn a_pass_that_outlasts_its_interval_makes_the_next_tick_due_one_interval_after_it_ended() {
    struct SlowPass<'a>(&'a JumpClock);
    impl MaintenancePass for SlowPass<'_> {
        fn run(&self, _: &MaintenanceConfig, _: &AtomicBool) -> PassSummary {
            *self.0.now.lock().unwrap() += INTERVAL * 5 / 2;
            PassSummary::default()
        }
    }
    let clock = JumpClock::new();
    run(&RunSlots::new(1), &SlowPass(&clock), &clock, 2);
    let jitter = pipeline_jitter("example-pipeline", INTERVAL.as_secs());
    let deadlines = clock.deadlines.lock().unwrap().clone();
    assert_eq!(deadlines[0], INTERVAL + jitter);
    // The first pass ended 2.5 intervals after it began.
    assert_eq!(
        deadlines[1],
        INTERVAL + jitter + INTERVAL * 5 / 2 + INTERVAL
    );
}

#[test]
fn a_service_told_to_stop_never_ticks() {
    let clock = JumpClock::new();
    let pass = CountingPass::default();
    let stopping = AtomicBool::new(true);
    run_loop(
        &policy(),
        &RunSlots::new(1),
        &pass,
        &clock,
        &stopping,
        &mut |_| panic!("no tick after the stop"),
    );
    assert_eq!(pass.calls.load(Ordering::SeqCst), 0);
}

#[test]
fn events_carry_counts_and_the_pipeline_and_nothing_else() {
    let clean = pass_event(
        "example-pipeline",
        &PassSummary {
            listed: 10,
            deleted: 2,
            deleted_bytes: 2048,
            errors: 0,
            stopped: false,
            duration: Duration::from_millis(1234),
            collectors: Vec::new(),
        },
        0,
    );
    assert_eq!(
        clean,
        json!({
            "severity": "INFO",
            "message": "runnel_maintenance_pass",
            "pipeline_id": "example-pipeline",
            "objects_listed": 10,
            "objects_deleted": 2,
            "bytes_deleted": 2048,
            "errors": 0,
            "stopped": false,
            "stopped_by": "none",
            "collectors": [],
            "skipped_since_last_pass": 0,
            "duration_ms": 1234,
        })
    );
    for summary in [
        PassSummary {
            errors: 1,
            ..PassSummary::default()
        },
        PassSummary {
            stopped: true,
            ..PassSummary::default()
        },
    ] {
        assert_eq!(pass_event("c", &summary, 0)["severity"], "WARNING");
    }
    assert_eq!(
        skipped_event("example-pipeline", 1, 3600),
        json!({
            "severity": "INFO",
            "message": "runnel_maintenance_skipped",
            "pipeline_id": "example-pipeline",
            "reason": "run_active",
            "consecutive_skips": 1,
            "interval_seconds": 3600,
        })
    );
}

#[test]
fn run_tick_hands_the_pass_the_configured_settings() {
    struct Echo(Mutex<Option<MaintenanceConfig>>);
    impl MaintenancePass for Echo {
        fn run(&self, config: &MaintenanceConfig, _: &AtomicBool) -> PassSummary {
            *self.0.lock().unwrap() = Some(*config);
            PassSummary::default()
        }
    }
    let echo = Echo(Mutex::new(None));
    let outcome = run_tick(&policy(), &RunSlots::new(1), &echo, &AtomicBool::new(false));
    assert!(matches!(outcome, TickOutcome::Ran(_)));
    assert_eq!(*echo.0.lock().unwrap(), Some(policy().config));
}

fn collector(
    collector: &'static str,
    outcome: &'static str,
    reason: Option<&'static str>,
    listed: u64,
) -> telemetry::CollectorSummary {
    telemetry::CollectorSummary {
        collector,
        outcome,
        reason,
        listed,
        deleted: 0,
        began_after: Duration::ZERO,
        elapsed: Duration::ZERO,
    }
}

#[test]
fn a_failed_collector_reaches_the_event_with_its_reason_and_the_listed_count() {
    let summary = PassSummary {
        listed: 120,
        errors: 1,
        collectors: vec![
            collector("staging", "failed", Some("history_deadline_exceeded"), 120),
            collector("run_index", "completed", None, 0),
        ],
        ..PassSummary::default()
    };
    let event = pass_event("example-pipeline", &summary, 0);
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["message"], "runnel_maintenance_pass");
    assert_eq!(event["stopped_by"], "time_budget");
    assert_eq!(
        event["collectors"],
        json!([
            {"collector": "staging", "outcome": "failed",
             "reason": "history_deadline_exceeded", "listed": 120, "deleted": 0,
             "duration_ms": 0},
            {"collector": "run_index", "outcome": "completed", "listed": 0, "deleted": 0,
             "duration_ms": 0},
        ])
    );
}

#[test]
fn each_collector_in_the_event_carries_how_long_it_ran() {
    let summary = PassSummary {
        collectors: vec![telemetry::CollectorSummary {
            began_after: Duration::from_secs(2),
            elapsed: Duration::from_millis(1500),
            ..collector("staging", "completed", None, 7)
        }],
        ..PassSummary::default()
    };
    let event = pass_event("example-pipeline", &summary, 0);
    assert_eq!(event["collectors"][0]["duration_ms"], 1500);
    assert!(event["collectors"][0].get("began_after").is_none());
}

#[test]
fn a_failed_collector_alone_makes_the_pass_a_warning() {
    let summary = PassSummary {
        collectors: vec![collector("files", "failed", Some("storage_failed"), 4)],
        ..PassSummary::default()
    };
    let event = pass_event("example-pipeline", &summary, 0);
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["stopped_by"], "error");
}

#[test]
fn stopped_by_names_what_ended_the_pass() {
    let with = |stopped: bool, collectors: Vec<telemetry::CollectorSummary>| PassSummary {
        stopped,
        collectors,
        ..PassSummary::default()
    };
    assert_eq!(PassSummary::default().stopped_by(), StoppedBy::None);
    assert_eq!(
        with(
            true,
            vec![
                collector("staging", "completed", Some("budget_exhausted"), 5),
                collector("run_index", "not_attempted", Some("budget_exhausted"), 0),
            ]
        )
        .stopped_by(),
        StoppedBy::TimeBudget
    );
    assert_eq!(
        with(
            false,
            vec![collector(
                "staging",
                "failed",
                Some("gc_object_limit_exceeded"),
                0
            )]
        )
        .stopped_by(),
        StoppedBy::ObjectLimit
    );
    assert_eq!(
        with(
            true,
            vec![collector("staging", "not_attempted", Some("cancelled"), 0)]
        )
        .stopped_by(),
        StoppedBy::Cancelled
    );
    assert_eq!(
        with(
            false,
            vec![collector("staging", "failed", Some("storage_failed"), 0)]
        )
        .stopped_by(),
        StoppedBy::Error
    );
    // The object cap outranks the budget when both ended the pass.
    assert_eq!(
        with(
            true,
            vec![
                collector("staging", "failed", Some("gc_object_limit_exceeded"), 0),
                collector("run_index", "not_attempted", Some("budget_exhausted"), 0),
            ]
        )
        .stopped_by(),
        StoppedBy::ObjectLimit
    );
    assert_eq!(StoppedBy::TimeBudget.as_str(), "time_budget");
    assert_eq!(StoppedBy::ObjectLimit.as_str(), "object_limit");
    assert_eq!(StoppedBy::Cancelled.as_str(), "cancelled");
    assert_eq!(StoppedBy::Error.as_str(), "error");
}

#[test]
fn only_a_pass_that_ran_to_its_end_without_failure_succeeded() {
    assert!(PassSummary::default().succeeded());
    assert!(
        !PassSummary {
            stopped: true,
            ..PassSummary::default()
        }
        .succeeded()
    );
    assert!(
        !PassSummary {
            errors: 1,
            ..PassSummary::default()
        }
        .succeeded()
    );
    assert!(
        !PassSummary {
            collectors: vec![collector("staging", "failed", Some("other"), 0)],
            ..PassSummary::default()
        }
        .succeeded()
    );
}

#[cfg(feature = "otel")]
#[test]
fn a_panicking_tick_body_ends_the_thread_with_a_counted_panic() {
    let exporter = opentelemetry_sdk::metrics::InMemoryMetricExporter::default();
    let provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let metrics = telemetry::Telemetry::with_providers(Default::default(), provider.clone());
    run_supervised(&policy(), &metrics, || panic!("a tick body failed"));
    provider.force_flush().unwrap();
    let all = exporter.get_finished_metrics().unwrap();
    let found = all
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .any(|metric| metric.name() == "runnel.maintenance.ended");
    assert!(found, "the panic must be counted");
}

#[test]
fn a_drained_tick_thread_counts_shutdown_and_a_panic_event_is_an_error() {
    let metrics = telemetry::Telemetry::disabled();
    let mut ran = false;
    run_supervised(&policy(), &metrics, || ran = true);
    assert!(ran);
    let event = ended_event("example-pipeline", "panic");
    assert_eq!(
        event,
        json!({
            "severity": "ERROR",
            "message": "runnel_maintenance_ended",
            "pipeline_id": "example-pipeline",
            "reason": "panic",
        })
    );
    assert_eq!(
        ended_event("example-pipeline", "shutdown")["severity"],
        "INFO"
    );
}

#[test]
fn the_first_and_second_skip_in_a_row_are_info_and_the_third_is_a_warning() {
    let mut streak = SkipStreak::default();
    let seen: Vec<Value> = (0..4)
        .map(|_| skipped_event("example-pipeline", streak.skip(), 3600))
        .collect();
    let severities: Vec<_> = seen.iter().map(|event| event["severity"].clone()).collect();
    assert_eq!(severities, ["INFO", "INFO", "WARNING", "WARNING"]);
    let counts: Vec<_> = seen
        .iter()
        .map(|event| event["consecutive_skips"].clone())
        .collect();
    assert_eq!(counts, [1, 2, 3, 4]);
    assert!(seen.iter().all(|event| event["interval_seconds"] == 3600));
}

#[test]
fn a_pass_resets_the_streak_and_reports_how_many_ticks_it_followed() {
    let mut streak = SkipStreak::default();
    assert_eq!(streak.skip(), 1);
    assert_eq!(streak.skip(), 2);
    assert_eq!(streak.skip(), 3);
    let after_gap = pass_event("example-pipeline", &PassSummary::default(), streak.reset());
    assert_eq!(after_gap["skipped_since_last_pass"], 3);
    // The next pass follows no skipped tick, and the next skip starts at one again.
    let next = pass_event("example-pipeline", &PassSummary::default(), streak.reset());
    assert_eq!(next["skipped_since_last_pass"], 0);
    assert_eq!(
        skipped_event("example-pipeline", streak.skip(), 3600)["severity"],
        "INFO"
    );
}

#[test]
fn skips_seen_through_the_loop_escalate_and_reset_when_the_pass_runs() {
    let slots = RunSlots::new(1);
    let clock = JumpClock::new();
    let pass = CountingPass::default();
    let stopping = AtomicBool::new(false);
    let mut held = Some(slots.try_acquire().unwrap());
    let mut streak = SkipStreak::default();
    let mut events = Vec::new();
    run_loop(
        &policy(),
        &slots,
        &pass,
        &clock,
        &stopping,
        &mut |outcome| {
            match outcome {
                TickOutcome::SkippedRunActive => events.push(skipped_event(
                    "example-pipeline",
                    streak.skip(),
                    INTERVAL.as_secs(),
                )),
                TickOutcome::Ran(summary) => {
                    events.push(pass_event("example-pipeline", summary, streak.reset()));
                    stopping.store(true, Ordering::SeqCst);
                }
            }
            if events.len() == 3 {
                held = None;
            }
        },
    );
    assert!(held.is_none());
    let severities: Vec<_> = events
        .iter()
        .map(|event| event["severity"].clone())
        .collect();
    assert_eq!(severities, ["INFO", "INFO", "WARNING", "INFO"]);
    assert_eq!(events[3]["message"], "runnel_maintenance_pass");
    assert_eq!(events[3]["skipped_since_last_pass"], 3);
}
