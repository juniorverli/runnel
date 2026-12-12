use super::*;
use std::sync::Mutex;
use std::sync::atomic::AtomicU32;

const INTERVAL: Duration = Duration::from_secs(3600);

fn policy() -> MaintenancePolicy {
    MaintenancePolicy {
        connection_id: "example-connection".to_owned(),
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
fn the_first_tick_waits_one_interval_plus_the_connection_jitter_and_later_ones_follow_the_interval()
{
    let clock = JumpClock::new();
    let pass = CountingPass::default();
    run(&RunSlots::new(1), &pass, &clock, 3);
    let jitter = connection_jitter("example-connection", INTERVAL.as_secs());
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
    let jitter = connection_jitter("example-connection", INTERVAL.as_secs());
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
fn events_carry_counts_and_the_connection_and_nothing_else() {
    let clean = pass_event(
        "example-connection",
        &PassSummary {
            listed: 10,
            deleted: 2,
            deleted_bytes: 2048,
            errors: 0,
            stopped: false,
            duration: Duration::from_millis(1234),
        },
    );
    assert_eq!(
        clean,
        json!({
            "severity": "INFO",
            "message": "runnel_maintenance_pass",
            "connection_id": "example-connection",
            "objects_listed": 10,
            "objects_deleted": 2,
            "bytes_deleted": 2048,
            "errors": 0,
            "stopped": false,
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
        assert_eq!(pass_event("c", &summary)["severity"], "WARNING");
    }
    assert_eq!(
        skipped_event("example-connection"),
        json!({
            "severity": "INFO",
            "message": "runnel_maintenance_skipped",
            "connection_id": "example-connection",
            "reason": "run_active",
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
