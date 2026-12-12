//! Jitter on the default backoff (review decision D-06). The fake clock supplies the random draws
//! through the `Clock` port, so no test depends on chance.
use super::status_table_tests::{Step, error_reply, fast, manifest, ok_step, reply};
use super::*;

// --- D-06: jitter on the default backoff ------------------------------------------------------

/// The fake clock, with a script for the random draws: one unit sample per draw, then zero.
#[derive(Clone)]
struct SeededClock {
    clock: TestClock,
    draws: std::rc::Rc<RefCell<VecDeque<f64>>>,
    drawn: std::rc::Rc<RefCell<usize>>,
}
impl Clock for SeededClock {
    fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }
    fn elapsed(&self) -> Duration {
        self.clock.elapsed()
    }
    fn sleep(&mut self, duration: Duration) {
        self.clock.sleep(duration);
    }
    fn jitter_unit(&self) -> f64 {
        *self.drawn.borrow_mut() += 1;
        self.draws.borrow_mut().pop_front().unwrap_or(0.0)
    }
}

/// Run a handler-less manifest against `statuses` with the draws scripted; the wait times and the
/// number of draws.
fn jittered(draws: &[f64], handler: Option<Value>, steps: Vec<Step>) -> (Vec<f64>, usize) {
    let (source, connection) = manifest(handler, false);
    let plan = compile(&source, &connection).unwrap();
    let clock = SeededClock {
        clock: TestClock::default(),
        draws: std::rc::Rc::new(RefCell::new(draws.iter().copied().collect())),
        drawn: std::rc::Rc::new(RefCell::new(0)),
    };
    let mut http = super::status_table_tests::scripted(&clock.clock, steps);
    let outcome = plan.execute(
        &mut http,
        &mut NoSecrets,
        &mut clock.clone(),
        &mut DiscardSink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    );
    let _ = outcome;
    let at = http.sent.iter().map(|sent| sent.at).collect();
    let drawn = *clock.drawn.borrow();
    (at, drawn)
}

#[test]
fn d06_the_default_backoff_adds_up_to_twenty_percent() {
    // Default waits are 1 s then 2 s. A draw of 1.0 is the full twenty percent, 0.5 half of it.
    let steps = || vec![error_reply(503), error_reply(503), ok_step()];
    let (times, drawn) = jittered(&[1.0, 1.0], None, steps());
    assert_eq!(times, [0.0, 1.2, 3.6]);
    assert_eq!(drawn, 2);
    let (times, _) = jittered(&[0.5, 0.5], None, steps());
    assert_eq!(times, [0.0, 1.1, 3.3]);
    // No draw is no jitter.
    let (times, _) = jittered(&[0.0, 0.0], None, steps());
    assert_eq!(times, [0.0, 1.0, 3.0]);
}

#[test]
fn d06_declared_waits_and_retry_after_are_not_jittered_and_draw_nothing() {
    // A declared constant wait.
    let (times, drawn) = jittered(
        &[1.0, 1.0],
        Some(fast()),
        vec![error_reply(503), error_reply(503), ok_step()],
    );
    assert_eq!((times, drawn), (vec![0.0, 1.0, 2.0], 0));
    // A server-directed wait is exact.
    let (times, drawn) = jittered(
        &[1.0],
        None,
        vec![reply(429, &[("retry-after", "3")], "{}"), ok_step()],
    );
    assert_eq!((times, drawn), (vec![0.0, 3.0], 0));
}

#[test]
fn d06_the_system_clock_draws_jitter_in_the_unit_interval_and_varies() {
    let clock = SystemClock::default();
    let draws: Vec<f64> = (0..256).map(|_| clock.jitter_unit()).collect();
    assert!(draws.iter().all(|unit| (0.0..=1.0).contains(unit)));
    assert!(draws.iter().any(|unit| *unit != draws[0]));
}

#[test]
fn d06_a_clock_that_does_not_say_otherwise_draws_no_jitter() {
    // Fakes and wrappers that keep the port default stay deterministic.
    assert_eq!(TestClock::default().jitter_unit(), 0.0);
}
