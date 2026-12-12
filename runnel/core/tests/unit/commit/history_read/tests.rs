use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

const HOUR: Duration = Duration::from_secs(3600);

struct FakeMonotonicClock(AtomicU64);

impl FakeMonotonicClock {
    fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    fn advance(&self, delta: Duration) {
        self.0.fetch_add(delta.as_secs(), Ordering::SeqCst);
    }
}

impl MonotonicClock for FakeMonotonicClock {
    fn elapsed(&self) -> Duration {
        Duration::from_secs(self.0.load(Ordering::SeqCst))
    }
}

fn failure_of(result: Result<impl std::fmt::Debug, CommitError>) -> HistoryReadDiagnostic {
    match result.unwrap_err() {
        CommitError::HistoryRead(diagnostic) => diagnostic,
        other => panic!("not a history read failure: {other:?}"),
    }
}

/// The production budget is monotonic time since the context was made. A clock that jumps past
/// it, here via an injected `MonotonicClock`, ends the read with `DeadlineExceeded` and keeps the
/// progress fields. Nothing in this test waits, so it does not depend on wall time.
#[test]
fn a_clock_that_jumps_past_the_budget_ends_the_read_with_a_deadline() {
    let clock = FakeMonotonicClock::new();
    let history = HistoryReadContext::with_clock(HOUR, None, &clock);
    history.check().unwrap();
    clock.advance(Duration::from_secs(3000));
    history.check().unwrap();
    assert_eq!(
        history.timeout(Duration::from_secs(10)).unwrap(),
        Duration::from_secs(10)
    );
    let capped = history.timeout(HOUR).unwrap();
    assert!(
        capped <= Duration::from_secs(600),
        "one read never gets more than the budget has left: {capped:?}"
    );

    clock.advance(Duration::from_secs(700));
    let diagnostic = failure_of(history.check());
    assert_eq!(diagnostic.failure, HistoryReadFailure::DeadlineExceeded);
    assert!(diagnostic.elapsed_ms >= 3_700_000, "{diagnostic:?}");
    let diagnostic = failure_of(history.timeout(Duration::from_secs(10)));
    assert_eq!(diagnostic.failure, HistoryReadFailure::DeadlineExceeded);
}

#[test]
fn a_zero_budget_is_spent_at_once_and_a_zero_read_timeout_is_refused() {
    let history = HistoryReadContext::new(Duration::ZERO, None);
    assert_eq!(
        failure_of(history.check()).failure,
        HistoryReadFailure::DeadlineExceeded
    );
    let history = HistoryReadContext::new(HOUR, None);
    assert_eq!(
        failure_of(history.timeout(Duration::ZERO)).failure,
        HistoryReadFailure::DeadlineExceeded
    );
}
