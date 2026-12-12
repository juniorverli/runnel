use super::*;
use crate::execution::tests::parallel_capacity::{Transition, grant_fixture, request};
use std::sync::Mutex;

#[test]
fn async_dispatch_refreshes_bounds_and_token_expiry_after_a_capacity_grant() {
    for transition in [
        Transition::Cancel,
        Transition::Deadline,
        Transition::Lease,
        Transition::Shrink,
        Transition::Quota,
        Transition::TokenExpired,
    ] {
        grant_fixture(
            transition,
            |http, clock, cancellation, lease, usage, limits| {
                let refresh_at = clock.now() + chrono::Duration::seconds(10);
                clock.before_async_start();
                let mut report = ExecutionReport::default();
                let budget = crate::execution::budget::api_budget(&serde_json::json!({
                "type":"HTTPAPIBudget",
                "policies":[{"type":"FixedWindowCallRatePolicy","period":"PT10S","call_limit":1,"matchers":[]}]
            }), &serde_json::Map::new(), &|_| false).unwrap();
                let budget_state = Mutex::new(BudgetState::new(Some(&budget), Duration::ZERO));
                let rules = vec![crate::execution::retry::default_mapping_rule(
                    vec![crate::execution::retry::Strategy::Constant(Duration::ZERO)],
                    0,
                )];
                let result = bounded_send(
                    #[cfg(feature = "otel")]
                    "test-stream",
                    None,
                    lease,
                    clock,
                    Some(cancellation),
                    Some(&budget),
                    &budget_state,
                    http,
                    &mut report,
                    usage,
                    limits,
                    &request(),
                    AsyncRequestPhase::Creation,
                    &rules,
                    &Mutex::new(Duration::ZERO),
                    64,
                    Duration::from_secs(60),
                    matches!(transition, Transition::TokenExpired).then_some(refresh_at),
                );
                if result.is_err() {
                    assert_eq!(report.requests, 0);
                }
                result?;
                assert_eq!(
                    budget_state.lock().unwrap().try_acquire_call(
                        Some(&budget),
                        &request(),
                        Duration::from_secs(20)
                    ),
                    Some(Duration::from_secs(10))
                );
                Ok(report)
            },
        );
    }
}
