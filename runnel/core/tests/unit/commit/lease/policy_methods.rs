use super::*;
use std::time::Duration;

fn policy(ttl: u64, run_deadline: u64, tail: u64) -> LeasePolicy {
    LeasePolicy {
        ttl: Duration::from_secs(ttl),
        renewal_timeout: Duration::from_secs(5),
        tolerated_clock_skew: Duration::from_secs(1),
        run_deadline: Duration::from_secs(run_deadline),
        reserved_commit_tail: Duration::from_secs(tail),
    }
}

#[test]
fn lease_deadline_adds_ttl_to_the_claim_instant() {
    let claimed_at = DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
        .unwrap()
        .to_utc();
    assert_eq!(
        policy(60, 300, 10).lease_deadline(claimed_at),
        Ok(DateTime::parse_from_rfc3339("2026-01-02T03:05:05Z")
            .unwrap()
            .to_utc())
    );
}

#[test]
fn work_budget_is_the_run_deadline_less_the_commit_tail() {
    assert_eq!(
        policy(60, 300, 10).work_budget(),
        Ok(Duration::from_secs(290))
    );
}

#[test]
fn work_budget_rejects_a_tail_equal_to_the_deadline() {
    assert_eq!(
        policy(60, 300, 300).work_budget(),
        Err(CommitError::InvalidLeasePolicy)
    );
}

#[test]
fn work_budget_rejects_a_tail_above_the_deadline() {
    assert_eq!(
        policy(60, 300, 301).work_budget(),
        Err(CommitError::InvalidLeasePolicy)
    );
}

#[test]
fn covers_run_deadline_below_equal_and_above() {
    assert!(!policy(60, 300, 10).covers_run_deadline());
    assert!(policy(300, 300, 10).covers_run_deadline());
    assert!(policy(301, 300, 10).covers_run_deadline());
}
