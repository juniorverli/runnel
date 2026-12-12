//! Budget groups on a virtual time line: members share one window and one pause, another group
//! is independent, mismatched limits are refused, and a run without a group is unchanged.
use super::*;
use crate::execution::{HttpMethod, HttpRequest};
use serde_json::{Map, json};

/// Midnight of an arbitrary day, as group time (wall time since the Unix epoch).
const WALL: Duration = Duration::from_secs(1_790_000_000);
const MINUTE: Duration = Duration::from_secs(60);

fn budget(per_minute: u64) -> ApiBudget {
    super::super::api_budget(
        &json!({
            "type": "HTTPAPIBudget",
            "status_codes_for_ratelimit_hit": [],
            "policies": [{
                "type": "MovingWindowCallRatePolicy",
                "rates": [{"limit": per_minute, "interval": "PT1M"}],
                "matchers": []
            }]
        }),
        &Map::new(),
        &|_| false,
    )
    .unwrap()
}

fn request() -> HttpRequest {
    HttpRequest {
        url: "https://api.example.com/api/v2/users".into(),
        method: HttpMethod::Get,
        headers: BTreeMap::new(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    }
}

/// A run that joins `name` when its monotonic clock reads `start`, at group time `WALL + start`.
fn member(groups: &BudgetGroups, name: &str, budget: &ApiBudget, start: Duration) -> BudgetState {
    let offset = WALL;
    let group = groups
        .join(name, budget, start.saturating_add(offset))
        .unwrap();
    BudgetState {
        windows: Vec::new(),
        group: Some(Member { group, offset }),
    }
}

fn throttled(retry_after: &str) -> HttpResponse {
    HttpResponse {
        status: 429,
        headers: BTreeMap::from([("retry-after".to_owned(), retry_after.to_owned())]),
        body: Vec::new(),
    }
}

fn wall(at: Duration) -> i64 {
    i64::try_from(WALL.saturating_add(at).as_millis()).unwrap()
}

#[test]
fn two_members_never_pass_the_group_limit_in_any_window() {
    let groups = BudgetGroups::new();
    let (a_budget, b_budget) = (budget(5), budget(5));
    let mut a = member(&groups, "example-group", &a_budget, Duration::ZERO);
    let mut b = member(&groups, "example-group", &b_budget, Duration::ZERO);
    let mut granted = Vec::new();
    // Both members ask every 100 ms for five minutes; each asks as often as it may.
    for tick in 0..3_000u64 {
        let now = Duration::from_millis(tick * 100);
        for (name, state, budget) in [("a", &mut a, &a_budget), ("b", &mut b, &b_budget)] {
            if state
                .try_acquire_call(Some(budget), &request(), now)
                .is_none()
            {
                granted.push((name, now));
            }
        }
    }
    for (_, start) in &granted {
        let in_window = granted
            .iter()
            .filter(|(_, at)| *at >= *start && *at < *start + MINUTE)
            .count();
        assert!(
            in_window <= 5,
            "{in_window} calls in the minute from {start:?}"
        );
    }
    // The group spends its whole allowance, five a minute, across both members.
    assert_eq!(granted.len(), 25);
    assert!(granted.iter().any(|(name, _)| *name == "a"));
    assert!(granted.iter().any(|(name, _)| *name == "b"));
}

#[test]
fn members_with_clocks_of_their_own_meet_on_wall_time() {
    let groups = BudgetGroups::new();
    let one = budget(1);
    let mut a = member(&groups, "example-group", &one, Duration::ZERO);
    assert_eq!(
        a.try_acquire_call(Some(&one), &request(), Duration::ZERO),
        None
    );
    // B starts ten seconds later on the wall, with a fresh monotonic clock at zero.
    let offset = WALL + Duration::from_secs(10);
    let group = groups.join("example-group", &one, offset).unwrap();
    let mut b = BudgetState {
        windows: Vec::new(),
        group: Some(Member { group, offset }),
    };
    assert_eq!(
        b.try_acquire_call(Some(&one), &request(), Duration::ZERO),
        Some(Duration::from_secs(50))
    );
}

#[test]
fn a_429_on_one_member_pauses_every_member_for_its_retry_after() {
    let groups = BudgetGroups::new();
    let limit = budget(100);
    let mut a = member(&groups, "example-group", &limit, Duration::ZERO);
    let mut b = member(&groups, "example-group", &limit, Duration::ZERO);
    let now = Duration::from_secs(5);
    assert_eq!(a.try_acquire_call(Some(&limit), &request(), now), None);
    a.update_response(Some(&limit), &request(), &throttled("30"), now, wall(now));
    // B never saw the 429, yet it waits out the same thirty seconds; so does A.
    let later = now + Duration::from_secs(10);
    assert_eq!(
        b.try_acquire_call(Some(&limit), &request(), later),
        Some(Duration::from_secs(20))
    );
    assert_eq!(
        a.try_acquire_call(Some(&limit), &request(), later),
        Some(Duration::from_secs(20))
    );
    let resumed = now + Duration::from_secs(30);
    assert_eq!(b.try_acquire_call(Some(&limit), &request(), resumed), None);
    assert_eq!(a.try_acquire_call(Some(&limit), &request(), resumed), None);
}

#[test]
fn a_429_without_retry_after_or_another_status_never_pauses_the_group() {
    let groups = BudgetGroups::new();
    let limit = budget(100);
    let mut a = member(&groups, "example-group", &limit, Duration::ZERO);
    let b = &mut member(&groups, "example-group", &limit, Duration::ZERO);
    let bare = HttpResponse {
        status: 429,
        headers: BTreeMap::new(),
        body: Vec::new(),
    };
    a.update_response(
        Some(&limit),
        &request(),
        &bare,
        Duration::ZERO,
        wall(Duration::ZERO),
    );
    let unavailable = HttpResponse {
        status: 503,
        ..throttled("30")
    };
    a.update_response(
        Some(&limit),
        &request(),
        &unavailable,
        Duration::ZERO,
        wall(Duration::ZERO),
    );
    assert_eq!(
        b.try_acquire_call(Some(&limit), &request(), Duration::ZERO),
        None
    );
}

#[test]
fn another_group_keeps_its_own_window_and_pause() {
    let groups = BudgetGroups::new();
    let one = budget(1);
    let mut a = member(&groups, "example-group", &one, Duration::ZERO);
    let mut other = member(&groups, "other-group", &one, Duration::ZERO);
    assert_eq!(
        a.try_acquire_call(Some(&one), &request(), Duration::ZERO),
        None
    );
    a.update_response(
        Some(&one),
        &request(),
        &throttled("30"),
        Duration::ZERO,
        wall(Duration::ZERO),
    );
    assert_eq!(
        other.try_acquire_call(Some(&one), &request(), Duration::ZERO),
        None
    );
}

#[test]
fn a_member_with_other_limits_is_refused() {
    let groups = BudgetGroups::new();
    groups.join("example-group", &budget(60), WALL).unwrap();
    assert!(matches!(
        groups.join("example-group", &budget(30), WALL),
        Err(ExecutionError::BudgetGroupMismatch)
    ));
    // The same limits join, and the refusal named one group only.
    assert!(groups.join("example-group", &budget(60), WALL).is_ok());
    assert!(groups.join("other-group", &budget(30), WALL).is_ok());
}

#[test]
fn a_registry_holds_a_bounded_number_of_groups() {
    let groups = BudgetGroups::new();
    let limit = budget(1);
    for index in 0..MAX_GROUPS {
        groups
            .join(&format!("group-{index}"), &limit, WALL)
            .unwrap();
    }
    assert!(matches!(
        groups.join("one-more", &limit, WALL),
        Err(ExecutionError::Budget)
    ));
    assert!(groups.join("group-0", &limit, WALL).is_ok());
}

#[test]
fn a_run_without_a_group_keeps_its_own_window_and_ignores_retry_after() {
    let one = budget(1);
    let mut a = BudgetState::new(Some(&one), Duration::ZERO);
    let mut b = BudgetState::new(Some(&one), Duration::ZERO);
    assert!(!a.grouped());
    assert_eq!(a.wait_error(), ExecutionError::WaitExceedsBudget);
    assert_eq!(
        a.try_acquire_call(Some(&one), &request(), Duration::ZERO),
        None
    );
    a.update_response(
        Some(&one),
        &request(),
        &throttled("30"),
        Duration::ZERO,
        wall(Duration::ZERO),
    );
    // B's window is its own: A's call and A's 429 do not reach it.
    assert_eq!(
        b.try_acquire_call(Some(&one), &request(), Duration::ZERO),
        None
    );
    assert_eq!(
        a.try_acquire_call(Some(&one), &request(), Duration::ZERO),
        Some(MINUTE)
    );
}

#[test]
fn group_names_and_their_budget_are_validated() {
    let manifest = json!({"api_budget": {"type": "HTTPAPIBudget", "policies": []}});
    let check = |source: &Value, group: Value| {
        let mut errors = Vec::new();
        validate_budget_group(source, &json!({"budget_group": group}), &mut errors);
        errors.into_iter().map(|e| e.code).collect::<Vec<_>>()
    };
    assert!(check(&manifest, json!("example-api_main2")).is_empty());
    for bad in [
        json!(""),
        json!("Upper"),
        json!("9lives"),
        json!("a b"),
        json!(7),
        json!("a".repeat(65)),
    ] {
        assert_eq!(
            check(&manifest, bad.clone()),
            ["RNL-SOURCE-BUDGET-GROUP-INVALID"],
            "{bad}"
        );
    }
    assert_eq!(
        check(&json!({}), json!("example-group")),
        ["RNL-SOURCE-BUDGET-GROUP-WITHOUT-BUDGET"]
    );
    let mut errors = Vec::new();
    validate_budget_group(&manifest, &json!({}), &mut errors);
    assert!(errors.is_empty());
    // The compiler reaches the same verdicts.
    let limit = budget(1);
    assert_eq!(budget_group(&json!({}), Some(&limit)), Ok(None));
    assert_eq!(
        budget_group(&json!({"budget_group": "example-group"}), Some(&limit)),
        Ok(Some("example-group".to_owned()))
    );
    assert!(budget_group(&json!({"budget_group": "example-group"}), None).is_err());
    assert!(budget_group(&json!({"budget_group": "Bad"}), Some(&limit)).is_err());
}
