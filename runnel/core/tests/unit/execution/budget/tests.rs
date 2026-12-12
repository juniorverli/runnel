use super::*;
use std::{
    sync::{Arc, Mutex},
    thread,
};

#[test]
fn shared_budget_state_enforces_one_rate_window_across_workers() {
    let budget = Arc::new(
        api_budget(
            &serde_json::json!({
                "type": "HTTPAPIBudget",
                "policies": [{
                    "type": "FixedWindowCallRatePolicy",
                    "period": "PT1H",
                    "call_limit": 3,
                    "matchers": []
                }]
            }),
            &Map::new(),
            &|_| false,
        )
        .unwrap(),
    );
    let state = Arc::new(Mutex::new(BudgetState::new(Some(&budget), Duration::ZERO)));
    let workers = (0..16)
        .map(|_| {
            let budget = Arc::clone(&budget);
            let state = Arc::clone(&state);
            thread::spawn(move || {
                let request = HttpRequest {
                    url: "https://api.example.test/items".into(),
                    method: super::super::HttpMethod::Get,
                    headers: BTreeMap::new(),
                    body: None,
                    json_rpc_id: None,
                    transport: Default::default(),
                };
                state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .try_acquire_call(Some(&budget), &request, Duration::ZERO)
                    .is_none()
            })
        })
        .collect::<Vec<_>>();

    assert_eq!(
        workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .filter(|accepted| *accepted)
            .count(),
        3
    );
}

#[test]
fn a_matcher_that_names_a_template_never_matches_as_in_the_cdk() {
    let policy = |matcher: serde_json::Value| {
        api_budget(
            &serde_json::json!({
                "type": "HTTPAPIBudget",
                "policies": [{
                    "type": "MovingWindowCallRatePolicy",
                    "rates": [{"limit": 1, "interval": "PT1M"}],
                    "matchers": [matcher]
                }]
            }),
            &Map::new(),
            &|_| false,
        )
    };
    let request = |url: &str| HttpRequest {
        url: url.to_owned(),
        method: super::super::HttpMethod::Get,
        headers: BTreeMap::new(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    };
    // The CDK reads a matcher as written, so a template stays text and equals no request URL.
    for matcher in [
        serde_json::json!({"method":"GET","url_base":"https://{{ config['domain'] }}/api/v2/"}),
        serde_json::json!({"method":"GET","url_base":"{{ config['subdomain'] }}","url_path_pattern":".*"}),
        serde_json::json!({"url_path_pattern":"/{{ config['x'] }}/.*"}),
        serde_json::json!({"headers":{"X-Tenant":"{{ config['t'] }}"}}),
    ] {
        let budget = policy(matcher.clone())
            .unwrap_or_else(|issue| panic!("{matcher} is read, not refused: {issue:?}"));
        assert!(
            budget
                .matching(&request("https://acme.example.com/api/v2/agents"))
                .is_none(),
            "{matcher}"
        );
    }
    // A literal matcher still matches, and a malformed one is still refused.
    let literal =
        policy(serde_json::json!({"method":"GET","url_base":"https://acme.example.com"})).unwrap();
    assert!(
        literal
            .matching(&request("https://acme.example.com/api/v2/agents"))
            .is_some()
    );
    // The scheme of a matcher follows the requests it matches; `insecure_http_hosts` decides
    // which hosts may be reached over plain `http`.
    assert!(policy(serde_json::json!({"url_base":"http://acme.example.com"})).is_ok());
    assert!(policy(serde_json::json!({"url_base":"ftp://acme.example.com"})).is_err());
    assert!(policy(serde_json::json!({"nonsense":"x"})).is_err());
}

#[test]
fn a_rate_limit_hit_fills_only_the_shortest_rate_of_a_moving_window() {
    let day = Duration::from_secs(86_400);
    let kind = Kind::Moving {
        rates: vec![(10, Duration::from_secs(1)), (10_000, day)],
    };
    let mut window = Window::Moving {
        calls: vec![VecDeque::new(), VecDeque::new()],
    };
    let now = Duration::from_secs(100);
    window.try_acquire(&kind, now, 1).unwrap();
    window.update(&kind, now, Some(0), None);
    let wait = window
        .try_acquire(&kind, now + Duration::from_millis(1), 1)
        .unwrap_err();
    assert!(
        wait > Duration::ZERO && wait <= Duration::from_secs(1),
        "{wait:?}"
    );
    // Once the second passes, the day-long rate still has room.
    window
        .try_acquire(&kind, now + Duration::from_secs(1), 1)
        .unwrap();
}

#[test]
fn a_past_reset_never_clears_a_fresh_zero_remaining() {
    let kind = Kind::Fixed {
        period: Duration::from_secs(3_600),
        limit: 100,
    };
    let mut window = Window::Fixed {
        next_reset: Duration::from_secs(3_600),
        calls: 0,
    };
    let now = Duration::from_secs(10);
    window.try_acquire(&kind, now, 1).unwrap();
    window.update(&kind, now, Some(0), Some(now - Duration::from_secs(2)));
    // The window's own period decides instead.
    assert_eq!(
        window.try_acquire(&kind, now, 1),
        Err(Duration::from_secs(3_590))
    );
}
