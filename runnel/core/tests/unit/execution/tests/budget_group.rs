//! `budget_group` across whole runs: two connections whose sources name one group run in one
//! process, each on a virtual clock of its own that starts at the same wall time. Every request a
//! fake API receives is stamped with its run's clock, which is the group's time line here.
use super::*;

const MINUTE: Duration = Duration::from_secs(60);

/// A source with two streams (two requests a run) and an `api_budget` of `requests_per_minute`
/// calls per `interval`, as the Orbital Herbarium manifest declares it.
fn source(interval: &str) -> Value {
    let (mut source, _) = documents();
    source["streams"] = json!([stream("items"), stream("other")]);
    source["api_budget"] = json!({
        "type": "HTTPAPIBudget",
        "status_codes_for_ratelimit_hit": [],
        "policies": [{
            "type": "MovingWindowCallRatePolicy",
            "rates": [{"limit": "{{ config.get('requests_per_minute', 300) }}", "interval": interval}],
            "matchers": []
        }]
    });
    source
}

fn plan(
    interval: &str,
    connection_id: &str,
    group: Option<&str>,
    per_minute: u64,
    groups: &Arc<BudgetGroups>,
) -> ExecutionPlan {
    let mut connection = json!({
        "id": connection_id,
        "config": {"requests_per_minute": per_minute},
        "streams": [
            {"name": "items", "sync_mode": "full_refresh"},
            {"name": "other", "sync_mode": "full_refresh"}
        ]
    });
    if let Some(group) = group {
        connection["budget_group"] = json!(group);
    }
    let mut plan = compile(&source(interval), &connection).unwrap();
    plan.share_budget_groups(Arc::clone(groups));
    plan
}

/// A fake API that stamps each request with the run's clock and answers from a script, then
/// with one record.
struct TimedHttp {
    time: Arc<Mutex<Duration>>,
    script: VecDeque<HttpResponse>,
    sent: Vec<Duration>,
}

impl TimedHttp {
    fn new(time: &Arc<Mutex<Duration>>, script: Vec<HttpResponse>) -> Self {
        Self {
            time: Arc::clone(time),
            script: script.into(),
            sent: Vec::new(),
        }
    }
}

impl HttpPort for TimedHttp {
    fn send(&mut self, _: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        self.sent.push(*self.time.lock().unwrap());
        Ok(self.script.pop_front().unwrap_or_else(|| HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({"items": [{"id": 1}]})).unwrap(),
        }))
    }
}

#[derive(Default)]
struct GroupMetrics {
    requests: Mutex<Vec<String>>,
    waits: Mutex<Vec<(String, Duration)>>,
}

impl RequestObserver for GroupMetrics {
    fn attempt_finished(&self, _: &str, _: StatusClass, _: Duration) {}
    fn retry_scheduled(&self, _: &str, _: RetryReason, _: RetryAttempt) {}
    fn backoff_waited(&self, _: &str, _: Duration) {}
    fn budget_group_request(&self, group: &str) {
        self.requests.lock().unwrap().push(group.to_owned());
    }
    fn budget_group_waited(&self, group: &str, duration: Duration) {
        self.waits
            .lock()
            .unwrap()
            .push((group.to_owned(), duration));
    }
}

/// Run `plan` on a fresh virtual clock and return when each request was sent, or the error.
fn run(
    plan: &ExecutionPlan,
    script: Vec<HttpResponse>,
    limits: &Limits,
) -> (std::result::Result<(), ExecutionError>, Vec<Duration>) {
    let time = Arc::new(Mutex::new(Duration::ZERO));
    let mut http = TimedHttp::new(&time, script);
    let mut clock = SharedTime(time);
    let result = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut clock,
            &mut Sink::default(),
            limits,
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .map(|_| ())
        .map_err(|error| error.primary_error().clone());
    (result, http.sent)
}

fn throttled(retry_after: &str) -> HttpResponse {
    HttpResponse {
        status: 429,
        headers: BTreeMap::from([("retry-after".to_owned(), retry_after.to_owned())]),
        body: Vec::new(),
    }
}

#[test]
fn two_connections_in_one_group_never_pass_its_limit_in_a_minute() {
    let groups = Arc::new(BudgetGroups::new());
    let frequent = plan("PT1M", "frequent", Some("example-group"), 3, &groups);
    let mut dimensions = plan("PT1M", "dimensions", Some("example-group"), 3, &groups);
    let metrics = Arc::new(GroupMetrics::default());
    dimensions.set_request_observer(Some(metrics.clone()));
    let limits = Limits::run_default();

    let (first, frequent_sent) = run(&frequent, Vec::new(), &limits);
    let (second, dimensions_sent) = run(&dimensions, Vec::new(), &limits);
    first.unwrap();
    second.unwrap();

    // Three calls a minute for the group: the frequent run took two, so the dimension run sends
    // one at once and waits for the window to free for its second.
    assert_eq!(frequent_sent, [Duration::ZERO, Duration::ZERO]);
    assert_eq!(dimensions_sent, [Duration::ZERO, MINUTE]);
    let all: Vec<_> = frequent_sent.iter().chain(&dimensions_sent).collect();
    for start in &all {
        let in_minute = all
            .iter()
            .filter(|at| ***at >= **start && ***at < **start + MINUTE)
            .count();
        assert!(
            in_minute <= 3,
            "{in_minute} calls in the minute from {start:?}"
        );
    }
    assert_eq!(
        *metrics.requests.lock().unwrap(),
        ["example-group", "example-group"]
    );
    assert_eq!(
        *metrics.waits.lock().unwrap(),
        [("example-group".to_owned(), MINUTE)]
    );
}

#[test]
fn a_429_on_one_connection_pauses_the_other() {
    let groups = Arc::new(BudgetGroups::new());
    let frequent = plan("PT1M", "frequent", Some("example-group"), 100, &groups);
    let dimensions = plan("PT1M", "dimensions", Some("example-group"), 100, &groups);
    let limits = Limits::run_default();

    let (first, frequent_sent) = run(&frequent, vec![throttled("30")], &limits);
    first.unwrap();
    // The throttled run waited its own Retry-After before its retry.
    assert_eq!(
        frequent_sent,
        [
            Duration::ZERO,
            Duration::from_secs(30),
            Duration::from_secs(30)
        ]
    );
    let (second, dimensions_sent) = run(&dimensions, Vec::new(), &limits);
    second.unwrap();
    // The dimension run never saw the 429, yet it starts only when the pause ends.
    assert_eq!(
        dimensions_sent,
        [Duration::from_secs(30), Duration::from_secs(30)]
    );
}

#[test]
fn another_group_and_a_run_without_a_group_are_not_paused() {
    for other in [Some("other-group"), None] {
        let groups = Arc::new(BudgetGroups::new());
        let frequent = plan("PT1M", "frequent", Some("example-group"), 2, &groups);
        let dimensions = plan("PT1M", "dimensions", other, 2, &groups);
        let limits = Limits::run_default();
        run(&frequent, vec![throttled("30")], &limits).0.unwrap();
        let (result, sent) = run(&dimensions, Vec::new(), &limits);
        result.unwrap();
        // Its own window is empty and nothing paused it.
        assert_eq!(sent, [Duration::ZERO, Duration::ZERO], "{other:?}");
    }
}

#[test]
fn runs_without_a_group_keep_windows_of_their_own() {
    let groups = Arc::new(BudgetGroups::new());
    let frequent = plan("PT1M", "frequent", None, 2, &groups);
    let dimensions = plan("PT1M", "dimensions", None, 2, &groups);
    assert_eq!(frequent.budget_group(), None);
    let limits = Limits::run_default();
    let (first, frequent_sent) = run(&frequent, vec![throttled("30")], &limits);
    first.unwrap();
    let (second, dimensions_sent) = run(&dimensions, Vec::new(), &limits);
    second.unwrap();
    // The throttled run's own window counts the 429 and its retry, so its third call waits for
    // the minute, as before; the other run's window and clock are untouched.
    assert_eq!(
        frequent_sent,
        [Duration::ZERO, Duration::from_secs(30), MINUTE]
    );
    assert_eq!(dimensions_sent, [Duration::ZERO, Duration::ZERO]);
}

#[test]
fn a_member_that_declares_another_limit_is_refused_before_any_request() {
    let groups = Arc::new(BudgetGroups::new());
    let frequent = plan("PT1M", "frequent", Some("example-group"), 60, &groups);
    let dimensions = plan("PT1M", "dimensions", Some("example-group"), 30, &groups);
    let limits = Limits::run_default();
    run(&frequent, Vec::new(), &limits).0.unwrap();
    let (result, sent) = run(&dimensions, Vec::new(), &limits);
    assert_eq!(result, Err(ExecutionError::BudgetGroupMismatch));
    assert!(sent.is_empty());
}

#[test]
fn budget_limits_match_tells_members_that_would_be_refused_before_any_run() {
    let groups = Arc::new(BudgetGroups::new());
    let frequent = plan("PT1M", "frequent", Some("example-group"), 60, &groups);
    let same = plan("PT1M", "same", Some("example-group"), 60, &groups);
    let other_limit = plan("PT1M", "other-limit", Some("example-group"), 30, &groups);
    let other_period = plan("PT1H", "other-period", Some("example-group"), 60, &groups);
    assert!(frequent.budget_limits_match(&same));
    assert!(!frequent.budget_limits_match(&other_limit));
    assert!(!frequent.budget_limits_match(&other_period));
    assert!(frequent.budget_limits_match(&frequent));
}

#[test]
fn a_group_wait_past_its_maximum_or_the_deadline_fails_with_its_own_error() {
    let limits = Limits::run_default();
    // One call an hour: the second request would wait an hour, past the five-minute maximum.
    let groups = Arc::new(BudgetGroups::new());
    let hourly = plan("PT1H", "frequent", Some("example-group"), 1, &groups);
    let (result, sent) = run(&hourly, Vec::new(), &limits);
    assert_eq!(result, Err(ExecutionError::BudgetGroupWaitExceeded));
    assert_eq!(sent, [Duration::ZERO]);
    // Four minutes fit the maximum but not a two-minute deadline.
    let short = Limits {
        elapsed: Duration::from_secs(120),
        ..Limits::run_default()
    };
    let groups = Arc::new(BudgetGroups::new());
    let slow = plan("PT4M", "frequent", Some("example-group"), 1, &groups);
    let _ = crate::sources::failure::take_failure();
    assert_eq!(
        run(&slow, Vec::new(), &short).0,
        Err(ExecutionError::BudgetGroupWaitExceeded)
    );
    let noted = crate::sources::failure::take_failure().expect("noted failure");
    assert_eq!(
        (noted.component, noted.step, noted.code.as_str()),
        (
            "api",
            "stream_request",
            "RNL-EXECUTION-BUDGET-GROUP-WAIT-EXCEEDED"
        )
    );
    // Without a group the same wait keeps its old error.
    let alone = plan("PT1H", "frequent", None, 1, &groups);
    assert_eq!(
        run(&alone, Vec::new(), &limits).0,
        Err(ExecutionError::WaitExceedsBudget)
    );
}

#[test]
fn a_budget_group_needs_a_valid_name_and_an_api_budget() {
    let connection = |group: Value| {
        json!({
            "id": "frequent",
            "config": {"requests_per_minute": 1},
            "budget_group": group,
            "streams": [{"name": "items", "sync_mode": "full_refresh"}]
        })
    };
    assert!(matches!(
        compile(&source("PT1M"), &connection(json!("Not Valid"))),
        Err(ExecutionError::Configuration)
    ));
    let (bare, _) = documents();
    assert!(matches!(
        compile(&bare, &connection(json!("example-group"))),
        Err(ExecutionError::Configuration)
    ));
    let plan = compile(&source("PT1M"), &connection(json!("example-group"))).unwrap();
    assert_eq!(plan.budget_group(), Some("example-group"));
}
