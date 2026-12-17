//! OAuth `refresh_token_updater` (AD-7 option a): a rotated refresh token becomes a new Secret
//! Manager version of the secret it came from, and nowhere else.
use super::*;
use crate::execution::{
    LeaseSupervisor, RequestObserver, RetryAttempt, RetryReason, RotationStage, SecretClass,
    SecretWritePort, StatusClass,
};

const ROTATED: &str = "ROTATED-CANARY-TOKEN";
const REFRESH_SECRET: &str = "projects/test/secrets/refresh_token";

fn rotating() -> Value {
    let mut auth = refresh_grant();
    auth["refresh_token_updater"] = json!({
        "refresh_token_name":"refresh_token",
        "refresh_token_config_path":["refresh_token"]
    });
    auth
}

/// Secrets that read back what was written to them, with a write side that can be absent or fail.
#[derive(Default)]
struct Vault {
    reads: Vec<String>,
    writes: Vec<(String, String)>,
    timeouts: Vec<Duration>,
    stored: BTreeMap<String, String>,
    unwritable: bool,
    failing: bool,
    denied: bool,
    claimed: bool,
    releases: usize,
    latest: Option<SecretValue>,
    begin_clock: Option<TestClock>,
}
impl SecretPort for Vault {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue> {
        self.reads.push(resource.into());
        let name = resource.split('/').nth(3).unwrap();
        Ok(SecretValue {
            version: resource.replace("/versions/latest", "/versions/1"),
            value: self
                .stored
                .get(resource)
                .cloned()
                .unwrap_or_else(|| format!("CANARY-{name}")),
        })
    }
    fn writer(&mut self) -> Option<&mut dyn SecretWritePort> {
        (!self.unwritable).then_some(self as &mut dyn SecretWritePort)
    }
    fn failure_class(&self, _: &ExecutionError) -> SecretClass {
        if self.denied {
            SecretClass::Denied
        } else {
            SecretClass::Unavailable
        }
    }
}
impl SecretWritePort for Vault {
    fn begin_rotation(&mut self, secret: &str, _: Duration) -> Result<SecretValue> {
        if self.denied || self.claimed {
            return Err(ExecutionError::Secret);
        }
        self.claimed = true;
        if let Some(clock) = &self.begin_clock {
            clock.elapsed.set(Limits::default().elapsed.as_secs());
        }
        if let Some(value) = &self.latest {
            return Ok(value.clone());
        }
        if let Some((version, value)) = self.stored.last_key_value() {
            return Ok(SecretValue {
                version: version.clone(),
                value: value.clone(),
            });
        }
        self.access(&format!("{secret}/versions/latest"), Duration::from_secs(1))
    }
    fn finish_rotation(&mut self, _: &str, _: &str, _: Duration) -> Result<()> {
        assert!(self.claimed);
        self.claimed = false;
        self.releases += 1;
        Ok(())
    }
    fn add_version(&mut self, secret: &str, value: &str, timeout: Duration) -> Result<String> {
        self.timeouts.push(timeout);
        if self.failing {
            return Err(ExecutionError::Secret);
        }
        self.writes.push((secret.into(), value.into()));
        let version = format!("{secret}/versions/{}", self.writes.len() + 1);
        self.stored.insert(version.clone(), value.into());
        Ok(version)
    }
}

#[derive(Default)]
struct Lease {
    recorded: Vec<BTreeMap<String, String>>,
    failing: bool,
}
impl LeaseSupervisor for Lease {
    fn before_effect(&mut self, _: DateTime<Utc>) -> Result<()> {
        Ok(())
    }
    fn bound_timeout(&self, _: DateTime<Utc>, timeout: Duration) -> Result<Duration> {
        Ok(timeout)
    }
    fn record_secret_versions(
        &mut self,
        pins: &BTreeMap<String, String>,
        _: DateTime<Utc>,
    ) -> Result<()> {
        if self.failing {
            return Err(ExecutionError::Lease);
        }
        self.recorded.push(pins.clone());
        Ok(())
    }
}

fn execute(
    plan: &ExecutionPlan,
    http: &mut Http,
    vault: &mut Vault,
    lease: &mut Lease,
    pins: &BTreeMap<String, String>,
    clock: &TestClock,
) -> (Result<ExecutionOutcome>, Sink) {
    let mut sink = Sink::default();
    let outcome = plan.execute_with_cursor_state(
        http,
        vault,
        &mut clock.clone(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        pins,
        BTreeMap::new(),
        false,
        Some(lease),
        None,
    );
    (outcome, sink)
}

fn rotated_response(access: &str, expires_in: Value) -> (u16, Value) {
    (
        200,
        json!({"access_token":access,"expires_in":expires_in,"refresh_token":ROTATED}),
    )
}

#[test]
fn a_rotated_refresh_token_is_written_pinned_and_never_leaked() {
    let plan = plan(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![rotated_response("CANARY-ACCESS-1", json!(3600)), page(1)],
    );
    let (mut vault, mut lease) = (Vault::default(), Lease::default());
    let (outcome, sink) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    );
    let outcome = outcome.unwrap();
    assert_eq!(sink.0, vec![vec![json!({"id":1})]]);
    // The new version belongs to the referenced secret, not a version of it.
    assert_eq!(
        vault.writes,
        [(REFRESH_SECRET.to_owned(), ROTATED.to_owned())]
    );
    let rotated = format!("{REFRESH_SECRET}/versions/2");
    assert_eq!(outcome.secret_pins["refresh_token"], rotated);
    assert_eq!(
        outcome.secret_pins["client_id"],
        "projects/test/secrets/client_id/versions/1"
    );
    // The supervisor saw the original pins first and then the rotated one, id only.
    assert_eq!(lease.recorded.len(), 2);
    assert_eq!(lease.recorded[1], outcome.secret_pins);
    // The value reaches no channel but the secret write.
    let channels = [
        serde_json::to_string(&outcome.report).unwrap(),
        format!("{:?}", outcome.secret_pins),
        format!("{:?}", outcome.next_cursor_states),
        format!("{:?}", lease.recorded),
        format!("{:?}", outcome.resolved_partition_keys),
    ];
    for channel in channels {
        assert!(!channel.contains(ROTATED), "{channel}");
    }
}

#[test]
fn a_rotated_token_is_written_even_when_the_run_deadline_ran_out_on_the_token_request() {
    // The token endpoint answered as the deadline ran out: the old refresh token is spent, so
    // the new one is still written, and only then does the run stop.
    let plan = plan(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![rotated_response("CANARY-ACCESS-1", json!(3600)), page(1)],
    );
    http.elapsed_step = Limits::default().elapsed.as_secs();
    let (mut vault, mut lease) = (Vault::default(), Lease::default());
    let (outcome, sink) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    );
    let error = outcome.err().unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::Deadline);
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!((diagnostic.status, diagnostic.attempts), (Some(200), 1));
    assert_eq!(
        diagnostic.action,
        crate::execution::SourceHttpAction::Success
    );
    assert!(!diagnostic.retry_exhausted);
    assert!(diagnostic.is_valid());
    assert_clean(&format!(
        "{error} {error:?} {}",
        serde_json::to_string(&error).unwrap()
    ));
    assert_eq!(
        vault.writes,
        [(REFRESH_SECRET.to_owned(), ROTATED.to_owned())]
    );
    // The write had time of its own though the run had none left, and the lease learned the
    // new version before the run stopped.
    assert!(vault.timeouts[0] >= Duration::from_secs(5));
    assert_eq!(
        lease.recorded.last().unwrap()["refresh_token"],
        format!("{REFRESH_SECRET}/versions/2")
    );
    assert!(sink.0.is_empty());
}

#[test]
fn a_retryable_token_answer_after_the_deadline_stops_without_a_retry() {
    let plan = plan(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            (503, json!({"error":"busy"})),
            rotated_response("CANARY-ACCESS-1", json!(3600)),
        ],
    );
    http.elapsed_step = Limits::default().elapsed.as_secs();
    let (mut vault, mut lease) = (Vault::default(), Lease::default());
    let (outcome, _) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    );
    assert_eq!(
        outcome.err().map(|error| error.primary_error().clone()),
        Some(ExecutionError::Deadline)
    );
    assert_eq!(http.sent.len(), 1);
    assert!(vault.writes.is_empty());
}

#[test]
fn a_failing_write_fails_the_run_and_commits_nothing() {
    let plan = plan(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![rotated_response("CANARY-ACCESS-1", json!(3600)), page(1)],
    );
    let mut vault = Vault {
        failing: true,
        ..Vault::default()
    };
    let mut lease = Lease::default();
    let (outcome, sink) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    );
    let error = outcome.err().unwrap();
    assert_eq!(error, ExecutionError::Secret);
    let text = format!("{error} {error:?}");
    assert!(
        !text.contains(ROTATED) && !text.contains("CANARY"),
        "{text}"
    );
    assert!(sink.0.is_empty());
    assert_eq!(
        http.sent.len(),
        1,
        "no data request with a token whose rotation was lost"
    );
    assert_eq!(lease.recorded.len(), 1, "only the original pins");
}

#[test]
fn a_failing_pin_record_fails_the_run_after_the_write() {
    let plan = plan(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![rotated_response("CANARY-ACCESS-1", json!(3600)), page(1)],
    );
    let (mut vault, mut lease) = (Vault::default(), Lease::default());
    // The first record (the original pins) succeeds; the rotated one fails.
    struct FailSecond(Lease);
    impl LeaseSupervisor for FailSecond {
        fn before_effect(&mut self, now: DateTime<Utc>) -> Result<()> {
            self.0.before_effect(now)
        }
        fn bound_timeout(&self, now: DateTime<Utc>, timeout: Duration) -> Result<Duration> {
            self.0.bound_timeout(now, timeout)
        }
        fn record_secret_versions(
            &mut self,
            pins: &BTreeMap<String, String>,
            now: DateTime<Utc>,
        ) -> Result<()> {
            if !self.0.recorded.is_empty() {
                return Err(ExecutionError::Lease);
            }
            self.0.record_secret_versions(pins, now)
        }
    }
    let mut supervisor = FailSecond(std::mem::take(&mut lease));
    let mut sink = Sink::default();
    let outcome = plan.execute_with_cursor_state(
        &mut http,
        &mut vault,
        &mut clock.clone(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        false,
        Some(&mut supervisor),
        None,
    );
    let error = outcome.err().unwrap();
    assert_eq!(error, ExecutionError::Secret);
    assert!(sink.0.is_empty());
    assert_eq!(http.sent.len(), 1);
}

#[test]
fn a_response_without_a_refresh_token_writes_nothing() {
    let plan = plan(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(3600)), page(1)]);
    let (mut vault, mut lease) = (Vault::default(), Lease::default());
    let (outcome, _) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    );
    let outcome = outcome.unwrap();
    assert!(vault.writes.is_empty());
    assert_eq!(
        outcome.secret_pins["refresh_token"],
        format!("{REFRESH_SECRET}/versions/1")
    );
    assert_eq!(lease.recorded.len(), 1);
    // The same value as the one sent is no rotation either.
    let clock = TestClock::default();
    let same = (
        200,
        json!({"access_token":"CANARY-ACCESS-1","expires_in":3600,"refresh_token":"CANARY-refresh_token"}),
    );
    let mut http = Http::new(&clock, vec![same, page(1)]);
    let (mut vault, mut lease) = (Vault::default(), Lease::default());
    execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    )
    .0
    .unwrap();
    assert!(vault.writes.is_empty());
}

#[test]
fn a_second_refresh_in_the_same_run_sends_the_rotated_token() {
    let plan = paged(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            rotated_response("CANARY-ACCESS-1", json!(120)),
            page(1),
            page(2),
            (
                200,
                json!({"access_token":"CANARY-ACCESS-2","expires_in":120,"refresh_token":"ROTATED-TWO"}),
            ),
            page(3),
            (200, json!({"items":[]})),
        ],
    );
    http.step = 40;
    let (mut vault, mut lease) = (Vault::default(), Lease::default());
    let (outcome, _) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    );
    let outcome = outcome.unwrap();
    let sent = |index: usize| {
        http.form(index)
            .into_iter()
            .find(|(name, _)| name == "refresh_token")
            .unwrap()
            .1
    };
    assert_eq!(sent(0), "CANARY-refresh_token");
    assert_eq!(sent(3), ROTATED);
    // Two writes, two versions; the run ends pinned to the last.
    assert_eq!(vault.writes.len(), 2);
    assert_eq!(vault.writes[1].1, "ROTATED-TWO");
    assert_eq!(
        outcome.secret_pins["refresh_token"],
        format!("{REFRESH_SECRET}/versions/3")
    );
}

#[test]
fn a_retry_reads_the_rotated_version_from_the_recorded_pins() {
    let plan = plan(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![rotated_response("CANARY-ACCESS-1", json!(3600)), page(1)],
    );
    let (mut vault, mut lease) = (Vault::default(), Lease::default());
    let first = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    )
    .0
    .unwrap();
    // A retry of the same run is handed the pins the first attempt recorded.
    let pins = lease.recorded.last().unwrap().clone();
    assert_eq!(pins, first.secret_pins);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-9", json!(3600)), page(1)]);
    vault.reads.clear();
    let mut lease = Lease::default();
    execute(&plan, &mut http, &mut vault, &mut lease, &pins, &clock)
        .0
        .unwrap();
    assert!(
        vault
            .reads
            .contains(&format!("{REFRESH_SECRET}/versions/2"))
    );
    assert!(
        !vault
            .reads
            .contains(&format!("{REFRESH_SECRET}/versions/1"))
    );
    assert_eq!(http.form(0)[1], ("refresh_token".into(), ROTATED.into()));
    assert_eq!(vault.writes.len(), 1, "the retry rotated nothing");
}

#[test]
fn a_runtime_without_a_write_port_rejects_the_manifest_before_any_effect() {
    let plan = plan(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![rotated_response("CANARY-ACCESS-1", json!(3600)), page(1)],
    );
    let mut vault = Vault {
        unwritable: true,
        ..Vault::default()
    };
    let mut lease = Lease::default();
    let (outcome, _) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    );
    let error = outcome.err().unwrap();
    assert_eq!(error, ExecutionError::RefreshTokenUpdater);
    assert_eq!(error.to_string(), "RNL-AUTH-OAUTH-REFRESH-TOKEN-UPDATER");
    assert!(
        vault.reads.is_empty(),
        "rejected before the first secret read"
    );
    assert!(
        http.sent.is_empty(),
        "rejected before the first request, not at the first refresh"
    );
    // A manifest without an updater runs on the same read-only runtime.
    let plan = super::plan(refresh_grant(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(3600)), page(1)]);
    let mut vault = Vault {
        unwritable: true,
        ..Vault::default()
    };
    execute(
        &plan,
        &mut http,
        &mut vault,
        &mut Lease::default(),
        &BTreeMap::new(),
        &clock,
    )
    .0
    .unwrap();
}

#[test]
fn an_updater_must_name_a_secret_reference_the_grant_reads() {
    let with = |updater: Value| {
        let mut auth = refresh_grant();
        auth["refresh_token_updater"] = updater;
        let (source, pipeline) = documents(auth, GRANT_SECRETS);
        compile(&source, &pipeline).err()
    };
    assert_eq!(
        with(json!({"refresh_token_config_path":["refresh_token"]})),
        None
    );
    assert_eq!(
        with(json!({"refresh_token_config_path":["refresh_token"],
            "refresh_token_error_status_codes":[400,401],"refresh_token_error_key":"error",
            "refresh_token_error_values":["invalid_grant"]})),
        None
    );
    let wrong = Some(ExecutionError::RefreshTokenUpdater);
    for updater in [
        // A key no secret reference backs (a literal config value, or nothing at all).
        json!({"refresh_token_config_path":["tenant"]}),
        json!({"refresh_token_config_path":["missing"]}),
        // The default path (`credentials.refresh_token`) is no reference of this pipeline.
        json!({}),
        // A secret the grant does not read.
        json!({"refresh_token_config_path":["client_secret"]}),
        // Shapes and fields Runnel does not run.
        json!({"refresh_token_config_path":[]}),
        json!({"refresh_token_config_path":"refresh_token"}),
        json!({"refresh_token_config_path":["refresh_token"],"client_secret":"x"}),
        json!({"refresh_token_config_path":["refresh_token"],"refresh_token_name":""}),
        json!({"refresh_token_config_path":["refresh_token"],"refresh_token_name":"{{ config['tenant'] }}"}),
        json!({"refresh_token_config_path":["refresh_token"],"access_token_config_path":[1]}),
        json!({"refresh_token_config_path":["refresh_token"],"refresh_token_error_status_codes":["400"]}),
        json!({"refresh_token_config_path":["refresh_token"],"refresh_token_error_key":1}),
        json!("refresh_token"),
    ] {
        assert_eq!(with(updater.clone()), wrong, "{updater}");
    }
    // Only the refresh-token grant rotates.
    let mut credentials = refresh_grant();
    credentials["grant_type"] = json!("client_credentials");
    credentials["refresh_token_updater"] = json!({"refresh_token_config_path":["refresh_token"]});
    let (source, pipeline) = documents(credentials, GRANT_SECRETS);
    assert_eq!(compile(&source, &pipeline).err(), wrong);
}

#[test]
fn the_write_names_only_the_secret_the_pipeline_references() {
    // A pinned reference names its secret without the version; so does a `latest` one.
    for reference in [
        "projects/test/secrets/rt/versions/latest",
        "projects/test/secrets/rt/versions/4",
    ] {
        let (source, mut pipeline) = documents(rotating(), GRANT_SECRETS);
        pipeline["secrets"]["refresh_token"] = json!(reference);
        let plan = compile(&source, &pipeline).unwrap();
        let clock = TestClock::default();
        let mut http = Http::new(
            &clock,
            vec![rotated_response("CANARY-ACCESS-1", json!(3600)), page(1)],
        );
        let (mut vault, mut lease) = (Vault::default(), Lease::default());
        let (outcome, _) = execute(
            &plan,
            &mut http,
            &mut vault,
            &mut lease,
            &BTreeMap::new(),
            &clock,
        );
        outcome.unwrap();
        assert_eq!(vault.writes[0].0, "projects/test/secrets/rt", "{reference}");
    }
}

#[test]
fn a_port_that_answers_with_another_secrets_version_is_refused() {
    struct Misdirected(Vault);
    impl SecretPort for Misdirected {
        fn access(&mut self, resource: &str, timeout: Duration) -> Result<SecretValue> {
            self.0.access(resource, timeout)
        }
        fn writer(&mut self) -> Option<&mut dyn SecretWritePort> {
            Some(self)
        }
    }
    impl SecretWritePort for Misdirected {
        fn begin_rotation(&mut self, secret: &str, timeout: Duration) -> Result<SecretValue> {
            self.0.begin_rotation(secret, timeout)
        }
        fn finish_rotation(
            &mut self,
            secret: &str,
            version: &str,
            timeout: Duration,
        ) -> Result<()> {
            self.0.finish_rotation(secret, version, timeout)
        }
        fn add_version(&mut self, _: &str, _: &str, _: Duration) -> Result<String> {
            Ok("projects/test/secrets/client_secret/versions/9".into())
        }
    }
    let plan = plan(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![rotated_response("CANARY-ACCESS-1", json!(3600)), page(1)],
    );
    let mut sink = Sink::default();
    let outcome = plan.execute(
        &mut http,
        &mut Misdirected(Vault::default()),
        &mut clock.clone(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    );
    assert_eq!(outcome.err().unwrap(), ExecutionError::Secret);
}

#[test]
fn a_rotating_plan_reads_its_streams_one_at_a_time() {
    // Two streams under a concurrency level of four would each refresh and rotate on their own
    // workers; the run stays sequential so one token chain writes one version history.
    let (mut source, pipeline) = documents(rotating(), GRANT_SECRETS);
    let mut second = stream("items", &rotating());
    second["name"] = json!("other");
    let first = source["streams"][0].clone();
    source["streams"] = json!([first, second]);
    source["concurrency_level"] =
        json!({"type":"ConcurrencyLevel","default_concurrency":4,"max_concurrency":4});
    let mut pipeline = pipeline;
    pipeline["streams"] = json!([
        {"name":"items","sync_mode":"full_refresh"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);
    let plan = compile(&source, &pipeline).unwrap();
    assert_eq!(plan.concurrency_level, 4);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            rotated_response("CANARY-ACCESS-1", json!(3600)),
            page(1),
            page(2),
        ],
    );
    let (mut vault, mut lease) = (Vault::default(), Lease::default());
    let result = plan.execute_with_cursor_state(
        &mut http,
        &mut vault,
        &mut clock.clone(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Read,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        Some(&mut lease),
        None,
    );
    // Whatever the other constraints say about this fixture, no worker pool may run a rotation.
    {
        let outcome = result.unwrap();
        assert_eq!(vault.writes.len(), 1);
        assert_eq!(
            outcome.secret_pins["refresh_token"],
            format!("{REFRESH_SECRET}/versions/2")
        );
    }
}

#[test]
fn rotation_runs_before_the_access_token_is_checked() {
    let plan = plan(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![(200, json!({"refresh_token": ROTATED}))]);
    let (mut vault, mut lease) = (Vault::default(), Lease::default());
    let (outcome, _) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    );
    assert_eq!(
        outcome.err().unwrap().primary_error(),
        &ExecutionError::OAuthTokenMissing
    );
    assert_eq!(
        vault.writes,
        [(REFRESH_SECRET.to_owned(), ROTATED.to_owned())]
    );
}

#[test]
fn a_non_string_refresh_token_in_the_response_is_malformed_and_writes_nothing() {
    let plan = plan(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![(
            200,
            json!({"access_token":"CANARY-ACCESS-1","expires_in":3600,"refresh_token":12345}),
        )],
    );
    let (mut vault, mut lease) = (Vault::default(), Lease::default());
    let (outcome, _) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    );
    assert_eq!(
        outcome.err().unwrap().primary_error(),
        &ExecutionError::OAuthTokenMalformed
    );
    assert!(vault.writes.is_empty());
}

#[test]
fn an_updater_path_naming_a_parent_of_a_reference_fails_compilation_too() {
    // `credentials` and `credentials.refresh_token` together are a prefix conflict: the
    // pipeline is refused before the leaf rule is asked, so compile agrees with validation.
    let mut auth = refresh_grant();
    auth["refresh_token"] = json!("{{ config['credentials'] }}");
    auth["refresh_token_updater"] = json!({"refresh_token_config_path":["credentials"]});
    let (source, pipeline) = documents(
        auth,
        &[
            "client_id",
            "client_secret",
            "credentials",
            "credentials.refresh_token",
        ],
    );
    assert!(compile(&source, &pipeline).is_err());
}

#[test]
fn a_denied_rotation_preflight_never_spends_the_provider_token() {
    let plan = plan(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![]);
    let mut vault = Vault {
        denied: true,
        ..Vault::default()
    };
    let (result, sink) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut Lease::default(),
        &BTreeMap::new(),
        &clock,
    );
    assert_eq!(result.err().unwrap(), ExecutionError::Secret);
    assert!(http.sent.is_empty());
    assert!(vault.writes.is_empty());
    assert!(sink.0.is_empty());
}

#[test]
fn the_claimed_latest_credential_replaces_a_stale_run_pin_before_exchange() {
    let plan = plan(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS", json!(3600)), page(1)]);
    let mut vault = Vault {
        latest: Some(SecretValue {
            version: format!("{REFRESH_SECRET}/versions/8"),
            value: "NEWEST-CREDENTIAL".into(),
        }),
        ..Vault::default()
    };
    let pins = BTreeMap::from([(
        "refresh_token".into(),
        format!("{REFRESH_SECRET}/versions/1"),
    )]);
    let mut lease = Lease::default();
    let (result, _) = execute(&plan, &mut http, &mut vault, &mut lease, &pins, &clock);
    assert_eq!(
        result.unwrap().secret_pins["refresh_token"],
        format!("{REFRESH_SECRET}/versions/8")
    );
    assert!(
        http.form(0)
            .contains(&("refresh_token".into(), "NEWEST-CREDENTIAL".into()))
    );
    assert_eq!(
        lease.recorded.last().unwrap()["refresh_token"],
        format!("{REFRESH_SECRET}/versions/8")
    );
    assert_eq!(vault.releases, 1);
    assert!(!vault.claimed);
}

#[test]
fn a_rotating_exchange_is_never_retried_and_an_ambiguous_claim_blocks_the_next_run() {
    for responses in [vec![], vec![(503, json!({"error":"busy"}))]] {
        let plan = plan(rotating(), GRANT_SECRETS);
        let clock = TestClock::default();
        let mut http = Http::new(&clock, responses);
        let mut vault = Vault::default();
        let (result, _) = execute(
            &plan,
            &mut http,
            &mut vault,
            &mut Lease::default(),
            &BTreeMap::new(),
            &clock,
        );
        let error = result.err().unwrap();
        assert_eq!(error.primary_error(), &ExecutionError::OAuthTokenEndpoint);
        assert_eq!(error.source_http_diagnostic().unwrap().attempts, 1);
        assert_eq!(http.sent.len(), 1);
        assert_eq!(vault.releases, 0);
        assert!(vault.claimed);
        let (result, _) = execute(
            &plan,
            &mut http,
            &mut vault,
            &mut Lease::default(),
            &BTreeMap::new(),
            &clock,
        );
        assert_eq!(result.err().unwrap(), ExecutionError::Secret);
        assert_eq!(http.sent.len(), 1);
    }
}

#[test]
fn failed_rotation_persistence_retains_the_claim_but_a_handled_bad_access_token_releases_it() {
    for fail_write in [true, false] {
        let plan = plan(rotating(), GRANT_SECRETS);
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![(200, json!({"refresh_token": ROTATED}))]);
        let mut vault = Vault {
            failing: fail_write,
            ..Vault::default()
        };
        let (result, _) = execute(
            &plan,
            &mut http,
            &mut vault,
            &mut Lease::default(),
            &BTreeMap::new(),
            &clock,
        );
        let error = result.err().unwrap();
        assert_eq!(
            error.primary_error(),
            if fail_write {
                &ExecutionError::Secret
            } else {
                &ExecutionError::OAuthTokenMissing
            }
        );
        assert_eq!(vault.claimed, fail_write);
        assert_eq!(vault.releases, usize::from(!fail_write));
    }
}

#[test]
fn a_deadline_before_the_provider_attempt_releases_the_unspent_claim() {
    let plan = plan(rotating(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![]);
    let mut vault = Vault {
        begin_clock: Some(clock.clone()),
        ..Vault::default()
    };
    let (result, _) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut Lease::default(),
        &BTreeMap::new(),
        &clock,
    );
    assert_eq!(result.err().unwrap(), ExecutionError::Deadline);
    assert!(http.sent.is_empty());
    assert!(!vault.claimed);
    assert_eq!(vault.releases, 1);
}

#[test]
fn source_only_modes_coordinate_rotation_without_a_destination_or_run_lease() {
    let plan = plan(rotating(), GRANT_SECRETS);
    for mode in [Mode::Check, Mode::Discover, Mode::Read] {
        let clock = TestClock::default();
        let mut http = Http::new(
            &clock,
            vec![rotated_response("CANARY-ACCESS", json!(3600)), page(1)],
        );
        let mut vault = Vault::default();
        let mut sink = Sink::default();
        let result = plan.execute(
            &mut http,
            &mut vault,
            &mut clock.clone(),
            &mut sink,
            &Limits::default(),
            mode,
            &BTreeMap::new(),
        );
        result.unwrap();
        let exchanges = usize::from(!matches!(mode, Mode::Discover));
        // An inline-schema discovery makes no source request and needs no credential claim.
        assert_eq!(vault.writes.len(), exchanges);
        assert_eq!(vault.releases, exchanges);
        assert!(!vault.claimed);
    }
}

#[test]
fn rotating_aliases_advance_together_while_an_ordinary_numbered_alias_stays_pinned() {
    let (mut source, mut pipeline) = documents(rotating(), GRANT_SECRETS);
    let mut other_auth = rotating();
    other_auth["refresh_token"] = json!("{{ config['refresh_alias'] }}");
    other_auth["refresh_token_updater"]["refresh_token_config_path"] = json!(["refresh_alias"]);
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("other", &other_auth));
    pipeline["streams"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"other","sync_mode":"full_refresh"}));
    pipeline["secrets"]["refresh_alias"] = json!(format!("{REFRESH_SECRET}/versions/1"));
    pipeline["secrets"]["ordinary_alias"] = json!(format!("{REFRESH_SECRET}/versions/1"));
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            rotated_response("ACCESS-FIRST", json!(3600)),
            page(1),
            token("ACCESS-SECOND", json!(3600)),
            page(2),
        ],
    );
    let mut vault = Vault::default();
    let mut lease = Lease::default();
    let first = plan
        .execute_with_cursor_state(
            &mut http,
            &mut vault,
            &mut clock.clone(),
            &mut Sink::default(),
            &Limits::default(),
            Mode::Read,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            Some(&mut lease),
            None,
        )
        .unwrap();
    assert_eq!(
        first.secret_pins["refresh_token"],
        format!("{REFRESH_SECRET}/versions/2")
    );
    assert_eq!(
        first.secret_pins["refresh_alias"],
        first.secret_pins["refresh_token"]
    );
    assert_eq!(
        first.secret_pins["ordinary_alias"],
        format!("{REFRESH_SECRET}/versions/1")
    );
    assert_eq!(http.form(2)[1], ("refresh_token".into(), ROTATED.into()));
    assert_eq!(
        lease.recorded[1]["refresh_alias"],
        first.secret_pins["refresh_alias"]
    );
    assert_eq!(
        lease.recorded[1]["ordinary_alias"],
        format!("{REFRESH_SECRET}/versions/1")
    );
    let mut retry = Http::new(
        &clock,
        vec![
            token("ACCESS-THIRD", json!(3600)),
            page(1),
            token("ACCESS-FOURTH", json!(3600)),
            page(2),
        ],
    );
    plan.execute_with_cursor_state(
        &mut retry,
        &mut vault,
        &mut clock.clone(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Read,
        &first.secret_pins,
        BTreeMap::new(),
        true,
        Some(&mut Lease::default()),
        None,
    )
    .unwrap();
    assert_eq!(vault.writes.len(), 1);
}

#[test]
fn a_fresh_rotation_read_does_not_repin_an_ordinary_numbered_alias() {
    let (source, mut pipeline) = documents(rotating(), GRANT_SECRETS);
    pipeline["secrets"]["ordinary_alias"] = json!(format!("{REFRESH_SECRET}/versions/1"));
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut vault = Vault {
        latest: Some(SecretValue {
            version: format!("{REFRESH_SECRET}/versions/8"),
            value: "FRESH-EIGHT".into(),
        }),
        ..Vault::default()
    };
    let mut http = Http::new(&clock, vec![token("ACCESS", json!(3600)), page(1)]);
    let mut lease = Lease::default();
    let first = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    )
    .0
    .unwrap();
    assert_eq!(
        first.secret_pins["ordinary_alias"],
        format!("{REFRESH_SECRET}/versions/1")
    );
    assert_eq!(
        first.secret_pins["refresh_token"],
        format!("{REFRESH_SECRET}/versions/8")
    );
    let mut retry = Http::new(&clock, vec![token("ACCESS", json!(3600)), page(1)]);
    execute(
        &plan,
        &mut retry,
        &mut vault,
        &mut Lease::default(),
        &first.secret_pins,
        &clock,
    )
    .0
    .unwrap();
}

#[test]
fn auxiliary_and_delegated_updaters_retain_outer_rotation_preflight_metadata() {
    let (mut source, pipeline) = documents(rotating(), GRANT_SECRETS);
    let requester =
        |url: &str, auth: Value| json!({"type":"HttpRequester","url":url,"authenticator":auth});
    source["streams"][0]["retriever"] = json!({
        "type":"AsyncRetriever",
        "creation_requester":requester("https://api.example.invalid/create", rotating()),
        "polling_requester":requester("https://api.example.invalid/{{ creation_response.id }}", json!({"type":"NoAuth"})),
        "download_requester":requester("https://example.invalid/", json!({"type":"NoAuth"})),
        "status_mapping":{"type":"AsyncJobStatusMap","running":["RUNNING"],"completed":["DONE"],"failed":["FAILED"],"timeout":[]},
        "status_extractor":{"type":"DpathExtractor","field_path":["status"]},
        "download_target_extractor":{"type":"DpathExtractor","field_path":["url"]},
        "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}
    });
    let async_plan = compile(&source, &pipeline).unwrap();
    assert!(async_plan.rotating_keys.contains("refresh_token"));
    let (mut source, mut pipeline) = documents(json!({"type":"NoAuth"}), GRANT_SECRETS);
    let mut full = source["streams"][0].clone();
    full["incremental_sync"] = json!({"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2026-09-01"});
    let mut incremental = full.clone();
    incremental["retriever"]["requester"]["authenticator"] = rotating();
    source["streams"][0] = json!({"type":"StateDelegatingStream","name":"items","full_refresh_stream":full,"incremental_stream":incremental});
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let delegate_plan = compile(&source, &pipeline).unwrap();
    assert!(delegate_plan.rotating_keys.contains("refresh_token"));
    for plan in [async_plan, delegate_plan] {
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![]);
        let mut vault = Vault {
            unwritable: true,
            ..Vault::default()
        };
        let error = plan
            .execute(
                &mut http,
                &mut vault,
                &mut clock.clone(),
                &mut Sink::default(),
                &Limits::default(),
                Mode::Check,
                &BTreeMap::new(),
            )
            .err()
            .unwrap();
        assert_eq!(error, ExecutionError::RefreshTokenUpdater);
        assert!(vault.reads.is_empty());
        assert!(http.sent.is_empty());
    }
}

#[path = "rotation/classification.rs"]
mod classification;

/// Records the closed signals of a failed rotation and nothing else.
#[derive(Default)]
struct RotationObserver(std::sync::Mutex<Vec<(RotationStage, SecretClass)>>);
impl RequestObserver for RotationObserver {
    fn attempt_finished(&self, _: &str, _: StatusClass, _: Duration) {}
    fn retry_scheduled(&self, _: &str, _: RetryReason, _: RetryAttempt) {}
    fn backoff_waited(&self, _: &str, _: Duration) {}
    fn secret_rotation_failed(&self, stage: RotationStage, class: SecretClass) {
        self.0.lock().unwrap().push((stage, class));
    }
}

/// What the rotation said while a run went through `vault`, and how the run ended.
fn rotation_said(
    vault: &mut Vault,
) -> (Vec<(RotationStage, SecretClass)>, Result<ExecutionOutcome>) {
    let mut plan = plan(rotating(), GRANT_SECRETS);
    let observer = std::sync::Arc::new(RotationObserver::default());
    plan.set_request_observer(Some(observer.clone()));
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![rotated_response("CANARY-ACCESS-1", json!(3600)), page(1)],
    );
    let (outcome, _) = execute(
        &plan,
        &mut http,
        vault,
        &mut Lease::default(),
        &BTreeMap::new(),
        &clock,
    );
    let said = observer.0.lock().unwrap().clone();
    (said, outcome)
}

fn rotation_failures(vault: &mut Vault) -> (Vec<(RotationStage, SecretClass)>, ExecutionError) {
    let (said, outcome) = rotation_said(vault);
    (said, outcome.err().unwrap())
}

#[test]
fn a_refused_claim_is_said_with_its_step_and_class_and_nothing_else() {
    let mut vault = Vault {
        denied: true,
        ..Vault::default()
    };
    let (said, error) = rotation_failures(&mut vault);
    assert_eq!(said, vec![(RotationStage::Claim, SecretClass::Denied)]);
    // The run still fails with the value-free error it always had.
    assert_eq!(error, ExecutionError::Secret);
}

#[test]
fn a_lost_write_is_said_as_a_persist_failure_after_the_provider_spent_the_token() {
    let mut vault = Vault {
        failing: true,
        ..Vault::default()
    };
    let (said, error) = rotation_failures(&mut vault);
    assert_eq!(
        said,
        vec![(RotationStage::Persist, SecretClass::Unavailable)]
    );
    assert_eq!(error, ExecutionError::Secret);
    let text = format!("{said:?} {error:?}");
    assert!(
        !text.contains(ROTATED) && !text.contains("CANARY"),
        "{text}"
    );
}

#[test]
fn a_rotation_that_works_says_nothing() {
    let mut vault = Vault::default();
    let (said, _) = rotation_said(&mut vault);
    // The run may still fail later; the rotation itself did not.
    assert!(said.is_empty(), "{said:?}");
}
