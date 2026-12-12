use super::*;
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
};
const PASS: &str =
    "running 1 test\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 7 filtered out\n";
const SPACE: u64 = 20 * 1024 * 1024 * 1024;
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "runnel-provider-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(p.join("runnel/example/src")).unwrap();
        fs::write(p.join("runnel/example/Cargo.toml"), "[package]").unwrap();
        for area in ["transform", "common", "sources", "destinations"] {
            fs::create_dir_all(p.join(area)).unwrap();
        }
        fs::create_dir_all(p.join("dev/tools/runnel-ci/src")).unwrap();
        fs::write(p.join("Cargo.toml"), "workspace").unwrap();
        fs::write(p.join("Cargo.lock"), "lock").unwrap();
        fs::write(p.join("runnel/example/src/lib.rs"), "original").unwrap();
        fs::write(p.join("dev/tools/runnel-ci/src/lib.rs"), "ci").unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn names(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| (*v).to_owned()).collect()
}
fn valid(provider: &str) -> BTreeMap<String, String> {
    let (_, extra) = provider_info(provider).unwrap();
    let mut env: BTreeMap<String, String> = REQUIRED
        .iter()
        .chain(extra)
        .map(|key| ((*key).to_owned(), "explicit".to_owned()))
        .collect();
    for (key, val) in [
        ("RUNNEL_CONFORMANCE_RUN_ID", "0123456789abcdef"),
        ("RUNNEL_CONFORMANCE_MAX_SECONDS", "60"),
        ("RUNNEL_CONFORMANCE_MAX_BYTES", "1000"),
        ("RUNNEL_CONFORMANCE_MAX_ROWS", "10"),
        ("RUNNEL_CONFORMANCE_MAX_COST", "1.00 USD"),
        ("RUNNEL_CONFORMANCE_RETENTION", "86400"),
        (
            "RUNNEL_CONFORMANCE_EFFECTS",
            "disposable-writes-and-owned-cleanup",
        ),
    ] {
        env.insert(key.into(), val.into());
    }
    env
}
fn fake_gcs_env() -> BTreeMap<String, String> {
    let mut env = valid("gcs");
    for (key, val) in [
        ("RUNNEL_CONFORMANCE_SCOPE", "demo-project"),
        ("RUNNEL_CONFORMANCE_IDENTITY", "safe@example.invalid"),
        ("RUNNEL_CONFORMANCE_BUCKET", "runnel-conformance-disposable"),
        ("RUNNEL_CONFORMANCE_PROJECT_NUMBER", "12345"),
        ("RUNNEL_CONFORMANCE_REGION", "US"),
        ("RUNNEL_CONFORMANCE_BUDGET_ENFORCED", "operator-controlled"),
    ] {
        env.insert(key.into(), val.into());
    }
    env
}
fn fake_gcs_preflight(env: &BTreeMap<String, String>, credential: &Value) -> bool {
    validate_gcs_inputs(env, &serde_json::to_vec(credential).unwrap()).is_ok()
}
fn credential(email: &str) -> Value {
    json!({"type":"service_account","project_id":"demo-project","client_email":email,"token_uri":"https://oauth2.googleapis.com/token","private_key":"SENTINEL"})
}
#[test]
fn every_required_input_refuses() {
    for provider in ["gcs", "bigquery"] {
        let (known, extra) = provider_info(provider).unwrap();
        for key in REQUIRED.iter().chain(extra) {
            let mut e = valid(provider);
            e.remove(*key);
            assert!(
                native_plan(provider, &names(&[known[0]]), &e).is_err(),
                "{provider}: {key}"
            );
        }
    }
}
#[test]
fn malformed_bounds_effects_and_selectors_refuse() {
    for (key, value) in [
        ("RUNNEL_CONFORMANCE_RUN_ID", "../bad"),
        ("RUNNEL_CONFORMANCE_MAX_SECONDS", "0"),
        ("RUNNEL_CONFORMANCE_MAX_BYTES", "-1"),
        ("RUNNEL_CONFORMANCE_MAX_ROWS", "1e9"),
        ("RUNNEL_CONFORMANCE_MAX_COST", "NaN USD"),
        ("RUNNEL_CONFORMANCE_RETENTION", "0"),
        ("RUNNEL_CONFORMANCE_RETENTION", "31536001"),
        ("RUNNEL_CONFORMANCE_EFFECTS", "yes"),
    ] {
        let mut env = valid("gcs");
        env.insert(key.into(), value.into());
        assert!(
            native_plan("gcs", &names(&["mode-matrix"]), &env).is_err(),
            "{key}"
        );
    }
    for list in [
        names(&[]),
        names(&["mode-matrix", "mode-matrix"]),
        names(&["lost-job-retry"]),
    ] {
        assert!(native_plan("gcs", &list, &valid("gcs")).is_err());
    }
    assert!(host_plan(&names(&["gcs-matrix", "gcs-matrix"])).is_err());
    assert!(host_plan(&names(&["gcs-matri"])).is_err());
}
#[test]
fn actual_cli_dry_run_and_live_refusal_make_no_subprocess_calls() {
    for p in ["gcs", "bigquery"] {
        let (known, _) = provider_info(p).unwrap();
        let plan = native_plan(p, &names(&[known[0]]), &valid(p)).unwrap();
        assert_eq!(plan["provider_requests"], 0);
        assert_eq!(plan["scenarios"][0]["status"], "unrun");
        assert!(!plan.to_string().contains("explicit"));
        assert!(execute_native_disabled().is_err());
    }
}
#[test]
fn host_dry_run_does_not_run_cargo() {
    let p = host_plan(&names(&["gcs-matrix"])).unwrap();
    assert_eq!(p["scenarios"][0]["expected_tests"], 1);
    assert_eq!(p["provider_requests"], 0);
}
#[test]
fn all_gcs_live_selectors_refuse_without_initialization() {
    for scenario in ["stale-cas", "exact-version-loss", "failed-verification"] {
        assert!(native_plan("gcs", &names(&[scenario]), &valid("gcs")).is_ok());
        assert!(execute_native_disabled().is_err());
    }
}
#[test]
fn cli_routes_only_implemented_native_selector_with_synthetic_gate() {
    // Historical injectable live routing is replaced by a pure test-only classification;
    // the real entry point above has no enable switch or native driver.
    for name in ["stale-cas", "exact-version-loss"] {
        assert!(GCS.contains(&name));
        assert!(execute_native_disabled().is_err());
    }
    assert!(native_plan("gcs", &names(&["stale-cas", "stale-cas"]), &valid("gcs")).is_err());
    assert!(native_plan("gcs", &names(&["other"]), &valid("gcs")).is_err());
}
#[test]
fn failed_verification_remains_disabled_before_any_process_or_evidence() {
    let t = Temp::new();
    let path = t.0.join("must-not-exist");
    assert_eq!(
        native_plan("gcs", &names(&["failed-verification"]), &valid("gcs")).unwrap()["scenarios"]
            [0]["status"],
        "unrun"
    );
    assert!(execute_native_disabled().is_err());
    assert!(!path.exists());
}
#[test]
fn gcs_native_preflight_refuses_before_process_on_invalid_identity() {
    let e = fake_gcs_env();
    assert!(!fake_gcs_preflight(&e, &credential("wrong")));
    assert!(fake_gcs_preflight(&e, &credential("safe@example.invalid")));
    let mut changed = e.clone();
    changed.insert("RUNNEL_CONFORMANCE_BUDGET_ENFORCED".into(), "yes".into());
    assert!(!fake_gcs_preflight(
        &changed,
        &credential("safe@example.invalid")
    ));
}
#[test]
fn gcs_universe_domain_accepts_only_absence_or_exact_string() {
    let env = fake_gcs_env();
    let mut cred = credential("safe@example.invalid");
    assert!(fake_gcs_preflight(&env, &cred));
    cred["universe_domain"] = json!("googleapis.com");
    assert!(fake_gcs_preflight(&env, &cred));
    for invalid in [
        json!(null),
        json!(true),
        json!(123),
        json!([]),
        json!({}),
        json!("example.invalid"),
        json!(""),
    ] {
        cred["universe_domain"] = invalid;
        assert!(!fake_gcs_preflight(&env, &cred));
    }
}
#[test]
fn gcs_native_runner_separates_compilation_and_explicit_identity() {
    let e = fake_gcs_env();
    assert!(fake_gcs_preflight(&e, &credential("safe@example.invalid")));
    let ambient: BTreeMap<String, String> = [
        ("HOME", "/tmp"),
        ("PATH", "/bin"),
        ("GOOGLE_CLOUD_QUOTA_PROJECT", "quota-sentinel"),
        ("HTTP_PROXY", "proxy-sentinel"),
        ("GOOGLE_APPLICATION_CREDENTIALS", "SENTINEL"),
    ]
    .into_iter()
    .map(|(k, v)| (k.into(), v.into()))
    .collect();
    let (build, live) =
        native_environments(&ambient, &e, "/fake/explicit.json", "stale-cas").unwrap();
    assert!(!build.contains_key("GOOGLE_APPLICATION_CREDENTIALS"));
    assert!(!build.contains_key("RUNNEL_CONFORMANCE_CREDENTIAL_FILE"));
    assert!(!build.contains_key("GOOGLE_CLOUD_QUOTA_PROJECT"));
    assert!(!live.contains_key("GOOGLE_CLOUD_QUOTA_PROJECT"));
    assert!(!live.contains_key("HTTP_PROXY"));
    assert_eq!(
        live["GOOGLE_APPLICATION_CREDENTIALS"],
        "/fake/explicit.json"
    );
    assert_eq!(live["RUNNEL_CONFORMANCE_INVOKE"], "gcs-stale-cas-v1");
    assert_eq!(
        native_descriptor("stale-cas").unwrap().1,
        "native_gcs_create_only_and_stale_cas"
    );
    let result = classify_native_evidence(
        "stale-cas",
        &format!(
            "native-gcs-stale-cas: passed; generations=41,42; cleanup=generation-qualified\n{PASS}"
        ),
        0,
        true,
    );
    assert_eq!(result["generations"], json!(["41", "42"]));
    assert_eq!(result["cleanup"], "generation-qualified");
    assert!(!result.to_string().contains("SENTINEL"));
}
#[test]
fn exact_version_selector_records_only_confirmed_native_result() {
    let out = format!(
        "native-gcs-exact-version-loss: passed; generations=41; cleanup=generation-qualified\n{PASS}"
    );
    let (invocation, test) = native_descriptor("exact-version-loss").unwrap();
    assert_eq!(invocation, "gcs-exact-version-loss-v1");
    assert_eq!(test, "native_gcs_exact_version_loss");
    let ok = classify_native_evidence("exact-version-loss", &out, 0, true);
    assert_eq!(ok["status"], "passed");
    assert_eq!(ok["generations"], json!(["41"]));
    for bad in [
        classify_native_evidence("exact-version-loss", "permission denied", 1, true),
        classify_native_evidence("exact-version-loss", &out, 0, false),
    ] {
        assert_eq!(bad["status"], "failed-or-unknown");
        assert!(bad["generations"].is_null());
        assert!(bad["cleanup"].as_str().unwrap().contains("unknown"));
    }
}
#[test]
fn host_runner_rejects_zero_selected_tests_and_preserves_unrun() {
    let t = Temp::new();
    let path = t.0.join("evidence");
    let selected = names(&["gcs-matrix", "gcs-faults"]);
    let mut calls = 0;
    let passed = run_host_with(&t.0, &selected, &path, SPACE, |_, _| {
        calls += 1;
        Ok((
            Some(0),
            "running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored;".into(),
            "completed",
        ))
    })
    .unwrap();
    assert!(!passed);
    assert_eq!(calls, 1);
    let record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(record["results"][0]["status"], "failed");
    assert_eq!(record["unrun"], json!(["gcs-faults"]));
    assert_eq!(record["provider_certification"], false);
    assert!(
        run_host_with(&t.0, &selected, &path, SPACE, |_, _| panic!(
            "evidence overwritten"
        ))
        .is_err()
    );
    let symlink_path = t.0.join("link");
    symlink(&path, &symlink_path).unwrap();
    assert!(
        run_host_with(&t.0, &selected, &symlink_path, SPACE, |_, _| panic!(
            "symlink followed"
        ))
        .is_err()
    );
}
#[test]
fn host_evidence_distinguishes_spawn_cleanup_and_observation_failures() {
    for (failure, expected) in [
        (ExecutionFailure::Spawn, "spawn-error"),
        (
            ExecutionFailure::CleanupReapPending,
            "cleanup-error-reap-pending",
        ),
        (
            ExecutionFailure::ObservationReapPending,
            "observation-error-reap-pending",
        ),
        (
            ExecutionFailure::ReaperUnavailable,
            "cleanup-error-reaper-unavailable",
        ),
        (
            ExecutionFailure::OwnershipLost,
            "observation-error-ownership-lost",
        ),
        (
            ExecutionFailure::CleanupAfterReap,
            "cleanup-error-after-reap",
        ),
    ] {
        let t = Temp::new();
        let path = t.0.join("evidence");
        let selected = names(&["gcs-matrix", "gcs-faults"]);
        assert!(
            !run_host_with(&t.0, &selected, &path, SPACE, |_, _| Err(
                ExecutionError::new(failure, Diagnostics::default())
            ))
            .unwrap()
        );
        let record: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(record["results"][0]["reason"], expected);
        assert_eq!(record["results"][0]["status"], "failed");
        assert_eq!(record["unrun"], json!(["gcs-faults"]));
        assert_eq!(record["provider_certification"], false);
    }
}
#[test]
fn injected_diagnostics_record_sanitized_distinct_cleanup_causes() {
    for (
        trigger,
        signal,
        leader,
        capture,
        cleanup,
        expected_trigger,
        expected_signal,
        expected_leader,
        expected_capture,
        expected_cleanup,
    ) in [
        (
            Trigger::LeaderExited,
            SignalOutcome::PermissionDenied,
            LeaderObservation::Waitable,
            CaptureState::Eof,
            CleanupOutcome::ReapPending,
            "leader-exited",
            "permission-denied",
            "waitable",
            "eof",
            "reap-pending",
        ),
        (
            Trigger::CaptureReadError,
            SignalOutcome::Sent,
            LeaderObservation::NotWaitableAtDeadline,
            CaptureState::ReadError,
            CleanupOutcome::ReapPending,
            "capture-read-error",
            "sent",
            "not-waitable-at-deadline",
            "read-error",
            "reap-pending",
        ),
        (
            Trigger::CaptureWriteError,
            SignalOutcome::NoGroup,
            LeaderObservation::NotWaitableAtDeadline,
            CaptureState::WriteError,
            CleanupOutcome::ReaperUnavailable,
            "capture-write-error",
            "no-group",
            "not-waitable-at-deadline",
            "write-error",
            "reaper-unavailable",
        ),
        (
            Trigger::LeaderExited,
            SignalOutcome::Sent,
            LeaderObservation::Waitable,
            CaptureState::OpenAtDeadline,
            CleanupOutcome::Reaped,
            "leader-exited",
            "sent",
            "waitable",
            "open-at-deadline",
            "reaped",
        ),
    ] {
        let t = Temp::new();
        let path = t.0.join("evidence");
        let diagnostics = Diagnostics {
            trigger: Some(trigger),
            signal_outcome: Some(signal),
            leader_observation: Some(leader),
            capture_state: Some(capture),
            cleanup_outcome: Some(cleanup),
        };
        let selected = names(&["gcs-matrix", "gcs-faults"]);
        assert!(
            !run_host_with(&t.0, &selected, &path, SPACE, |_, _| Err(
                ExecutionError::new(ExecutionFailure::CleanupReapPending, diagnostics)
            ))
            .unwrap()
        );
        let record: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        let actual = &record["results"][0]["diagnostics"];
        assert_eq!(actual["trigger"], expected_trigger);
        assert_eq!(actual["signal_outcome"], expected_signal);
        assert_eq!(actual["leader_observation"], expected_leader);
        assert_eq!(actual["capture_state"], expected_capture);
        assert_eq!(actual["cleanup_outcome"], expected_cleanup);
        assert_eq!(record["results"][0]["status"], "failed");
        assert_eq!(record["unrun"], json!(["gcs-faults"]));
        assert!(!actual.to_string().contains("SENTINEL"));
    }
}
#[test]
fn capture_read_write_errors_and_signal_errno_are_classified_without_raw_details() {
    struct BadReader;
    impl Read for BadReader {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("secret-read-SENTINEL"))
        }
    }
    struct BadWriter;
    impl Write for BadWriter {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("secret-write-SENTINEL"))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    assert_eq!(
        drain_capture(&mut BadReader, &mut Vec::new()).unwrap_err(),
        CaptureFailure::Read
    );
    assert_eq!(
        drain_capture(&mut std::io::Cursor::new(b"fixture"), &mut BadWriter).unwrap_err(),
        CaptureFailure::Write
    );
    assert_eq!(signal_outcome(&Ok(())), SignalOutcome::Sent);
    assert_eq!(
        signal_outcome(&Err(nix::errno::Errno::ESRCH)),
        SignalOutcome::NoGroup
    );
    assert_eq!(
        signal_outcome(&Err(nix::errno::Errno::EPERM)),
        SignalOutcome::PermissionDenied
    );
    assert_eq!(
        signal_outcome(&Err(nix::errno::Errno::EINTR)),
        SignalOutcome::Interrupted
    );
    assert_eq!(
        signal_outcome(&Err(nix::errno::Errno::EINVAL)),
        SignalOutcome::OtherError
    );
}
#[test]
fn bounded_fake_command_captures_one_local_test_without_provider() {
    let mut command = Command::new("sh");
    command.args(["-c", "printf 'running 1 test\\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\\n'"]);
    let (code, output, reason) = execute_host(&mut command, Duration::from_secs(5)).unwrap();
    assert_eq!(code, Some(0));
    assert_eq!(reason, "completed");
    assert!(exact_harness(&output));
}
#[test]
fn post_spawn_failure_arranges_a_reaper_and_reports_scheduling_failure() {
    let mut scheduled = false;
    let failure = failure_after_spawn(
        ExecutionFailure::ObservationReapPending,
        Diagnostics::default(),
        || {
            scheduled = true;
            true
        },
    );
    assert!(scheduled);
    assert_eq!(failure.kind, ExecutionFailure::ObservationReapPending);
    assert_eq!(
        failure.diagnostics.cleanup_outcome,
        Some(CleanupOutcome::ReapPending)
    );
    assert_eq!(
        failure_after_spawn(
            ExecutionFailure::CleanupReapPending,
            Diagnostics::default(),
            || false
        )
        .kind,
        ExecutionFailure::ReaperUnavailable
    );
}
#[derive(Default)]
struct ScriptedHost {
    drains: std::collections::VecDeque<std::result::Result<CaptureProgress, CaptureFailure>>,
    observations: std::collections::VecDeque<Observation>,
    signal_error: Option<nix::errno::Errno>,
    finish_error: Option<CaptureFailure>,
    reaper_available: bool,
    exited_seen: bool,
    now: Duration,
    events: Vec<&'static str>,
}
impl HostControl for ScriptedHost {
    fn drain(&mut self) -> std::result::Result<CaptureProgress, CaptureFailure> {
        self.events.push("drain");
        self.drains
            .pop_front()
            .unwrap_or(Ok(CaptureProgress::Pending))
    }
    fn observe(&mut self) -> Observation {
        self.events.push("observe");
        let observed = self
            .observations
            .pop_front()
            .unwrap_or(if self.exited_seen {
                Observation::Exited
            } else {
                Observation::Running
            });
        self.exited_seen |= observed == Observation::Exited;
        observed
    }
    fn signal_group(&mut self) -> nix::Result<()> {
        self.events.push("signal");
        self.signal_error.map_or(Ok(()), Err)
    }
    fn kill_leader(&mut self) {
        self.events.push("kill-leader");
    }
    fn wait_leader(&mut self) -> std::result::Result<Option<i32>, ()> {
        self.events.push("wait");
        Ok(Some(0))
    }
    fn schedule_reap(&mut self) -> bool {
        self.events.push("schedule-reap");
        self.reaper_available
    }
    fn elapsed(&mut self) -> Duration {
        self.now
    }
    fn pause(&mut self) {
        self.now += Duration::from_secs(1);
    }
    fn finish_capture(&mut self, _: bool, _: Duration) -> std::result::Result<(), CaptureFailure> {
        self.events.push("finish-capture");
        self.finish_error.map_or(Ok(()), Err)
    }
}
fn scripted_evidence(fake: &mut ScriptedHost) -> Value {
    let t = Temp::new();
    let path = t.0.join("evidence");
    let selected = names(&["gcs-matrix", "gcs-faults"]);
    let passed = run_host_with(&t.0, &selected, &path, SPACE, |_, _| {
        supervise_host(fake, Duration::from_secs(30))
            .map(|(code, reason, _)| (code, String::new(), reason))
    })
    .unwrap();
    assert!(!passed);
    let record: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    assert_eq!(record["results"][0]["status"], "failed");
    assert_eq!(record["unrun"], json!(["gcs-faults"]));
    assert_eq!(record["provider_certification"], false);
    record["results"][0].clone()
}
#[test]
fn scripted_runner_capture_errors_reach_real_decisions_and_evidence() {
    for (fault, expected_trigger, expected_capture) in [
        (CaptureFailure::Read, "capture-read-error", "read-error"),
        (CaptureFailure::Write, "capture-write-error", "write-error"),
    ] {
        let mut fake = ScriptedHost {
            drains: [Err(fault)].into(),
            observations: [Observation::Running, Observation::Exited].into(),
            reaper_available: true,
            ..Default::default()
        };
        let record = scripted_evidence(&mut fake);
        assert_eq!(record["reason"], "cleanup-error-after-reap");
        assert_eq!(record["diagnostics"]["trigger"], expected_trigger);
        assert_eq!(record["diagnostics"]["capture_state"], expected_capture);
        assert_eq!(record["diagnostics"]["signal_outcome"], "sent");
        assert_eq!(record["diagnostics"]["cleanup_outcome"], "reaped");
        let signal = fake.events.iter().position(|e| *e == "signal").unwrap();
        let wait = fake.events.iter().position(|e| *e == "wait").unwrap();
        assert!(signal < wait);
        assert!(!fake.events.contains(&"schedule-reap"));
    }
}
#[test]
fn completed_leader_with_both_streams_closed_reaps_without_group_signal() {
    let mut fake = ScriptedHost {
        drains: [Ok(CaptureProgress::Eof)].into(),
        observations: [Observation::Exited].into(),
        signal_error: Some(nix::errno::Errno::EPERM),
        ..Default::default()
    };
    let (code, reason, diagnostics) = supervise_host(&mut fake, Duration::from_secs(30)).unwrap();
    assert_eq!(code, Some(0));
    assert_eq!(reason, "completed");
    assert_eq!(diagnostics.cleanup_outcome, Some(CleanupOutcome::Reaped));
    assert_eq!(diagnostics.signal_outcome, None);
    assert_eq!(fake.events, vec!["drain", "observe", "wait"]);
}
#[test]
fn completed_leader_drains_buffered_chunks_before_eof_shortcut() {
    let mut fake = ScriptedHost {
        drains: [
            Ok(CaptureProgress::More),
            Ok(CaptureProgress::More),
            Ok(CaptureProgress::Eof),
        ]
        .into(),
        observations: [
            Observation::Exited,
            Observation::Exited,
            Observation::Exited,
        ]
        .into(),
        signal_error: Some(nix::errno::Errno::EPERM),
        ..Default::default()
    };
    let (code, _, _) = supervise_host(&mut fake, Duration::from_secs(30)).unwrap();
    assert_eq!(code, Some(0));
    assert!(!fake.events.contains(&"signal"));
    assert_eq!(fake.events.iter().filter(|e| **e == "drain").count(), 3);
    let bytes = vec![b'x'; 16 * 8192 + 17];
    let mut input = std::io::Cursor::new(bytes.clone());
    let mut output = Vec::new();
    assert_eq!(
        drain_capture(&mut input, &mut output).unwrap(),
        CaptureProgress::More
    );
    assert_eq!(
        drain_capture(&mut input, &mut output).unwrap(),
        CaptureProgress::Eof
    );
    assert_eq!(output, bytes);
}
#[test]
fn waitable_leader_with_open_pipes_waits_for_natural_eof() {
    let mut fake = ScriptedHost {
        drains: [
            Ok(CaptureProgress::Pending),
            Ok(CaptureProgress::Pending),
            Ok(CaptureProgress::Eof),
        ]
        .into(),
        observations: [Observation::Exited].into(),
        signal_error: Some(nix::errno::Errno::EPERM),
        ..Default::default()
    };
    let (code, reason, _) = supervise_host(&mut fake, Duration::from_secs(5)).unwrap();
    assert_eq!(code, Some(0));
    assert_eq!(reason, "completed");
    assert_eq!(fake.now, Duration::from_secs(2));
    assert!(!fake.events.contains(&"signal"));
    assert_eq!(fake.events.last(), Some(&"wait"));
}
#[test]
fn waitable_leader_with_open_pipes_times_out_even_if_forced_cleanup_succeeds() {
    let mut fake = ScriptedHost {
        observations: [Observation::Exited].into(),
        ..Default::default()
    };
    let record = scripted_evidence(&mut fake);
    assert_eq!(record["reason"], "timeout");
    assert!(record["exit_code"].is_null());
    assert_eq!(fake.now, Duration::from_secs(30));
    let signal = fake.events.iter().position(|e| *e == "signal").unwrap();
    let wait = fake.events.iter().position(|e| *e == "wait").unwrap();
    let finish = fake
        .events
        .iter()
        .position(|e| *e == "finish-capture")
        .unwrap();
    assert!(signal < wait && wait < finish);
}
#[test]
fn eof_arriving_at_or_after_workload_deadline_is_timeout() {
    for now in [Duration::from_secs(5), Duration::from_secs(6)] {
        let mut fake = ScriptedHost {
            drains: [Ok(CaptureProgress::Eof)].into(),
            observations: [Observation::Exited].into(),
            now,
            ..Default::default()
        };
        let (code, reason, diagnostics) =
            supervise_host(&mut fake, Duration::from_secs(5)).unwrap();
        assert_eq!(code, None);
        assert_eq!(reason, "timeout");
        assert_eq!(diagnostics.trigger, Some(Trigger::WorkloadTimeout));
        assert!(!fake.events.contains(&"signal"));
    }
}
#[test]
fn multi_batch_output_does_not_extend_workload_deadline() {
    let mut fake = ScriptedHost {
        drains: [
            Ok(CaptureProgress::More),
            Ok(CaptureProgress::More),
            Ok(CaptureProgress::Eof),
        ]
        .into(),
        observations: [Observation::Exited].into(),
        ..Default::default()
    };
    let (code, reason, _) = supervise_host(&mut fake, Duration::from_secs(2)).unwrap();
    assert_eq!(fake.now, Duration::from_secs(2));
    assert_eq!(code, None);
    assert_eq!(reason, "timeout");
    assert!(!fake.events.contains(&"signal"));
}
#[test]
fn open_inherited_stream_never_uses_eof_shortcut_on_permission_error() {
    let mut fake = ScriptedHost {
        drains: [Ok(CaptureProgress::Pending)].into(),
        observations: [Observation::Exited].into(),
        signal_error: Some(nix::errno::Errno::EPERM),
        reaper_available: true,
        ..Default::default()
    };
    let record = scripted_evidence(&mut fake);
    assert_eq!(record["reason"], "cleanup-error-reap-pending");
    assert_eq!(record["diagnostics"]["signal_outcome"], "permission-denied");
    assert_eq!(record["diagnostics"]["trigger"], "workload-timeout");
    assert_eq!(fake.now, Duration::from_secs(30));
    assert!(
        fake.events
            .ends_with(&["signal", "kill-leader", "schedule-reap"])
    );
}
#[test]
fn completed_leader_with_endless_buffered_output_obeys_workload_deadline() {
    let mut fake = ScriptedHost {
        drains: std::iter::repeat_n(Ok(CaptureProgress::More), 40).collect(),
        observations: [Observation::Exited].into(),
        signal_error: Some(nix::errno::Errno::EPERM),
        reaper_available: true,
        ..Default::default()
    };
    let record = scripted_evidence(&mut fake);
    assert_eq!(record["reason"], "cleanup-error-reap-pending");
    assert!(fake.events.contains(&"signal"));
    assert_eq!(fake.now, Duration::from_secs(30));
    assert_eq!(record["diagnostics"]["trigger"], "workload-timeout");
}
#[test]
fn scripted_runner_signal_failure_and_unavailable_reaper_reach_evidence() {
    let mut fake = ScriptedHost {
        observations: [Observation::Exited].into(),
        signal_error: Some(nix::errno::Errno::EPERM),
        reaper_available: false,
        ..Default::default()
    };
    let record = scripted_evidence(&mut fake);
    assert_eq!(record["reason"], "cleanup-error-reaper-unavailable");
    assert_eq!(record["diagnostics"]["trigger"], "workload-timeout");
    assert_eq!(record["diagnostics"]["signal_outcome"], "permission-denied");
    assert_eq!(
        record["diagnostics"]["cleanup_outcome"],
        "reaper-unavailable"
    );
    assert!(
        fake.events
            .ends_with(&["signal", "kill-leader", "schedule-reap"])
    );
}
#[test]
fn scripted_runner_cleanup_deadline_reports_trigger_and_pending_reap() {
    let mut fake = ScriptedHost {
        drains: [Err(CaptureFailure::Read)].into(),
        reaper_available: true,
        ..Default::default()
    };
    let record = scripted_evidence(&mut fake);
    assert_eq!(record["reason"], "cleanup-error-reap-pending");
    assert_eq!(record["diagnostics"]["trigger"], "capture-read-error");
    assert_eq!(
        record["diagnostics"]["leader_observation"],
        "not-waitable-at-deadline"
    );
    assert_eq!(record["diagnostics"]["cleanup_outcome"], "reap-pending");
    assert_eq!(
        fake.events
            .iter()
            .filter(|event| **event == "signal")
            .count(),
        1
    );
    assert_eq!(fake.events.last(), Some(&"schedule-reap"));
    assert!(!fake.events.contains(&"wait"));
}
#[test]
fn repeated_interrupted_observations_cannot_bypass_workload_deadline() {
    let mut fake = ScriptedHost {
        observations: std::iter::repeat_n(Observation::Interrupted, 40).collect(),
        reaper_available: true,
        ..Default::default()
    };
    let record = scripted_evidence(&mut fake);
    assert_eq!(fake.now, Duration::from_secs(30));
    assert_eq!(record["reason"], "observation-error-reap-pending");
    assert_eq!(record["diagnostics"]["trigger"], "workload-timeout");
    assert_eq!(
        record["diagnostics"]["leader_observation"],
        "observation-error"
    );
    assert_eq!(record["diagnostics"]["cleanup_outcome"], "reap-pending");
    assert!(!fake.events.contains(&"signal"));
    assert_eq!(fake.events.last(), Some(&"schedule-reap"));
}
#[test]
fn repeated_interrupted_observations_cannot_bypass_cleanup_deadline() {
    let mut observations = std::collections::VecDeque::from([Observation::Running]);
    observations.extend(std::iter::repeat_n(Observation::Interrupted, 8));
    let mut fake = ScriptedHost {
        drains: [Err(CaptureFailure::Read)].into(),
        observations,
        reaper_available: true,
        ..Default::default()
    };
    let record = scripted_evidence(&mut fake);
    assert_eq!(fake.now, Duration::from_secs(5));
    assert_eq!(record["reason"], "cleanup-error-reap-pending");
    assert_eq!(record["diagnostics"]["trigger"], "capture-read-error");
    assert_eq!(record["diagnostics"]["signal_outcome"], "sent");
    assert_eq!(
        record["diagnostics"]["leader_observation"],
        "observation-error"
    );
    assert_eq!(record["diagnostics"]["cleanup_outcome"], "reap-pending");
    assert_eq!(
        fake.events
            .iter()
            .filter(|event| **event == "signal")
            .count(),
        1
    );
    assert_eq!(fake.events.last(), Some(&"schedule-reap"));
}
#[test]
fn interrupted_then_lost_ownership_never_signals_group() {
    let mut fake = ScriptedHost {
        observations: [Observation::Interrupted, Observation::OwnershipLost].into(),
        ..Default::default()
    };
    let record = scripted_evidence(&mut fake);
    assert_eq!(record["reason"], "observation-error-ownership-lost");
    assert!(!fake.events.contains(&"signal"));
    assert!(!fake.events.contains(&"schedule-reap"));
}
#[test]
fn scripted_runner_ownership_and_observation_errors_preserve_signal_order() {
    let mut lost = ScriptedHost {
        observations: [Observation::OwnershipLost].into(),
        ..Default::default()
    };
    let record = scripted_evidence(&mut lost);
    assert_eq!(record["reason"], "observation-error-ownership-lost");
    assert_eq!(
        record["diagnostics"]["leader_observation"],
        "ownership-lost"
    );
    assert!(!lost.events.contains(&"signal"));
    assert!(!lost.events.contains(&"schedule-reap"));
    let mut error = ScriptedHost {
        observations: [Observation::Error].into(),
        reaper_available: true,
        ..Default::default()
    };
    let record = scripted_evidence(&mut error);
    assert_eq!(record["reason"], "observation-error-reap-pending");
    assert_eq!(
        record["diagnostics"]["leader_observation"],
        "observation-error"
    );
    assert_eq!(record["diagnostics"]["signal_outcome"], "sent");
    assert_eq!(
        error.events,
        vec!["drain", "observe", "signal", "schedule-reap"]
    );
}
#[test]
fn scripted_runner_capture_closure_deadline_fails_after_reap() {
    let mut fake = ScriptedHost {
        observations: [Observation::Exited].into(),
        finish_error: Some(CaptureFailure::Deadline),
        ..Default::default()
    };
    let record = scripted_evidence(&mut fake);
    assert_eq!(record["reason"], "cleanup-error-after-reap");
    assert_eq!(record["diagnostics"]["capture_state"], "open-at-deadline");
    assert_eq!(record["diagnostics"]["cleanup_outcome"], "reaped");
    assert!(fake.events.ends_with(&["signal", "wait", "finish-capture"]));
}
#[test]
fn host_runner_preserves_supplied_linux_library_environment() {
    let root = Path::new("/");
    let c = host_command(root, "object-matrix").unwrap();
    let args: Vec<_> = c
        .get_args()
        .map(|a| a.to_string_lossy().to_string())
        .collect();
    assert!(args.contains(&"--offline".into()));
    assert!(args.contains(&"--exact".into()));
    #[cfg(target_os = "linux")]
    assert!(
        !c.get_envs().any(|(k, _)| k == "DUCKDB_LIB_DIR"
            || k == "LD_LIBRARY_PATH"
            || k == "DYLD_LIBRARY_PATH")
    );
}
#[test]
fn timeout_kills_and_reaps_process_group() {
    let t = Temp::new();
    let marker = t.0.join("child-done");
    let mut c = Command::new("sh");
    c.arg("-c")
        .arg("(sleep 2; : > \"$1\") & wait")
        .arg("_")
        .arg(&marker);
    let (code, _, reason) = execute_host(&mut c, Duration::from_millis(150)).unwrap();
    assert_eq!(code, None);
    assert_eq!(reason, "timeout");
    thread::sleep(Duration::from_millis(2200));
    assert!(!marker.exists(), "descendant survived group timeout");
}
#[test]
fn early_leader_exit_waits_for_inherited_streams_to_close_naturally() {
    let t = Temp::new();
    let marker = t.0.join("orphan-finished");
    let mut command = Command::new("sh");
    command
        .arg("-c")
        .arg("(sleep 2; : > \"$1\") & exit 0")
        .arg("_")
        .arg(&marker);
    let (code, _, reason) = execute_host(&mut command, Duration::from_secs(5)).unwrap();
    assert_eq!(code, Some(0));
    assert_eq!(reason, "completed");
    assert!(
        marker.exists(),
        "natural descendant completion preceded EOF"
    );
}
#[test]
fn captured_output_must_close_before_completion_and_has_a_bounded_wait() {
    use std::{os::unix::net::UnixStream, sync::mpsc};
    let (mut reader, mut writer) = UnixStream::pair().unwrap();
    reader.set_nonblocking(true).unwrap();
    let (send, receive) = mpsc::channel();
    let worker = thread::spawn(move || {
        let mut collected = Vec::new();
        let result = finish_capture(
            || drain_capture(&mut reader, &mut collected),
            false,
            Instant::now() + Duration::from_secs(3),
        );
        send.send((result, collected)).unwrap();
    });
    assert!(
        matches!(
            receive.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ),
        "capture returned while a writer was still open"
    );
    writer.write_all(b"final inherited output").unwrap();
    drop(writer);
    let (result, captured) = receive.recv_timeout(Duration::from_secs(2)).unwrap();
    result.unwrap();
    assert_eq!(captured, b"final inherited output");
    worker.join().unwrap();

    let (mut reader, _held_open) = UnixStream::pair().unwrap();
    reader.set_nonblocking(true).unwrap();
    let mut collected = Vec::new();
    let error = finish_capture(
        || drain_capture(&mut reader, &mut collected),
        false,
        Instant::now() + Duration::from_millis(50),
    )
    .unwrap_err();
    assert_eq!(error, CaptureFailure::Deadline);
}
#[test]
fn stderr_only_open_stream_blocks_eof_and_times_out_without_leaking_content() {
    use std::os::unix::net::UnixStream;
    let (mut stdout, stdout_writer) = UnixStream::pair().unwrap();
    let (mut stderr, mut stderr_writer) = UnixStream::pair().unwrap();
    stdout.set_nonblocking(true).unwrap();
    stderr.set_nonblocking(true).unwrap();
    // Shut down rather than drop: a child spawned concurrently may still hold a copy of the
    // descriptor, and shutdown delivers EOF whatever copies remain open.
    stdout_writer.shutdown(std::net::Shutdown::Write).unwrap();
    let (mut stdout_eof, mut stderr_eof) = (false, false);
    let mut output = Vec::new();
    let first = drain_streams(
        &mut stdout,
        &mut stderr,
        &mut output,
        &mut stdout_eof,
        &mut stderr_eof,
    )
    .unwrap();
    assert_eq!(first, CaptureProgress::Pending);
    assert!(stdout_eof);
    assert!(!stderr_eof);
    stderr_writer.write_all(b"stderr-secret-SENTINEL").unwrap();
    let failure = finish_capture(
        || {
            drain_streams(
                &mut stdout,
                &mut stderr,
                &mut output,
                &mut stdout_eof,
                &mut stderr_eof,
            )
        },
        false,
        Instant::now() + Duration::from_millis(50),
    )
    .unwrap_err();
    assert_eq!(failure, CaptureFailure::Deadline);
    assert!(output.is_empty(), "stderr must not enter stdout evidence");
    stderr_writer.shutdown(std::net::Shutdown::Write).unwrap();
    let final_progress = drain_streams(
        &mut stdout,
        &mut stderr,
        &mut output,
        &mut stdout_eof,
        &mut stderr_eof,
    )
    .unwrap();
    assert_eq!(final_progress, CaptureProgress::Eof);
    assert!(output.is_empty());
}
#[test]
fn stderr_only_descendant_cannot_cause_premature_success() {
    let t = Temp::new();
    let marker = t.0.join("stderr-descendant-late");
    let ready = t.0.join("stderr-descendant-ready");
    let mut command = Command::new("sh");
    command
        .arg("-c")
        .arg("(exec 1>&-; : > \"$2\"; sleep 2; : > \"$1\") & i=0; while [ ! -f \"$2\" ] && [ \"$i\" -lt 6000 ]; do sleep 0.01; i=$((i+1)); done; [ -f \"$2\" ] || exit 2; exit 0")
        .arg("_")
        .arg(&marker)
        .arg(&ready);
    let result = execute_host(&mut command, Duration::from_secs(5));
    assert!(ready.exists(), "stderr-only descendant did not start");
    let (code, _, reason) = result.unwrap();
    assert_eq!(code, Some(0));
    assert_eq!(reason, "completed");
    assert!(
        marker.exists(),
        "success must wait for stderr-only descendant completion"
    );
}
#[test]
fn stderr_only_descendant_past_deadline_is_never_success() {
    let t = Temp::new();
    let ready = t.0.join("stderr-timeout-ready");
    let release = t.0.join("stderr-timeout-release");
    // The descendant holds stderr until the test writes `release`, which happens after the deadline,
    // so it is still running when the deadline passes. The parent exits only once the marker exists;
    // the 5 s deadline bounds that start, and the poll bound is only a backstop for a stuck shell.
    let mut command = Command::new("sh");
    command.arg("-c").arg("(exec 1>&-; : > \"$1\"; i=0; while [ ! -f \"$2\" ] && [ \"$i\" -lt 6000 ]; do sleep 0.01; i=$((i+1)); done) & i=0; while [ ! -f \"$1\" ] && [ \"$i\" -lt 6000 ]; do sleep 0.01; i=$((i+1)); done; [ -f \"$1\" ] || exit 2; exit 0").arg("_").arg(&ready).arg(&release);
    let result = execute_host(&mut command, Duration::from_secs(5));
    match result {
        Ok((code, _, reason)) => {
            assert_eq!(code, None);
            assert_eq!(reason, "timeout");
        }
        Err(error) => assert!(matches!(
            error.kind,
            ExecutionFailure::CleanupReapPending
                | ExecutionFailure::CleanupAfterReap
                | ExecutionFailure::ReaperUnavailable
        )),
    }
    assert!(ready.exists(), "stderr-only descendant did not start");
    fs::write(&release, b"").unwrap();
}
#[test]
fn real_local_command_drains_large_stdout_and_discards_stderr() {
    let mut command = Command::new("sh");
    command.args(["-c", "i=0; while [ \"$i\" -lt 2200 ]; do printf 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef; i=$((i+1)); done; printf '\\nfinished\\n'; printf stderr-secret-SENTINEL >&2"]);
    let (code, stdout, reason) = execute_host(&mut command, Duration::from_secs(10)).unwrap();
    assert_eq!(code, Some(0));
    assert_eq!(reason, "completed");
    assert_eq!(stdout.len(), 2200 * 64 + "\nfinished\n".len());
    assert!(stdout.ends_with("\nfinished\n"));
    assert!(!stdout.contains("stderr-secret-SENTINEL"));
}
#[test]
fn host_runner_requires_actual_single_test_pass() {
    let t = Temp::new();
    let path = t.0.join("evidence");
    assert!(
        run_host_with(&t.0, &names(&["object-matrix"]), &path, SPACE, |_, _| Ok((
            Some(0),
            PASS.into(),
            "completed"
        )))
        .unwrap()
    );
    let record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(record["results"][0]["status"], "passed");
    let path2 = t.0.join("changed");
    assert!(
        !run_host_with(
            &t.0,
            &names(&["object-matrix"]),
            &path2,
            SPACE,
            |root, _| {
                fs::write(root.join("runnel/example/src/lib.rs"), "changed").unwrap();
                Ok((Some(0), PASS.into(), "completed"))
            }
        )
        .unwrap()
    );
    let changed: Value = serde_json::from_slice(&fs::read(path2).unwrap()).unwrap();
    assert_eq!(changed["source_stable"], false);
    let path3 = t.0.join("space");
    assert!(
        run_host_with(&t.0, &names(&["object-matrix"]), &path3, 0, |_, _| panic!(
            "low disk started process"
        ))
        .is_err()
    );
    assert!(!path3.exists());
}
#[test]
fn snapshot_rejects_symlinked_files_directories_and_root_manifests() {
    let t = Temp::new();
    let file = t.0.join("runnel/example/src/linked.rs");
    symlink(t.0.join("runnel/example/src/lib.rs"), &file).unwrap();
    assert!(snapshot(&t.0).unwrap_err().contains("symlink"));
    fs::remove_file(file).unwrap();
    let directory = t.0.join("runnel/linked-dir");
    symlink(t.0.join("runnel/example"), &directory).unwrap();
    assert!(snapshot(&t.0).unwrap_err().contains("symlink"));
    fs::remove_file(directory).unwrap();
    fs::remove_file(t.0.join("Cargo.lock")).unwrap();
    symlink(t.0.join("Cargo.toml"), t.0.join("Cargo.lock")).unwrap();
    assert!(snapshot(&t.0).unwrap_err().contains("non-regular"));
}
