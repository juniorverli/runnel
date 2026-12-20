use super::*;
use clap::Parser;

#[derive(Parser)]
struct Probe {
    #[command(flatten)]
    resources: resources::ResourceArgs,
}

#[test]
fn resources_invalid_names_the_setting_to_change_in_text_and_json() {
    let options = Probe::try_parse_from(["probe", "--memory-limit-bytes", "33554432"])
        .unwrap()
        .resources;

    let mut text = Collect::default();
    assert_eq!(resources_invalid(&mut text, false, &options), 2);
    assert!(text.stderr.starts_with("resources_invalid\n"));
    assert!(
        text.stderr
            .contains("raise --memory-limit-bytes to at least 75497472"),
        "{}",
        text.stderr
    );

    let mut json = Collect::default();
    assert_eq!(resources_invalid(&mut json, true, &options), 2);
    // The one JSON object is on standard output; standard error keeps the text diagnostic.
    assert!(json.stderr.starts_with("resources_invalid\n"));
    assert!(
        json.stderr
            .contains("raise --memory-limit-bytes to at least 75497472"),
        "{}",
        json.stderr
    );
    let parsed: Value = serde_json::from_str(json.stdout.trim()).unwrap();
    assert_eq!(parsed["code"], "resources_invalid");
    assert!(
        parsed["message"]
            .as_str()
            .unwrap()
            .contains("raise --memory-limit-bytes to at least 75497472"),
        "{parsed}"
    );
}

fn terminal_manifest(status: TerminalStatus) -> RunManifest {
    RunManifest {
        destination_buffer_peak_bytes: None,
        memory_estimate: None,
        continuation: Default::default(),
        source_schema_observations: Default::default(),
        schema_version: runnel_core::commit::POINTER_SCHEMA_VERSION,
        pipeline_id: "pipeline-a".into(),
        run_id: "run-1".into(),
        attempt_id: "attempt-1".into(),
        status,
        created_at: chrono::DateTime::UNIX_EPOCH,
        finished_at: chrono::DateTime::UNIX_EPOCH,
        configuration: Default::default(),
        counts: Default::default(),
        outputs: Vec::new(),
        external_outputs: Vec::new(),
        cursor_boundaries: Default::default(),
        safe_error_code: None,
        http_error: None,
        execution_failure: None,
        ended_by_expiry: false,
        windows_remaining: false,
        partition_states_evicted: 0,
        checkpoint_outputs: Vec::new(),
        dedup_deltas: false,
        run_progress: None,
        idle: None,
        publication_warnings: Vec::new(),
        partition_retries: Default::default(),
        repair_stop: None,
        step_failure: None,
        transport_kind: None,
    }
}

fn printed(manifest: &RunManifest, reused: bool) -> Collect {
    let mut console = Collect::default();
    print_run_result_with(
        &mut console,
        manifest,
        false,
        reused,
        Some("same-key"),
        false,
        |_| None,
        |_| Vec::new(),
        |_| {},
    );
    console
}

/// A key that ended in a failure answers with that failure again and does not run. The answer
/// says so and says what to change, instead of repeating the old outcome as if it were new.
#[test]
fn a_reused_failed_key_says_that_a_retry_with_it_does_not_run_again() {
    let console = printed(&terminal_manifest(TerminalStatus::Failed), true);
    assert!(
        console
            .stdout
            .contains("Returned the existing terminal outcome for this idempotency key."),
        "{}",
        console.stdout
    );
    assert!(
        console.stdout.contains(
            "returns that failure without running again. Fix the cause the failure names, then start the run with a new idempotency key."
        ),
        "{}",
        console.stdout
    );
}

#[test]
fn a_fresh_failure_and_a_reused_success_carry_no_retry_hint() {
    for (status, reused) in [
        (TerminalStatus::Failed, false),
        (TerminalStatus::Succeeded, true),
    ] {
        let console = printed(&terminal_manifest(status), reused);
        assert!(
            !console.stdout.contains("without running again"),
            "{status:?} reused={reused}: {}",
            console.stdout
        );
    }
}

#[test]
fn the_commit_failure_codes_classify_as_storage_or_other() {
    // The pointer moved under the write: a storage conflict. The old `concurrent_modification`
    // code was never reported, so the arm that named it never matched.
    assert_eq!(
        classify_transport_kind(Some("commit_concurrent_modification"), None, None),
        "storage"
    );
    assert_eq!(
        classify_transport_kind(Some("storage_failed"), None, None),
        "storage"
    );
    for code in [
        "commit_cursor_state_too_large",
        "commit_pointer_too_large",
        "commit_failed",
        "concurrent_modification",
    ] {
        assert_eq!(
            classify_transport_kind(Some(code), None, None),
            "other",
            "{code}"
        );
    }
}

#[test]
fn a_failed_terminal_event_names_the_commit_failure_code() {
    for code in [
        "commit_concurrent_modification",
        "commit_cursor_state_too_large",
        "commit_pointer_too_large",
    ] {
        let event = run_terminal_event(
            "orders",
            "sha",
            &RunTerminalEvent {
                run_id: "run-1",
                invocation_id: "invocation-1",
                committed_attempt_id: None,
                state: "failed",
                reused: false,
                idle: false,
                streams_selected: 1,
                records: 0,
                output_objects: 0,
                duration_ms: 1,
                error_code: Some(code),
                http_error: None,
                execution_failure: None,
                step_failure: None,
                history_error: None,
                execution_reference: None,
                published: None,
            },
        );
        assert_eq!(event["error_code"], code);
        assert_eq!(event["severity"], "ERROR");
    }
}

fn terminal_for(state: &'static str, error_code: Option<&'static str>) -> Value {
    run_terminal_event(
        "orders",
        "sha",
        &RunTerminalEvent {
            run_id: "run-1",
            invocation_id: "invocation-1",
            committed_attempt_id: None,
            state,
            reused: false,
            idle: false,
            streams_selected: 1,
            records: 0,
            output_objects: 0,
            duration_ms: 1,
            error_code,
            http_error: None,
            execution_failure: None,
            step_failure: None,
            history_error: None,
            execution_reference: None,
            published: None,
        },
    )
}

#[test]
fn an_unknown_terminal_outcome_is_an_error_with_its_component_and_step() {
    let event = terminal_for("unknown", Some("commit_outcome_unknown"));
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["state"], "unknown");
    assert_eq!(event["error_code"], "commit_outcome_unknown");
    assert_eq!(event["component"], "run");
    assert_eq!(event["step"], "unrecorded");
    assert_eq!(event["diagnostic"], "commit_outcome_unknown");
    assert_eq!(event["error"]["kind"], "other");
    assert!(event["transport_kind"].is_string(), "{event}");
}

#[test]
fn an_unknown_lifecycle_event_is_an_error_with_its_component_and_step() {
    let event = run_lifecycle_event(
        "orders",
        "sha",
        "stream-sha",
        "run-1",
        "invocation-1",
        None,
        "run",
        "unknown",
        Some("commit_outcome_unknown"),
        None,
        None,
        None,
        None,
    );
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["component"], "run");
    assert_eq!(event["step"], "unrecorded");
    assert_eq!(event["diagnostic"], "commit_outcome_unknown");
}

#[test]
fn the_states_that_are_not_failures_log_at_info_and_carry_no_failure_fields() {
    for state in ["succeeded", "reused", "idle"] {
        let event = terminal_for(state, None);
        assert_eq!(event["severity"], "INFO", "{state}");
        for key in ["component", "step", "diagnostic", "error", "transport_kind"] {
            assert!(event.get(key).is_none(), "{state} carries {key}");
        }
    }
    // A cancellation is an ERROR, as before, but not an error object.
    let cancelled = terminal_for("cancelled", Some("cancelled"));
    assert_eq!(cancelled["severity"], "ERROR");
    assert!(cancelled.get("component").is_none(), "{cancelled}");
}

#[test]
fn a_failed_state_and_an_unknown_state_are_the_failure_states() {
    assert!(is_failure_state("failed"));
    assert!(is_failure_state("unknown"));
    for state in ["succeeded", "reused", "idle", "cancelled"] {
        assert!(!is_failure_state(state), "{state}");
    }
}

#[test]
fn a_start_failure_has_a_closed_class_by_its_code() {
    for (code, details, class) in [
        ("configuration_invalid", true, "validation"),
        ("configuration_invalid", false, "configuration"),
        ("RNL-RUN-PIPELINE-CONFIG-MISMATCH", false, "configuration"),
        ("manifest_config_mismatch", false, "configuration"),
        ("RNL-RUN-IDEMPOTENCY-KEY-INVALID", false, "arguments"),
        ("deadline_invalid", false, "arguments"),
        ("RNL-RUN-MAX-RUNS-INVALID", false, "arguments"),
        ("RNL-SECRET-BACKEND-UNAVAILABLE", false, "secrets"),
        ("RNL-RUN-WEBHOOK-SECRET-UNAVAILABLE", false, "secrets"),
        ("RNL-RUN-WEBHOOK-NOT-CONFIGURED", false, "webhook"),
        ("RNL-RUN-WEBHOOK-LISTENER-FAILED", false, "webhook"),
        ("resources_invalid", false, "resources"),
        ("signal_handler_unavailable", false, "environment"),
        ("a code no table lists", false, "other"),
    ] {
        let found = start_failure_class(code, details);
        assert_eq!(found, class, "{code}");
        assert!(START_FAILURE_CLASSES.contains(&found), "{found}");
    }
}

#[test]
fn a_start_failure_event_names_its_class_code_and_exit_code_and_nothing_else() {
    let event = start_failed_event(Some("run-1"), "deadline_invalid", "arguments");
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["message"], "runnel_run_start_failed");
    assert_eq!(event["component"], "run");
    assert_eq!(event["step"], "start");
    assert_eq!(event["reason"], "arguments");
    assert_eq!(event["error_code"], "deadline_invalid");
    assert_eq!(event["exit_code"], 2);
    assert_eq!(event["run_id"], "run-1");
    // A code that is not a safe token (free text, a path) is left out; so is a missing run.
    let text = start_failed_event(None, "cannot read /etc/secret file", "other");
    assert!(text.get("error_code").is_none(), "{text}");
    assert!(text.get("run_id").is_none(), "{text}");
    assert!(!text.to_string().contains("/etc/secret"), "{text}");
}

#[test]
fn a_start_failure_still_prints_its_code_and_exits_with_two() {
    let mut console = Collect::default();
    assert_eq!(
        start_failed(&mut console, false, None, None, "deadline_invalid", None),
        2
    );
    assert!(
        console.stderr.starts_with("deadline_invalid\n"),
        "{}",
        console.stderr
    );
}

/// The two lines a registered code adds under it on standard error.
fn hint_text(code: &str) -> String {
    let action =
        runnel_core::diagnostic_registry::hint(code).expect("a registered code with an action");
    format!("Action: {action}\nRun `runnel explain {code}` for what this code means.\n")
}

#[test]
fn a_start_failure_shows_the_registry_action_and_the_explain_command_under_its_code() {
    let code = "RNL-RUN-MAX-RUNS-INVALID";
    let mut console = Collect::default();
    assert_eq!(start_failed(&mut console, false, None, None, code, None), 2);
    assert_eq!(console.stderr, format!("{code}\n{}", hint_text(code)));
    assert!(console.stdout.is_empty(), "{}", console.stdout);

    // With the key and the run named, the lines stay under the code, before the key.
    let mut console = Collect::default();
    start_failed(
        &mut console,
        false,
        Some("run-1"),
        Some("key-1"),
        code,
        None,
    );
    assert_eq!(
        console.stderr,
        format!(
            "Run run-1: {code}\n{}Idempotency key: key-1\n",
            hint_text(code)
        )
    );
}

#[test]
fn the_json_object_of_a_failure_does_not_carry_the_text_lines() {
    let code = "RNL-RUN-MAX-RUNS-INVALID";
    let mut console = Collect::default();
    start_failed(&mut console, true, None, None, code, None);
    // Standard output holds the one object, as before: the registry action is its `hint`.
    assert_eq!(
        console.stdout,
        format!("{}\n", run_error_value(None, None, code, None, None))
    );
    assert!(!console.stdout.contains("explain"), "{}", console.stdout);
    assert!(!console.stdout.contains("Action:"), "{}", console.stdout);
    // Standard error holds the same text lines as without `--json`.
    assert_eq!(console.stderr, format!("{code}\n{}", hint_text(code)));
}

#[test]
fn a_code_that_is_not_registered_adds_no_line() {
    let mut console = Collect::default();
    start_failed(&mut console, false, None, None, "deadline_invalid", None);
    assert_eq!(console.stderr, "deadline_invalid\n");
}

#[test]
fn a_commit_failure_keeps_its_own_sentence_and_adds_only_the_explain_command() {
    let code = "RNL-COMMIT-OUTCOME-UNKNOWN";
    let mut console = Collect::default();
    print_run_error(&mut console, false, None, None, code, None);
    assert_eq!(
        console.stderr,
        format!(
            "{code}\nThe commit outcome is unknown. Run again with the same idempotency key to converge.\nRun `runnel explain {code}` for what this code means.\n"
        )
    );
}

#[test]
fn the_diagnostics_of_a_failure_carry_the_action_of_each_code() {
    let failure = ValidationFailure(vec![runnel_core::diagnostic(
        "RNL-FILE-READ",
        "pipeline",
        "",
        "Document file could not be read.",
    )]);
    let mut console = Collect::default();
    print_run_error(
        &mut console,
        false,
        None,
        None,
        "configuration_invalid",
        Some(failure),
    );
    let action = runnel_core::diagnostic_registry::hint("RNL-FILE-READ").unwrap();
    let hint = runnel_core::diagnostic_registry::hint("configuration_invalid").unwrap();
    assert_eq!(
        console.stderr,
        format!(
            "configuration_invalid\nAction: {hint}\nRun `runnel explain configuration_invalid` for what this code means.\nRNL-FILE-READ [pipeline] Document file could not be read.\n  Action: {action}\nRun `runnel explain RNL-FILE-READ` for what this code means.\n"
        )
    );
}
