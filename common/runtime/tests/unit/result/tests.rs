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
