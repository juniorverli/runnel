use super::*;
use crate::commit::CommitControlPort;
use crate::commit::tests::*;
use chrono::DateTime;

#[test]
fn many_object_terminal_reuse_survives_a_long_history_phase() {
    let mut store = MemoryStore::default();
    let mut stream = prepared(
        "many-objects",
        "items",
        crate::commit::WriteMode::Append,
        "staging/conn/many-objects/attempt/part-0.avro",
    );
    stream.objects = (0..530)
        .map(|index| {
            object(
                &format!("staging/conn/many-objects/attempt/part-{index}.avro"),
                1,
            )
        })
        .collect();
    commit_for_test(&mut store, stream, Duration::from_secs(1)).unwrap();
    let pointer_before = store.objects["pipelines/conn/commit-pointer.json"].clone();
    let policy = object_run_lease_policy(60).unwrap();
    let cancellation = crate::execution::NeverCancelled;
    let mut history = object_run_history(policy, &cancellation);
    history.simulate_elapsed(Duration::from_secs(11));

    // A long total lookup does not increase any individual operation's timeout.
    assert_eq!(
        history.timeout(Duration::from_secs(10)).unwrap(),
        Duration::from_secs(10)
    );
    let result = prior_terminal_guarded_with_history(
        &mut store,
        "conn",
        "many-objects",
        now(),
        &mut history,
        None,
        false,
    )
    .unwrap();
    assert!(matches!(result, (Some(PriorRun::Terminal(manifest)), None)
        if manifest.status == crate::commit::TerminalStatus::Succeeded
            && manifest.counts.output_objects == 530
            && manifest.counts.records == 530));
    let pointer_after = &store.objects["pipelines/conn/commit-pointer.json"];
    assert_eq!(pointer_after.generation, pointer_before.generation);
    assert_eq!(pointer_after.bytes, pointer_before.bytes);

    // Materialization still verifies outputs instead of trusting a prior result.
    store
        .corrupt_outputs
        .insert("staging/conn/many-objects/attempt/part-529.avro".into());
    assert!(
        materialize_object_run_manifest(&mut store, "conn", "many-objects", policy, &cancellation,)
            .is_err()
    );

    history.simulate_elapsed(Duration::from_secs(61));
    assert!(
        matches!(history.check(), Err(crate::commit::CommitError::HistoryRead(diagnostic))
        if diagnostic.failure == crate::commit::HistoryReadFailure::DeadlineExceeded)
    );
}

#[test]
fn object_run_history_respects_cancellation() {
    struct Cancelled;
    impl CancellationPort for Cancelled {
        fn is_cancelled(&self) -> bool {
            true
        }
    }
    let cancellation = Cancelled;
    let history = object_run_history(object_run_lease_policy(60).unwrap(), &cancellation);
    assert!(
        matches!(history.check(), Err(crate::commit::CommitError::HistoryRead(diagnostic))
        if diagnostic.failure == crate::commit::HistoryReadFailure::Cancelled)
    );
}

#[test]
fn a_redelivered_invocation_of_an_archived_run_returns_its_terminal_status() {
    let timeout = Duration::from_secs(1);
    let now = DateTime::from_timestamp(1_790_000_000, 0).unwrap();
    let policy = crate::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(120),
        Duration::from_secs(10),
    )
    .unwrap();
    let inputs = crate::commit::ManifestInputs {
        schema_version: crate::commit::MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256: "a".repeat(64),
        source_semantic_sha256: "b".repeat(64),
        pipeline_sha256: "c".repeat(64),
        pipeline_semantic_sha256: "d".repeat(64),
        destination_sha256: "e".repeat(64),
        destination_semantic_sha256: "f".repeat(64),
        source_type: Some(crate::sources::SourceType::API.as_str().into()),
        destination_type: "gcs".into(),
        destination_bucket: "test-bucket".into(),
        selected_streams: 1,
        selected_stream_names: vec!["items".into()],
        runtime_execution_id: None,
    };
    let mut store = MemoryStore::default();
    for index in 0..=crate::commit::INLINE_TERMINAL_OUTCOMES_MAX {
        let run = format!("run-{index}");
        let (_, fence) = crate::commit::claim_run_with_manifest_inputs(
            &mut store,
            "conn",
            &run,
            "attempt",
            "worker",
            now,
            policy,
            timeout,
            inputs.clone(),
        )
        .unwrap();
        crate::commit::finish_failed_run(
            &mut store,
            "conn",
            &run,
            "attempt",
            "worker",
            fence,
            now,
            crate::commit::TerminalStatus::Failed,
            Some("execution_failed"),
            timeout,
        )
        .unwrap();
    }
    let pointer: crate::commit::CommitPointer = serde_json::from_slice(
        &store
            .read("pipelines/conn/commit-pointer.json", timeout)
            .unwrap()
            .unwrap()
            .bytes,
    )
    .unwrap();
    assert!(pointer.archive_head.is_some());
    assert!(
        !pointer
            .terminal_outcomes
            .iter()
            .any(|reference| reference.path.contains("/run-0/"))
    );
    for prior in [
        prior_terminal(&mut store, "conn", "run-0", now).unwrap(),
        prior_terminal_snapshot(&mut store, "conn", "run-0").unwrap(),
    ] {
        match prior {
            Some(PriorRun::Terminal(manifest)) => {
                assert_eq!(manifest.run_id, "run-0");
                assert_eq!(manifest.status, crate::commit::TerminalStatus::Failed);
            }
            _ => panic!("archived run must resolve to its terminal status"),
        }
    }
    assert!(
        prior_terminal(&mut store, "conn", "run-new", now)
            .unwrap()
            .is_none()
    );
}

#[test]
fn a_concurrent_modification_reports_its_own_code() {
    let error = crate::commit::CommitError::ConcurrentModification;
    assert_eq!(safe_commit_error(&error), "commit_concurrent_modification");
    assert_eq!(
        safe_execution_error(&crate::execution::CommittedExecutionError::Commit(error)),
        "commit_concurrent_modification"
    );
    assert_eq!(
        RunFailure::Commit(error).safe_code(),
        "commit_concurrent_modification"
    );
    assert!(matches!(
        RunFailure::from(error),
        RunFailure::Execution("commit_concurrent_modification")
    ));
}

#[test]
fn a_cursor_state_over_its_limit_reports_its_own_code() {
    let error = crate::commit::CommitError::CursorStateTooLarge;
    assert_eq!(safe_commit_error(&error), "commit_cursor_state_too_large");
    assert_eq!(
        safe_execution_error(&crate::execution::CommittedExecutionError::Commit(error)),
        "commit_cursor_state_too_large"
    );
    assert_eq!(
        run_outcome_state(&Err(RunFailure::from(error))),
        ("failed", Some("commit_cursor_state_too_large"))
    );
}

#[test]
fn a_pointer_over_its_limit_reports_its_own_code() {
    let error = crate::commit::CommitError::PointerTooLarge;
    assert_eq!(safe_commit_error(&error), "commit_pointer_too_large");
    assert_eq!(
        safe_execution_error(&crate::execution::CommittedExecutionError::Commit(error)),
        "commit_pointer_too_large"
    );
    assert_eq!(
        run_outcome_state(&Err(RunFailure::from(error))),
        ("failed", Some("commit_pointer_too_large"))
    );
}

#[test]
fn every_other_commit_failure_keeps_commit_failed() {
    for error in [
        crate::commit::CommitError::InvalidPreparedOutput,
        crate::commit::CommitError::AppendIdentityMismatch,
        crate::commit::CommitError::SingleStreamRequired,
        crate::commit::CommitError::CursorIdentityMismatch,
        crate::commit::CommitError::RunAlreadyTerminal,
    ] {
        assert_eq!(safe_commit_error(&error), "commit_failed", "{error:?}");
        assert_eq!(distinct_commit_class(&error), None, "{error:?}");
    }
    // The codes the other classes had before stay as they were.
    assert_eq!(
        safe_commit_error(&crate::commit::CommitError::StoreFailure),
        "storage_failed"
    );
    assert_eq!(
        safe_commit_error(&crate::commit::CommitError::OutcomeUnknown),
        "commit_outcome_unknown"
    );
}

#[test]
fn the_error_class_is_a_closed_set() {
    assert_eq!(run_error_class(None), "none");
    for class in RUN_ERROR_CLASSES {
        assert_eq!(run_error_class(Some(class)), class);
    }
    // A code outside the list, a registered diagnostic code or any other text, is `other`.
    for code in [
        "RNL-DESTINATION-WRITE-CATALOG-INVALID",
        "orders/2026-12-14",
        "",
        "COMMIT_FAILED",
    ] {
        assert_eq!(run_error_class(Some(code)), "other", "{code:?}");
    }
    // Every code a commit error can report that has its own meaning is in the list.
    for error in [
        crate::commit::CommitError::ConcurrentModification,
        crate::commit::CommitError::CursorStateTooLarge,
        crate::commit::CommitError::PointerTooLarge,
        crate::commit::CommitError::StoreFailure,
        crate::commit::CommitError::OutcomeUnknown,
        crate::commit::CommitError::FencedOwner,
        crate::commit::CommitError::LeaseAlreadyHeld,
        crate::commit::CommitError::InvalidPointer,
        crate::commit::CommitError::StagingLimitExceeded,
        crate::commit::CommitError::InvalidPreparedOutput,
    ] {
        let code = safe_commit_error(&error);
        assert_eq!(run_error_class(Some(code)), code, "{error:?}");
    }
    let mut sorted = RUN_ERROR_CLASSES.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(
        sorted.len(),
        RUN_ERROR_CLASSES.len(),
        "no class is listed twice"
    );
}
