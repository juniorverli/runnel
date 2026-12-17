#![allow(dead_code, unused_imports)]
use super::*;

#[test]
fn state_reset_handler_rejects_missing_or_mismatched_confirmation_before_operation() {
    for confirmation in [None, Some("wrong")] {
        let args = ResetStateArgs {
            pipeline: "approved.yaml".into(),
            stream_key: "items".into(),
            confirm: confirmation.map(str::to_owned),
        };
        let called = std::cell::Cell::new(false);
        assert_eq!(
            reset_state_with(&args, || {
                called.set(true);
                Err("unexpected_reset".into())
            }),
            Err("RNL-STATE-RESET-CONFIRMATION-REQUIRED".into())
        );
        assert!(!called.get());
    }
}

#[test]
fn reset_failure_names_the_missing_feature_of_a_compiled_out_destination() {
    let message = "Destination type absent is not compiled into this build; rebuild with the Cargo feature `absent`.";
    assert_eq!(
        state_commit_error(&runnel_core::commit::CommitError::AdapterNotCompiled(
            message
        )),
        format!("RNL-TYPE-NOT-COMPILED: {message}")
    );
    assert_eq!(
        state_commit_error(&runnel_core::commit::CommitError::StoreFailure),
        "storage_failed"
    );
}

fn receipt_with(
    cleared: Option<runnel_core::commit::StateResetCleared>,
) -> runnel_core::commit::StateResetReceipt {
    runnel_core::commit::StateResetReceipt {
        pointer_generation: 7,
        audit: runnel_core::commit::StateResetAudit {
            schema_version: 1,
            pipeline_id: "orders-prod".into(),
            stream_key: r#"[null,"items"]"#.into(),
            reset_id: "reset-1".into(),
            reset_at: chrono::Utc::now(),
        },
        cleared,
    }
}

#[test]
fn reset_report_names_the_cursor_and_the_released_identity() {
    let identity = runnel_core::mapping::OutputIdentity {
        schema: "a".repeat(64),
        format: "b".repeat(64),
    };
    let lines = reset_report(&receipt_with(Some(
        runnel_core::commit::StateResetCleared {
            cursor: true,
            external_table: false,
            identity: Some(identity),
        },
    )));
    assert_eq!(
        lines,
        vec![
            "Cursor reset committed at pointer generation 7 (audit ID: reset-1).".to_owned(),
            "Cleared cursor checkpoint: yes.".to_owned(),
            "Cleared external table reference: no.".to_owned(),
            format!(
                "Released stream identity: schema {}, format {}. The next commit adopts a successor identity only when its columns are unchanged.",
                "a".repeat(64),
                "b".repeat(64)
            ),
        ]
    );
}

#[test]
fn reset_report_says_when_no_identity_or_nothing_was_cleared() {
    let without_view = reset_report(&receipt_with(Some(
        runnel_core::commit::StateResetCleared {
            cursor: false,
            external_table: true,
            identity: None,
        },
    )));
    assert_eq!(without_view[2], "Cleared external table reference: yes.");
    assert_eq!(
        without_view[3],
        "Released stream identity: none (the stream has no committed view)."
    );
    let replayed = reset_report(&receipt_with(None));
    assert_eq!(replayed.len(), 2);
    assert!(replayed[1].starts_with("Reset was already applied"));
}
