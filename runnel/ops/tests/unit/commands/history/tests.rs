use super::*;
use crate::tests::Store;
use clap::Parser;
use runnel_core::{
    commit::{ArchiveRef, CommitPointer, HistoryReadFailure, POINTER_SCHEMA_VERSION_ARCHIVED},
    execution::NeverCancelled,
};

#[test]
fn audit_cli_requires_pipeline_and_refuses_removed_flags() {
    assert!(crate::Cli::try_parse_from(["runnel-ops", "history", "audit"]).is_err());
    assert!(
        crate::Cli::try_parse_from([
            "runnel-ops",
            "history",
            "audit",
            "--pipeline-id",
            "conn",
            "--pipeline",
            "conn.yaml",
        ])
        .is_err()
    );
    assert!(
        crate::Cli::try_parse_from([
            "runnel-ops",
            "history",
            "audit",
            "--database",
            "x.duckdb",
            "--json"
        ])
        .is_err()
    );
    assert!(
        crate::Cli::try_parse_from([
            "runnel-ops",
            "history",
            "audit",
            "--pipeline",
            "conn.yaml",
            "--json"
        ])
        .is_ok()
    );
}

#[test]
fn audit_projects_complete_empty_pointer_and_missing_chain_safely() {
    let mut control = Store::default();
    let timeout = Duration::from_secs(1);
    assert_eq!(
        audit_with(&mut control, "conn", timeout, &NeverCancelled),
        (1, serde_json::json!({"code":"pipeline_not_found"}))
    );
    let mut pointer = CommitPointer::empty();
    control
        .create_immutable(
            "pipelines/conn/commit-pointer.json",
            serde_json::to_vec(&pointer).unwrap(),
            timeout,
        )
        .unwrap();
    let (code, report) = audit_with(&mut control, "conn", timeout, &NeverCancelled);
    assert_eq!(code, 0);
    assert_eq!(report["segments_verified"], 0);
    pointer.schema_version = POINTER_SCHEMA_VERSION_ARCHIVED;
    pointer.archive_head = Some(ArchiveRef {
        path: format!("pipelines/conn/pointer-archive/1-{}.json", "0".repeat(64)),
        generation: 4,
        sha256: "0".repeat(64),
        bytes: 30,
        sequence: 1,
    });
    let current = control
        .read("pipelines/conn/commit-pointer.json", timeout)
        .unwrap()
        .unwrap();
    control
        .compare_and_swap(
            "pipelines/conn/commit-pointer.json",
            Some(current.generation),
            serde_json::to_vec(&pointer).unwrap(),
            timeout,
        )
        .unwrap();
    let (code, report) = audit_with(&mut control, "conn", timeout, &NeverCancelled);
    assert_eq!(code, 2);
    assert_eq!(report["code"], "control_state_invalid");
    assert_eq!(report["history_error"]["segment_sequence"], 1);
    assert_eq!(
        report["history_error"]["failure"],
        serde_json::json!(HistoryReadFailure::InvalidSegment)
    );
}

const POINTER_PATH: &str = "pipelines/conn/commit-pointer.json";

/// A pipeline whose oldest outcomes live in one archive segment, written before the run index:
/// version 2 and no index.
fn unindexed_control() -> Store {
    let timeout = Duration::from_secs(10);
    let mut control = Store::default();
    let mut pointer = CommitPointer::empty();
    for index in 0..=runnel_core::commit::INLINE_TERMINAL_OUTCOMES_MAX {
        pointer
            .terminal_outcomes
            .push(runnel_core::commit::ObjectRef {
                path: format!("outcomes/conn/run-{index}/attempt.json"),
                generation: 1,
                sha256: "a".repeat(64),
                bytes: 10,
                records: 0,
            });
    }
    runnel_core::commit::archive_overflow(&mut control, "conn", &mut pointer, timeout).unwrap();
    pointer.run_index = None;
    pointer.schema_version = POINTER_SCHEMA_VERSION_ARCHIVED;
    control
        .create_immutable(POINTER_PATH, serde_json::to_vec(&pointer).unwrap(), timeout)
        .unwrap();
    control
}

fn stored_pointer(control: &mut Store) -> CommitPointer {
    let object = control
        .read(POINTER_PATH, Duration::from_secs(1))
        .unwrap()
        .unwrap();
    runnel_core::commit::decode_pointer(&object.bytes).unwrap()
}

#[test]
fn index_cli_takes_pipeline_and_an_optional_remove() {
    for args in [
        &["runnel-ops", "history", "index"][..],
        &[
            "runnel-ops",
            "history",
            "index",
            "--pipeline-id",
            "conn",
            "--pipeline",
            "conn.yaml",
        ][..],
        &["runnel-ops", "history", "index", "--database", "x.duckdb"][..],
    ] {
        assert!(crate::Cli::try_parse_from(args).is_err(), "{args:?}");
    }
    for args in [
        &["runnel-ops", "history", "index", "--pipeline", "conn.yaml"][..],
        &[
            "runnel-ops",
            "history",
            "index",
            "--pipeline",
            "conn.yaml",
            "--remove",
            "--json",
            "--timeout-seconds",
            "30",
        ][..],
    ] {
        assert!(crate::Cli::try_parse_from(args).is_ok(), "{args:?}");
    }
}

#[test]
fn index_builds_the_run_index_once_and_then_finds_it_current() {
    let mut control = unindexed_control();
    let timeout = Duration::from_secs(60);
    let (code, report) = index_with(
        &mut control,
        "conn",
        IndexMode::Build,
        timeout,
        &NeverCancelled,
    );
    assert_eq!(code, 0, "{report}");
    assert_eq!(report["status"], "indexed");
    assert_eq!(report["covers_through_sequence"], 1);
    assert_eq!(report["segments_verified"], 1);
    assert_eq!(
        report["pointer_schema_version"],
        runnel_core::commit::POINTER_SCHEMA_VERSION_RUN_INDEX
    );
    let pointer = stored_pointer(&mut control);
    assert_eq!(
        pointer.run_index.unwrap().covers_through_sequence,
        pointer.archive_head.unwrap().sequence
    );
    assert!(index_summary(&report).starts_with("Run index built over archive segments 1 to 1"));
    let (code, again) = index_with(
        &mut control,
        "conn",
        IndexMode::Build,
        timeout,
        &NeverCancelled,
    );
    assert_eq!(code, 0);
    assert_eq!(again["status"], "current");
    assert_eq!(again["pointer_generation"], report["pointer_generation"]);
}

#[test]
fn index_remove_writes_the_pointer_back_at_version_8() {
    let mut control = unindexed_control();
    let timeout = Duration::from_secs(60);
    assert_eq!(
        index_with(
            &mut control,
            "conn",
            IndexMode::Build,
            timeout,
            &NeverCancelled
        )
        .0,
        0
    );
    let (code, report) = index_with(
        &mut control,
        "conn",
        IndexMode::Remove,
        timeout,
        &NeverCancelled,
    );
    assert_eq!(code, 0, "{report}");
    assert_eq!(report["status"], "removed");
    assert_eq!(
        report["pointer_schema_version"],
        runnel_core::commit::POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE
    );
    assert_eq!(report["covers_through_sequence"], serde_json::Value::Null);
    let pointer = stored_pointer(&mut control);
    assert_eq!(pointer.run_index, None);
    assert_eq!(
        pointer.schema_version,
        runnel_core::commit::POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE
    );
    let (code, again) = index_with(
        &mut control,
        "conn",
        IndexMode::Remove,
        timeout,
        &NeverCancelled,
    );
    assert_eq!(code, 0);
    assert_eq!(again["status"], "not_indexed");
    assert!(index_summary(&again).starts_with("The pointer has no run index to remove"));
}

#[test]
fn index_refuses_a_held_lease_and_reports_a_missing_pipeline() {
    let timeout = Duration::from_secs(60);
    let mut missing = Store::default();
    assert_eq!(
        index_with(
            &mut missing,
            "conn",
            IndexMode::Build,
            timeout,
            &NeverCancelled
        ),
        (1, serde_json::json!({"code":"pipeline_not_found"}))
    );
    let mut control = unindexed_control();
    let mut pointer = stored_pointer(&mut control);
    pointer.fencing_epoch = 1;
    pointer.active_run = Some(runnel_core::commit::ActiveRun {
        repair_id: None,
        source_schema_observations: Default::default(),
        run_id: "holder".into(),
        attempt_id: "attempt".into(),
        owner: "worker".into(),
        fence: 1,
        lease_deadline: chrono::Utc::now() + chrono::Duration::minutes(5),
        created_at: Some(chrono::Utc::now()),
        manifest_inputs: Default::default(),
        cursor_boundaries: Default::default(),
        resolved_secret_versions: Default::default(),
    });
    let current = control
        .read(POINTER_PATH, timeout)
        .unwrap()
        .unwrap()
        .generation;
    control
        .compare_and_swap(
            POINTER_PATH,
            Some(current),
            serde_json::to_vec(&pointer).unwrap(),
            timeout,
        )
        .unwrap();
    for remove in [false, true] {
        let mode = if remove {
            IndexMode::Remove
        } else {
            IndexMode::Build
        };
        assert_eq!(
            index_with(&mut control, "conn", mode, timeout, &NeverCancelled),
            (2, serde_json::json!({"code":"pipeline_active"}))
        );
    }
    assert_eq!(stored_pointer(&mut control), pointer);
}

fn collect_args(extra: &[&str]) -> Result<crate::Cli, clap::Error> {
    let mut args = vec!["runnel-ops", "history", "index", "--pipeline", "conn.yaml"];
    args.extend_from_slice(extra);
    crate::Cli::try_parse_from(args)
}

fn index_args(cli: crate::Cli) -> HistoryIndexArgs {
    match cli.command {
        crate::Command::History(HistoryArgs {
            command: HistoryCommand::Index(args),
        }) => args,
        _ => panic!("not history index"),
    }
}

#[test]
fn collect_flags_need_collect_and_never_meet_remove() {
    assert!(collect_args(&["--collect"]).is_ok());
    assert!(collect_args(&["--collect", "--apply", "--max-deletes", "5"]).is_ok());
    for refused in [
        &["--apply"][..],
        &["--min-age-hours", "48"][..],
        &["--max-deletes", "5"][..],
        &["--collect", "--remove"][..],
    ] {
        assert!(collect_args(refused).is_err(), "{refused:?}");
    }
    let args = index_args(collect_args(&["--collect"]).unwrap());
    // A dry run by default: 24 hours, a one-hour lease, 1,000 deletions, 200,000 listed objects.
    let options = collect_options(&args).unwrap();
    assert!(!options.apply);
    assert_eq!(options.min_age, Duration::from_secs(24 * 3600));
    assert_eq!(options.lease_ttl, Duration::from_secs(3600));
    assert_eq!((options.max_deletes, options.max_listed), (1000, 200_000));
    assert!(
        collect_options(&index_args(
            collect_args(&["--collect", "--apply"]).unwrap()
        ))
        .unwrap()
        .apply
    );
}

#[test]
fn collect_scope_refuses_an_age_below_twice_the_claim_deadline_plus_the_lease() {
    // One hour against a one-hour lease: 3,600 s is less than 20 s + 3,600 s.
    let args = index_args(collect_args(&["--collect", "--min-age-hours", "1"]).unwrap());
    assert!(collect_options(&args).is_err());
    // A shorter lease makes room for it.
    let args = index_args(
        collect_args(&[
            "--collect",
            "--min-age-hours",
            "1",
            "--lease-ttl-seconds",
            "90",
        ])
        .unwrap(),
    );
    assert!(collect_options(&args).is_ok());
    for flags in [
        &["--min-age-hours", "0"][..],
        &["--min-age-hours", "8761"][..],
        &["--lease-ttl-seconds", "0"][..],
        &["--max-deletes", "0"][..],
        &["--max-objects", "0"][..],
    ] {
        let mut all = vec!["--collect"];
        all.extend_from_slice(flags);
        assert!(
            collect_options(&index_args(collect_args(&all).unwrap())).is_err(),
            "{flags:?}"
        );
    }
}

const PREFIX: &str = "pipelines/conn/run-index/";

/// A pipeline archived in `batches` batches, so its index has been rewritten `batches` times,
/// every object written three days ago.
fn generations_control(batches: usize) -> Store {
    let timeout = Duration::from_secs(10);
    let control = Store::default();
    control.set_clock(chrono::Utc::now() - chrono::Duration::days(3));
    let mut control = control;
    // Archiving must only write: the batch writer collects the generation two back once a lease
    // has been claimed anywhere in the process, and the tests below collect it themselves.
    control.pause_collection(true);
    let mut pointer = CommitPointer::empty();
    for batch in 0..batches {
        for index in 0..=runnel_core::commit::INLINE_TERMINAL_OUTCOMES_MAX {
            pointer
                .terminal_outcomes
                .push(runnel_core::commit::ObjectRef {
                    path: format!("outcomes/conn/run-{batch}-{index}/attempt.json"),
                    generation: 1,
                    sha256: "a".repeat(64),
                    bytes: 10,
                    records: 0,
                });
        }
        runnel_core::commit::archive_overflow(&mut control, "conn", &mut pointer, timeout).unwrap();
    }
    control
        .create_immutable(POINTER_PATH, serde_json::to_vec(&pointer).unwrap(), timeout)
        .unwrap();
    control.pause_collection(false);
    control
}

fn collect_mode(apply: bool) -> IndexMode {
    IndexMode::Collect(CollectOptions {
        min_age: Duration::from_secs(24 * 3600),
        lease_ttl: Duration::from_secs(90),
        apply,
        max_deletes: 1000,
        max_listed: 100_000,
    })
}

#[test]
fn collect_is_a_dry_run_until_apply_and_then_leaves_what_the_pointer_reaches() {
    let mut control = generations_control(4);
    let timeout = Duration::from_secs(60);
    let stored = control.paths(PREFIX);
    let (code, report) = index_with(
        &mut control,
        "conn",
        collect_mode(false),
        timeout,
        &NeverCancelled,
    );
    assert_eq!(code, 0, "{report}");
    assert_eq!(report["applied"], false);
    let eligible = report["eligible_objects"].as_u64().unwrap();
    let reachable = report["reachable_objects"].as_u64().unwrap();
    assert!(eligible > 0 && report["eligible_bytes"].as_u64().unwrap() > 0);
    assert_eq!(stored.len() as u64, eligible + reachable);
    assert_eq!(report["deleted_objects"], 0);
    assert_eq!(control.paths(PREFIX), stored);
    assert!(control.deleted().is_empty());
    assert!(index_summary(&report).starts_with("Dry run: "));
    assert!(index_summary(&report).ends_with("Run again with --apply to delete."));

    let (code, report) = index_with(
        &mut control,
        "conn",
        collect_mode(true),
        timeout,
        &NeverCancelled,
    );
    assert_eq!(code, 0, "{report}");
    assert_eq!(report["deleted_objects"].as_u64().unwrap(), eligible);
    assert_eq!(report["remaining_objects"], 0);
    assert_eq!(control.paths(PREFIX).len() as u64, reachable);
    assert!(index_summary(&report).starts_with(&format!("Deleted {eligible} of {eligible}")));
    // The pointer still names an index that is all there.
    let pointer = stored_pointer(&mut control);
    assert!(
        control
            .paths(PREFIX)
            .contains(&pointer.run_index.unwrap().path)
    );
    let (_, again) = index_with(
        &mut control,
        "conn",
        collect_mode(true),
        timeout,
        &NeverCancelled,
    );
    assert_eq!(again["eligible_objects"], 0);
}

#[test]
fn collect_refuses_an_old_pointer_an_unreadable_one_and_a_store_that_cannot_collect() {
    let timeout = Duration::from_secs(60);
    let mut control = generations_control(3);
    let stored = control.paths(PREFIX);
    let mut pointer = stored_pointer(&mut control);
    pointer.run_index = None;
    pointer.schema_version = runnel_core::commit::POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE;
    let current = control
        .read(POINTER_PATH, timeout)
        .unwrap()
        .unwrap()
        .generation;
    control
        .compare_and_swap(
            POINTER_PATH,
            Some(current),
            serde_json::to_vec(&pointer).unwrap(),
            timeout,
        )
        .unwrap();
    assert_eq!(
        index_with(
            &mut control,
            "conn",
            collect_mode(true),
            timeout,
            &NeverCancelled
        ),
        (2, serde_json::json!({"code":"run_index_unavailable"}))
    );
    let current = control
        .read(POINTER_PATH, timeout)
        .unwrap()
        .unwrap()
        .generation;
    control
        .compare_and_swap(POINTER_PATH, Some(current), b"{broken".to_vec(), timeout)
        .unwrap();
    assert_eq!(
        index_with(
            &mut control,
            "conn",
            collect_mode(true),
            timeout,
            &NeverCancelled
        ),
        (2, serde_json::json!({"code":"control_state_invalid"}))
    );
    assert_eq!(control.paths(PREFIX), stored);
    assert!(control.deleted().is_empty());
    assert_eq!(
        index_with(
            &mut Store::default(),
            "conn",
            collect_mode(true),
            timeout,
            &NeverCancelled
        ),
        (1, serde_json::json!({"code":"pipeline_not_found"}))
    );
    let mut cannot = CannotCollect(Store::default());
    let (code, value) = index_with(
        &mut cannot,
        "conn",
        collect_mode(true),
        timeout,
        &NeverCancelled,
    );
    assert_eq!(
        (code, value["code"].clone()),
        (2, "collection_unsupported".into())
    );
}

/// A store that reads and writes like `Store` but cannot list or delete, as the DuckDB control
/// store cannot.
struct CannotCollect(Store);

impl CommitControlPort for CannotCollect {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<runnel_core::commit::VersionedObject>, runnel_core::commit::CommitError>
    {
        self.0.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, runnel_core::commit::CommitError> {
        self.0.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<runnel_core::commit::CasResult, runnel_core::commit::CommitError> {
        self.0.compare_and_swap(path, expected, bytes, timeout)
    }
}
