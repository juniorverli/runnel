//! The native path (the requests and the state of the native manifest), the reconciliation by
//! run (the reconciliation scenario) and the run limits reached in the middle of a stream (the
//! run-limits scenario).

use super::scenario::{BACKENDS, Backend, Fixture, Scenario};
use super::secrets::Evidence;
use super::source::{Phase, dataset};
use serde_json::Value;

/// The declared columns of the rows of the view of `scenario`, sorted by id.
fn view_rows(scenario: &Scenario) -> Vec<Value> {
    let store = scenario.store();
    let (_, pointer) = store.pointer(&scenario.connection).expect("a pointer");
    let mut rows = Vec::new();
    for object in pointer["streams"]["[null,\"items\"]"]["objects"]
        .as_array()
        .expect("view objects")
    {
        let (_, body) = &store.objects[object["path"].as_str().unwrap()];
        for row in runnel_formats::decode_parquet_records(body, 64 << 20, 1_000_000).unwrap() {
            // The declared columns; the decoder adds an empty `_runnel_data_json` of its own.
            rows.push(
                serde_json::json!({"id": row["id"], "name": row["name"], "updated_at": row["updated_at"]}),
            );
        }
    }
    rows.sort_by_key(|row| row["id"].as_i64());
    rows
}

/// The manifest the importer makes from the Airbyte form of the source sends the same requests,
/// writes the same 25 records and commits the same state as the native manifest.
#[cfg(feature = "airbyte-import")]
#[test]
fn the_imported_airbyte_source_sends_the_same_requests_and_commits_the_same_state() {
    for backend in BACKENDS {
        let mut results = Vec::new();
        for (name, fixture) in [
            ("path-native", Fixture::Native),
            ("path-imported", Fixture::Airbyte),
        ] {
            let scenario = Scenario::new(name, backend, fixture);
            let run = scenario.run_key("lote-1");
            run.assert_succeeded(&scenario.name);
            assert_eq!(run.records(), 25, "{backend:?} {name}");
            // The state without `identity`, which holds the hash of each manifest.
            let (_, pointer) = scenario.store().pointer(&scenario.connection).unwrap();
            let mut state = pointer["cursor_states"].clone();
            let stream = state["[null,\"items\"]"].as_object_mut().expect("a cursor");
            assert!(stream.remove("identity").is_some(), "{state}");
            results.push((scenario.source.requests(), view_rows(&scenario), state));
        }
        assert_eq!(results[0].0, results[1].0, "{backend:?}: requests");
        assert_eq!(results[0].1, results[1].1, "{backend:?}: records");
        assert_eq!(results[0].2, results[1].2, "{backend:?}: state");
    }
}

/// The native manifest sends the expected requests, writes the 25 records and commits the
/// expected state. (The comparison with the same source as an Airbyte manifest belongs to the
/// importer, not to the runtime: no loader reads that format.)
#[test]
fn the_native_path_sends_the_expected_requests_and_commits_the_expected_state() {
    for backend in BACKENDS {
        let scenario = Scenario::new("path-native", backend, Fixture::Native);
        let run = scenario.run_key("lote-1");
        run.assert_succeeded(&scenario.name);
        assert_eq!(run.records(), 25, "{backend:?} {}", scenario.name);
        let recon = scenario.recon(Phase::A);
        recon.assert_no_loss(&scenario.name);
        assert_eq!((recon.rows, recon.excess_rows), (25, 0));
        // The state without `identity`, which holds the hash of the manifest.
        let (_, pointer) = scenario.store().pointer(&scenario.connection).unwrap();
        let mut state = pointer["cursor_states"].clone();
        let stream = state["[null,\"items\"]"].as_object_mut().expect("a cursor");
        assert!(stream.remove("identity").is_some(), "{state}");
        let requests = scenario.source.requests();
        let rows = view_rows(&scenario);
        assert_eq!(
            requests,
            [
                "/api/v2/items?limit=10&offset=0&updated_since=2026-01-01",
                "/api/v2/items?limit=10&offset=10&updated_since=2026-01-01",
                "/api/v2/items?limit=10&offset=20&updated_since=2026-01-01",
            ],
            "{backend:?}"
        );
        let expected: Vec<Value> = dataset(Phase::A).into_values().collect();
        assert_eq!(rows, expected, "{backend:?}: records");
        // The cursor carries the one record at its value, by digest and count: the next run
        // reads that record again and does not write it again.
        let boundary = state["[null,\"items\"]"]
            .as_object_mut()
            .and_then(|stream| stream.remove("boundary_records"));
        let counts: Vec<Value> = boundary
            .as_ref()
            .and_then(Value::as_object)
            .map(|records| records.values().cloned().collect())
            .unwrap_or_default();
        assert_eq!(counts, [serde_json::json!(1)], "{backend:?}: {boundary:?}");
        assert_eq!(
            state,
            serde_json::json!({"[null,\"items\"]": {
                "kind": "datetime",
                "schema_version": 2,
                "sync_mode": "incremental",
                "value": "2026-01-26",
            }}),
            "{backend:?}"
        );
    }
}

/// `validate` and `run` over the native manifest, and every object the run writes,
/// name the source by its type. None of them holds the name of another product or the word
/// `adapter`.
#[test]
fn a_native_validate_and_run_and_what_they_write_name_no_adapter() {
    for backend in BACKENDS {
        let scenario = Scenario::new("vocabulary", backend, Fixture::Native);
        let context = format!("{backend:?}");
        let mut evidence = Evidence::default();

        let validate = scenario.exec(&[], &["validate", "--connection", "connection.yaml"]);
        assert_eq!(validate.exit, Some(0), "{context}: {validate:?}");
        assert!(
            validate.stdout.contains("Source type: api"),
            "{context}: {}",
            validate.stdout
        );
        evidence.add_outcome("validate", &validate);
        let report = scenario.exec(
            &[],
            &["validate", "--connection", "connection.yaml", "--json"],
        );
        assert_eq!(report.exit, Some(0), "{context}: {report:?}");
        assert_eq!(report.json()["source_type"], "api", "{context}");
        evidence.add_outcome("validate --json", &report);

        let run = scenario.run_key("lote-1");
        run.assert_succeeded(&context);
        assert_eq!(run.records(), 25, "{context}");
        evidence.add_outcome("run --json", &run);
        let plain = scenario.exec(
            &[],
            &[
                "run",
                "--connection",
                "connection.yaml",
                "--idempotency-key",
                "lote-1b",
            ],
        );
        assert_eq!(plain.exit, Some(0), "{context}: {plain:?}");
        evidence.add_outcome("run", &plain);

        evidence.add_files(&scenario.dir);
        evidence.add_store(&scenario);
        assert!(
            evidence.holds("\"source_type\":\"api\""),
            "{context}: no stored record names the source type"
        );
        evidence.assert_names_none_of(&["airbyte", "adapter"], &context);
    }
}

/// What each of the five runs of the reconciliation scenario leaves.
struct Step {
    key: &'static str,
    phase: Phase,
    reused: bool,
    cursor: &'static str,
    ids: usize,
    /// The run found nothing new.
    idle: bool,
    /// The repeated rows: only the old versions of ids 3 and 7, which `append` keeps. No run
    /// writes again the rows at the cursor value.
    excess: usize,
}

const STEPS: [Step; 5] = [
    Step {
        key: "lote-1",
        phase: Phase::A,
        reused: false,
        cursor: "2026-01-26",
        ids: 25,
        idle: false,
        excess: 0,
    },
    Step {
        key: "lote-1",
        phase: Phase::A,
        reused: true,
        cursor: "2026-01-26",
        ids: 25,
        idle: false,
        excess: 0,
    },
    Step {
        key: "lote-1b",
        phase: Phase::A,
        reused: false,
        cursor: "2026-01-26",
        ids: 25,
        idle: true,
        excess: 0,
    },
    Step {
        key: "lote-2",
        phase: Phase::B,
        reused: false,
        cursor: "2026-02-15",
        ids: 40,
        idle: false,
        excess: 2,
    },
    Step {
        key: "lote-2b",
        phase: Phase::B,
        reused: false,
        cursor: "2026-02-15",
        ids: 40,
        idle: true,
        excess: 2,
    },
];

/// The reconciliation scenario: first load, the same key again, the same batch with a new key, an
/// incremental run and the incremental run again, on each backend. No id is ever missing or
/// stale, the same key is reused without touching the source, a run with nothing new is idle, and
/// the only repeated rows are the old versions `append` keeps.
#[test]
fn five_runs_reconcile_by_id_on_each_backend_and_path() {
    for backend in BACKENDS {
        let scenario = Scenario::new("recon", backend, Fixture::Native);
        for (index, step) in STEPS.iter().enumerate() {
            let context = format!("{backend:?} Native run {}", index + 1);
            scenario.source.set_phase(step.phase);
            let requests = scenario.source.request_count();
            let run = scenario.run_key(step.key);
            run.assert_succeeded(&context);
            assert_eq!(run.reused(), step.reused, "{context}");
            if step.reused {
                assert_eq!(scenario.source.request_count(), requests, "{context}");
                assert_eq!(run.records(), 25, "{context}: the recorded result");
            }
            let recon = scenario.recon(step.phase);
            recon.assert_no_loss(&context);
            assert_eq!(recon.cursor.as_deref(), Some(step.cursor), "{context}");
            assert_eq!(recon.distinct_ids, step.ids, "{context}");
            assert_eq!(run.idle(), step.idle, "{context}: {run:?}");
            assert_eq!(recon.excess_rows, step.excess, "{context}: {recon:?}");
            assert!(recon.orphans.is_empty(), "{context}: {recon:?}");
            assert!(!recon.active, "{context}: the lease is free");
        }
        // `append` keeps the old versions of ids 3 and 7 beside the new ones.
        let recon = scenario.recon(Phase::B);
        assert_eq!(recon.duplicates.get(&3), Some(&2), "{recon:?}");
        assert_eq!(recon.duplicates.get(&7), Some(&2), "{recon:?}");
    }
}

/// Runs 3 and 5 of the reconciliation scenario find nothing new, end
/// idle and write no object; the view has 25 and then 42 rows (40 ids plus the old versions of
/// ids 3 and 7).
#[test]
fn open_a_run_with_no_new_data_is_idle_and_repeats_no_row() {
    for backend in BACKENDS {
        let scenario = Scenario::new("idle-run", backend, Fixture::Native);
        let context = format!("{backend:?} Native");
        scenario.run_key("lote-1").assert_succeeded(&context);
        let third = scenario.run_key("lote-1b");
        third.assert_succeeded(&context);
        assert!(third.idle(), "{context}: {third:?}");
        assert_eq!(third.output_objects(), 0, "{context}: {third:?}");
        let recon = scenario.recon(Phase::A);
        assert_eq!((recon.view_objects, recon.rows), (1, 25), "{context}");
        scenario.source.set_phase(Phase::B);
        scenario.run_key("lote-2").assert_succeeded(&context);
        let fifth = scenario.run_key("lote-2b");
        fifth.assert_succeeded(&context);
        assert!(fifth.idle(), "{context}: {fifth:?}");
        assert_eq!(fifth.output_objects(), 0, "{context}: {fifth:?}");
        let recon = scenario.recon(Phase::B);
        recon.assert_no_loss(&context);
        assert_eq!((recon.view_objects, recon.rows), (2, 42), "{context}");
    }
}

/// The growth half of the growth scenario: scheduled runs with no new data
/// leave one object in the view. The original run used 300; 12 show the same growth.
#[test]
fn open_runs_with_no_new_data_leave_one_object_in_the_view() {
    for backend in BACKENDS {
        let scenario = Scenario::new("idle-growth", backend, Fixture::Native);
        for run in 1..=12 {
            scenario
                .run_key(&format!("s{run}"))
                .assert_succeeded(&format!("{backend:?} run {run}"));
        }
        let recon = scenario.recon(Phase::A);
        recon.assert_no_loss(&format!("{backend:?}"));
        assert_eq!(
            (recon.view_objects, recon.rows),
            (1, 25),
            "{backend:?}: {recon:?}"
        );
    }
}

/// The run-limits scenario: a run limit reached in the middle of a stream, with the source out of
/// cursor order (phase B from the start: id 3 carries 2026-02-10 on the first page). The run
/// fails with exit 3 and commits neither data nor cursor; the next run completes.
#[test]
fn a_run_limit_reached_mid_stream_commits_no_partial_data() {
    for limit in [
        "--max-pages=1",
        "--max-records=12",
        "--max-requests=2",
        "--max-total-bytes=700",
    ] {
        let scenario = Scenario::new("limit", Backend::Local, Fixture::Native);
        scenario.source.set_phase(Phase::B);
        let run = scenario.run(&[limit]);
        assert_eq!(run.exit, Some(3), "{limit}: {run:?}");
        let recon = scenario.recon(Phase::B);
        assert_eq!(
            (recon.rows, recon.cursor.as_deref(), recon.view_objects),
            (0, None, 0),
            "{limit}: {recon:?}"
        );
        scenario.run(&[]).assert_succeeded(limit);
        let recon = scenario.recon(Phase::B);
        recon.assert_no_loss(limit);
        assert_eq!(
            (recon.rows, recon.cursor.as_deref()),
            (40, Some("2026-02-15")),
            "{limit}"
        );
    }
}

/// The run-limits scenario, the deadline: a 20 s run deadline against a source that takes 9 s a page.
#[test]
#[ignore = "full profile: a 20 s run deadline"]
fn full_a_run_deadline_reached_mid_stream_commits_no_partial_data() {
    let scenario = Scenario::new("limit-deadline", Backend::Local, Fixture::Native);
    scenario.source.set_phase(Phase::B);
    scenario.source.delay(9000);
    let run = scenario.run(&["--deadline-seconds=20"]);
    assert_eq!(run.exit, Some(3), "{run:?}");
    scenario.source.delay(0);
    let recon = scenario.recon(Phase::B);
    assert_eq!(
        (recon.rows, recon.cursor.as_deref()),
        (0, None),
        "{recon:?}"
    );
    scenario.run(&[]).assert_succeeded("after the deadline");
    scenario
        .recon(Phase::B)
        .assert_no_loss("after the deadline");
}
