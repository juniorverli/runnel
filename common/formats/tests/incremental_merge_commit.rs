//! Commit-level tests for incremental `append_deduped` by-key merge (`incremental_merge: true`).
use runnel_core::{
    commit::*,
    date_partitioning,
    execution::{DestinationFormat, ExecutionError, NeverCancelled, ObjectPort},
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

#[allow(dead_code)]
#[path = "date_partitioning/support.rs"]
mod support;
use support::*;
#[allow(dead_code)]
#[path = "date_partitioning/execution.rs"]
mod execution;
use execution::*;

fn incremental_project(label: &str, incremental_merge: bool) -> Project {
    let mut project = Project::new(label, "parquet", "append_deduped", true, false);
    project
        .destination
        .as_object_mut()
        .unwrap()
        .remove("date_partitioning");
    project.destination["incremental_merge"] = json!(incremental_merge);
    project
}

fn logical_rows(store: &mut Store) -> BTreeMap<u64, (u64, String)> {
    let mut rows = BTreeMap::new();
    for value in visible_rows(store, DestinationFormat::Parquet) {
        let id = value["id"].as_u64().unwrap();
        let revision = value["revision"].as_u64().unwrap();
        let name = value["name"].as_str().unwrap_or_default().to_owned();
        assert!(
            rows.insert(id, (revision, name)).is_none(),
            "duplicate primary key {id} in committed view"
        );
    }
    rows
}

#[test]
fn new_keys_replace_only_touched_object_and_an_unchanged_run_commits_no_rows() {
    let project = incremental_project("incr-basic", true);
    let loaded = project.load().unwrap();
    let mut store = Store::new("incr-basic");

    // Run 1: initial batch of two keys split across two objects (part_records = 1).
    let (m1, _) = run_parts(
        &loaded,
        &mut store,
        ("r1", "a1"),
        &mut Http::rows(vec![
            json!({"id": 1, "revision": 10, "modified": "2026-11-01T00:00:00Z", "name": "a"}),
            json!({"id": 2, "revision": 10, "modified": "2026-11-01T00:00:00Z", "name": "b"}),
        ]),
        &mut Time::new("2026-11-01T01:00:00Z"),
        &NeverCancelled,
        1,
    )
    .unwrap();
    assert_eq!(m1.status, TerminalStatus::Succeeded);
    let view1 = store.visible().objects;
    assert_eq!(view1.len(), 2);

    // Run 2: only new key (id=3) -> keeps view1[0] and view1[1] by reference, appends 1 new object.
    let (m2, _) = run_parts(
        &loaded,
        &mut store,
        ("r2", "a1"),
        &mut Http::rows(vec![
            json!({"id": 3, "revision": 11, "modified": "2026-11-01T00:00:00Z", "name": "c"}),
        ]),
        &mut Time::new("2026-11-01T02:00:00Z"),
        &NeverCancelled,
        1,
    )
    .unwrap();
    assert_eq!(m2.status, TerminalStatus::Succeeded);
    let view2 = store.visible().objects;
    assert_eq!(view2.len(), 3);
    assert_eq!(view2[0], view1[0]);
    assert_eq!(view2[1], view1[1]);
    let ptr2 = store.pointer();
    assert_eq!(
        ptr2.history.last().unwrap().objects,
        vec![view2[2].clone()],
        "history records only newly staged object"
    );

    // Run 3: update only id=2 -> view2[0] and view2[2] are kept untouched, only view2[1] is replaced.
    let (m3, _) = run_parts(
        &loaded,
        &mut store,
        ("r3", "a1"),
        &mut Http::rows(vec![
            json!({"id": 2, "revision": 12, "modified": "2026-11-01T00:00:00Z", "name": "b2"}),
        ]),
        &mut Time::new("2026-11-01T03:00:00Z"),
        &NeverCancelled,
        1,
    )
    .unwrap();
    assert_eq!(m3.status, TerminalStatus::Succeeded);
    let view3 = store.visible().objects;
    assert_eq!(view3.len(), 3);
    assert_eq!(view3[0], view2[0]);
    assert_eq!(view3[1], view2[2]);
    assert_ne!(view3[2], view2[1]);
    assert_eq!(
        logical_rows(&mut store),
        BTreeMap::from([
            (1, (10, "a".to_owned())),
            (2, (12, "b2".to_owned())),
            (3, (11, "c".to_owned())),
        ])
    );

    // Run 4: unchanged (0 rows) -> control columns reserve a metadata generation before reading,
    // so the empty run records a 0-row commit without changing the stream view.
    let before = store.pointer();
    let (m4, reused) = run_parts(
        &loaded,
        &mut store,
        ("r4", "a1"),
        &mut Http::rows(vec![]),
        &mut Time::new("2026-11-01T04:00:00Z"),
        &NeverCancelled,
        1,
    )
    .unwrap();
    assert!(!reused);
    assert_eq!(m4.counts.records, 0);
    assert_eq!(store.pointer().streams, before.streams);
}

#[test]
fn concurrent_view_move_refuses_stale_kept_ref_and_commits_nothing() {
    /// Intercepts the commit CAS call to inject a concurrent view replacement before the commit lands.
    #[derive(Clone)]
    struct RacingStore {
        inner: Store,
        connection_id: String,
        armed: Arc<std::sync::atomic::AtomicBool>,
        raced: Arc<std::sync::atomic::AtomicBool>,
    }

    impl runnel_core::execution::ObjectPort for RacingStore {
        fn put(
            &mut self,
            path: &str,
            data: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, runnel_core::execution::ExecutionError> {
            self.inner.put(path, data, timeout)
        }
    }

    impl CommitControlPort for RacingStore {
        fn read(
            &mut self,
            path: &str,
            timeout: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            self.inner.read(path, timeout)
        }
        fn create_immutable(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, CommitError> {
            self.inner.create_immutable(path, bytes, timeout)
        }
        fn compare_and_swap(
            &mut self,
            path: &str,
            expected: Option<u64>,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<CasResult, CommitError> {
            use std::sync::atomic::Ordering;
            // On the commit pointer CAS (after the run staged its new object and prepared kept_objects),
            // let a concurrent full rewrite replace the stream view under the run.
            if path.ends_with("/commit-pointer.json")
                && let Ok(parsed) = serde_json::from_slice::<CommitPointer>(&bytes)
                && parsed.active_run.is_none()
                && self.armed.swap(false, Ordering::SeqCst)
            {
                let mut current = self.inner.pointer();
                let mut replacement = current.streams[STREAM].clone();
                let obj_bytes = b"concurrent-replacement".to_vec();
                let replacement_path = format!(
                    "staging/{}/concurrent/a1/part-0.parquet",
                    self.connection_id
                );
                let obj_gen = self
                    .inner
                    .create_immutable(&replacement_path, obj_bytes.clone(), timeout)
                    .unwrap();
                use sha2::{Digest, Sha256};
                let replacement_ref = ObjectRef {
                    path: replacement_path,
                    generation: obj_gen,
                    bytes: obj_bytes.len() as u64,
                    records: 1,
                    sha256: hex::encode(Sha256::digest(&obj_bytes)),
                };
                replacement.objects = vec![replacement_ref];
                current.streams.insert(STREAM.into(), replacement);
                let cur_obj = self.inner.read(path, timeout).unwrap().unwrap();
                assert!(matches!(
                    self.inner
                        .compare_and_swap(
                            path,
                            Some(cur_obj.generation),
                            serde_json::to_vec(&current).unwrap(),
                            timeout
                        )
                        .unwrap(),
                    CasResult::Written { .. }
                ));
                self.raced.store(true, Ordering::SeqCst);
            }
            self.inner.compare_and_swap(path, expected, bytes, timeout)
        }
        fn verify_output(
            &mut self,
            reference: &ObjectRef,
            timeout: Duration,
        ) -> Result<(), CommitError> {
            self.inner.verify_output(reference, timeout)
        }
        fn read_output(
            &mut self,
            reference: &ObjectRef,
            max_bytes: usize,
            timeout: Duration,
        ) -> Result<Vec<u8>, CommitError> {
            self.inner.read_output(reference, max_bytes, timeout)
        }
    }

    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let project = incremental_project("incr-race", true);
    let loaded = project.load().unwrap();
    let mut store = Store::new("incr-race");

    // Seed two keys across two objects so the next run keeps object 0 by reference.
    run_parts(
        &loaded,
        &mut store,
        ("seed", "a1"),
        &mut Http::rows(vec![
            json!({"id": 1, "revision": 1, "modified": "2026-11-01T00:00:00Z", "name": "k1"}),
            json!({"id": 2, "revision": 1, "modified": "2026-11-01T00:00:00Z", "name": "k2"}),
        ]),
        &mut Time::new("2026-11-01T01:00:00Z"),
        &NeverCancelled,
        1,
    )
    .unwrap();

    let mut racing = RacingStore {
        inner: store.clone(),
        connection_id: loaded.connection_id.clone(),
        armed: Arc::new(AtomicBool::new(true)),
        raced: Arc::new(AtomicBool::new(false)),
    };
    let (manifest, reused) = run_parts(
        &loaded,
        &mut racing,
        ("r2", "a1"),
        &mut Http::rows(vec![
            json!({"id": 3, "revision": 2, "modified": "2026-11-01T00:00:00Z", "name": "k3"}),
        ]),
        &mut Time::new("2026-11-01T02:00:00Z"),
        &NeverCancelled,
        1,
    )
    .unwrap();
    assert!(!reused);
    assert!(racing.raced.load(Ordering::SeqCst));
    assert_eq!(manifest.status, TerminalStatus::Failed);
    assert_eq!(manifest.safe_error_code.as_deref(), Some("commit_failed"));
    assert_eq!(manifest.counts.output_objects, 0);
    let view_after = store.visible().objects;
    assert_eq!(view_after.len(), 1);
    assert!(
        view_after[0].path.contains("/concurrent/"),
        "concurrent view stays intact and stale run committed nothing"
    );
}

#[test]
fn incremental_merge_matches_full_rewrite_across_random_run_sequences() {
    for seed in 1_u64..=3 {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };

        let full_loaded = incremental_project(&format!("equiv-full-{seed}"), false)
            .load()
            .unwrap();
        let incr_loaded = incremental_project(&format!("equiv-incr-{seed}"), true)
            .load()
            .unwrap();
        let mut full_store = Store::new(&format!("equiv-full-{seed}"));
        let mut incr_store = Store::new(&format!("equiv-incr-{seed}"));

        let mut revision_clock = 1_u64;
        let (mut saw_empty, mut saw_kept, mut saw_replace) = (false, false, false);
        for step in 0..14_usize {
            let count = if step % 5 == 4 { 0 } else { next(6) + 1 };
            let batch: Vec<Value> = (0..count)
                .map(|_| {
                    revision_clock += 1;
                    let id = next(8) + 1;
                    let rev = next(revision_clock + 1);
                    json!({
                        "id": id,
                        "revision": rev,
                        "modified": "2026-11-01T00:00:00Z",
                        "name": format!("n-{}", next(5)),
                    })
                })
                .collect();
            let run_id = format!("run-{step}");
            let ts = format!("2026-11-{:02}T00:00:00Z", (step % 28) + 1);
            let before_incr_view = if step > 0 {
                incr_store.visible().objects
            } else {
                Vec::new()
            };

            let (_fm, _) = run_parts(
                &full_loaded,
                &mut full_store,
                (&run_id, "a1"),
                &mut Http::rows(batch.clone()),
                &mut Time::new(&ts),
                &NeverCancelled,
                2,
            )
            .unwrap();
            let (im, _) = run_parts(
                &incr_loaded,
                &mut incr_store,
                (&run_id, "a1"),
                &mut Http::rows(batch),
                &mut Time::new(&ts),
                &NeverCancelled,
                2,
            )
            .unwrap();

            if count == 0 && step > 0 {
                saw_empty = true;
                assert_eq!(
                    im.counts.records, 0,
                    "seed {seed} step {step}: empty batch should record 0 rows"
                );
            }
            let after_incr_view = incr_store.visible().objects;
            if !before_incr_view.is_empty() && im.idle.is_none() {
                let kept_count = after_incr_view
                    .iter()
                    .filter(|obj| before_incr_view.contains(obj))
                    .count();
                if kept_count > 0 {
                    saw_kept = true;
                }
                if kept_count < before_incr_view.len() {
                    saw_replace = true;
                }
            }
            assert_eq!(
                logical_rows(&mut incr_store),
                logical_rows(&mut full_store),
                "seed {seed} step {step}: incremental view must match full rewrite"
            );
            assert_eq!(
                incr_store.pointer().cursor_states,
                full_store.pointer().cursor_states,
                "seed {seed} step {step}: cursor states must match"
            );
        }
        assert!(
            saw_empty && saw_kept && saw_replace,
            "seed {seed} incomplete coverage"
        );
    }
}
