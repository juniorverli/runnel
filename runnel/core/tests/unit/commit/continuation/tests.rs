use super::*;
use crate::commit::tests::*;
use crate::commit::*;
use chrono::Duration as ChronoDuration;
use std::time::Duration;

const POINTER: &str = "pipelines/conn/commit-pointer.json";
const TIMEOUT: Duration = Duration::from_secs(1);
const MAX_AGE: Duration = Duration::from_secs(3600);

fn clock() -> impl Fn() -> DateTime<Utc> {
    now
}

fn clock_after(seconds: i64) -> impl Fn() -> DateTime<Utc> {
    move || now() + ChronoDuration::seconds(seconds)
}

fn ident(destination: char) -> ContinuationIdentity {
    ContinuationIdentity {
        pipeline_id: "conn".into(),
        stream: "items".into(),
        source_semantic_sha256: "b".repeat(64),
        pipeline_semantic_sha256: "d".repeat(64),
        destination_semantic_sha256: destination.to_string().repeat(64),
        write_mode: WriteMode::Overwrite,
        output: identity("schema", "avro"),
        maintenance_sha256: None,
    }
}

fn pointer(store: &MemoryStore) -> CommitPointer {
    serde_json::from_slice(&store.objects[POINTER].bytes).unwrap()
}

/// A claimed attempt: its fence and the holder that acts for it.
struct Attempt {
    run: &'static str,
    attempt: &'static str,
    fence: u64,
}

impl Attempt {
    fn holder(&self) -> Holder<'_> {
        Holder {
            pipeline_id: "conn",
            run_id: self.run,
            attempt_id: self.attempt,
            owner: "owner",
            fence: self.fence,
        }
    }

    fn path(&self, page: usize) -> String {
        format!(
            "staging/conn/{}/{}/stream-00000/part-{page:05}.avro",
            self.run, self.attempt
        )
    }
}

fn claim(store: &mut MemoryStore, run: &'static str, attempt: &'static str) -> Attempt {
    claim_at(store, run, attempt, 0)
}

/// Claim `seconds` after the fixture's time; `clock_after(seconds)` is that attempt's clock.
fn claim_at(
    store: &mut MemoryStore,
    run: &'static str,
    attempt: &'static str,
    seconds: i64,
) -> Attempt {
    let at = now() + ChronoDuration::seconds(seconds);
    let (_, fence) = claim_run(
        store,
        "conn",
        run,
        attempt,
        "owner",
        at,
        lease_policy(),
        TIMEOUT,
    )
    .unwrap();
    Attempt {
        run,
        attempt,
        fence,
    }
}

/// The attempt's instance stopped: recovery ends it, as the next run's first step does.
fn expire(store: &mut MemoryStore) {
    recover_expired_run(store, "conn", now() + ChronoDuration::hours(2), TIMEOUT).unwrap();
}

fn position(page: usize) -> ContinuationPosition {
    ContinuationPosition {
        page: serde_json::from_value(serde_json::json!({
            "page": page, "offset": page * 10, "token": format!("secret-token-{page}"), "trail": [],
        }))
        .unwrap(),
        mapped_ordinal: (page * 10) as u64,
        observation: None,
    }
}

fn begin_with(
    store: &mut MemoryStore,
    attempt: &Attempt,
    identity: &ContinuationIdentity,
    now: &dyn Fn() -> DateTime<Utc>,
) -> Begun {
    begin(store, &attempt.holder(), identity, MAX_AGE, now, TIMEOUT).unwrap()
}

fn begin_ok(store: &mut MemoryStore, attempt: &Attempt) -> Begun {
    begin_with(store, attempt, &ident('f'), &clock())
}

fn confirm_pages(
    store: &mut MemoryStore,
    attempt: &Attempt,
    handle: &mut ContinuationHandle,
    pages: std::ops::Range<usize>,
) {
    for page in pages {
        confirm(
            store,
            handle,
            vec![object(&attempt.path(page), 1)],
            position(page + 1),
            &clock(),
            TIMEOUT,
        )
        .unwrap();
    }
}

fn resumed(begun: &Begun) -> &Resumed {
    match &begun.start {
        Start::Resume(resumed) => resumed,
        other => panic!("expected a resume, got {other:?}"),
    }
}

fn restart_of(begun: &Begun) -> Option<RestartReason> {
    match &begun.start {
        Start::Fresh { restart } => *restart,
        other => panic!("expected a fresh start, got {other:?}"),
    }
}

/// Attempt A confirms `pages` pages and its instance stops.
fn interrupted(store: &mut MemoryStore, pages: usize) -> Attempt {
    let first = claim(store, "run-1", "attempt-a");
    let mut begun = begin_ok(store, &first);
    assert_eq!(restart_of(&begun), None);
    confirm_pages(store, &first, &mut begun.handle, 0..pages);
    expire(store);
    first
}

#[test]
fn a_fresh_generation_registers_on_the_pointer_and_confirms_pages() {
    let mut store = MemoryStore::default();
    let attempt = claim(&mut store, "run-1", "attempt-a");
    let mut begun = begin_ok(&mut store, &attempt);
    assert_eq!(restart_of(&begun), None);
    assert_eq!(begun.pointer_generation, store.objects[POINTER].generation);
    let registered = pointer(&store);
    assert_eq!(
        registered.schema_version,
        POINTER_SCHEMA_VERSION_CONTINUATIONS
    );
    let entry = &registered.continuations["items"];
    assert_eq!(entry.key, ident('f').key().unwrap());
    assert_eq!(
        entry.attempts,
        [AttemptScope {
            run_id: "run-1".into(),
            attempt_id: "attempt-a".into()
        }]
    );
    confirm_pages(&mut store, &attempt, &mut begun.handle, 0..3);
    assert_eq!((begun.handle.pages(), begun.handle.records()), (3, 3));
    let chain = carried_continuation(&mut store, &begun.handle, &clock(), TIMEOUT).unwrap();
    assert_eq!(
        chain.iter().map(|o| o.path.clone()).collect::<Vec<_>>(),
        (0..3).map(|page| attempt.path(page)).collect::<Vec<_>>()
    );
}

#[test]
fn a_later_attempt_resumes_after_the_last_confirmed_page_and_fences_the_earlier_one() {
    let mut store = MemoryStore::default();
    let mut stale = {
        let first = claim(&mut store, "run-1", "attempt-a");
        let begun = begin_ok(&mut store, &first);
        (first, begun.handle)
    };
    confirm_pages(&mut store, &stale.0, &mut stale.1, 0..2);
    expire(&mut store);

    let second = claim(&mut store, "run-1", "attempt-b");
    let begun = begin_ok(&mut store, &second);
    let resumed = resumed(&begun);
    assert_eq!(
        (resumed.pages, resumed.records, resumed.attempts),
        (2, 2, 2)
    );
    assert_eq!(resumed.position, position(2));
    assert_eq!(
        resumed
            .objects
            .iter()
            .map(|o| o.path.clone())
            .collect::<Vec<_>>(),
        [stale.0.path(0), stale.0.path(1)]
    );
    let entry = &pointer(&store).continuations["items"];
    assert_eq!(entry.attempts.len(), 2);
    assert_eq!(entry.attempts[1].attempt_id, "attempt-b");

    // The attempt that read the record before B adopted it can no longer advance it.
    let late = confirm(
        &mut store,
        &mut stale.1,
        vec![object(&stale.0.path(2), 1)],
        position(3),
        &clock(),
        TIMEOUT,
    );
    assert_eq!(late, Err(CommitError::ConcurrentModification));
    assert_eq!(resumed.position.page.clone(), position(2).page);
}

#[test]
fn a_page_failure_leaves_the_previous_confirmed_page_authoritative() {
    let mut store = MemoryStore::default();
    let attempt = claim(&mut store, "run-1", "attempt-a");
    let mut begun = begin_ok(&mut store, &attempt);
    confirm_pages(&mut store, &attempt, &mut begun.handle, 0..2);
    let before =
        store.objects[&continuation_record_path("conn", &ident('f').key().unwrap())].clone();
    // The record write fails after the page's objects were staged.
    store.conflict_on_cas = Some(store.cas_calls + 1);
    let failed = confirm(
        &mut store,
        &mut begun.handle,
        vec![object(&attempt.path(2), 1)],
        position(3),
        &clock(),
        TIMEOUT,
    );
    assert_eq!(failed, Err(CommitError::ConcurrentModification));
    assert_eq!(
        store.objects[&continuation_record_path("conn", &ident('f').key().unwrap())],
        before
    );
    assert_eq!(begun.handle.pages(), 2, "the handle did not move either");
}

#[test]
fn older_objects_move_into_a_verified_chain_and_resume_in_page_order() {
    let mut store = MemoryStore::default();
    let first = interrupted(&mut store, 100);
    let second = claim(&mut store, "run-1", "attempt-b");
    let begun = begin_ok(&mut store, &second);
    let resumed = resumed(&begun);
    assert_eq!(resumed.objects.len(), 100);
    assert!(
        resumed
            .objects
            .iter()
            .enumerate()
            .all(|(page, object)| object.path == first.path(page)),
        "page order is kept across segments and the inline tail"
    );
    let key = ident('f').key().unwrap();
    let record: ContinuationRecord =
        serde_json::from_slice(&store.objects[&continuation_record_path("conn", &key)].bytes)
            .unwrap();
    assert!(record.inline.len() <= 32 && record.spilled.is_some());
    assert!(
        store.objects[&continuation_record_path("conn", &key)]
            .bytes
            .len()
            < MAX_RECORD_BYTES
    );
}

#[test]
fn a_continuing_attempt_publishes_every_confirmed_page_and_its_own_in_one_commit() {
    let mut store = MemoryStore::default();
    // The view the replacement must leave visible until it publishes.
    let old = claim(&mut store, "run-0", "attempt-0");
    let mut previous = prepared("run-0", "items", WriteMode::Overwrite, &old.path(0));
    previous.attempt_id = "attempt-0".into();
    previous.expected_pointer_generation = Some(store.objects[POINTER].generation);
    commit_selected_streams(
        &mut store,
        vec![previous.clone()],
        "owner",
        old.fence,
        now(),
        TIMEOUT,
    )
    .unwrap();
    let visible = pointer(&store).streams["items"].clone();

    let first = interrupted(&mut store, 3);
    assert_eq!(
        pointer(&store).streams["items"],
        visible,
        "a paused overwrite leaves the previous generation visible"
    );
    let second = claim(&mut store, "run-1", "attempt-b");
    let begun = begin_ok(&mut store, &second);
    let chain = resumed(&begun).objects.clone();
    assert_eq!(chain.len(), 3);

    let mut next = prepared("run-1", "items", WriteMode::Overwrite, &second.path(3));
    next.attempt_id = "attempt-b".into();
    next.objects = chain
        .iter()
        .cloned()
        .chain([object(&second.path(3), 9)])
        .collect();
    next.expected_pointer_generation = Some(store.objects[POINTER].generation);
    commit_selected_streams(
        &mut store,
        vec![next],
        "owner",
        second.fence,
        now(),
        TIMEOUT,
    )
    .unwrap();

    let done = pointer(&store);
    assert!(
        done.continuations.is_empty(),
        "the publication ends the generation"
    );
    assert_eq!(done.schema_version, POINTER_SCHEMA_VERSION);
    let paths: Vec<_> = done.streams["items"]
        .objects
        .iter()
        .map(|o| o.path.clone())
        .collect();
    assert_eq!(
        paths,
        [first.path(0), first.path(1), first.path(2), second.path(3)]
    );
    let manifest = read_run_manifest(&mut store, "conn", "run-1", TIMEOUT).unwrap();
    assert_eq!(manifest.counts.records, 3 + 1);
    assert_eq!(manifest.outputs.len(), 4);
    let status = inspect_run_status(&mut store, "conn", "run-1", TIMEOUT).unwrap();
    assert!(matches!(status, Some(RunInspection::Terminal(_))));
}

#[test]
fn a_forged_cross_attempt_reference_fails_before_publication() {
    let mut store = MemoryStore::default();
    interrupted(&mut store, 2);
    let second = claim(&mut store, "run-1", "attempt-b");
    let begun = begin_ok(&mut store, &second);
    let chain = resumed(&begun).objects.clone();
    let before = store.objects[POINTER].clone();
    let publish = |store: &mut MemoryStore, objects: Vec<ObjectRef>| {
        let mut next = prepared("run-1", "items", WriteMode::Overwrite, &second.path(2));
        next.attempt_id = "attempt-b".into();
        next.objects = objects;
        next.expected_pointer_generation = Some(store.objects[POINTER].generation);
        commit_selected_streams(store, vec![next], "owner", second.fence, now(), TIMEOUT)
    };
    let own = object(&second.path(2), 3);
    // An object of an attempt the generation never held.
    let stranger = object(
        "staging/conn/run-1/attempt-x/stream-00000/part-00000.avro",
        7,
    );
    // Another pipeline's object.
    let foreign = object(
        "staging/other/run-1/attempt-a/stream-00000/part-00000.avro",
        7,
    );
    for forged in [
        vec![
            chain[0].clone(),
            chain[1].clone(),
            stranger.clone(),
            own.clone(),
        ],
        vec![chain[0].clone(), chain[1].clone(), foreign, own.clone()],
        // A confirmed page skipped.
        vec![chain[1].clone(), own.clone()],
        // Confirmed pages out of order.
        vec![chain[1].clone(), chain[0].clone(), own.clone()],
        // The chain's tail replaced by a look-alike under the same attempt.
        vec![
            chain[0].clone(),
            object(&chain[1].path.replace("part-00001", "part-00009"), 5),
            own.clone(),
        ],
    ] {
        assert_eq!(
            publish(&mut store, forged),
            Err(CommitError::InvalidPreparedOutput)
        );
        assert_eq!(store.objects[POINTER], before, "nothing was published");
    }
    // Only the registered attempts' objects, all of them, pass.
    publish(&mut store, chain.iter().cloned().chain([own]).collect()).unwrap();
}

#[test]
fn an_entry_another_attempt_registered_authorizes_nothing_for_an_attempt_that_never_began() {
    let mut store = MemoryStore::default();
    let first = interrupted(&mut store, 1);
    let late = claim(&mut store, "run-1", "attempt-c");
    let mut next = prepared("run-1", "items", WriteMode::Overwrite, &first.path(0));
    next.attempt_id = "attempt-c".into();
    next.expected_pointer_generation = Some(store.objects[POINTER].generation);
    assert_eq!(
        commit_selected_streams(&mut store, vec![next], "owner", late.fence, now(), TIMEOUT),
        Err(CommitError::InvalidPreparedOutput)
    );
}

#[test]
fn anything_the_protocol_cannot_trust_starts_a_fresh_generation() {
    let key = ident('f').key().unwrap();
    let record_path = continuation_record_path("conn", &key);
    type Damage = Box<dyn Fn(&mut MemoryStore)>;
    let cases: Vec<(&str, Damage, Option<RestartReason>)> = vec![
        ("nothing wrong", Box::new(|_| {}), None),
        (
            "a record that does not parse",
            Box::new(move |store| {
                store.objects.get_mut(&record_path).unwrap().bytes = b"not json".to_vec();
            }),
            Some(RestartReason::Invalid),
        ),
        (
            "a missing chain segment",
            Box::new(|store| {
                let segment = store
                    .objects
                    .keys()
                    .find(|path| path.contains("/continuation-segments/"))
                    .cloned()
                    .unwrap();
                store.objects.remove(&segment);
            }),
            Some(RestartReason::Invalid),
        ),
        (
            "a staged object that is gone",
            Box::new(|store| {
                store
                    .missing_outputs
                    .insert("staging/conn/run-1/attempt-a/stream-00000/part-00039.avro".into());
            }),
            Some(RestartReason::Invalid),
        ),
        (
            "a staged object whose metadata no longer matches",
            Box::new(|store| {
                store
                    .corrupt_outputs
                    .insert("staging/conn/run-1/attempt-a/stream-00000/part-00039.avro".into());
            }),
            Some(RestartReason::Invalid),
        ),
    ];
    for (name, damage, expected) in cases {
        let mut store = MemoryStore::default();
        interrupted(&mut store, 40);
        damage(&mut store);
        let second = claim(&mut store, "run-1", "attempt-b");
        let begun = begin_ok(&mut store, &second);
        if expected.is_none() {
            assert_eq!(resumed(&begun).pages, 40, "{name}");
        } else {
            assert_eq!(restart_of(&begun), expected, "{name}");
            // The old pages are not carried: a new generation starts empty.
            assert_eq!(begun.handle.pages(), 0, "{name}");
            let entry = &pointer(&store).continuations["items"];
            assert_eq!(entry.attempts.len(), 1, "{name}");
        }
    }
}

#[test]
fn an_uncertain_output_verification_preserves_the_generation_for_a_later_attempt() {
    for error in [CommitError::StoreFailure, CommitError::Cancelled] {
        let mut store = MemoryStore::default();
        let first = interrupted(&mut store, 40);
        let second = claim(&mut store, "run-1", "attempt-b");
        let record_path = continuation_record_path("conn", &ident('f').key().unwrap());
        let record_before = store.objects[&record_path].clone();
        let pointer_before = store.objects[POINTER].clone();
        store.fail_next_output_verification = Some(error);

        assert!(matches!(
            begin(&mut store, &second.holder(), &ident('f'), MAX_AGE, &clock(), TIMEOUT),
            Err(actual) if actual == error
        ));
        assert_eq!(store.objects[&record_path], record_before);
        assert_eq!(store.objects[POINTER], pointer_before);
        assert!(store.fail_next_output_verification.is_none());

        expire(&mut store);
        let third = claim(&mut store, "run-1", "attempt-c");
        let begun = begin_ok(&mut store, &third);
        let resumed = resumed(&begun);
        assert_eq!(
            (resumed.pages, resumed.records, resumed.attempts),
            (40, 40, 2)
        );
        assert_eq!(resumed.position, position(40));
        assert_eq!(
            resumed
                .objects
                .iter()
                .map(|object| object.path.clone())
                .collect::<Vec<_>>(),
            (0..40).map(|page| first.path(page)).collect::<Vec<_>>()
        );
        assert_eq!(
            pointer(&store).continuations["items"]
                .attempts
                .last()
                .unwrap()
                .attempt_id,
            "attempt-c"
        );
    }
}

#[test]
fn an_expired_position_a_changed_configuration_and_a_closed_generation_restart() {
    // Older than the policy allows.
    let mut store = MemoryStore::default();
    interrupted(&mut store, 2);
    let second = claim_at(&mut store, "run-1", "attempt-b", 7200);
    let begun = begin_with(&mut store, &second, &ident('f'), &clock_after(7200));
    assert_eq!(restart_of(&begun), Some(RestartReason::Expired));

    // A different destination digest is a different generation: nothing of the old one is seen.
    let mut store = MemoryStore::default();
    interrupted(&mut store, 2);
    let second = claim(&mut store, "run-1", "attempt-b");
    let begun = begin_with(&mut store, &second, &ident('9'), &clock());
    assert_eq!(restart_of(&begun), Some(RestartReason::Mismatch));
    assert_eq!(
        pointer(&store).continuations["items"].key,
        ident('9').key().unwrap()
    );

    // An attempt that ended in a way a retry would repeat closed it.
    let mut store = MemoryStore::default();
    let first = claim(&mut store, "run-1", "attempt-a");
    let mut begun = begin_ok(&mut store, &first);
    confirm_pages(&mut store, &first, &mut begun.handle, 0..2);
    close_continuation(&mut store, &first.holder(), &ident('f'), &clock(), TIMEOUT).unwrap();
    expire(&mut store);
    let second = claim(&mut store, "run-1", "attempt-b");
    assert_eq!(
        restart_of(&begin_ok(&mut store, &second)),
        Some(RestartReason::Closed)
    );
}

#[test]
fn a_generation_spans_a_bounded_number_of_attempts() {
    let mut store = MemoryStore::default();
    let runs = [
        "run-1", "run-2", "run-3", "run-4", "run-5", "run-6", "run-7", "run-8", "run-9",
    ];
    let mut last = None;
    for (index, run) in runs.into_iter().enumerate() {
        let attempt = claim(&mut store, run, "attempt");
        let mut begun = begin_ok(&mut store, &attempt);
        if index < MAX_CONTINUATION_ATTEMPTS {
            // Every attempt up to the bound continues, and makes progress.
            assert_eq!(restart_of_or_resume(&begun), index > 0, "attempt {index}");
            confirm_pages(&mut store, &attempt, &mut begun.handle, index..index + 1);
        } else {
            last = Some(restart_of(&begun));
        }
        expire(&mut store);
    }
    assert_eq!(last, Some(Some(RestartReason::Exhausted)));
}

fn restart_of_or_resume(begun: &Begun) -> bool {
    matches!(begun.start, Start::Resume(_))
}

#[test]
fn only_the_attempt_holding_the_record_closes_it() {
    let mut store = MemoryStore::default();
    let first = interrupted(&mut store, 2);
    let second = claim(&mut store, "run-1", "attempt-b");
    let _ = begin_ok(&mut store, &second);
    // The earlier attempt is no longer the record's holder: its close changes nothing.
    close_continuation(&mut store, &first.holder(), &ident('f'), &clock(), TIMEOUT).unwrap();
    let key = ident('f').key().unwrap();
    let record: ContinuationRecord =
        serde_json::from_slice(&store.objects[&continuation_record_path("conn", &key)].bytes)
            .unwrap();
    assert_eq!(record.status, ContinuationStatus::Active);
    close_continuation(&mut store, &second.holder(), &ident('f'), &clock(), TIMEOUT).unwrap();
    let record: ContinuationRecord =
        serde_json::from_slice(&store.objects[&continuation_record_path("conn", &key)].bytes)
            .unwrap();
    assert_eq!(record.status, ContinuationStatus::Closed);
}

#[test]
fn a_holder_that_lost_its_lease_cannot_start_or_register() {
    let mut store = MemoryStore::default();
    let attempt = claim(&mut store, "run-1", "attempt-a");
    let mut taken = pointer(&store);
    taken.active_run.as_mut().unwrap().fence += 1;
    store.objects.get_mut(POINTER).unwrap().bytes = serde_json::to_vec(&taken).unwrap();
    let before = store.objects.clone();
    let result = begin(
        &mut store,
        &attempt.holder(),
        &ident('f'),
        MAX_AGE,
        &clock(),
        TIMEOUT,
    );
    assert_eq!(result.err(), Some(CommitError::FencedOwner));
    assert_eq!(store.objects, before);
}

#[test]
fn garbage_collection_keeps_live_pages_and_frees_them_once_they_end() {
    let list = |paths: Vec<String>| {
        paths
            .into_iter()
            .map(|path| StagedListing {
                path,
                generation: 1,
                updated_at: now() - ChronoDuration::hours(5),
                bytes: 1,
            })
            .collect::<Vec<_>>()
    };
    let mut store = MemoryStore::default();
    let first = interrupted(&mut store, 40);
    // One page was staged but never confirmed, and nothing lists it.
    let orphan = first.path(40);
    let listed = list((0..=40).map(|page| first.path(page)).collect());
    let collect = |store: &mut MemoryStore, after: i64| {
        let mut paths: Vec<_> = unreferenced_staging(
            store,
            "conn",
            &listed,
            now() + ChronoDuration::seconds(after),
            Duration::from_secs(60),
            TIMEOUT,
        )
        .unwrap()
        .into_iter()
        .map(|object| object.path)
        .collect();
        paths.sort();
        paths
    };
    assert_eq!(
        collect(&mut store, 1800),
        std::slice::from_ref(&orphan),
        "only the unconfirmed page"
    );

    // Resumed and active again: the carried pages stay.
    let second = claim(&mut store, "run-1", "attempt-b");
    let _ = begin_ok(&mut store, &second);
    assert_eq!(collect(&mut store, 1800), std::slice::from_ref(&orphan));

    // The active holder protects the chain even past the retention.
    let everything: Vec<_> = (0..=40).map(|page| first.path(page)).collect();
    assert_eq!(collect(&mut store, 3600 + 5), std::slice::from_ref(&orphan));

    // A generation an attempt closed keeps nothing, however young.
    close_continuation(&mut store, &second.holder(), &ident('f'), &clock(), TIMEOUT).unwrap();
    assert_eq!(collect(&mut store, 1800), everything);
}

#[test]
fn a_published_generation_keeps_nothing_alive() {
    let mut store = MemoryStore::default();
    let first = interrupted(&mut store, 2);
    let second = claim(&mut store, "run-1", "attempt-b");
    let begun = begin_ok(&mut store, &second);
    let mut next = prepared("run-1", "items", WriteMode::Overwrite, &second.path(2));
    next.attempt_id = "attempt-b".into();
    next.objects = resumed(&begun)
        .objects
        .iter()
        .cloned()
        .chain([object(&second.path(2), 5)])
        .collect();
    next.expected_pointer_generation = Some(store.objects[POINTER].generation);
    commit_selected_streams(
        &mut store,
        vec![next],
        "owner",
        second.fence,
        now(),
        TIMEOUT,
    )
    .unwrap();
    // The pages are now the view's: nothing about the generation is left to retain or resume.
    let third = claim(&mut store, "run-2", "attempt-a");
    let begun = begin_with(&mut store, &third, &ident('f'), &clock());
    assert_eq!(
        restart_of(&begun),
        None,
        "a new run starts a new generation"
    );
    assert_eq!(begun.handle.pages(), 0);
    let _ = first;
}

#[test]
fn pointers_without_entries_keep_their_versions_and_an_entry_needs_the_newer_one() {
    let mut pointer_json = serde_json::to_value(CommitPointer::empty()).unwrap();
    assert!(
        pointer_json.get("continuations").is_none(),
        "absent when empty"
    );
    let decoded = decode_pointer(&serde_json::to_vec(&pointer_json).unwrap()).unwrap();
    assert_eq!(decoded.schema_version, POINTER_SCHEMA_VERSION);
    assert!(decoded.continuations.is_empty());

    // An entry at a version an older binary would accept is refused: it would be dropped.
    pointer_json["continuations"] = serde_json::json!({
        "items": {"key": "a".repeat(64), "generation_id": "run.attempt",
                  "attempts": [{"run_id": "run", "attempt_id": "attempt"}]}
    });
    assert_eq!(
        decode_pointer(&serde_json::to_vec(&pointer_json).unwrap()).err(),
        Some(CommitError::InvalidPointer)
    );
    pointer_json["schema_version"] = POINTER_SCHEMA_VERSION_CONTINUATIONS.into();
    assert!(decode_pointer(&serde_json::to_vec(&pointer_json).unwrap()).is_ok());
}

#[test]
fn the_saved_token_never_appears_in_debug_output() {
    let saved = position(7);
    let shown = format!("{saved:?}");
    assert!(!shown.contains("secret-token-7"), "{shown}");
    let record_shown = format!(
        "{:?}",
        ContinuationRecord {
            version: CONTINUATION_SCHEMA_VERSION,
            identity: ident('f'),
            generation_id: "g".into(),
            status: ContinuationStatus::Active,
            attempts: Vec::new(),
            saved_at: now(),
            max_age_seconds: 60,
            pages: 1,
            records: 1,
            position: Some(saved),
            maintenance_position: None,
            inline: Vec::new(),
            spilled: None,
            spilled_objects: 0,
        }
    );
    assert!(!record_shown.contains("secret-token-7"), "{record_shown}");
}

#[test]
fn maintenance_carried_objects_remain_live_after_age_expiry_while_the_entry_exists() {
    let mut store = MemoryStore::default();
    let first = claim(&mut store, "run-1", "attempt-a");
    let mut identity = ident('f');
    identity.maintenance_sha256 = Some("c".repeat(64));
    let mut begun = begin_maintenance(
        &mut store,
        &first.holder(),
        &identity,
        MAX_AGE,
        &clock(),
        TIMEOUT,
    )
    .unwrap();
    let carried = object(&first.path(0), 1);
    begun.handle.record.pages = 1;
    begun.handle.record.records = carried.records;
    begun.handle.record.maintenance_position = Some(MaintenancePosition {
        next_input: 1,
        input_bytes: carried.bytes,
        input_records: carried.records,
        output_objects: 1,
    });
    begun.handle.record.inline.push(carried.clone());
    let path = record_path("conn", &begun.handle.key);
    begun.handle.record_generation = swap(
        &mut store,
        &path,
        Some(begun.handle.record_generation),
        encode_record(&begun.handle.record).unwrap(),
        TIMEOUT,
    )
    .unwrap();
    release_run_for_retry(
        &mut store,
        "conn",
        first.run,
        first.attempt,
        "owner",
        first.fence,
        now(),
        TIMEOUT,
    )
    .unwrap();
    let second = claim_at(&mut store, "run-1", "attempt-b", 3590);
    begin_maintenance(
        &mut store,
        &second.holder(),
        &identity,
        MAX_AGE,
        &clock_after(3590),
        TIMEOUT,
    )
    .unwrap();
    let listing = vec![StagedListing {
        path: carried.path,
        generation: carried.generation,
        updated_at: now(),
        bytes: 1,
    }];
    let found = unreferenced_staging(
        &mut store,
        "conn",
        &listing,
        now() + ChronoDuration::seconds(3601),
        Duration::from_secs(1),
        TIMEOUT,
    )
    .unwrap();
    assert!(
        found.is_empty(),
        "an active holder protects confirmed earlier attempts"
    );
    let after_expiry = now() + ChronoDuration::seconds(3630);
    recover_expired_run(&mut store, "conn", after_expiry, TIMEOUT).unwrap();
    let found = unreferenced_staging(
        &mut store,
        "conn",
        &listing,
        after_expiry,
        Duration::from_secs(1),
        TIMEOUT,
    )
    .unwrap();
    assert!(
        found.is_empty(),
        "an expired generation stays protected while its registry entry exists"
    );
}

#[test]
fn objects_stay_within_the_record_and_page_bounds() {
    let mut store = MemoryStore::default();
    let attempt = claim(&mut store, "run-1", "attempt-a");
    let mut begun = begin_ok(&mut store, &attempt);
    let too_many: Vec<_> = (0..=128).map(|n| object(&attempt.path(n), 1)).collect();
    assert_eq!(
        confirm(
            &mut store,
            &mut begun.handle,
            too_many,
            position(1),
            &clock(),
            TIMEOUT
        ),
        Err(CommitError::ArchiveEntryTooLarge)
    );
    assert!(begun.handle.has_room(1));
    assert!(!begun.handle.has_room(MAX_CONTINUATION_OBJECTS as usize + 1));
}

#[test]
fn a_failed_segment_write_leaves_the_record_and_the_handle_as_they_were() {
    let mut store = MemoryStore::default();
    let attempt = claim(&mut store, "run-1", "attempt-a");
    let mut begun = begin_ok(&mut store, &attempt);
    // 32 objects fit inline; the 33rd moves the list into a segment.
    confirm_pages(&mut store, &attempt, &mut begun.handle, 0..32);
    let key = ident('f').key().unwrap();
    let before = store.objects[&continuation_record_path("conn", &key)].clone();
    store.fail_create_on = Some(store.create_calls + 1);
    let failed = confirm(
        &mut store,
        &mut begun.handle,
        vec![object(&attempt.path(32), 1)],
        position(33),
        &clock(),
        TIMEOUT,
    );
    assert_eq!(failed, Err(CommitError::StoreFailure));
    assert_eq!(
        store.objects[&continuation_record_path("conn", &key)],
        before
    );
    assert_eq!(begun.handle.pages(), 32);
    // The page can be saved once the store works again.
    confirm(
        &mut store,
        &mut begun.handle,
        vec![object(&attempt.path(32), 1)],
        position(33),
        &clock(),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(begun.handle.pages(), 33);
}

#[test]
fn a_failed_registration_leaves_a_record_nothing_lists_and_the_next_attempt_starts_fresh() {
    let mut store = MemoryStore::default();
    let attempt = claim(&mut store, "run-1", "attempt-a");
    // The record is written (one write), then the pointer entry is refused.
    store.conflict_on_cas = Some(store.cas_calls + 2);
    let result = begin(
        &mut store,
        &attempt.holder(),
        &ident('f'),
        MAX_AGE,
        &clock(),
        TIMEOUT,
    );
    assert_eq!(result.err(), Some(CommitError::ConcurrentModification));
    assert!(pointer(&store).continuations.is_empty());
    assert!(store.objects.contains_key(&continuation_record_path(
        "conn",
        &ident('f').key().unwrap()
    )));
    expire(&mut store);
    let second = claim(&mut store, "run-1", "attempt-b");
    let begun = begin_ok(&mut store, &second);
    assert_eq!(
        restart_of(&begun),
        None,
        "nothing registered, nothing to continue"
    );
    assert_eq!(pointer(&store).continuations["items"].attempts.len(), 1);
}

#[test]
fn publishing_the_last_continuation_preserves_durable_metadata_pointer_version() {
    let mut store = MemoryStore::default();
    let first = claim(&mut store, "run-1", "attempt-a");
    let (_, original) = reserve_record_metadata(
        &mut store,
        "conn",
        first.run,
        first.attempt,
        "owner",
        first.fence,
        now(),
        TIMEOUT,
        std::collections::BTreeMap::from([("items".into(), true)]),
    )
    .unwrap();
    let mut started = begin_ok(&mut store, &first);
    confirm_pages(&mut store, &first, &mut started.handle, 0..1);
    expire(&mut store);

    // A different invocation continues the same unpublished refresh. Its new
    // rows and the immutable carried page must still share one generation.
    let second = claim(&mut store, "run-2", "attempt-b");
    let (_, current) = reserve_record_metadata(
        &mut store,
        "conn",
        second.run,
        second.attempt,
        "owner",
        second.fence,
        now(),
        TIMEOUT,
        std::collections::BTreeMap::from([("items".into(), true)]),
    )
    .unwrap();
    assert_eq!(
        current["items"].generation_id,
        original["items"].generation_id
    );
    let begun = begin_ok(&mut store, &second);
    let mut next = prepared(second.run, "items", WriteMode::Overwrite, &second.path(1));
    next.attempt_id = second.attempt.into();
    next.objects = resumed(&begun)
        .objects
        .iter()
        .cloned()
        .chain([object(&second.path(1), 2)])
        .collect();
    next.expected_pointer_generation = Some(store.objects[POINTER].generation);
    commit_selected_streams(
        &mut store,
        vec![next],
        "owner",
        second.fence,
        now(),
        TIMEOUT,
    )
    .unwrap();
    let done = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert!(done.continuations.is_empty());
    assert_eq!(done.schema_version, POINTER_SCHEMA_VERSION_LOADED_AT);
    assert_eq!(done.metadata_generations["items"].published_id, 1);
    assert_eq!(done.streams["items"].objects.len(), 2);
    assert_eq!(
        read_run_manifest(&mut store, "conn", second.run, TIMEOUT)
            .unwrap()
            .outputs
            .len(),
        2
    );

    let third = claim(&mut store, "run-3", "attempt-c");
    let (_, fresh) = reserve_record_metadata(
        &mut store,
        "conn",
        third.run,
        third.attempt,
        "owner",
        third.fence,
        now(),
        TIMEOUT,
        std::collections::BTreeMap::from([("items".into(), true)]),
    )
    .unwrap();
    assert_eq!(fresh["items"].generation_id, 2);
}

#[test]
fn data_integrity_gc_keeps_carried_pages_when_retention_expires_during_resume() {
    let mut store = MemoryStore::default();
    let first = interrupted(&mut store, 1);
    let at = 3599;
    let second = claim_at(&mut store, "run-1", "attempt-b", at);
    let begun = begin_with(&mut store, &second, &ident('f'), &clock_after(at));
    assert_eq!(resumed(&begun).objects[0].path, first.path(0));
    let listed = [StagedListing {
        path: first.path(0),
        generation: 1,
        updated_at: now(),
        bytes: 1,
    }];
    let garbage = unreferenced_staging(
        &mut store,
        "conn",
        &listed,
        clock_after(3601)(),
        Duration::from_secs(60),
        TIMEOUT,
    )
    .unwrap();
    assert!(garbage.is_empty(), "GC selected carried data: {garbage:?}");
}

/// Collection read the pointer while a resumed attempt held the carried pages. Before collection
/// reads the continuation record, that attempt publishes the pages (which ends the generation)
/// and the next run starts a new generation in the same record. Collection must not hand the
/// published pages back as garbage.
#[test]
fn collection_gives_no_answer_when_carried_pages_were_published_while_it_read() {
    let mut store = MemoryStore::default();
    let first = interrupted(&mut store, 2);
    let second = claim(&mut store, "run-1", "attempt-b");
    let begun = begin_ok(&mut store, &second);
    let carried = resumed(&begun).objects.clone();
    let listed: Vec<_> = carried
        .iter()
        .map(|object| StagedListing {
            path: object.path.clone(),
            generation: object.generation,
            updated_at: now(),
            bytes: 1,
        })
        .collect();
    let mut next = prepared("run-1", "items", WriteMode::Overwrite, &second.path(2));
    next.attempt_id = "attempt-b".into();
    next.objects = carried
        .iter()
        .cloned()
        .chain([object(&second.path(2), 5)])
        .collect();
    store.before_read = Some((
        "/continuations/",
        Box::new(move |store| {
            next.expected_pointer_generation = Some(store.objects[POINTER].generation);
            commit_selected_streams(store, vec![next], "owner", second.fence, now(), TIMEOUT)
                .unwrap();
            let third = claim_at(store, "run-2", "attempt-a", 5);
            let begun = begin_with(store, &third, &ident('f'), &clock_after(5));
            assert_eq!(restart_of(&begun), None);
        }),
    ));
    let outcome = unreferenced_staging(
        &mut store,
        "conn",
        &listed,
        clock_after(3601)(),
        Duration::from_secs(60),
        TIMEOUT,
    );
    let published: Vec<_> = pointer(&store).streams["items"]
        .objects
        .iter()
        .map(|object| object.path.clone())
        .collect();
    assert_eq!(published, [first.path(0), first.path(1), second.path(2)]);
    match outcome {
        // Refusing to answer is safe; naming a published page as garbage is the loss.
        Err(_) => {}
        Ok(garbage) => assert!(
            garbage
                .iter()
                .all(|object| !published.contains(&object.path)),
            "collection selected published pages: {garbage:?}"
        ),
    }
}

/// Finding 2 of the corrections review. Collection's clock says an idle generation expired; the
/// resumer's clock, behind it, still allows the resume. The resumer acts after collection's
/// closing pointer read and publishes the carried page, whose object generation does not change,
/// so a deletion of the selected page would go through.
#[test]
fn collection_does_not_select_a_part_of_a_registered_chain_whatever_its_clock_says() {
    let mut store = MemoryStore::default();
    let first = interrupted(&mut store, 1);
    let listed = [StagedListing {
        path: first.path(0),
        generation: 1,
        updated_at: now(),
        bytes: 1,
    }];
    // Collection runs first, with a clock that is past the generation's age.
    let garbage = unreferenced_staging(
        &mut store,
        "conn",
        &listed,
        clock_after(3601)(),
        Duration::from_secs(60),
        TIMEOUT,
    );
    // Then the lagging resumer claims, resumes and publishes the carried page.
    let second = claim_at(&mut store, "run-1", "attempt-b", 1800);
    let begun = begin_with(&mut store, &second, &ident('f'), &clock_after(1800));
    assert_eq!(resumed(&begun).objects[0].path, first.path(0));
    let mut next = prepared(second.run, "items", WriteMode::Overwrite, &second.path(1));
    next.attempt_id = second.attempt.into();
    next.objects = resumed(&begun)
        .objects
        .iter()
        .cloned()
        .chain([object(&second.path(1), 2)])
        .collect();
    next.expected_pointer_generation = Some(store.objects[POINTER].generation);
    commit_selected_streams(
        &mut store,
        vec![next],
        "owner",
        second.fence,
        clock_after(1800)(),
        TIMEOUT,
    )
    .unwrap();
    let published: Vec<_> = pointer(&store).streams["items"]
        .objects
        .iter()
        .map(|object| object.path.clone())
        .collect();
    assert!(published.contains(&first.path(0)));
    match garbage {
        // Refusing to answer is safe; naming a page the resumer publishes is the loss.
        Err(_) => {}
        Ok(garbage) => assert!(
            garbage
                .iter()
                .all(|object| !published.contains(&object.path)),
            "collection selected a part the resumer published: {garbage:?}"
        ),
    }
}

/// Expiry alone never frees a registered chain; the fresh generation that replaces the entry does.
#[test]
fn an_expired_chain_is_kept_until_a_fresh_generation_replaces_its_entry() {
    let mut store = MemoryStore::default();
    let first = interrupted(&mut store, 1);
    let listed = [StagedListing {
        path: first.path(0),
        generation: 1,
        updated_at: now() - ChronoDuration::hours(5),
        bytes: 1,
    }];
    let collect = |store: &mut MemoryStore| {
        unreferenced_staging(
            store,
            "conn",
            &listed,
            clock_after(7200)(),
            Duration::from_secs(60),
            TIMEOUT,
        )
        .unwrap()
    };
    assert!(
        collect(&mut store).is_empty(),
        "the entry still authorizes a resume"
    );
    let second = claim_at(&mut store, "run-1", "attempt-b", 3700);
    let begun = begin_with(&mut store, &second, &ident('f'), &clock_after(3700));
    assert_eq!(restart_of(&begun), Some(RestartReason::Expired));
    assert_eq!(collect(&mut store), listed, "the old chain is unresumable");
}
