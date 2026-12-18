//! Editing a manifest between runs, end to end through `run_object_with_ports`: only what the
//! stored cursor means can stop a stream's resume (see `docs/reference/schema-drift.md`).
//!
//! Written without a build. The scenarios reuse the control store and the helpers of
//! `idle_runs.rs`.
use super::idle_runs::{At, Counting, Outcome, POINTER, load_documents, run_with, start};
use super::*;

const STREAM_A: &str = "[null,\"a\"]";
const STREAM_B: &str = "[null,\"b\"]";
const STREAM_C: &str = "[null,\"c\"]";

/// The manifest of `names`: one incremental stream each, reading a date cursor. `edit` changes
/// the manifest before it is loaded.
fn documents(names: &[&str], edit: impl FnOnce(&mut Value)) -> (Value, Value) {
    let mut source = json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "identity-edits", "version": "0.1.0",
        "base_url": "https://example.invalid/", "check": {"stream_names": names},
        "streams": names
            .iter()
            .map(|name| json!({
                "name": name, "path": name, "records_path": ["items"],
                "incremental": {
                    "cursor_field": "date", "format": "%Y-%m-%d", "start": "2026-09-01",
                    "start_param": "start", "inject_into": "request_parameter"
                },
                "schema": {
                    "type": "object", "required": ["id"],
                    "properties": {
                        "id": {"type": "integer"}, "date": {"type": "string"},
                        "created": {"type": "string"}, "ymd": {"type": "string"}
                    }
                }
            }))
            .collect::<Vec<_>>()
    });
    edit(&mut source);
    let secrets = source
        .pointer("/config_schema/properties")
        .and_then(Value::as_object)
        .map(|properties| {
            // The fake secret port answers `projects/test/secrets/key/versions/7` whatever it is
            // asked: the reference names that secret, or the run's pin check refuses the version.
            properties
                .keys()
                .map(|name| {
                    (
                        name.clone(),
                        json!("projects/test/secrets/key/versions/latest"),
                    )
                })
                .collect::<serde_json::Map<_, _>>()
        });
    let mut pipeline = json!({
        "id": "test",
        "streams": names
            .iter()
            .map(|name| json!({"name": name, "sync_mode": "incremental"}))
            .collect::<Vec<_>>()
    });
    if let Some(secrets) = secrets {
        pipeline["secrets"] = Value::Object(secrets);
    }
    (source, pipeline)
}

fn load(
    name: &str,
    names: &[&str],
    edit: impl FnOnce(&mut Value),
) -> crate::ValidatedConfiguration {
    let (source, pipeline) = documents(names, edit);
    // Several streams keep the mapping the loader compiled for each.
    load_documents(name, source, pipeline, names.len().max(2))
}

/// One run whose source answers each stream with one record dated `date`.
fn run_on(
    loaded: &crate::ValidatedConfiguration,
    store: &mut Counting,
    run_id: &str,
    date: &str,
) -> (Outcome, Http) {
    let streams = loaded.plan.selected_stream_keys().len();
    let mut http = Http::new(
        (0..streams)
            .map(|_| (200, json!({"items": [{"id": 1, "date": date}]})))
            .collect(),
    );
    let outcome = run_with(
        loaded,
        store,
        run_id,
        &mut http,
        &mut At(start()),
        &NeverCancelled,
    );
    (outcome, http)
}

fn forget_notes() {
    let _ = crate::commit::identity_change::take_changed();
    let _ = crate::commit::identity_change::take_migrated();
    let _ = crate::schema_drift::take_refused();
}

fn cursor_of(store: &Counting, stream: &str) -> Value {
    store.pointer().cursor_states[stream].value.clone()
}

/// One run whose source answers each stream with one record that carries the date in every field
/// a cursor of these tests reads: `date` and `created` as `date`, `ymd` without the dashes.
fn run_on_fields(
    loaded: &crate::ValidatedConfiguration,
    store: &mut Counting,
    run_id: &str,
    date: &str,
) -> (Outcome, Http) {
    let streams = loaded.plan.selected_stream_keys().len();
    let record = json!({"id": 1, "date": date, "created": date, "ymd": date.replace('-', "")});
    let mut http = Http::new(
        (0..streams)
            .map(|_| (200, json!({"items": [record.clone()]})))
            .collect(),
    );
    let outcome = run_with(
        loaded,
        store,
        run_id,
        &mut http,
        &mut At(start()),
        &NeverCancelled,
    );
    (outcome, http)
}

/// What each stream's committed view holds: its objects, in order.
fn view_objects(store: &Counting) -> BTreeMap<String, Vec<crate::commit::ObjectRef>> {
    store
        .pointer()
        .streams
        .into_iter()
        .map(|(stream, view)| (stream, view.objects))
        .collect()
}

/// Every object `written` holds is still in the same stream's view, in the same place, and the
/// view was never released or given another history.
fn assert_nothing_removed(
    store: &Counting,
    written: &BTreeMap<String, Vec<crate::commit::ObjectRef>>,
) {
    let pointer = store.pointer();
    for (stream, objects) in written {
        let view = &pointer.streams[stream];
        assert!(
            view.objects.starts_with(objects),
            "{stream}: the view lost or reordered an object it held"
        );
        assert!(!view.identity_reset, "{stream}");
        assert!(view.previous_identities.is_empty(), "{stream}");
    }
}

/// The whole-manifest replacement of the owner's case: the API changed its authentication, its
/// paging, its retries and its lookback, the manifest has a new version and a third stream.
fn replacement(manifest: &mut Value) {
    manifest["version"] = json!("0.2.0");
    manifest["headers"] = json!({"X-Client": "runnel"});
    manifest["retry"] = json!({"max_attempts": 3});
    manifest["config_schema"] = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {"api_key": {"type": "string", "secret": true}}
    });
    manifest["auth"] =
        json!({"type": "api_key", "header": "X-Key", "token": "{{ config['api_key'] }}"});
    for stream in manifest["streams"].as_array_mut().unwrap() {
        stream["pagination"] = json!({"type": "offset", "page_size": 100, "offset_param": "offset", "limit_param": "limit"});
        stream["incremental"]["lookback"] = json!("P1D");
    }
}

#[test]
fn replacing_a_manifest_keeps_the_state_of_its_streams_and_starts_the_new_one() {
    forget_notes();
    let mut store = Counting::default();
    let first = load("replace-v1", &["a", "b"], |_| {});
    let (outcome, _) = run_on(&first, &mut store, "run-1", "2026-09-05");
    outcome.unwrap();
    assert_eq!(cursor_of(&store, STREAM_A), json!("2026-09-05"));
    assert_eq!(cursor_of(&store, STREAM_B), json!("2026-09-05"));
    forget_notes();

    let second = load("replace-v2", &["a", "b", "c"], replacement);
    let (outcome, http) = run_on(&second, &mut store, "run-2", "2026-09-12");
    let (manifest, _) = outcome.expect("an edited manifest does not stop the run");
    assert_eq!(manifest.status, crate::commit::TerminalStatus::Succeeded);

    // Both old streams resumed from their cursor (less the lookback); the new one started at its
    // `start`.
    let urls: Vec<&str> = http
        .requests
        .iter()
        .map(|request| request.url.as_str())
        .collect();
    assert_eq!(
        urls.iter()
            .filter(|url| url.contains("start=2026-09-04"))
            .count(),
        2,
        "{urls:?}"
    );
    assert_eq!(
        urls.iter()
            .filter(|url| url.contains("start=2026-09-01"))
            .count(),
        1,
        "{urls:?}"
    );
    for stream in [STREAM_A, STREAM_B, STREAM_C] {
        assert_eq!(cursor_of(&store, stream), json!("2026-09-12"), "{stream}");
    }
    // The events name what changed, for the two old streams only.
    let changed = crate::commit::identity_change::take_changed();
    let mut streams: Vec<&str> = changed
        .iter()
        .map(|change| change.stream.as_str())
        .collect();
    streams.sort_unstable();
    assert_eq!(streams, [STREAM_A, STREAM_B]);
    for change in &changed {
        assert_eq!(
            (
                change.previous_version.as_str(),
                change.current_version.as_str()
            ),
            ("0.1.0", "0.2.0")
        );
        assert_ne!(change.previous_digest, change.current_digest);
        assert_eq!(change.cursor, "unchanged");
    }
    assert!(crate::commit::identity_change::take_migrated().is_empty());
    assert!(crate::schema_drift::take_refused().is_empty());
}

#[test]
fn each_edit_of_a_request_setting_resumes_on_its_own() {
    type Edit = fn(&mut Value);
    let edits: [(&str, Edit); 4] = [
        ("headers", |manifest| {
            manifest["headers"] = json!({"X-Client": "runnel"})
        }),
        ("retry", |manifest| {
            manifest["retry"] = json!({"max_attempts": 3})
        }),
        ("version", |manifest| manifest["version"] = json!("9.9.9")),
        ("lookback", |manifest| {
            manifest["streams"][0]["incremental"]["lookback"] = json!("P2D");
        }),
    ];
    for (name, edit) in edits {
        forget_notes();
        let mut store = Counting::default();
        let first = load(&format!("edit-{name}-1"), &["a", "b"], |_| {});
        run_on(&first, &mut store, "run-1", "2026-09-05").0.unwrap();
        forget_notes();
        let second = load(&format!("edit-{name}-2"), &["a", "b"], edit);
        run_on(&second, &mut store, "run-2", "2026-09-12")
            .0
            .unwrap_or_else(|_| panic!("{name}: the edit stopped the run"));
        assert_eq!(cursor_of(&store, STREAM_A), json!("2026-09-12"), "{name}");
        assert!(
            !crate::commit::identity_change::take_changed().is_empty(),
            "{name}: the run says the definition changed"
        );
    }
}

#[test]
fn a_new_value_format_that_reads_the_stored_value_resumes() {
    forget_notes();
    let mut store = Counting::default();
    let first = load("format-1", &["a", "b"], |_| {});
    run_on(&first, &mut store, "run-1", "2026-09-05").0.unwrap();
    forget_notes();
    let second = load("format-2", &["a", "b"], |manifest| {
        for stream in manifest["streams"].as_array_mut().unwrap() {
            stream["incremental"]["format"] = json!("%Y-%m-%dT%H:%M:%SZ");
            stream["incremental"]["read_formats"] = json!(["%Y-%m-%d"]);
        }
    });
    run_on(&second, &mut store, "run-2", "2026-09-12T00:00:00Z")
        .0
        .expect("the new format reads the stored value");
    let changed = crate::commit::identity_change::take_changed();
    assert_eq!(changed.len(), 2);
    assert!(changed.iter().all(|change| change.cursor == "compatible"));
    assert_eq!(cursor_of(&store, STREAM_A), json!("2026-09-12T00:00:00Z"));
}

#[test]
fn a_new_value_format_that_cannot_read_the_stored_value_starts_the_stream_again() {
    forget_notes();
    let mut store = Counting::default();
    let first = load("format-unread-1", &["a", "b"], |_| {});
    run_on(&first, &mut store, "run-1", "2026-09-05").0.unwrap();
    let written = view_objects(&store);
    forget_notes();
    let second = load("format-unread-2", &["a", "b"], |manifest| {
        for stream in manifest["streams"].as_array_mut().unwrap() {
            stream["incremental"]["format"] = json!("%Y%m%d");
        }
    });
    let (outcome, http) = run_on(&second, &mut store, "run-2", "20260912");
    let (manifest, _) = outcome.expect("a cursor that cannot be read is not refused");
    assert_eq!(manifest.status, crate::commit::TerminalStatus::Succeeded);
    // Both streams read from their configured start, not from the stored value.
    assert!(
        http.requests
            .iter()
            .all(|request| !request.url.contains("2026-09-05")),
        "{:?}",
        http.requests
            .iter()
            .map(|request| &request.url)
            .collect::<Vec<_>>()
    );
    let warned = crate::schema_drift::take_refused();
    assert_eq!(warned.len(), 2, "{warned:?}");
    for warning in &warned {
        assert_eq!(warning.code, "RNL-STATE-IDENTITY-MISMATCH");
        assert_eq!(warning.outcome, "restarted");
        assert!(
            warning.message.contains("cursor value format"),
            "{}",
            warning.message
        );
        assert!(warning.message.contains("may be written again"));
    }
    let changed = crate::commit::identity_change::take_changed();
    assert_eq!(changed.len(), 2);
    assert!(
        changed
            .iter()
            .all(|change| change.cursor == "changed_restarted"
                && change.changed_parts == ["cursor value format"])
    );
    assert_eq!(cursor_of(&store, STREAM_A), json!("20260912"));
    // The commit kept the checkpoint it replaced, value and identity, in the `previous` slot.
    let kept = store.pointer().cursor_states[STREAM_A]
        .previous
        .clone()
        .expect("the replaced checkpoint stays in the state");
    assert_eq!(kept.value, json!("2026-09-05"));
    assert_eq!(
        kept.identity.cursor_meaning.as_ref().unwrap()["cursor"]["format"],
        "%Y-%m-%d"
    );
    assert_nothing_removed(&store, &written);
}

#[test]
fn a_changed_cursor_field_that_still_reads_the_stored_value_continues_and_says_so() {
    forget_notes();
    let mut store = Counting::default();
    let first = load("field-1", &["a", "b"], |_| {});
    run_on(&first, &mut store, "run-1", "2026-09-05").0.unwrap();
    let written = view_objects(&store);
    forget_notes();
    let second = load("field-2", &["a", "b"], |manifest| {
        manifest["streams"][0]["incremental"]["cursor_field"] = json!("created");
    });
    let (outcome, http) = run_on_fields(&second, &mut store, "run-2", "2026-09-12");
    outcome.expect("a cursor that still reads is not refused");
    // The changed stream continued from its stored value; nothing was read from the start.
    assert!(
        http.requests
            .iter()
            .all(|request| !request.url.contains("start=2026-09-01")),
        "{:?}",
        http.requests
            .iter()
            .map(|request| &request.url)
            .collect::<Vec<_>>()
    );
    let warned = crate::schema_drift::take_refused();
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert_eq!(warned[0].outcome, "continued");
    assert_eq!(warned[0].stream, STREAM_A);
    assert!(
        warned[0].message.contains("cursor field (date -> created)"),
        "{}",
        warned[0].message
    );
    assert!(warned[0].action.contains("runnel repair plan"));
    let changed = crate::commit::identity_change::take_changed();
    let changed_stream = changed
        .iter()
        .find(|change| change.stream == STREAM_A)
        .expect("the changed stream is named");
    assert_eq!(changed_stream.cursor, "changed_continued");
    assert_eq!(changed_stream.changed_parts, ["cursor field"]);
    assert_eq!(cursor_of(&store, STREAM_A), json!("2026-09-12"));
    // The state now holds the cursor it continues under.
    let stored = &store.pointer().cursor_states[STREAM_A].identity;
    assert_eq!(
        stored.cursor_meaning.as_ref().unwrap()["cursor"]["field"],
        "created"
    );
    // The checkpoint it replaced stays in the `previous` slot, under the earlier field.
    let kept = store.pointer().cursor_states[STREAM_A]
        .previous
        .clone()
        .expect("the replaced checkpoint stays in the state");
    assert_eq!(kept.value, json!("2026-09-05"));
    assert_eq!(
        kept.identity.cursor_meaning.as_ref().unwrap()["cursor"]["field"],
        "date"
    );
    // A stream whose cursor did not change has no such slot.
    assert!(store.pointer().cursor_states[STREAM_B].previous.is_none());
    // An ordinary run under the new cursor leaves the slot as it is.
    forget_notes();
    let slot = store.pointer().cursor_states[STREAM_A].previous.clone();
    run_on_fields(&second, &mut store, "run-3", "2026-09-19")
        .0
        .expect("an ordinary run after the change is not refused");
    assert_eq!(cursor_of(&store, STREAM_A), json!("2026-09-19"));
    assert_eq!(store.pointer().cursor_states[STREAM_A].previous, slot);
    assert_nothing_removed(&store, &written);
}

#[test]
fn a_changed_source_identity_is_still_refused() {
    forget_notes();
    let mut store = Counting::default();
    let first = load("source-1", &["a", "b"], |_| {});
    run_on(&first, &mut store, "run-1", "2026-09-05").0.unwrap();
    forget_notes();
    let (source, mut pipeline) = documents(&["a", "b"], |_| {});
    pipeline["source_identity"] = json!("tenant-b");
    let second = load_documents("source-2", source, pipeline, 2);
    let (outcome, http) = run_on(&second, &mut store, "run-2", "2026-09-12");
    // The run ends with a failed record that keeps the closed `commit_failed`; the warning names
    // the cause.
    let (manifest, _) = outcome.expect("the refusal is recorded as a failed run");
    assert_eq!(manifest.status, crate::commit::TerminalStatus::Failed);
    assert_eq!(manifest.safe_error_code.as_deref(), Some("commit_failed"));
    assert!(http.requests.is_empty());
    assert!(
        crate::schema_drift::take_refused()
            .iter()
            .any(|warning| warning.code == "RNL-STATE-IDENTITY-MISMATCH"
                && warning.outcome == "refused")
    );
    assert_eq!(cursor_of(&store, STREAM_A), json!("2026-09-05"));
}

/// The owner's case, end to end: the manifest is replaced (authentication, paging, retries,
/// lookback, step and version, and a third stream), then the cursor of one stream changes to a
/// field that still reads and the cursor of another to a format that does not. Nothing the
/// streams committed is ever removed or hidden.
#[test]
fn replacing_a_manifest_and_then_changing_cursors_never_stops_a_stream_or_loses_a_row() {
    forget_notes();
    let mut store = Counting::default();
    let first = load("owner-1", &["a", "b"], |_| {});
    run_on(&first, &mut store, "run-1", "2026-09-05").0.unwrap();
    let after_first = view_objects(&store);
    forget_notes();

    // 1. The manifest is replaced: the two old streams continue, the new one starts.
    let second = load("owner-2", &["a", "b", "c"], |manifest| {
        replacement(manifest);
        for stream in manifest["streams"].as_array_mut().unwrap() {
            stream["incremental"]["step"] = json!("P365D");
            stream["incremental"]["granularity"] = json!("P1D");
        }
    });
    let (outcome, http) = run_on_fields(&second, &mut store, "run-2", "2026-09-12");
    outcome.expect("a replaced manifest does not stop the run");
    let urls: Vec<&str> = http
        .requests
        .iter()
        .map(|request| request.url.as_str())
        .collect();
    assert_eq!(
        urls.iter()
            .filter(|url| url.contains("start=2026-09-04"))
            .count(),
        2,
        "{urls:?}"
    );
    assert_eq!(
        urls.iter()
            .filter(|url| url.contains("start=2026-09-01"))
            .count(),
        1,
        "{urls:?}"
    );
    assert!(crate::schema_drift::take_refused().is_empty());
    assert_nothing_removed(&store, &after_first);
    let after_second = view_objects(&store);
    forget_notes();

    // 2. One stream reads another field with the same format (the stored value still reads, the
    //    stream continues); another reads a field in a format the stored value is not written in
    //    (it starts again); the third is untouched.
    let third = load("owner-3", &["a", "b", "c"], |manifest| {
        replacement(manifest);
        for stream in manifest["streams"].as_array_mut().unwrap() {
            stream["incremental"]["step"] = json!("P365D");
            stream["incremental"]["granularity"] = json!("P1D");
        }
        manifest["streams"][0]["incremental"]["cursor_field"] = json!("created");
        manifest["streams"][1]["incremental"]["cursor_field"] = json!("ymd");
        manifest["streams"][1]["incremental"]["format"] = json!("%Y%m%d");
    });
    let (outcome, http) = run_on_fields(&third, &mut store, "run-3", "2026-09-13");
    let (manifest, _) = outcome.expect("a changed cursor does not stop the run");
    assert_eq!(manifest.status, crate::commit::TerminalStatus::Succeeded);
    let urls: Vec<&str> = http
        .requests
        .iter()
        .map(|request| request.url.as_str())
        .collect();
    // The continued stream and the untouched one read from their stored value less the lookback;
    // the restarted one reads from its configured start.
    assert_eq!(
        urls.iter()
            .filter(|url| url.contains("start=2026-09-11"))
            .count(),
        2,
        "{urls:?}"
    );
    assert!(
        urls.iter().any(|url| url.contains("start=20260901")),
        "{urls:?}"
    );
    let mut warned: Vec<_> = crate::schema_drift::take_refused()
        .into_iter()
        .map(|warning| (warning.stream, warning.outcome, warning.code))
        .collect();
    warned.sort();
    assert_eq!(
        warned,
        [
            (
                STREAM_A.to_owned(),
                "continued".to_owned(),
                "RNL-STATE-IDENTITY-MISMATCH".to_owned()
            ),
            (
                STREAM_B.to_owned(),
                "restarted".to_owned(),
                "RNL-STATE-IDENTITY-MISMATCH".to_owned()
            ),
        ]
    );
    let changed = crate::commit::identity_change::take_changed();
    let outcome_of = |stream: &str| {
        changed
            .iter()
            .find(|change| change.stream == stream)
            .map(|change| (change.cursor, change.changed_parts.clone()))
            .expect("the stream is named")
    };
    assert_eq!(
        outcome_of(STREAM_A),
        ("changed_continued", vec!["cursor field"])
    );
    assert_eq!(
        outcome_of(STREAM_B),
        (
            "changed_restarted",
            vec!["cursor field", "cursor value format"]
        )
    );
    assert!(
        changed
            .iter()
            .filter(|change| change.stream == STREAM_C)
            .all(|change| change.cursor == "unchanged")
    );
    assert_eq!(cursor_of(&store, STREAM_A), json!("2026-09-13"));
    assert_eq!(cursor_of(&store, STREAM_B), json!("20260913"));
    assert_eq!(cursor_of(&store, STREAM_C), json!("2026-09-13"));
    // Every row of the earlier runs is still there, and a restart only added to it.
    assert_nothing_removed(&store, &after_second);
    assert_nothing_removed(&store, &after_first);
}

/// Rewrite the stored identity of every stream as 0.1.5 wrote it: the digest of the old form
/// (which the current plan accepts), no meaning, and another manifest digest.
fn age_state(store: &mut Counting, loaded: &crate::ValidatedConfiguration) {
    let mut pointer = store.pointer();
    for (index, key) in loaded.plan.selected_stream_keys().iter().enumerate() {
        let identity = loaded
            .plan
            .cursor_identity_of(loaded.plan.selected_stream_descriptors()[index].source_index)
            .expect("the plan carries a cursor identity");
        let old = identity
            .accepts
            .clone()
            .expect("the plan computed the old form of the digest");
        let checkpoint = pointer.cursor_states.get_mut(key).unwrap();
        checkpoint.identity.cursor_definition_sha256 = old;
        checkpoint.identity.cursor_meaning = None;
        checkpoint.identity.manifest_sha256 = "0".repeat(64);
    }
    let generation = store.objects[POINTER].generation;
    store.objects.get_mut(POINTER).unwrap().bytes = serde_json::to_vec(&pointer).unwrap();
    store.objects.get_mut(POINTER).unwrap().generation = generation;
}

#[test]
fn state_written_by_0_1_5_is_accepted_once_and_rewritten() {
    forget_notes();
    let mut store = Counting::default();
    let loaded = load("legacy", &["a", "b"], |_| {});
    run_on(&loaded, &mut store, "run-1", "2026-09-05")
        .0
        .unwrap();
    age_state(&mut store, &loaded);
    forget_notes();

    run_on(&loaded, &mut store, "run-2", "2026-09-12")
        .0
        .expect("the state of the earlier form is accepted");
    let mut migrated = crate::commit::identity_change::take_migrated();
    migrated.sort();
    assert_eq!(migrated, [STREAM_A, STREAM_B]);
    // The run's commit wrote the identity in the form of this build.
    let pointer = store.pointer();
    for selected in loaded.plan.selected_stream_descriptors() {
        let stream = selected.stream_key.as_str();
        let identity = loaded
            .plan
            .cursor_identity_of(selected.source_index)
            .unwrap();
        let stored = &pointer.cursor_states[stream].identity;
        assert!(stored.cursor_meaning.is_some(), "{stream}");
        assert_eq!(
            stored.cursor_definition_sha256, identity.cursor_definition_sha256,
            "{stream}"
        );
    }

    // The next run has nothing to accept.
    forget_notes();
    run_on(&loaded, &mut store, "run-3", "2026-09-20")
        .0
        .unwrap();
    assert!(crate::commit::identity_change::take_migrated().is_empty());
}

#[test]
fn the_cursor_meaning_ignores_every_edit_but_what_the_stored_value_means() {
    let base = load("meaning-base", &["a", "b"], |_| {});
    let edited = load("meaning-edit", &["a", "b"], replacement);
    for position in 0..2 {
        let index = base.plan.selected_stream_descriptors()[position].source_index;
        let before = base.plan.cursor_identity_of(index).unwrap();
        let after = edited.plan.cursor_identity_of(index).unwrap();
        assert_eq!(
            before.cursor_definition_sha256,
            after.cursor_definition_sha256
        );
        assert_eq!(before.cursor_meaning, after.cursor_meaning);
        assert_ne!(before.manifest_sha256, after.manifest_sha256);
        assert_eq!(after.manifest_version, "0.2.0");
    }
    // What the stored value means is in the document, and nothing else.
    let meaning = base
        .plan
        .cursor_identity_of(base.plan.selected_stream_descriptors()[0].source_index)
        .unwrap()
        .cursor_meaning
        .clone()
        .unwrap();
    assert_eq!(
        meaning,
        json!({
            "version": 1,
            "stream": STREAM_A,
            "cursor": {"kind": "datetime", "field": "date", "format": "%Y-%m-%d"}
        })
    );
}

#[test]
fn a_change_of_what_the_stored_value_means_changes_the_digest() {
    let base = load("digest-base", &["a", "b"], |_| {});
    let digest = |loaded: &crate::ValidatedConfiguration| {
        let index = loaded.plan.selected_stream_descriptors()[0].source_index;
        loaded
            .plan
            .cursor_identity_of(index)
            .unwrap()
            .cursor_definition_sha256
            .clone()
    };
    let reference = digest(&base);
    for (name, edit) in [
        (
            "field",
            (|manifest: &mut Value| {
                manifest["streams"][0]["incremental"]["cursor_field"] = json!("created");
            }) as fn(&mut Value),
        ),
        ("format", |manifest| {
            manifest["streams"][0]["incremental"]["format"] = json!("%Y%m%d");
        }),
    ] {
        let changed = load(&format!("digest-{name}"), &["a", "b"], edit);
        assert_ne!(digest(&changed), reference, "{name}");
    }
}
