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
                    "properties": {"id": {"type": "integer"}, "date": {"type": "string"}}
                }
            }))
            .collect::<Vec<_>>()
    });
    edit(&mut source);
    let secrets = source
        .pointer("/config_schema/properties")
        .and_then(Value::as_object)
        .map(|properties| {
            properties
                .keys()
                .map(|name| {
                    (
                        name.clone(),
                        json!(format!("projects/12345/secrets/{name}/versions/latest")),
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

/// The code of a refused run. A change of the cursor is refused either by the schema drift check
/// (breaking, naming both definitions) or by the cursor identity of the commit; both say what
/// changed.
fn refused_for_the_cursor(outcome: Outcome) -> bool {
    let failure = outcome.expect_err("another cursor is refused");
    let result = Err(failure);
    let code = crate::commit::run_outcome_state(&result).1;
    code == Some("RNL-STATE-IDENTITY-MISMATCH")
        || code == Some(crate::schema_drift::DriftClass::Breaking.code())
}

fn forget_notes() {
    let _ = crate::commit::identity_change::take_changed();
    let _ = crate::commit::identity_change::take_migrated();
    let _ = crate::schema_drift::take_refused();
}

fn cursor_of(store: &Counting, stream: &str) -> Value {
    store.pointer().cursor_states[stream].value.clone()
}

/// The whole-manifest replacement of the owner's case: the API changed its authentication, its
/// paging, its retries and its lookback, the manifest has a new version and a third stream.
fn replacement(manifest: &mut Value) {
    manifest["version"] = json!("0.2.0");
    manifest["headers"] = json!({"X-Client": "runnel"});
    manifest["retry"] = json!({"max_attempts": 3});
    manifest["config_schema"] = json!({
        "type": "object",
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
    let edits: [(&str, fn(&mut Value)); 4] = [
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
fn a_new_value_format_that_cannot_read_the_stored_value_is_refused_by_name() {
    forget_notes();
    let mut store = Counting::default();
    let first = load("format-unread-1", &["a", "b"], |_| {});
    run_on(&first, &mut store, "run-1", "2026-09-05").0.unwrap();
    forget_notes();
    let second = load("format-unread-2", &["a", "b"], |manifest| {
        for stream in manifest["streams"].as_array_mut().unwrap() {
            stream["incremental"]["format"] = json!("%s");
        }
    });
    let (outcome, _) = run_on(&second, &mut store, "run-2", "1789000000");
    assert!(refused_for_the_cursor(outcome));
    let refused = crate::schema_drift::take_refused();
    assert!(
        refused
            .iter()
            .any(|refusal| refusal.message.contains("cursor value format")
                || refusal.message.contains("cursor")),
        "{refused:?}"
    );
}

#[test]
fn a_changed_cursor_field_is_refused_and_the_message_names_it() {
    forget_notes();
    let mut store = Counting::default();
    let first = load("field-1", &["a", "b"], |_| {});
    run_on(&first, &mut store, "run-1", "2026-09-05").0.unwrap();
    forget_notes();
    let second = load("field-2", &["a", "b"], |manifest| {
        manifest["streams"][0]["incremental"]["cursor_field"] = json!("created");
    });
    let (outcome, _) = run_on(&second, &mut store, "run-2", "2026-09-12");
    assert!(refused_for_the_cursor(outcome));
    let refused = crate::schema_drift::take_refused();
    assert!(
        refused
            .iter()
            .any(|refusal| refusal.message.contains("date") && refusal.message.contains("created")),
        "{refused:?}"
    );
    // Nothing moved: the stored cursor is the one the first run committed.
    assert_eq!(cursor_of(&store, STREAM_A), json!("2026-09-05"));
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
    let identity = loaded
        .plan
        .cursor_identity_of(loaded.plan.selected_stream_descriptors()[0].source_index)
        .unwrap();
    for stream in [STREAM_A, STREAM_B] {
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
