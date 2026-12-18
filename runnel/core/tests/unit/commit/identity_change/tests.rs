use super::*;
use serde_json::json;

fn meaning(field: &str, format: &str) -> Value {
    json!({
        "version": 1,
        "stream": "[null,\"items\"]",
        "cursor": {"kind": "datetime", "field": field, "format": format}
    })
}

fn identity(digest: &str, meaning: Option<Value>) -> CursorIdentity {
    CursorIdentity {
        manifest_version: "1.0.0".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: digest.into(),
        cursor_meaning: meaning,
        accepts: None,
    }
}

#[test]
fn the_manifest_digest_and_version_never_decide_whether_identities_match() {
    let before = identity("one", Some(meaning("date", "%Y-%m-%d")));
    let after = CursorIdentity {
        manifest_version: "2.0.0".into(),
        manifest_sha256: "b".repeat(64),
        ..before.clone()
    };
    assert_eq!(before, after);
}

#[test]
fn another_cursor_meaning_does_not_match() {
    let before = identity("one", Some(meaning("date", "%Y-%m-%d")));
    let after = identity("two", Some(meaning("created", "%Y-%m-%d")));
    assert_ne!(before, after);
}

#[test]
fn a_changed_value_format_alone_matches_and_is_told_apart_from_other_changes() {
    let before = meaning("date", "%Y-%m-%d");
    let after = meaning("date", "%Y-%m-%dT%H:%M:%SZ");
    assert!(format_only(&before, &after));
    assert!(!format_only(&before, &before));
    assert!(!format_only(
        &before,
        &meaning("created", "%Y-%m-%dT%H:%M:%SZ")
    ));
    assert_eq!(
        identity("one", Some(before)),
        identity("two", Some(after)),
        "a format-only difference continues; the run checks the stored value reads"
    );
}

#[test]
fn an_accepted_earlier_digest_matches_in_either_direction() {
    let stored = identity("old", None);
    let current = CursorIdentity {
        accepts: Some("old".into()),
        ..identity("new", Some(meaning("date", "%Y-%m-%d")))
    };
    assert_eq!(stored, current);
    assert_eq!(current, stored);
    assert_ne!(identity("other", None), current);
}

#[test]
fn the_changes_name_each_part_and_never_a_value() {
    let before = json!({
        "version": 1, "stream": "s",
        "cursor": {"kind": "incrementing", "field": "id", "start_offset": 0},
        "partitions": [{"router": "list", "field": "region"}]
    });
    let after = json!({
        "version": 1, "stream": "s",
        "cursor": {"kind": "incrementing", "field": "seq", "start_offset": 1},
        "partitions": [{"router": "parent", "field": "region", "key": "id", "parents": ["p"]}]
    });
    let parts: Vec<_> = changes(&before, &after)
        .into_iter()
        .map(|change| (change.part, change.before, change.after))
        .collect();
    assert_eq!(
        parts.iter().map(|part| part.0).collect::<Vec<_>>(),
        ["cursor field", "start_offset", "partitions"]
    );
    assert_eq!(parts[0].1, "id");
    assert_eq!(parts[0].2, "seq");
    assert_eq!(parts[1].2, "1");
    assert!(parts[2].2.contains("from p"));
    assert!(changes(&before, &before).is_empty());
}

#[test]
fn a_refusal_names_what_changed_and_the_command() {
    let _ = crate::schema_drift::take_refused();
    let stored = identity("one", Some(meaning("date", "%Y-%m-%d")));
    let current = identity("two", Some(meaning("created", "%Y-%m-%d")));
    note_refusal("items", &stored, &current);
    let refused = crate::schema_drift::take_refused();
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].code, "RNL-STATE-IDENTITY-MISMATCH");
    assert!(
        refused[0]
            .message
            .contains("cursor field (date -> created)")
    );
    assert!(refused[0].action.contains("runnel state reset"));
    assert!(refused[0].action.contains("start"));
}

#[test]
fn a_refusal_without_a_stored_meaning_says_it_cannot_name_the_part() {
    let _ = crate::schema_drift::take_refused();
    note_refusal("items", &identity("one", None), &identity("two", None));
    let refused = crate::schema_drift::take_refused();
    assert!(
        refused[0]
            .message
            .contains("does not record which part changed")
    );
}

#[test]
fn notes_are_taken_once() {
    let _ = take_changed();
    let _ = take_migrated();
    let before = identity("one", Some(meaning("date", "%Y-%m-%d")));
    let after = CursorIdentity {
        manifest_sha256: "b".repeat(64),
        ..before.clone()
    };
    note_changed("items", &before, &after);
    note_migrated("items");
    let changed = take_changed();
    assert_eq!(changed.len(), 1);
    assert_eq!(changed[0].cursor, "unchanged");
    assert_eq!(changed[0].previous_digest, "a".repeat(12));
    assert_eq!(changed[0].current_digest, "b".repeat(12));
    assert!(take_changed().is_empty());
    assert_eq!(take_migrated(), ["items"]);
    assert!(take_migrated().is_empty());
}
