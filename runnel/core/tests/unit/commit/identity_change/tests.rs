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
fn a_continued_cursor_names_what_changed_and_the_ways_to_cover_the_window() {
    let _ = crate::schema_drift::take_refused();
    let _ = take_changed();
    let stored = identity("one", Some(meaning("date", "%Y-%m-%d")));
    let current = identity("two", Some(meaning("created", "%Y-%m-%d")));
    note_cursor_change("items", &stored, &current, CursorOutcome::Continued, 0);
    let warned = crate::schema_drift::take_refused();
    assert_eq!(warned.len(), 1);
    assert_eq!(warned[0].code, "RNL-STATE-IDENTITY-MISMATCH");
    assert_eq!(warned[0].outcome, "continued");
    assert!(warned[0].message.contains("cursor field (date -> created)"));
    assert!(warned[0].message.contains("continued from it"));
    assert!(
        warned[0]
            .action
            .contains("runnel repair plan --pipeline <pipeline.yaml> --stream <stream> --from <instant> --to <instant>")
    );
    assert!(warned[0].action.contains("lookback"));
    assert!(warned[0].action.contains("runnel state reset"));
    assert!(
        warned[0]
            .action
            .contains("runnel state show prints it as the previous cursor")
    );
    let changed = take_changed();
    assert_eq!(changed.len(), 1);
    assert_eq!(changed[0].cursor, "changed_continued");
    assert_eq!(changed[0].changed_parts, ["cursor field"]);
}

#[test]
fn a_restarted_cursor_says_rows_may_be_written_again() {
    let _ = crate::schema_drift::take_refused();
    let _ = take_changed();
    let stored = identity("one", Some(meaning("date", "%Y-%m-%d")));
    let current = identity("two", Some(meaning("date", "%s")));
    note_cursor_change("items", &stored, &current, CursorOutcome::Restarted, 0);
    let warned = crate::schema_drift::take_refused();
    assert_eq!(warned[0].outcome, "restarted");
    assert!(
        warned[0]
            .message
            .contains("cursor value format (%Y-%m-%d -> %s)")
    );
    assert!(warned[0].message.contains("may be written again"));
    assert!(warned[0].action.contains("runnel state reset"));
    assert!(!warned[0].action.contains("repair plan"));
    let changed = take_changed();
    assert_eq!(changed[0].cursor, "changed_restarted");
    assert_eq!(changed[0].changed_parts, ["cursor value format"]);
}

#[test]
fn partitions_that_do_not_read_are_counted_in_a_continued_warning() {
    let _ = crate::schema_drift::take_refused();
    let _ = take_changed();
    let stored = identity("one", Some(meaning("date", "%Y-%m-%d")));
    let current = identity("two", Some(meaning("created", "%Y-%m-%d")));
    note_cursor_change("items", &stored, &current, CursorOutcome::Continued, 2);
    let warned = crate::schema_drift::take_refused();
    assert!(warned[0].message.contains("2 partition(s)"));
    let _ = take_changed();
}

#[test]
fn a_changed_source_identity_is_refused_and_leaves_no_definition_event() {
    let _ = crate::schema_drift::take_refused();
    let _ = take_changed();
    let stored = identity("one", Some(meaning("date", "%Y-%m-%d")));
    let current = identity("two", Some(meaning("date", "%Y-%m-%d")));
    note_cursor_change("items", &stored, &current, CursorOutcome::Refused, 0);
    let refused = crate::schema_drift::take_refused();
    assert_eq!(refused[0].outcome, "refused");
    assert!(take_changed().is_empty());
}

#[test]
fn a_warning_without_a_stored_meaning_says_it_cannot_name_the_part() {
    let _ = crate::schema_drift::take_refused();
    let _ = take_changed();
    note_cursor_change(
        "items",
        &identity("one", None),
        &identity("two", None),
        CursorOutcome::Restarted,
        0,
    );
    let warned = crate::schema_drift::take_refused();
    assert!(
        warned[0]
            .message
            .contains("does not record which part changed")
    );
    assert_eq!(take_changed()[0].changed_parts, ["cursor"]);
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
    assert!(changed[0].changed_parts.is_empty());
    assert_eq!(changed[0].previous_digest, "a".repeat(12));
    assert_eq!(changed[0].current_digest, "b".repeat(12));
    assert!(take_changed().is_empty());
    assert_eq!(take_migrated(), ["items"]);
    assert!(take_migrated().is_empty());
}
