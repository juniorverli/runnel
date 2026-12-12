use super::*;
use crate::curation::IncrementalMode;

#[test]
fn a_deny_entry_matches_by_path_prefix_or_suffix() {
    let curation = Curation::parse(
        "path_prefix: /garden/v1/\ndeny:\n  - {path: /garden/v1/a, reason: r}\n  - {prefix: /garden/v1/b/, reason: r}\n  - {suffix: /summary, reason: r}\n",
    )
    .unwrap();
    assert!(curation.denied("/garden/v1/a").is_some());
    assert!(curation.denied("/garden/v1/a/b").is_none());
    assert!(curation.denied("/garden/v1/b/c").is_some());
    assert!(curation.denied("/garden/v1/c/summary").is_some());
}

#[test]
fn malformed_entries_are_refused() {
    let errors = Curation::parse(
        "path_prefix: api\ndeny:\n  - {path: /a, prefix: /b, reason: r}\n  - {path: /c, reason: ' '}\nallow:\n  - {path: /d, reason: r}\n  - {path: /d, reason: r, page_size: 0, primary_key: []}\n",
    )
    .unwrap_err();
    assert_eq!(errors.len(), 6, "{errors:?}");
    assert!(Curation::parse("path_prefix: /a/\nunknown: 1\n").is_err());
}

#[test]
fn an_incremental_entry_names_its_cursor_and_mode() {
    let curation = Curation::parse(
        "path_prefix: /garden/v1/\nincremental:\n  - {path: /garden/v1/a, cursor_field: observed_at, mode: filter, reason: r}\n  - {path: /garden/v1/b, cursor_field: observed_at, mode: data_feed, reason: r}\n",
    )
    .unwrap();
    assert_eq!(
        curation.incremental_for("/garden/v1/a").unwrap().mode,
        IncrementalMode::Filter
    );
    assert_eq!(
        curation.incremental_for("/garden/v1/b").unwrap().mode,
        IncrementalMode::DataFeed
    );
    assert!(curation.incremental_for("/garden/v1/c").is_none());
}

#[test]
fn a_malformed_incremental_entry_is_refused() {
    let errors = Curation::parse(
        "path_prefix: /garden/v1/\nincremental:\n  - {path: /garden/v1/a, cursor_field: '', mode: filter, reason: r}\n  - {path: /garden/v1/b, cursor_field: 'two words', mode: filter, reason: ' '}\n  - {path: /garden/v1/a, cursor_field: observed_at, mode: filter, reason: r}\n",
    )
    .unwrap_err();
    assert_eq!(errors.len(), 4, "{errors:?}");
    assert!(
        Curation::parse(
            "path_prefix: /garden/v1/\nincremental:\n  - {path: /garden/v1/a, cursor_field: x, mode: cursor, reason: r}\n"
        )
        .is_err(),
        "an unknown mode"
    );
}
