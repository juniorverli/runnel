use super::*;

const FILE: &str = "# the tickets\napi_version: runnel/v1\nkind: connection\nid: tickets-raw\n\nstreams:\n  - name: tickets   # the one\n    sync_mode: full_refresh\n";

fn stage() -> Vec<(String, String)> {
    vec![
        ("inputs".to_owned(), "[{\"stream\":\"tickets\"}]".to_owned()),
        (
            "outputs".to_owned(),
            "{\"tickets\":{\"sql\":\"sql/tickets.sql\"}}".to_owned(),
        ),
    ]
}

/// Every line of `before` is still in `after`, in order: only lines were inserted.
fn only_inserted(before: &str, after: &str) -> Vec<String> {
    let mut kept = before.lines().peekable();
    let mut inserted = Vec::new();
    for line in after.lines() {
        if kept.peek() == Some(&line) {
            kept.next();
        } else {
            inserted.push(line.to_owned());
        }
    }
    assert!(
        kept.next().is_none(),
        "a line of the file was changed or removed"
    );
    inserted
}

#[test]
fn a_stage_is_appended_when_the_tool_key_is_absent_and_every_other_byte_stays() {
    let after = insert_stage(FILE, "transform", "tickets-raw-transform", &stage()).unwrap();
    assert!(after.starts_with(FILE));
    assert_eq!(
        only_inserted(FILE, &after),
        [
            "transform:",
            "  tickets-raw-transform:",
            "    inputs: [{\"stream\":\"tickets\"}]",
            "    outputs: {\"tickets\":{\"sql\":\"sql/tickets.sql\"}}",
        ]
    );
}

#[test]
fn a_file_without_a_final_newline_gets_one_before_the_stage() {
    let text = FILE.trim_end();
    let after = insert_stage(text, "enrich", "a", &stage()).unwrap();
    assert!(after.starts_with(text));
    assert!(after[text.len()..].starts_with("\nenrich:\n"));
}

const WITH_BLOCK: &str = "id: x\ntransform:   # stages\n  first:\n    inputs: [{\"stream\":\"a\"}]\n\n    # keep\n    outputs: {}\n  # trailing comment\n\nstreams: []\nlimits: {}\n";

#[test]
fn a_stage_goes_after_the_last_line_of_the_block_of_its_tool() {
    let after = insert_stage(WITH_BLOCK, "transform", "second", &stage()).unwrap();
    let inserted = only_inserted(WITH_BLOCK, &after);
    assert_eq!(inserted[0], "  second:");
    assert_eq!(inserted.len(), 3);
    // After the last line of the block (`outputs: {}`), before its trailing comment and the next key.
    let lines: Vec<&str> = after.lines().collect();
    let at = lines.iter().position(|line| *line == "  second:").unwrap();
    assert_eq!(lines[at - 1], "    outputs: {}");
    assert_eq!(lines[at + 3], "  # trailing comment");
}

#[test]
fn the_indent_of_the_block_is_the_one_the_file_uses() {
    let text = "transform:\n    first:\n        inputs: []\nid: x\n";
    let after = insert_stage(text, "transform", "second", &stage()).unwrap();
    assert!(after.contains("\n    second:\n        inputs:"), "{after}");
}

#[test]
fn a_tool_key_in_flow_style_is_refused() {
    for text in [
        "id: x\ntransform: {first: {}}\n",
        "id: x\nenrich: {}\n",
        "{\"id\": \"x\"}",
    ] {
        let tool = if text.contains("enrich") {
            "enrich"
        } else {
            "transform"
        };
        let refused = insert_stage(text, tool, "second", &stage()).unwrap_err();
        assert_eq!(refused.code, "RNL-CONNECTION-ADD-FLOW-STYLE", "{text}");
    }
}

#[test]
fn crlf_files_keep_their_line_endings() {
    let text = FILE.replace('\n', "\r\n");
    let after = insert_stage(&text, "transform", "s", &stage()).unwrap();
    assert!(after.starts_with(&text));
    assert!(!after[text.len()..].contains("\n\n") && after[text.len()..].lines().count() == 4);
    assert!(after[text.len()..].replace("\r\n", "").find('\n').is_none());
}
