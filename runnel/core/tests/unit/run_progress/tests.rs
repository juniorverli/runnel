use super::*;

fn facts(name: &str, incremental: bool, advanced: bool, reason: Reason) -> StreamFacts {
    StreamFacts {
        name: name.to_owned(),
        incremental,
        cursor_advanced: advanced,
        reason,
    }
}

#[test]
fn a_run_that_wrote_a_record_made_progress() {
    let progress = assess(3, &[facts("items", true, false, Reason::SteppedWindow)]);
    assert!(progress.progress);
    assert!(progress.streams.is_empty());
    assert!(!progress.warns());
}

#[test]
fn a_run_that_advanced_a_cursor_made_progress_without_a_record() {
    let progress = assess(
        0,
        &[
            facts("items", true, true, Reason::CaughtUp),
            facts("others", true, false, Reason::SteppedWindow),
        ],
    );
    assert!(progress.progress);
    assert!(progress.streams.is_empty());
    assert!(!progress.warns());
}

#[test]
fn a_run_without_a_record_or_a_cursor_move_has_no_progress_in_each_incremental_stream() {
    let progress = assess(
        0,
        &[
            facts("items", true, false, Reason::SteppedWindow),
            facts("children", true, false, Reason::ParentWindow),
            facts("snapshot", false, false, Reason::CaughtUp),
        ],
    );
    assert!(!progress.progress);
    let names: Vec<&str> = progress
        .streams
        .iter()
        .map(|stream| stream.stream.as_str())
        .collect();
    assert_eq!(names, ["items", "children"]);
    assert!(
        progress
            .streams
            .iter()
            .all(|stream| !stream.progress && !stream.cursor_advanced)
    );
    assert!(progress.warns());
}

#[test]
fn a_run_with_no_incremental_stream_has_nothing_to_advance() {
    let progress = assess(0, &[facts("snapshot", false, false, Reason::CaughtUp)]);
    assert!(progress.progress);
    assert!(progress.streams.is_empty());
    assert!(!progress.warns());
}

#[test]
fn an_empty_full_refresh_stream_is_empty_and_not_without_progress() {
    let progress = assess(0, &[facts("snapshot", false, false, Reason::CaughtUp)]);
    assert_eq!(progress.empty, ["snapshot"]);
    assert!(progress.progress);
    let mut value = json!({"status": "succeeded"});
    progress.mark_result(&mut value);
    assert_eq!(value["empty_streams"], json!(["snapshot"]));
    assert!(value.get("progress").is_none());
    assert!(value.get("warning").is_none());

    // Once the run wrote a record, which stream read nothing is not known: none is called empty.
    let progress = assess(
        1,
        &[
            facts("snapshot", false, false, Reason::CaughtUp),
            facts("items", true, true, Reason::CaughtUp),
        ],
    );
    assert!(progress.empty.is_empty());
}

#[test]
fn a_caught_up_stream_has_no_progress_but_does_not_warn() {
    let progress = assess(0, &[facts("items", true, false, Reason::CaughtUp)]);
    assert!(!progress.progress);
    assert_eq!(progress.streams[0].reason, Reason::CaughtUp);
    assert!(progress.stalled().is_empty());
    assert!(!progress.warns());
    assert!(progress.warning().is_none());
    assert!(progress.lines().is_empty());
    let mut value = json!({"status": "succeeded"});
    progress.mark_result(&mut value);
    assert_eq!(value["progress"], json!(false));
    assert_eq!(value["progress_streams"][0]["reason"], "caught_up");
    assert!(value.get("warning").is_none());
}

#[test]
fn a_stalled_stream_warns_with_the_registered_code_and_its_hint() {
    let progress = assess(
        0,
        &[
            facts("items", true, false, Reason::SteppedWindow),
            facts("quiet", true, false, Reason::CaughtUp),
            facts("children", true, false, Reason::ParentWindow),
        ],
    );
    let warning = progress.warning().expect("the run warns");
    assert_eq!(warning["code"], CODE);
    assert_eq!(warning["streams"], json!(["items", "children"]));
    let hint = warning["hint"].as_str().expect("the registry gives a hint");
    assert!(hint.contains("step"), "{hint}");
    assert!(
        warning["message"]
            .as_str()
            .unwrap()
            .contains("items, children")
    );
    assert!(Reason::SteppedWindow.hint().contains("step"));
    assert!(Reason::SteppedWindow.hint().contains("deadline"));
    assert!(Reason::ParentWindow.hint().contains("parent"));
    let lines = progress.lines();
    assert!(
        lines[0].starts_with("Warning (RNL-RUN-NO-PROGRESS)"),
        "{lines:?}"
    );
    assert_eq!(lines.len(), 3);
}

#[test]
fn the_result_of_a_run_without_progress_says_so_for_the_run_and_for_each_stream() {
    let progress = assess(0, &[facts("items", true, false, Reason::SteppedWindow)]);
    let mut value = json!({"status": "succeeded", "records": 0});
    progress.mark_result(&mut value);
    assert_eq!(value["progress"], json!(false));
    let line = &value["progress_streams"][0];
    assert_eq!(line["stream"], "items");
    assert_eq!(line["progress"], json!(false));
    assert_eq!(line["cursor_advanced"], json!(false));
    assert_eq!(line["reason"], "stepped_window");
    assert_eq!(line["hint"], Reason::SteppedWindow.hint());
    assert_eq!(value["warning"]["code"], "RNL-RUN-NO-PROGRESS");
    assert!(value.get("empty_streams").is_none());
}

#[test]
fn the_result_of_a_run_with_progress_carries_no_progress_keys() {
    let progress = assess(5, &[facts("items", true, true, Reason::CaughtUp)]);
    let mut value = json!({"status": "succeeded"});
    progress.mark_result(&mut value);
    assert_eq!(value, json!({"status": "succeeded"}));
}

#[test]
fn the_note_is_taken_once_and_the_next_take_finds_nothing() {
    assert!(take().is_none());
    note(assess(
        0,
        &[facts("items", true, false, Reason::SteppedWindow)],
    ));
    let taken = take().expect("the run's assessment");
    assert!(!taken.progress);
    assert!(take().is_none());
}

#[test]
fn the_code_has_a_registry_row_with_a_hint() {
    let entry = crate::diagnostic_registry::lookup(CODE).expect("registered");
    assert_eq!(entry.krate, "runnel-core");
    assert!(!entry.action.is_empty());
}

#[test]
fn the_stored_form_names_the_empty_streams_and_reads_back_whole() {
    let progress = assess(
        0,
        &[
            facts("items", true, false, Reason::SteppedWindow),
            facts("countries", false, false, Reason::CaughtUp),
        ],
    );
    let stored = serde_json::to_value(&progress).unwrap();
    assert_eq!(stored["progress"], false);
    assert_eq!(stored["streams"][0]["stream"], "items");
    assert_eq!(stored["streams"][0]["reason"], "stepped_window");
    assert_eq!(stored["empty_streams"][0], "countries");
    assert!(stored.get("empty").is_none(), "{stored}");
    let read: RunProgress = serde_json::from_value(stored).unwrap();
    assert_eq!(read, progress);
}

#[test]
fn a_run_with_progress_stores_only_the_flag() {
    let stored =
        serde_json::to_value(assess(2, &[facts("items", true, true, Reason::CaughtUp)])).unwrap();
    assert_eq!(stored, serde_json::json!({"progress": true}));
    let read: RunProgress = serde_json::from_value(stored).unwrap();
    assert!(read.progress && read.streams.is_empty() && read.empty.is_empty());
}
