use super::*;
use std::collections::BTreeMap;

fn stream() -> Stream {
    Stream {
        path: "/garden/v1/plots/trays".to_owned(),
        name: "plots_trays".to_owned(),
        shape: Shape::Entities,
        paging: Paging::PageCount,
        page_size_parameter: Some("pageSize".to_owned()),
        page_size_override: None,
        primary_key: vec!["id".to_owned()],
        request_parameters: BTreeMap::new(),
        incremental: None,
    }
}

#[test]
fn scalars_are_plain_only_when_safe() {
    assert_eq!(scalar("/garden/v1/specimens"), "/garden/v1/specimens");
    assert_eq!(scalar("yes"), "\"yes\"");
    assert_eq!(scalar("1abc"), "\"1abc\"");
    assert_eq!(scalar("a,b"), "\"a,b\"");
    assert_eq!(quoted("a\"b\\c\n"), "\"a\\\"b\\\\c\\n\"");
}

#[test]
fn splice_replaces_only_the_marked_lines_and_refuses_a_missing_marker() {
    let manifest = format!(
        "definitions:\n  keep: 1\n{DEFINITIONS_BEGIN}\n  old: 1\n{DEFINITIONS_END}\nstreams:\n  - a\n{STREAMS_BEGIN}\n  - old\n{STREAMS_END}\n"
    );
    let text = splice(&manifest, &[stream()], "from a test").unwrap();
    assert!(text.contains("  keep: 1\n"));
    assert!(!text.contains("old"));
    assert!(text.contains("  plots_trays_stream:\n"));
    assert!(text.contains("  - \"#/definitions/plots_trays_stream\"\n"));
    assert_eq!(splice(&text, &[stream()], "from a test").unwrap(), text);
    assert!(splice("streams:\n", &[], "x").is_err());
}

#[test]
fn a_filter_reads_the_time_field_from_the_window_start() {
    let mut stream = stream();
    stream.incremental = Some(Incremental {
        mode: IncrementalMode::Filter,
        cursor_field: "observed_at".to_owned(),
    });
    let mut out = String::new();
    definition(&stream, &mut out);
    assert!(out.contains(
        "    incremental_sync:\n      type: DatetimeBasedCursor\n      cursor_field: observed_at\n"
    ));
    assert!(out.contains("      lookback_window: P1D\n"));
    assert!(out.contains(&format!("        datetime: \"{INCREMENTAL_START}\"\n")));
    assert!(
        !out.contains("is_data_feed"),
        "a filter stops nothing early"
    );
    assert!(out.contains(
        "        request_parameters:\n          observed_at: \"greaterthan:{{ stream_interval.start_time }}\"\n"
    ));
    assert!(out.contains("    retriever:\n      $ref: \"#/definitions/page_count_retriever\""));
}

#[test]
fn a_data_feed_sorts_newest_first_and_stops_at_the_window() {
    let mut stream = stream();
    stream
        .request_parameters
        .insert("include".to_owned(), "habitat".to_owned());
    stream.incremental = Some(Incremental {
        mode: IncrementalMode::DataFeed,
        cursor_field: "observed_at".to_owned(),
    });
    let mut out = String::new();
    definition(&stream, &mut out);
    assert!(out.contains("      is_data_feed: true\n"));
    assert!(out.contains(
        "        request_parameters:\n          include: \"habitat\"\n          sortBy: \"observed_at\"\n          sortOrder: \"descending\"\n"
    ));
}

#[test]
fn a_stream_without_an_incremental_read_has_no_cursor() {
    let mut out = String::new();
    definition(&stream(), &mut out);
    assert!(!out.contains("incremental_sync"));
    assert!(!out.contains("stream_interval"));
}
