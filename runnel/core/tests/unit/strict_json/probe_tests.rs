//! The probed selection walk: the value at each probe path is kept while the selected records are
//! handed on, and every other part of the document is held to the strict rules as it is without
//! probes.

use super::*;
use crate::execution::response_probe::{MAX_PROBE_BYTES, ProbeSet, ProbeSink};
use serde_json::{Value, json};

fn path(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|key| (*key).to_owned()).collect()
}

fn probes(paths: &[&[&str]]) -> ProbeSet {
    ProbeSet::new(paths.iter().map(|probe| path(probe)).collect())
}

/// What one walk made of its document.
struct Walked {
    result: Result<(), JsonItemsDecodeError>,
    records: Vec<Value>,
    captured: Value,
}

/// Walk `body` for `selection`, keeping the values at the probes of `set` when there is a set.
fn walk(body: &[u8], selection: &[&str], set: Option<&ProbeSet>, max_records: usize) -> Walked {
    let selection = path(selection);
    let sink = set.map(ProbeSink::new);
    let mut records = Vec::new();
    let result = stream_strict_json_selection_probed(
        body,
        &selection,
        sink.as_ref(),
        max_records,
        &RetainedGuard::unlimited(),
        Some(1024 * 1024),
        |value| {
            records.push(value);
            Ok(())
        },
    );
    Walked {
        result,
        records,
        captured: sink.map_or(Value::Null, ProbeSink::take),
    }
}

/// The kind of outcome, so that walks compare whatever their errors carry.
fn kind(result: &Result<(), JsonItemsDecodeError>) -> &'static str {
    match result {
        Ok(()) => "ok",
        Err(JsonItemsDecodeError::InvalidJson) => "invalid",
        Err(JsonItemsDecodeError::RecordBudget) => "record budget",
        Err(JsonItemsDecodeError::Oversized) => "oversized",
        Err(JsonItemsDecodeError::Emit(_)) => "emit",
    }
}

#[test]
fn a_probe_keeps_its_value_whichever_side_of_the_records_it_is_on() {
    let set = probes(&[&["next"]]);
    for body in [
        &br#"{"items":[{"id":1},{"id":2}],"next":"abc"}"#[..],
        &br#"{"next":"abc","items":[{"id":1},{"id":2}]}"#[..],
    ] {
        let walked = walk(body, &["items"], Some(&set), 10);
        assert!(walked.result.is_ok());
        assert_eq!(walked.records, vec![json!({"id":1}), json!({"id":2})]);
        assert_eq!(walked.captured, json!({"next":"abc"}));
    }
}

#[test]
fn a_nested_probe_keeps_only_its_own_keys_beside_the_selection() {
    let body = br#"{"meta":{"next":"x","count":3},"data":{"items":[{"id":1}]}}"#;
    let walked = walk(
        body,
        &["data", "items"],
        Some(&probes(&[&["meta", "next"]])),
        10,
    );
    assert!(walked.result.is_ok());
    assert_eq!(walked.records, vec![json!({"id":1})]);
    assert_eq!(walked.captured, json!({"meta":{"next":"x"}}));

    // A probe under a selected object keeps its value beside the records.
    let body = br#"{"data":{"items":[{"id":1}],"next":"y"}}"#;
    let walked = walk(
        body,
        &["data", "items"],
        Some(&probes(&[&["data", "next"]])),
        10,
    );
    assert_eq!(walked.records, vec![json!({"id":1})]);
    assert_eq!(walked.captured, json!({"data":{"next":"y"}}));

    let body = br#"{"meta":{"next":"x","count":3},"data":{"items":[{"id":1}],"next":"y"}}"#;
    let set = probes(&[&["meta", "next"], &["data", "next"]]);
    let walked = walk(body, &["data", "items"], Some(&set), 10);
    assert_eq!(walked.records, vec![json!({"id":1})]);
    assert_eq!(
        walked.captured,
        json!({"meta":{"next":"x"},"data":{"next":"y"}})
    );
}

#[test]
fn an_absent_probe_leaves_no_key_and_a_falsy_probe_value_is_kept_as_it_is() {
    let set = probes(&[&["meta", "next"], &["token"]]);
    let walked = walk(
        br#"{"meta":{"count":1},"items":[{"id":1}]}"#,
        &["items"],
        Some(&set),
        10,
    );
    assert!(walked.result.is_ok());
    assert_eq!(walked.captured, Value::Null);
    let walked = walk(
        br#"{"meta":{"count":3},"token":"t","items":[]}"#,
        &["items"],
        Some(&set),
        10,
    );
    assert_eq!(walked.captured, json!({"token":"t"}));
    for falsy in ["null", "false", "\"\"", "0", "0.0"] {
        let body = format!(r#"{{"items":[],"token":{falsy}}}"#);
        let walked = walk(body.as_bytes(), &["items"], Some(&set), 10);
        let expected: Value = serde_json::from_str(falsy).unwrap();
        assert!(walked.result.is_ok(), "{falsy}");
        assert_eq!(walked.captured, json!({"token": expected}), "{falsy}");
    }
}

#[test]
fn a_probe_through_an_array_or_a_scalar_captures_nothing_and_still_selects() {
    let set = probes(&[&["meta", "next"]]);
    for body in [
        &br#"{"meta":[{"next":"x"}],"items":[{"id":1}]}"#[..],
        &br#"{"meta":5,"items":[{"id":1}]}"#[..],
        &br#"{"meta":1.5,"items":[{"id":1}]}"#[..],
        &br#"{"meta":"text","items":[{"id":1}]}"#[..],
    ] {
        let walked = walk(body, &["items"], Some(&set), 10);
        assert!(walked.result.is_ok());
        assert_eq!(walked.records, vec![json!({"id":1})]);
        assert_eq!(walked.captured, Value::Null);
    }
}

#[test]
fn probing_never_changes_what_the_selection_gives_or_how_it_fails() {
    let documents = [
        r#"{"items":[{"id":1},{"id":2}],"next":"abc","meta":{"next":"x","count":3}}"#,
        r#"{"items":[{"id":1}],"meta":{"next":null}}"#,
        r#"{"items":[]}"#,
        r#"{"x":[{"next":1}],"items":[{"id":3}]}"#,
        r#"{"items":{"id":1},"next":{"a":[1,2,{"b":null}]}}"#,
        r#"{"unused":{"a":[1.50,12345678901234567890123]},"items":[1,2],"meta":1.5}"#,
        r#"{"items":[{"id":1}],"next":{"a":1,"a":2}}"#,
        r#"{"items":[{"id":1}],"meta":{"next":1}"#,
        r#"{"items":[{"id":1}]} trailing"#,
    ];
    let probe_sets = [
        probes(&[&["next"]]),
        probes(&[&["meta", "next"]]),
        probes(&[&["meta"], &["next"]]),
        probes(&[&["next"], &["meta", "next"], &["x", "next"]]),
    ];
    for document in documents {
        let plain = walk(document.as_bytes(), &["items"], None, 100);
        for set in &probe_sets {
            let probed = walk(document.as_bytes(), &["items"], Some(set), 100);
            assert_eq!(
                kind(&probed.result),
                kind(&plain.result),
                "{document} {:?}",
                set.paths()
            );
            assert_eq!(probed.records, plain.records, "{document}");
        }
    }
}

#[test]
fn a_repeated_key_or_a_syntax_error_fails_the_page_with_and_without_probes() {
    let bad = [
        &br#"{"unused":{"a":1,"a":2},"items":[]}"#[..],
        &br#"{"items":[{"id":1}"#[..],
        &br#"{"items":[{"id":1}]} trailing"#[..],
        &br#"{"items":[{"id":1,"id":2}]}"#[..],
        &br#"{"items":[],"next":"abc","next":"def"}"#[..],
        &br#"{"items":[],"meta":{"next":1,"next":2}}"#[..],
        &br#"{"items":[],"next":{"a":1,"a":2}}"#[..],
        &br#"{"items":[],"next":[1,2,,]}"#[..],
        &br#"{"items":[],"meta":[{"next":1,"next":2}]}"#[..],
        &br#"{"items":[],"meta":{"next":"x""#[..],
        &br#"{"items":[],"next":"abc""#[..],
        &br#"{"items":[]} trailing"#[..],
        &br#"{"items":[],"next":1,"next":2}"#[..],
    ];
    let probe_sets = [
        None,
        Some(probes(&[&["next"]])),
        Some(probes(&[&["meta", "next"]])),
    ];
    for body in bad {
        for set in &probe_sets {
            let walked = walk(body, &["items"], set.as_ref(), 10);
            assert_eq!(
                kind(&walked.result),
                "invalid",
                "{} with {:?}",
                String::from_utf8_lossy(body),
                set.as_ref().map(ProbeSet::paths)
            );
        }
    }
}

#[test]
fn a_probe_value_over_the_page_budget_fails_as_oversized() {
    let set = probes(&[&["next"]]);
    let body = format!(
        r#"{{"items":[],"next":"{}"}}"#,
        "x".repeat(MAX_PROBE_BYTES + 1)
    );
    let walked = walk(body.as_bytes(), &["items"], Some(&set), 10);
    assert_eq!(kind(&walked.result), "oversized");

    // The budget is for the whole page: two captures of 150 kB each fit alone, not together.
    let set = probes(&[&["a"], &["b"]]);
    let half = "x".repeat(150_000);
    let body = format!(r#"{{"a":"{half}","items":[]}}"#);
    let walked = walk(body.as_bytes(), &["items"], Some(&set), 10);
    assert!(walked.result.is_ok());
    assert_eq!(walked.captured, json!({"a": half}));
    let body = format!(r#"{{"a":"{half}","b":"{half}","items":[]}}"#);
    let walked = walk(body.as_bytes(), &["items"], Some(&set), 10);
    assert_eq!(kind(&walked.result), "oversized");
}

#[test]
fn a_probe_that_overlaps_the_selection_is_refused_by_the_caller_check() {
    let set = probes(&[&["data", "next"]]);
    // The selection is a prefix of the probe, or the probe of the selection: both overlap.
    assert!(!set.disjoint_from(&path(&["data"])));
    assert!(!set.disjoint_from(&path(&["data", "next"])));
    assert!(!set.disjoint_from(&path(&["data", "next", "deeper"])));
    assert!(set.disjoint_from(&path(&["data", "items"])));
    let sink = ProbeSink::new(&set);
    assert!(!sink.disjoint_from(&path(&["data"])));
    assert!(sink.disjoint_from(&path(&["data", "items"])));
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "overlaps the selected path")]
fn a_walk_with_an_overlapping_probe_fails_its_debug_check() {
    let set = probes(&[&["data", "next"]]);
    walk(
        br#"{"data":{"next":"x","items":[]}}"#,
        &["data"],
        Some(&set),
        10,
    );
}
