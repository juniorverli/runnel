use super::*;

#[test]
fn private_number_token_in_source_object_is_not_a_number() {
    for input in [
        br#"{"id":{"$serde_json::private::Number":"1"}}"#.as_slice(),
        br#"{"id":{"\u0024serde_json::private::Number":"1"}}"#.as_slice(),
    ] {
        let parsed = parse_strict_json(input).unwrap();
        assert_eq!(parsed["id"]["$serde_json::private::Number"], "1");
        let guarded = parse_strict_json_guarded(input, &RetainedGuard::unlimited()).unwrap();
        assert_eq!(guarded, parsed);
    }
    assert!(
        parse_strict_json(
            br#"{"id":{"$serde_json::private::Number":"1","$serde_json::private::Number":"2"}}"#
        )
        .is_err()
    );
    let records = extract_strict_json_items(
        br#"{"items":[{"id":{"$serde_json::private::Number":"1"}}]}"#,
        &["items".into()],
        10,
    )
    .ok()
    .unwrap();
    assert_eq!(records[0]["id"]["$serde_json::private::Number"], "1");
    let mut selected = Vec::new();
    let input = br#"{"$serde_json::private::Number":{"items":[{"id":1}]}}"#;
    let path = vec![
        "$serde_json::private::Number".to_owned(),
        "items".to_owned(),
    ];
    assert!(
        stream_strict_json_selection(
            input.as_slice(),
            &path,
            10,
            &RetainedGuard::unlimited(),
            None,
            |value| {
                selected.push(value);
                Ok(())
            }
        )
        .is_ok()
    );
    assert_eq!(selected[0]["id"], 1);
}

#[test]
fn owned_key_fallback_is_selected_for_literal_and_escaped_markers() {
    for input in [
        br#"{"$serde_json::private::Number":"1"}"#.as_slice(),
        br#"{"\u0024serde_json::private::Number":"1"}"#.as_slice(),
        br#"{"a":"escaped\nvalue"}"#.as_slice(),
    ] {
        assert!(needs_owned_keys(input));
        assert_eq!(
            parse_strict_json(input).unwrap(),
            parse_with_reader(input, &RetainedGuard::unlimited()).unwrap()
        );
    }
    let simple = br#"{"items":[1,1.25,1e100,{"id":42}]}"#;
    assert!(!needs_owned_keys(simple));
    assert_eq!(
        parse_strict_json(simple).unwrap(),
        parse_with_reader(simple, &RetainedGuard::unlimited()).unwrap()
    );
}

#[test]
#[ignore = "manual parser throughput comparison"]
fn compare_buffered_and_adaptive_parser_throughput() {
    let record =
        r#"{"id":123456789,"updated_at":"2026-11-05T12:34:56Z","name":"example","amount":1.23}"#;
    let input = format!("[{}]", vec![record; 10_000].join(","));
    let parse_slice = || {
        let guard = RetainedGuard::unlimited();
        let mut deserializer = serde_json::Deserializer::from_slice(input.as_bytes());
        let value = RootSeed { guard: &guard }
            .deserialize(&mut deserializer)
            .unwrap();
        deserializer.end().unwrap();
        value
    };
    assert_eq!(parse_slice(), parse_strict_json(input.as_bytes()).unwrap());
    let start = std::time::Instant::now();
    for _ in 0..3 {
        std::hint::black_box(parse_slice());
    }
    let slice = start.elapsed();
    let start = std::time::Instant::now();
    for _ in 0..3 {
        std::hint::black_box(parse_strict_json(input.as_bytes()).unwrap());
    }
    eprintln!(
        "bytes={} iterations=3 slice_ms={} adaptive_ms={}",
        input.len(),
        slice.as_millis(),
        start.elapsed().as_millis()
    );
}
use crate::execution::MemoryBudget;
use serde_json::json;
use std::sync::Arc;

#[test]
fn strict_parse_keeps_exact_numbers_and_rejects_duplicate_keys() {
    let value = parse_strict_json(br#"{"a":[1.50,12345678901234567890123],"b":null}"#).unwrap();
    assert_eq!(value["a"][0].to_string(), "1.50");
    assert_eq!(value["a"][1].to_string(), "12345678901234567890123");
    assert!(parse_strict_json(br#"{"a":1,"a":2}"#).is_err());
    assert!(parse_strict_json(br#"{"x":{"a":1,"a":2}}"#).is_err());
}

#[test]
fn a_guarded_parse_fails_at_the_bound_not_after_the_whole_tree() {
    let body = format!("[{}]", vec!["{\"id\":1}"; 10_000].join(","));
    let guard = RetainedGuard::capped(4 * 1024);
    assert_eq!(
        parse_strict_json_guarded(body.as_bytes(), &guard),
        Err(ParseFailure::Budget)
    );
    let roomy = RetainedGuard::capped(64 * 1024 * 1024);
    let value = parse_strict_json_guarded(body.as_bytes(), &roomy).unwrap();
    assert_eq!(value.as_array().unwrap().len(), 10_000);
    assert_eq!(
        parse_strict_json_guarded(b"{\"a\": tru}", &RetainedGuard::unlimited()),
        Err(ParseFailure::Invalid)
    );
}

#[test]
fn a_budgeted_parse_charges_the_shared_budget_and_releases_it() {
    let budget = MemoryBudget::new(8 * 1024 * 1024);
    let body = format!("[{}]", vec!["{\"id\":1}"; 5_000].join(","));
    let guard = RetainedGuard::budgeted(&budget, usize::MAX).unwrap();
    let value = parse_strict_json_guarded(body.as_bytes(), &guard).unwrap();
    let permit = guard.into_permit().unwrap().unwrap();
    let estimate = crate::execution::retained_value_bytes(&value);
    assert_eq!(permit.bytes(), estimate);
    assert_eq!(budget.used(), permit.bytes());
    drop(permit);
    assert_eq!(budget.used(), 0);
    // A budget too small for the document refuses before the tree is complete.
    let small = MemoryBudget::new(64 * 1024);
    let guard = RetainedGuard::budgeted(&small, usize::MAX).unwrap();
    assert_eq!(
        parse_strict_json_guarded(body.as_bytes(), &guard),
        Err(ParseFailure::Budget)
    );
    drop(guard);
    assert_eq!(small.used(), 0);
}

/// The parse charges what it builds as it builds it, and what it charges is what the estimate
/// of the finished value says: both read the same model (`limits.rs`), shape by shape.
#[test]
fn a_finished_parse_has_been_charged_exactly_what_the_estimate_says() {
    let wide = |keys: usize| {
        let fields = (0..keys)
            .map(|index| format!("\"field-{index:05}\":{index}.5"))
            .collect::<Vec<_>>()
            .join(",");
        format!("{{{fields}}}")
    };
    let mut documents: Vec<String> = [
        "null",
        "true",
        "0",
        "-12345678901234567890123",
        "1.50",
        "\"\"",
        "\"text that is rather longer than a small allocation\"",
        "[]",
        "{}",
        "[[],[[]],{},{\"a\":[]}]",
        r#"{"a":{"b":{"c":[1,2,3,{"d":"e"}]}},"f":[null,false,"g"]}"#,
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    // Objects across the single-leaf boundary (11 entries) and well past it; arrays across
    // buffer growth.
    for keys in [1, 5, 11, 12, 13, 20, 100, 1_000, 5_000] {
        documents.push(wide(keys));
    }
    for items in [1, 3, 4, 5, 8, 9, 100, 1_000, 4_097] {
        documents.push(format!("[{}]", vec!["7"; items].join(",")));
    }
    for document in documents {
        let budget = MemoryBudget::new(256 * 1024 * 1024);
        let guard = RetainedGuard::budgeted(&budget, usize::MAX).unwrap();
        let value = parse_strict_json_guarded(document.as_bytes(), &guard).unwrap();
        let permit = guard.into_permit().unwrap().unwrap();
        assert_eq!(
            permit.bytes(),
            crate::execution::retained_value_bytes(&value),
            "{}",
            &document[..document.len().min(60)]
        );
    }
}

#[test]
fn skipped_wide_objects_are_charged_while_they_are_checked_and_returned_after() {
    let keys = (0..50_000)
        .map(|index| format!("\"key-{index:06}\":0"))
        .collect::<Vec<_>>()
        .join(",");
    let document = format!("{{\"unused\":{{{keys}}},\"items\":[{{\"id\":1}}]}}");
    let path = vec!["items".to_owned()];
    let walk = |budget: &Arc<MemoryBudget>| {
        let guard = RetainedGuard::capped(1024 * 1024).with_scratch(budget);
        let mut seen = Vec::new();
        let result = stream_strict_json_selection(
            document.as_bytes(),
            &path,
            10,
            &guard,
            Some(1024 * 1024),
            |value| {
                seen.push(value);
                Ok(())
            },
        );
        (result, seen)
    };
    // Several MiB of key set against a 1 MiB budget: refused, explicitly, and returned.
    let small = MemoryBudget::new(1024 * 1024);
    let (result, seen) = walk(&small);
    assert!(matches!(result, Err(JsonItemsDecodeError::Oversized)));
    assert!(seen.is_empty());
    assert_eq!(small.used(), 0);
    let roomy = MemoryBudget::new(64 * 1024 * 1024);
    let (result, seen) = walk(&roomy);
    assert!(result.is_ok());
    assert_eq!(seen, vec![json!({"id":1})]);
    assert_eq!(roomy.used(), 0);
    assert!(
        roomy.metrics().peak_bytes > 1024 * 1024,
        "{:?}",
        roomy.metrics()
    );
}

#[test]
fn items_arrive_one_at_a_time_and_skipped_parts_stay_strict() {
    let path = vec!["items".to_owned()];
    let mut seen = Vec::new();
    stream_strict_json_items(
        &br#"{"unused":[{"x":0}],"items":[{"id":1},{"id":2}]}"#[..],
        &path,
        10,
        &RetainedGuard::unlimited(),
        Some(1024),
        |value| {
            seen.push(value);
            Ok(())
        },
    )
    .ok()
    .unwrap();
    assert_eq!(seen, vec![json!({"id":1}), json!({"id":2})]);
    for bad in [
        &br#"{"unused":{"a":1,"a":2},"items":[]}"#[..],
        &br#"{"items":[{"id":1},"#[..],
        &br#"{"items":[{"id":1}]} trailing"#[..],
    ] {
        assert!(matches!(
            extract_strict_json_items(bad, &path, 10),
            Err(JsonItemsDecodeError::InvalidJson)
        ));
    }
    assert!(matches!(
        extract_strict_json_items(br#"{"items":[1,2,3]}"#, &path, 2),
        Err(JsonItemsDecodeError::RecordBudget)
    ));
}

fn select(
    body: &[u8],
    path: &[&str],
    max_records: usize,
    cap: Option<usize>,
) -> (Result<(), JsonItemsDecodeError>, Vec<Value>) {
    let path: Vec<String> = path.iter().map(|segment| (*segment).to_owned()).collect();
    let mut seen = Vec::new();
    let result = stream_strict_json_selection(
        body,
        &path,
        max_records,
        &RetainedGuard::unlimited(),
        cap,
        |value| {
            seen.push(value);
            Ok(())
        },
    );
    (result, seen)
}

#[test]
fn a_selection_follows_object_keys_and_array_indexes_and_hands_on_each_record() {
    let body = br#"{"skip":{"a":[1,2]},"data":[{"rows":[{"id":1},{"id":2}]},{"rows":[{"id":3}]}]}"#;
    let (result, seen) = select(body, &["data", "0", "rows"], 10, Some(1024));
    assert!(result.is_ok());
    assert_eq!(seen, vec![json!({"id":1}), json!({"id":2})]);
    // An index past the end, a key that is absent and a step through a scalar select nothing.
    for path in [
        &["data", "5", "rows"][..],
        &["nope"],
        &["skip", "a", "0", "x"],
    ] {
        let (result, seen) = select(body, path, 10, Some(1024));
        assert!(result.is_ok());
        assert!(seen.is_empty(), "{path:?}");
    }
}

#[test]
fn a_selected_object_is_one_record_and_is_bounded_like_any_record() {
    let (result, seen) = select(br#"{"data":{"id":1,"n":[1,2]}}"#, &["data"], 10, Some(1024));
    assert!(result.is_ok());
    assert_eq!(seen, vec![json!({"id":1,"n":[1,2]})]);
    let wide = format!("{{\"data\":{{\"blob\":\"{}\"}}}}", "x".repeat(4096));
    let (result, seen) = select(wide.as_bytes(), &["data"], 10, Some(1024));
    assert!(matches!(result, Err(JsonItemsDecodeError::Oversized)));
    assert!(seen.is_empty());
    let (result, _) = select(br#"{"data":{"id":1}}"#, &["data"], 0, Some(1024));
    assert!(matches!(result, Err(JsonItemsDecodeError::RecordBudget)));
    for falsy in ["null", "false", "0", "0.0", "\"\"", "{}", "[]"] {
        let body = format!("{{\"data\":{falsy}}}");
        let (result, seen) = select(body.as_bytes(), &["data"], 0, Some(1024));
        assert!(result.is_ok() && seen.is_empty(), "{falsy}");
    }
    for truthy in ["true", "7", "1.5", "\"x\""] {
        let body = format!("{{\"data\":{truthy}}}");
        let (result, _) = select(body.as_bytes(), &["data"], 10, Some(1024));
        assert!(
            matches!(result, Err(JsonItemsDecodeError::InvalidJson)),
            "{truthy}"
        );
    }
}

#[test]
fn a_selection_stays_strict_everywhere_it_does_not_keep() {
    for bad in [
        &br#"{"skip":{"a":1,"a":2},"data":[]}"#[..],
        br#"{"data":[],"skip":{"a":1,"a":2}}"#,
        br#"{"data":[],"data":[]}"#,
        br#"{"data":[{"id":1,"id":2}]}"#,
        br#"{"data":[]} x"#,
        br#"{"data":[{"id":1}"#,
        br#"{"skip":[1,2,,],"data":[]}"#,
    ] {
        let (result, _) = select(bad, &["data"], 10, Some(1024));
        assert!(
            matches!(result, Err(JsonItemsDecodeError::InvalidJson)),
            "{}",
            String::from_utf8_lossy(bad)
        );
    }
}

#[test]
fn an_oversized_record_fails_explicitly_and_an_emit_refusal_is_reported() {
    let path = vec!["items".to_owned()];
    let wide = format!(
        "{{\"items\":[{{\"id\":1}},{{\"blob\":\"{}\"}}]}}",
        "x".repeat(4096)
    );
    let mut seen = 0;
    let result = stream_strict_json_items(
        wide.as_bytes(),
        &path,
        10,
        &RetainedGuard::unlimited(),
        Some(1024),
        |_| {
            seen += 1;
            Ok(())
        },
    );
    assert!(matches!(result, Err(JsonItemsDecodeError::Oversized)));
    assert_eq!(seen, 1, "the first record was delivered before the bad one");
    let result = stream_strict_json_items(
        &br#"{"items":[{"id":1}]}"#[..],
        &path,
        10,
        &RetainedGuard::unlimited(),
        None,
        |_| Err(ExecutionError::Sink),
    );
    assert!(matches!(
        result,
        Err(JsonItemsDecodeError::Emit(ExecutionError::Sink))
    ));
}
