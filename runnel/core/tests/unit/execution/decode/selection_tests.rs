//! Reading an ordinary JSON document selectively yields exactly what decoding it whole and
//! running the extractor over it yields: the same records in the same order, and the same
//! failures, for every shape of document and path.
use super::super::extractor::{RecordExpander, RecordExtractor};
use super::super::response_probe::{MAX_PROBE_BYTES, ProbeSet, ProbeSink};
use super::*;
use serde_json::json;

/// Hands out one byte per read, the worst case for look-ahead across buffer edges.
struct Trickle<'a>(&'a [u8]);

impl Read for Trickle<'_> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let Some((first, rest)) = self.0.split_first() else {
            return Ok(0);
        };
        if out.is_empty() {
            return Ok(0);
        }
        out[0] = *first;
        self.0 = rest;
        Ok(1)
    }
}

fn segments(path: &[&str]) -> Vec<String> {
    path.iter().map(|segment| (*segment).to_owned()).collect()
}

/// What the buffered pipeline makes of `body` at `path`.
fn whole(body: &[u8], path: &[&str], limit: usize) -> Result<Vec<Value>> {
    let document = Decoder::Json.decode(body, limit, usize::MAX, &mut 0)?;
    RecordExtractor::Dpath {
        path: segments(path),
        expander: None,
    }
    .extract(&document, limit)
}

/// What selective reading makes of the same.
fn selected(body: &[u8], path: &[&str], limit: usize) -> Result<Vec<Value>> {
    let mut reader = Buffered::new(Trickle(body), 16);
    let mut records = Vec::new();
    let path = segments(path);
    Decoder::Json.decode_each(
        &mut reader,
        &StreamLimits {
            max_records: limit,
            max_bytes: usize::MAX,
            record_bytes: usize::MAX,
            path: &path,
            memory: None,
            probes: None,
        },
        &Cell::new(0),
        &mut |record| {
            records.push(record);
            Ok(())
        },
    )?;
    Ok(records)
}

const DOCUMENTS: &[&str] = &[
    // Ordinary shapes.
    r#"{"items":[{"id":1},{"id":2}],"meta":{"n":1}}"#,
    r#"{"a":{"b":{"items":[1,2,3]}},"x":[{"id":7}]}"#,
    r#"[{"id":1},{"id":2}]"#,
    r#"{"rows":[[{"id":1}],[{"id":2},{"id":3}]],"items":{"id":9,"deep":{"k":[1,2]}}}"#,
    r#"{"unused":{"a":{"b":[1,{"c":[]}]}},"items":[{"id":3}],"tail":[{"x":{"y":1}}]}"#,
    r#"{"items":[],"x":{}}"#,
    r#"{"items":{"id":1}}"#,
    r#"{"items":{}}"#,
    r#"{"0":[{"id":1}],"1":{"id":2}}"#,
    " \n{ \"items\" : [ {\"id\":1} ] } \n",
    // Exact numbers and text.
    r#"{"items":[{"v":1.50,"w":12345678901234567890123,"s":"éé\n"}]}"#,
    r#"{"items":[1.5,2.25,-0.0]}"#,
    // What a path may address besides records: falsy values are an empty page.
    r#"{"a":null,"b":false,"c":0,"d":"","e":{},"f":[],"g":0.0,"h":-0.0,"i":0e5,"j":0.000}"#,
    // And truthy scalars, which fail the page.
    r#"{"a":true,"b":1,"c":"x","d":1.5,"e":-1,"f":18446744073709551615}"#,
    // A document that is itself a scalar.
    "5",
    "\"s\"",
    "null",
    "[]",
    "{}",
    "true",
    "false",
    "1.5",
    "0",
    "0.0",
    "\"\"",
    // An empty body is an empty page; whitespace is not a document.
    "",
    "   ",
    // Documents that are not strict JSON, wherever the fault lies.
    r#"{"items":[{"id":1}"#,
    r#"{"items":[{"id":1}]} trailing"#,
    r#"{"items":[{"id":1}],"items":[]}"#,
    r#"{"unused":{"a":1,"a":2},"items":[]}"#,
    r#"{"items":[],"unused":{"a":1,"a":2}}"#,
    r#"{"items":[{"id":1,"id":2}]}"#,
    r#"{"items":{"a":1,"a":2}}"#,
    r#"{"unused":[1,2,{"a":tru}],"items":[]}"#,
    r#"{"items":[1,]}"#,
    r#"{"items":[{"id":1}],"x":}"#,
    "[",
    "{",
];

const PATHS: &[&[&str]] = &[
    &[],
    &["items"],
    &["items", "0"],
    &["items", "1"],
    &["items", "9"],
    &["items", "id"],
    &["items", "deep", "k"],
    &["meta"],
    &["meta", "n"],
    &["a"],
    &["a", "b"],
    &["a", "b", "items"],
    &["a", "b", "items", "1"],
    &["rows"],
    &["rows", "1"],
    &["rows", "1", "0"],
    &["x"],
    &["x", "0"],
    &["missing"],
    &["0"],
    &["1"],
    &["0", "id"],
    &["b"],
    &["c"],
    &["d"],
    &["e"],
    &["f"],
    &["g"],
    &["h"],
    &["i"],
    &["j"],
];

#[test]
fn selecting_gives_what_decoding_whole_and_extracting_gives() {
    let mut compared = 0usize;
    let mut records_seen = 0usize;
    for document in DOCUMENTS {
        for path in PATHS {
            for limit in [100, 1, 0] {
                let expected = whole(document.as_bytes(), path, limit);
                let actual = selected(document.as_bytes(), path, limit);
                let case = format!("document {document:?} path {path:?} limit {limit}");
                match &expected {
                    // Whole decoding reports a fault anywhere in the document before it looks at
                    // the limit; reading as it goes can reach the limit first. Either way the
                    // page fails, and never succeeds.
                    Err(ExecutionError::Response) if limit < 100 => {
                        assert!(
                            matches!(
                                actual,
                                Err(ExecutionError::Response | ExecutionError::Budget)
                            ),
                            "{case}: {actual:?}"
                        );
                    }
                    _ => assert_eq!(actual, expected, "{case}"),
                }
                compared += 1;
                records_seen += expected.map_or(0, |records| records.len());
            }
        }
    }
    assert!(compared > 3_000, "{compared}");
    assert!(
        records_seen > 50,
        "the cases select something: {records_seen}"
    );
}

#[test]
fn a_selected_record_goes_to_the_sink_before_the_document_ends() {
    // Records are handed on as they are parsed: a failure after them is still a failed page,
    // and the caller is the one that decides nothing is published for it.
    let mut seen = Vec::new();
    let path = segments(&["items"]);
    let mut reader = Buffered::new(
        Cursor::new(br#"{"items":[{"id":1},{"id":2}],"late":{"a":1,"a":2}}"#.to_vec()),
        16,
    );
    let result = Decoder::Json.decode_each(
        &mut reader,
        &StreamLimits {
            max_records: 10,
            max_bytes: usize::MAX,
            record_bytes: usize::MAX,
            path: &path,
            memory: None,
            probes: None,
        },
        &Cell::new(0),
        &mut |record| {
            seen.push(record);
            Ok(())
        },
    );
    assert_eq!(result, Err(ExecutionError::Response));
    assert_eq!(seen, vec![json!({"id":1}), json!({"id":2})]);
}

#[test]
fn a_gzipped_document_is_selected_the_same() {
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;
    let plain = br#"{"skip":{"a":[1,2,3]},"items":[{"id":1},{"id":2}]}"#;
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(plain).unwrap();
    let zipped = encoder.finish().unwrap();
    let decoder = json_decoder(&json!({"decoder":{
        "type":"GzipDecoder","decoder":{"type":"JsonDecoder"}
    }}))
    .unwrap();
    assert!(decoder.selects());
    let path = segments(&["items"]);
    for body in [&zipped[..], &plain[..]] {
        let mut reader = Buffered::new(Trickle(body), 16);
        let mut records = Vec::new();
        decoder
            .decode_each(
                &mut reader,
                &StreamLimits {
                    max_records: 10,
                    max_bytes: 1 << 20,
                    record_bytes: 1 << 20,
                    path: &path,
                    memory: None,
                    probes: None,
                },
                &Cell::new(0),
                &mut |record| {
                    records.push(record);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(records, vec![json!({"id":1}), json!({"id":2})]);
    }
    // The expanded body is held to the same limit as ever.
    let mut reader = Buffered::new(Trickle(&zipped), 16);
    let path = segments(&["items"]);
    assert_eq!(
        decoder.decode_each(
            &mut reader,
            &StreamLimits {
                max_records: 10,
                max_bytes: plain.len() - 1,
                record_bytes: 1 << 20,
                path: &path,
                memory: None,
                probes: None,
            },
            &Cell::new(0),
            &mut |_| Ok(()),
        ),
        Err(ExecutionError::Budget)
    );
}

#[test]
fn only_a_json_document_selects() {
    for decoder in [
        serde_json::json!({"type":"JsonlDecoder"}),
        serde_json::json!({"type":"CsvDecoder"}),
        serde_json::json!({"type":"XmlDecoder"}),
        serde_json::json!({"type":"JsonItemsDecoder","items_path":"items"}),
        serde_json::json!({"type":"ZipfileDecoder","decoder":{"type":"JsonDecoder"}}),
    ] {
        assert!(
            !json_decoder(&json!({"decoder": decoder}))
                .unwrap()
                .selects(),
            "{decoder}"
        );
    }
    assert!(json_decoder(&json!({})).unwrap().selects());
    assert!(
        json_decoder(&json!({"decoder":{"type":"JsonDecoder"}}))
            .unwrap()
            .selects()
    );
}

/// The records an expander makes out of the selected items equal those it makes out of the
/// whole document's items.
#[test]
fn an_expander_over_selected_items_equals_expanding_the_whole_document() {
    let body = br#"{"meta":{"n":1},"data":[
        {"id":1,"children":[{"c":1},{"c":2}],"keep":true},
        {"id":2,"children":[]},{"id":3},{"id":4,"children":[{"c":9}]}]}"#;
    for extra in [
        json!({}),
        json!({"remain_original_record":true}),
        json!({"merge_parent":true}),
        json!({"on_no_records":"emit_parent"}),
        json!({"merge_parent":true,"remain_original_record":true,"on_no_records":"emit_parent"}),
    ] {
        let mut spec = json!({"type":"RecordExpander","expand_records_from_field":["children"]});
        for (key, value) in extra.as_object().unwrap() {
            spec[key] = value.clone();
        }
        let extractor = RecordExtractor::Dpath {
            path: segments(&["data"]),
            expander: Some(RecordExpander::compile(&spec).unwrap()),
        };
        let document = Decoder::Json
            .decode(body, usize::MAX, usize::MAX, &mut 0)
            .unwrap();
        let expected = extractor.extract(&document, 100);
        assert_eq!(extractor.selection(), Some(&segments(&["data"])[..]));
        let items = selected(body, &["data"], 100).unwrap();
        let mut emitted = 0;
        let mut actual = Vec::new();
        let result = items.into_iter().try_for_each(|item| {
            // `extract_each` reads an item the way an incrementally decoded page presents it.
            let mut one = Vec::new();
            RecordExtractor::Dpath {
                path: Vec::new(),
                expander: extractor_expander(&extractor),
            }
            .extract_each(item, &mut emitted, 100, &mut |record| {
                one.push(record);
                Ok(())
            })?;
            actual.extend(one);
            Ok(())
        });
        assert_eq!(result.map(|()| actual), expected, "{extra}");
    }
}

fn extractor_expander(extractor: &RecordExtractor) -> Option<RecordExpander> {
    match extractor {
        RecordExtractor::Dpath { expander, .. } => expander.clone(),
        RecordExtractor::Combined { .. }
        | RecordExtractor::ObjectValues { .. }
        | RecordExtractor::Mapped { .. } => None,
    }
}

#[test]
fn a_wildcard_or_a_combination_is_not_selectable() {
    let wildcard = RecordExtractor::Dpath {
        path: segments(&["data", "*", "items"]),
        expander: None,
    };
    assert_eq!(wildcard.selection(), None);
    let combined = RecordExtractor::Combined {
        extractors: vec![],
        first_match: false,
        skip_empty: false,
    };
    assert_eq!(combined.selection(), None);
    let plain = RecordExtractor::Dpath {
        path: segments(&["a", "0", "b"]),
        expander: None,
    };
    assert_eq!(plain.selection(), Some(&segments(&["a", "0", "b"])[..]));
}

#[test]
fn a_probed_selection_keeps_its_probe_through_a_gzip_layer() {
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;
    let plain = br#"{"skip":{"a":[1,2,3]},"items":[{"id":1},{"id":2}],"next":"abc"}"#;
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(plain).unwrap();
    let zipped = encoder.finish().unwrap();
    let decoder = json_decoder(&json!({"decoder":{
        "type":"GzipDecoder","decoder":{"type":"JsonDecoder"}
    }}))
    .unwrap();
    let path = segments(&["items"]);
    let set = ProbeSet::new(vec![segments(&["next"])]);
    for body in [&zipped[..], &plain[..]] {
        let sink = ProbeSink::new(&set);
        let mut reader = Buffered::new(Trickle(body), 16);
        let mut records = Vec::new();
        decoder
            .decode_each(
                &mut reader,
                &StreamLimits {
                    max_records: 10,
                    max_bytes: 1 << 20,
                    record_bytes: 1 << 20,
                    path: &path,
                    memory: None,
                    probes: Some(&sink),
                },
                &Cell::new(0),
                &mut |record| {
                    records.push(record);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(records, vec![json!({"id":1}), json!({"id":2})]);
        assert_eq!(sink.take(), json!({"next":"abc"}));
    }
}

#[test]
fn a_probe_value_over_the_page_budget_is_a_budget_error_at_decode_level() {
    let set = ProbeSet::new(vec![segments(&["next"])]);
    let sink = ProbeSink::new(&set);
    let big = "x".repeat(MAX_PROBE_BYTES + 1);
    let body = format!(r#"{{"items":[{{"id":1}}],"next":"{big}"}}"#);
    let path = segments(&["items"]);
    let mut reader = Buffered::new(Trickle(body.as_bytes()), 16);
    let mut delivered = 0;
    let result = Decoder::Json.decode_each(
        &mut reader,
        &StreamLimits {
            max_records: 10,
            max_bytes: usize::MAX,
            record_bytes: usize::MAX,
            path: &path,
            memory: None,
            probes: Some(&sink),
        },
        &Cell::new(0),
        &mut |_| {
            delivered += 1;
            Ok(())
        },
    );
    assert_eq!(result, Err(ExecutionError::Budget));
    assert_eq!(
        delivered, 1,
        "the record before the oversized capture was delivered"
    );
}
