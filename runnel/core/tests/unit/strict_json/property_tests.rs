//! Property tests for the strict-JSON parser. The whole-document parser and the streaming walk
//! must agree with a reference written from the rules in `select.rs`, and must reject what the
//! strict rules reject. Fixed seeds make every run draw the same inputs; nothing is persisted.

use super::*;
use crate::execution::response_probe::{ProbeSet, ProbeSink, insert_sparse};
use proptest::prelude::*;
use proptest::{collection, num, sample, test_runner::RngSeed};
use serde_json::{Number, Value, to_string, to_vec};

fn config() -> ProptestConfig {
    ProptestConfig {
        cases: 256,
        max_shrink_iters: 256,
        failure_persistence: None,
        rng_seed: RngSeed::Fixed(0x5EED_0208),
        ..ProptestConfig::default()
    }
}

/// Characters a generated string may hold: any scalar value, plus the ones JSON must escape.
const SPECIAL_CHARS: &[char] = &[
    '"', '\\', '/', '\n', '\r', '\t', '\u{0}', '\u{1f}', '\u{7f}', 'é', '\u{2028}', '😀',
];

fn arb_text() -> impl Strategy<Value = String> {
    collection::vec(
        prop_oneof![
            3 => any::<char>(),
            2 => sample::select(SPECIAL_CHARS),
        ],
        0..=24,
    )
    .prop_map(|chars| chars.into_iter().collect())
}

/// Object keys: mostly random text, plus digits (which index an array when a path walks one)
/// and the arbitrary-precision number token, which the parser must not read as a number.
fn arb_key() -> impl Strategy<Value = String> {
    prop_oneof![
        4 => arb_text(),
        1 => sample::select(vec![
            "0".to_owned(),
            "1".to_owned(),
            "a".to_owned(),
            "b".to_owned(),
            "$serde_json::private::Number".to_owned(),
        ]),
    ]
}

fn arb_scalar() -> impl Strategy<Value = Value> {
    prop_oneof![
        1 => Just(Value::Null),
        1 => any::<bool>().prop_map(Value::Bool),
        2 => prop_oneof![
            2 => (-2i64..=2).prop_map(Value::from),
            3 => any::<i64>().prop_map(Value::from),
            2 => (num::f64::NORMAL | num::f64::SUBNORMAL | num::f64::ZERO)
                .prop_map(|float| Number::from_f64(float).map_or(Value::Null, Value::Number)),
        ],
        2 => arb_text().prop_map(Value::String),
    ]
}

/// A JSON value at most four levels deep, with at most six elements or fields per container.
fn arb_value() -> impl Strategy<Value = Value> {
    arb_scalar().prop_recursive(4, 64, 6, |inner| {
        prop_oneof![
            collection::vec(inner.clone(), 0..=6).prop_map(Value::Array),
            collection::btree_map(arb_key(), inner, 0..=6)
                .prop_map(|fields| Value::Object(fields.into_iter().collect())),
        ]
    })
}

/// Every path into `document`, the empty path (the whole document) first.
fn paths_of(document: &Value) -> Vec<Vec<String>> {
    fn visit(value: &Value, here: &mut Vec<String>, out: &mut Vec<Vec<String>>) {
        out.push(here.clone());
        match value {
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    here.push(index.to_string());
                    visit(item, here, out);
                    here.pop();
                }
            }
            Value::Object(fields) => {
                for (key, item) in fields {
                    here.push(key.clone());
                    visit(item, here, out);
                    here.pop();
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    visit(document, &mut Vec::new(), &mut out);
    out
}

/// A path drawn from `paths` (the real ones) or a random one of one to three keys.
fn arb_path(paths: Vec<Vec<String>>) -> impl Strategy<Value = Vec<String>> {
    let random = collection::vec(
        prop_oneof![
            3 => sample::select(vec!["a".to_owned(), "b".to_owned()]),
            2 => sample::select(vec!["0".to_owned(), "1".to_owned(), "2".to_owned()]),
            1 => arb_key(),
        ],
        1..=3,
    );
    prop_oneof![
        3 => sample::select(paths),
        1 => random,
    ]
}

/// A document and a selection path into it.
fn arb_case() -> impl Strategy<Value = (Value, Vec<String>)> {
    arb_value().prop_flat_map(|value| {
        let path = arb_path(paths_of(&value));
        (Just(value), path)
    })
}

/// A document, a selection path into it, and up to three probe paths (not yet kept apart from
/// the selection).
fn arb_probe_case() -> impl Strategy<Value = (Value, Vec<String>, Vec<Vec<String>>)> {
    arb_value().prop_flat_map(|value| {
        let paths = paths_of(&value);
        let selection = arb_path(paths.clone());
        let probes = collection::vec(arb_path(paths), 0..=3);
        (Just(value), selection, probes)
    })
}

/// The value an object-key path addresses. Arrays are not entered, as probes do not reach into
/// them.
fn object_value_at<'a>(document: &'a Value, path: &[String]) -> Option<&'a Value> {
    let mut value = document;
    for key in path {
        value = value.as_object()?.get(key)?;
    }
    Some(value)
}

/// Whether a probe and a selection share no path: neither contains the other.
fn disjoint(probe: &[String], selection: &[String]) -> bool {
    !probe.starts_with(selection) && !selection.starts_with(probe)
}

/// The value a path addresses in any JSON document: a digit key indexes an array, any other key
/// names an object field, and anything else addresses nothing.
fn addressed<'a>(document: &'a Value, path: &[String]) -> Option<&'a Value> {
    let mut value = document;
    for key in path {
        value = match value {
            Value::Array(items) => items.get(key.parse::<usize>().ok()?)?,
            Value::Object(fields) => fields.get(key)?,
            _ => return None,
        };
    }
    Some(value)
}

/// The records the walk must yield for `path` in `document`, by the rules in `select.rs`: an array
/// yields its elements, a non-empty object is one record, a falsy value or an absent path is an
/// empty page, and any other scalar fails the page (`Err`).
fn reference(document: &Value, path: &[String]) -> Result<Vec<Value>, ()> {
    let Some(target) = addressed(document, path) else {
        return Ok(Vec::new());
    };
    match target {
        Value::Null | Value::Bool(false) => Ok(Vec::new()),
        Value::String(text) if text.is_empty() => Ok(Vec::new()),
        Value::Number(number) if number.as_f64() == Some(0.0) => Ok(Vec::new()),
        Value::Object(fields) if fields.is_empty() => Ok(Vec::new()),
        Value::Array(items) => Ok(items.clone()),
        Value::Object(_) => Ok(vec![target.clone()]),
        Value::Bool(true) | Value::Number(_) | Value::String(_) => Err(()),
    }
}

/// Walk `bytes` for `path` with no retention bound, keeping the probes when there are some.
/// Returns whether the walk succeeded and the records it emitted.
fn walk(bytes: &[u8], path: &[String], probes: Option<&ProbeSink>) -> (bool, Vec<Value>) {
    let mut records = Vec::new();
    let result = stream_strict_json_selection_probed(
        bytes,
        path,
        probes,
        usize::MAX,
        &RetainedGuard::unlimited(),
        None,
        |value| {
            records.push(value);
            Ok(())
        },
    );
    (result.is_ok(), records)
}

fn key_text(key: &str) -> String {
    to_string(key).unwrap()
}

/// A key to repeat in the object at `at`, with the value written after the repeat.
#[derive(Clone, Debug)]
struct Duplicate {
    at: Vec<String>,
    key: String,
    value: Value,
}

/// Every (object path, key) pair of `document`: the keys a duplicate may repeat.
fn object_keys_of(document: &Value) -> Vec<(Vec<String>, String)> {
    let mut pairs = Vec::new();
    for path in paths_of(document) {
        if let Some(Value::Object(fields)) = addressed(document, &path) {
            for key in fields.keys() {
                pairs.push((path.clone(), key.clone()));
            }
        }
    }
    pairs
}

/// The JSON text of `value`, with each object assembled from its own pairs so that a repeated key
/// stays in the text. With `duplicate`, the object at its path gets its key once more.
fn render(value: &Value, here: &mut Vec<String>, duplicate: Option<&Duplicate>) -> String {
    match value {
        Value::Object(fields) => {
            let mut pairs = Vec::with_capacity(fields.len() + 1);
            for (key, child) in fields {
                here.push(key.clone());
                let text = render(child, here, duplicate);
                here.pop();
                pairs.push(format!("{}:{text}", key_text(key)));
            }
            if let Some(duplicate) = duplicate.filter(|duplicate| duplicate.at == *here) {
                pairs.push(format!(
                    "{}:{}",
                    key_text(&duplicate.key),
                    to_string(&duplicate.value).unwrap()
                ));
            }
            format!("{{{}}}", pairs.join(","))
        }
        Value::Array(items) => {
            let mut parts = Vec::with_capacity(items.len());
            for (index, item) in items.iter().enumerate() {
                here.push(index.to_string());
                parts.push(render(item, here, duplicate));
                here.pop();
            }
            format!("[{}]", parts.join(","))
        }
        scalar => to_string(scalar).unwrap(),
    }
}

/// A non-empty object at the root, so that it has a key to repeat.
fn arb_object_root() -> impl Strategy<Value = Value> {
    collection::btree_map(arb_key(), arb_value(), 1..=6)
        .prop_map(|fields| Value::Object(fields.into_iter().collect()))
}

fn arb_duplicate_case() -> impl Strategy<Value = (Value, Duplicate, Vec<String>)> {
    arb_object_root().prop_flat_map(|document| {
        let duplicate = (sample::select(object_keys_of(&document)), arb_value())
            .prop_map(|((at, key), value)| Duplicate { at, key, value });
        let selection = arb_path(paths_of(&document));
        (Just(document), duplicate, selection)
    })
}

/// A document that ends in a closing delimiter, so that nothing typed after it can join it into
/// another value. A scalar is wrapped in an array.
fn delimited(value: Value) -> Vec<u8> {
    if matches!(value, Value::Object(_) | Value::Array(_)) {
        to_vec(&value).unwrap()
    } else {
        to_vec(&Value::Array(vec![value])).unwrap()
    }
}

/// One byte that is not JSON whitespace, so that it is never a valid tail.
fn arb_garbage() -> impl Strategy<Value = Vec<u8>> {
    collection::vec(
        any::<u8>().prop_filter("not JSON whitespace", |byte| {
            !matches!(byte, b' ' | b'\t' | b'\n' | b'\r')
        }),
        1..=8,
    )
}

fn arb_whitespace() -> impl Strategy<Value = Vec<u8>> {
    collection::vec(sample::select(vec![b' ', b'\t', b'\n', b'\r']), 0..=8)
}

/// A valid document with one byte changed, inserted or deleted.
fn mutated(bytes: Vec<u8>) -> impl Strategy<Value = Vec<u8>> {
    (any::<sample::Index>(), any::<u8>(), 0u8..3).prop_map(move |(at, byte, edit)| {
        let mut bytes = bytes.clone();
        match edit {
            0 => {
                let index = at.index(bytes.len());
                bytes[index] ^= byte.max(1);
            }
            1 => {
                let index = at.index(bytes.len() + 1);
                bytes.insert(index, byte);
            }
            _ => {
                let index = at.index(bytes.len());
                bytes.remove(index);
            }
        }
        bytes
    })
}

fn arb_bytes() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        1 => collection::vec(any::<u8>(), 0..4096),
        2 => arb_value().prop_flat_map(|value| mutated(to_vec(&value).unwrap())),
    ]
}

proptest! {
    #![proptest_config(config())]

    /// Every value serializes and parses back to the same text.
    #[test]
    fn roundtrip(value in arb_value()) {
        let bytes = to_vec(&value).unwrap();
        let parsed = parse_strict_json(&bytes);
        prop_assert!(parsed.is_ok(), "rejected its own output: {}", String::from_utf8_lossy(&bytes));
        prop_assert_eq!(to_string(&parsed.unwrap()).unwrap(), to_string(&value).unwrap());
    }

    /// Arbitrary and mutated bytes never panic, and an accepted document parses to itself.
    #[test]
    fn never_panics_on_bytes(bytes in arb_bytes()) {
        if let Ok(value) = parse_strict_json(&bytes) {
            let again = parse_strict_json(&to_vec(&value).unwrap());
            prop_assert!(again.is_ok(), "an accepted document no longer parses");
            prop_assert_eq!(to_string(&again.unwrap()).unwrap(), to_string(&value).unwrap());
        }
    }

    /// A repeated key is rejected wherever it sits, including in a part the walk skips; the same
    /// document without the repeat is accepted.
    #[test]
    fn duplicate_keys_are_rejected((document, duplicate, selection) in arb_duplicate_case()) {
        let plain = render(&document, &mut Vec::new(), None);
        let repeated = render(&document, &mut Vec::new(), Some(&duplicate));
        let parsed = parse_strict_json(plain.as_bytes());
        prop_assert!(
            matches!(&parsed, Ok(value) if *value == document),
            "the text without the repeat was not accepted: {plain}"
        );
        prop_assert!(
            parse_strict_json(repeated.as_bytes()).is_err(),
            "a repeated key was accepted: {repeated}"
        );
        let (ok, _) = walk(repeated.as_bytes(), &selection, None);
        prop_assert!(!ok, "the streaming walk accepted a repeated key: {repeated}");
    }

    /// The streaming walk yields what the reference yields for the same path, and fails where the
    /// reference fails.
    #[test]
    fn selection_equals_reference((value, path) in arb_case()) {
        let bytes = to_vec(&value).unwrap();
        let (ok, records) = walk(&bytes, &path, None);
        match reference(&value, &path) {
            Ok(expected) => {
                prop_assert!(ok, "the walk failed where the reference yields {} records", expected.len());
                prop_assert_eq!(records, expected);
            }
            Err(()) => prop_assert!(!ok, "the walk accepted a truthy scalar at {path:?}"),
        }
    }

    /// The probes keep the values at their paths, and the probes leave the records unchanged.
    #[test]
    fn probe_capture_equals_projection((value, selection, probes) in arb_probe_case()) {
        let kept: Vec<Vec<String>> = probes
            .into_iter()
            .filter(|probe| disjoint(probe, &selection))
            .collect();
        let set = ProbeSet::new(kept);
        prop_assert!(set.disjoint_from(&selection));
        let bytes = to_vec(&value).unwrap();
        let sink = ProbeSink::new(&set);
        let (ok, records) = walk(&bytes, &selection, Some(&sink));
        let captured = sink.take();
        let (plain_ok, plain_records) = walk(&bytes, &selection, None);
        prop_assert_eq!(ok, plain_ok);
        prop_assert_eq!(&records, &plain_records);
        if ok {
            let mut projection = Value::Null;
            for probe in set.paths() {
                if let Some(found) = object_value_at(&value, probe) {
                    insert_sparse(&mut projection, probe, found.clone());
                }
            }
            prop_assert_eq!(captured, projection);
        }
    }

    /// Non-whitespace after a complete document fails both parsers; whitespace does not.
    #[test]
    fn tail_and_trailing_input(
        (value, garbage, whitespace) in (arb_value(), arb_garbage(), arb_whitespace())
    ) {
        let document = delimited(value);
        let mut with_garbage = document.clone();
        with_garbage.extend_from_slice(&garbage);
        prop_assert!(parse_strict_json(&with_garbage).is_err(), "trailing input was accepted");
        let (ok, _) = walk(&with_garbage, &[], None);
        prop_assert!(!ok, "the streaming walk accepted trailing input");
        let mut with_whitespace = document;
        with_whitespace.extend_from_slice(&whitespace);
        prop_assert!(parse_strict_json(&with_whitespace).is_ok(), "trailing whitespace was rejected");
        let (ok, _) = walk(&with_whitespace, &[], None);
        prop_assert!(ok, "the streaming walk rejected trailing whitespace");
    }
}

#[test]
fn a_repeat_inside_a_skipped_branch_is_still_rejected() {
    // The selection takes `items`; the repeat sits in `other`, which the walk only validates.
    let body = br#"{"items":[{"id":1}],"other":{"k":1,"k":2}}"#;
    assert!(parse_strict_json(body).is_err());
    assert!(!walk(body, &["items".to_owned()], None).0);
}
