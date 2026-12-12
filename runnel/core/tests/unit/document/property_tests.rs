//! Property tests for the configuration document reader and for manifest reference resolution.
//! Arbitrary bytes and YAML-like text go to `parse_document`: nothing panics and every refusal is a
//! `RNL-` diagnostic. Structured values come back equal through JSON, and through the YAML flow
//! form of the same value. Generated reference graphs, cycles and dangling references make
//! `manifest::resolve` return within two seconds. Fixed seeds make every run draw the same inputs;
//! nothing is persisted.

use super::parse_document;
use crate::manifest::resolve;
use proptest::prelude::*;
use proptest::{collection, num, sample, test_runner::RngSeed};
use serde_json::{Map, Value, json, to_string, to_vec};
use std::path::Path;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;

fn config() -> ProptestConfig {
    ProptestConfig {
        cases: 256,
        max_shrink_iters: 256,
        failure_persistence: None,
        rng_seed: RngSeed::Fixed(0x5EED_0208_0C01),
        ..ProptestConfig::default()
    }
}

/// Pieces a YAML-like document is built from: indicators, flow and block syntax, anchors, aliases,
/// tags, directives, byte-order marks and scalars.
const FRAGMENTS: &[&str] = &[
    "a: ",
    "- ",
    "{",
    "}",
    "[",
    "]",
    "\"",
    "'",
    "&a ",
    "*a ",
    "<<: ",
    "? ",
    "|\n",
    ">\n",
    "#",
    "\n",
    " ",
    "\t",
    "\u{feff}",
    "\r\n",
    "!!str ",
    "---\n",
    "...\n",
    "0x1F",
    "1e3",
    "null",
    "true",
    "\\u0041",
    "\\",
    "%YAML 1.2\n",
    "b: ",
    "k",
    "v",
    ": ",
    ", ",
    "\"\\x41\"",
    "@",
];

fn arb_bytes() -> impl Strategy<Value = Vec<u8>> {
    let piece = prop_oneof![
        4 => sample::select(FRAGMENTS).prop_map(|text| text.as_bytes().to_vec()),
        1 => collection::vec(any::<u8>(), 0..=4),
    ];
    prop_oneof![
        1 => collection::vec(any::<u8>(), 0..=8192),
        2 => collection::vec(piece, 0..=200).prop_map(|pieces| pieces.concat()),
    ]
}

/// A character YAML accepts in a double-quoted scalar when it is not escaped: a control character
/// is escaped by JSON, and every other character must be printable in YAML.
fn yaml_safe(c: char) -> bool {
    c < ' '
        || c == '\u{85}'
        || (' '..='~').contains(&c)
        || ('\u{a0}'..='\u{d7ff}').contains(&c)
        || ('\u{e000}'..='\u{fffd}').contains(&c)
        || ('\u{10000}'..='\u{10ffff}').contains(&c)
}

fn arb_text() -> impl Strategy<Value = String> {
    collection::vec(
        prop_oneof![
            3 => any::<char>().prop_filter("YAML printable", |c| yaml_safe(*c)),
            2 => sample::select(vec!['"', '\\', '/', '\n', '\r', '\t', '\u{0}', '\u{1f}', 'é', '😀']),
        ],
        0..=24,
    )
    .prop_map(|chars| chars.into_iter().collect())
}

fn arb_key() -> impl Strategy<Value = String> {
    prop_oneof![
        4 => arb_text(),
        1 => sample::select(vec!["0", "a", "<<", "$serde_json::private::Number"]).prop_map(str::to_owned),
    ]
}

fn arb_scalar() -> impl Strategy<Value = Value> {
    prop_oneof![
        1 => Just(Value::Null),
        1 => any::<bool>().prop_map(Value::Bool),
        2 => any::<i64>().prop_map(Value::from),
        2 => (num::f64::NORMAL | num::f64::SUBNORMAL | num::f64::ZERO)
            .prop_map(|float| serde_json::Number::from_f64(float).map_or(Value::Null, Value::Number)),
        2 => arb_text().prop_map(Value::String),
    ]
}

/// A structured value at most four levels deep, with unique keys in every object.
fn arb_structured() -> impl Strategy<Value = Value> {
    arb_scalar().prop_recursive(4, 64, 5, |inner| {
        prop_oneof![
            collection::vec(inner.clone(), 0..=5).prop_map(Value::Array),
            collection::btree_map(arb_key(), inner, 0..=5).prop_map(|fields| Value::Object(
                fields.into_iter().collect::<Map<String, Value>>()
            )),
        ]
    })
}

/// The YAML flow form of `value`: keys and strings quoted with `serde_json::to_string`, and every
/// other scalar in its plain text.
fn flow(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => number.to_string(),
        Value::String(text) => to_string(text).expect("a string quotes"),
        Value::Array(items) => {
            let items: Vec<String> = items.iter().map(flow).collect();
            format!("[{}]", items.join(", "))
        }
        Value::Object(fields) => {
            let pairs: Vec<String> = fields
                .iter()
                .map(|(key, child)| {
                    format!("{}: {}", to_string(key).expect("a key quotes"), flow(child))
                })
                .collect();
            format!("{{{}}}", pairs.join(", "))
        }
    }
}

/// Names a generated manifest may reference: four that it may define, and one it never defines.
const NAMES: &[&str] = &["a", "b", "c", "d", "missing"];

fn arb_target() -> impl Strategy<Value = String> {
    sample::select(NAMES).prop_map(|name| format!("#/definitions/{name}"))
}

/// A definition that is a reference by `$ref`, a reference written as a bare string, a component
/// that holds a reference, or a plain value.
fn arb_definition() -> impl Strategy<Value = Value> {
    prop_oneof![
        3 => arb_target().prop_map(|target| json!({"$ref": target})),
        2 => arb_target().prop_map(Value::String),
        1 => arb_target().prop_map(|target| json!({"type": "HttpRequester", "url": target})),
        1 => Just(json!({"type": "HttpRequester", "url": "https://example.invalid/"})),
        1 => Just(json!("literal")),
    ]
}

/// A manifest whose definitions and stream reference one another, possibly in cycles or to names
/// that are not defined.
fn arb_manifest() -> impl Strategy<Value = Value> {
    (
        collection::btree_map(sample::select(NAMES), arb_definition(), 0..=4),
        arb_definition(),
    )
        .prop_map(|(definitions, stream)| {
            let definitions: Map<String, Value> = definitions
                .into_iter()
                .map(|(name, definition)| (name.to_owned(), definition))
                .collect();
            json!({
                "type": "DeclarativeSource",
                "definitions": definitions,
                "streams": [stream],
            })
        })
}

/// Run `work` on a thread with the default 2 MiB stack and wait at most `limit` for its result.
fn finishes_within<T: Send + 'static>(
    limit: Duration,
    work: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (sender, receiver) = mpsc::channel();
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            let _ = sender.send(work());
        })
        .expect("the worker thread starts");
    match receiver.recv_timeout(limit) {
        Ok(value) => value,
        Err(RecvTimeoutError::Timeout) => panic!("the call did not finish within {limit:?}"),
        Err(RecvTimeoutError::Disconnected) => panic!("the call panicked"),
    }
}

proptest! {
    #![proptest_config(config())]

    /// Arbitrary and YAML-like bytes, read as YAML and as JSON, parse or are refused with an `RNL-`
    /// diagnostic; invalid UTF-8 is refused as such.
    #[test]
    fn document_parse_never_panics(bytes in arb_bytes()) {
        let invalid_utf8 = std::str::from_utf8(&bytes).is_err();
        for path in ["source.yaml", "source.json"] {
            if let Err(diagnostic) = parse_document(&bytes, "source", Path::new(path)) {
                prop_assert!(
                    diagnostic.code.starts_with("RNL-"),
                    "{path} refused with {}",
                    diagnostic.code
                );
                if invalid_utf8 {
                    prop_assert_eq!(diagnostic.code, "RNL-DOCUMENT-INVALID-UTF8");
                }
            }
        }
    }

    /// A structured value written as JSON reads back equal, and its YAML flow form under a `.yaml`
    /// path reads back equal. A leading comment keeps the flow form out of strict JSON, so the YAML
    /// reader is the one that reads it.
    #[test]
    fn document_json_roundtrip(value in arb_structured()) {
        let json_bytes = to_vec(&value).expect("a value serializes");
        let read = parse_document(&json_bytes, "source", Path::new("x.json"));
        prop_assert_eq!(read.map_err(|diagnostic| diagnostic.code), Ok(value.clone()));
        let yaml = format!("# generated\n{}\n", flow(&value));
        let read = parse_document(yaml.as_bytes(), "source", Path::new("x.yaml"));
        prop_assert_eq!(read.map_err(|diagnostic| diagnostic.code), Ok(value));
    }

    /// Reference graphs with chains, self-references, two-node cycles and dangling names resolve or
    /// are refused within two seconds, on a thread with the default stack.
    #[test]
    fn manifest_resolve_terminates(manifest in arb_manifest()) {
        let outcome = finishes_within(Duration::from_secs(2), move || {
            resolve(&manifest).map(|_| ()).map_err(|diagnostic| diagnostic.code)
        });
        if let Err(code) = outcome {
            prop_assert!(code.starts_with("RNL-"), "refused with {code}");
        }
    }
}

/// A document that is over the 16 MiB limit is refused as too large, and bytes that are not UTF-8
/// are refused as such, on both paths.
#[test]
fn document_size_and_utf8_limits_refuse_with_their_codes() {
    let oversized = vec![b'a'; 17 * 1024 * 1024];
    for path in ["source.yaml", "source.json"] {
        let refused = parse_document(&oversized, "source", Path::new(path));
        assert_eq!(
            refused.err().map(|d| d.code),
            Some("RNL-DOCUMENT-TOO-LARGE")
        );
        let refused = parse_document(b"\xff", "source", Path::new(path));
        assert_eq!(
            refused.err().map(|d| d.code),
            Some("RNL-DOCUMENT-INVALID-UTF8")
        );
    }
}

/// A two-node cycle and a self-reference are refused, not expanded.
#[test]
fn reference_cycles_are_refused() {
    let two_node = json!({
        "type": "DeclarativeSource",
        "definitions": {"a": {"$ref": "#/definitions/b"}, "b": {"$ref": "#/definitions/a"}},
        "streams": [{"$ref": "#/definitions/a"}],
    });
    let self_reference = json!({
        "type": "DeclarativeSource",
        "definitions": {"a": {"$ref": "#/definitions/a"}},
        "streams": [{"$ref": "#/definitions/a"}],
    });
    for manifest in [two_node, self_reference] {
        let outcome = finishes_within(Duration::from_secs(2), move || {
            resolve(&manifest)
                .map(|_| ())
                .map_err(|diagnostic| diagnostic.code)
        });
        assert_eq!(outcome, Err("RNL-MANIFEST-REFERENCE-INVALID"));
    }
}

#[test]
fn yaml_keeps_a_number_sentinel_key_as_an_object() {
    let yaml = b"# generated\n{\"$serde_json::private::Number\": \"1\"}\n";
    let read = parse_document(yaml, "source", Path::new("x.yaml"));
    assert_eq!(read.unwrap(), json!({"$serde_json::private::Number": "1"}));
}
