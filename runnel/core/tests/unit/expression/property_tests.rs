//! Property tests for the native template grammar. Arbitrary text and generated templates go to
//! `Template::parse` and its page, record and GraphQL entry points: nothing panics, every refusal
//! is the grammar's own, a template the grammar reads renders to the text a model of the rules
//! gives, and the work stays bounded. The model follows `expression.rs` and `contexts.rs`. Fixed
//! seeds make every run draw the same inputs; nothing is persisted.

use super::{Context, Template};
use crate::execution::ExecutionError;
use chrono::{DateTime, TimeZone, Utc};
use proptest::prelude::*;
use proptest::{collection, sample, test_runner::RngSeed};
use serde_json::{Map, Value};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;

fn config() -> ProptestConfig {
    ProptestConfig {
        cases: 256,
        max_shrink_iters: 256,
        failure_persistence: None,
        rng_seed: RngSeed::Fixed(0x5EED_0208_0A01),
        ..ProptestConfig::default()
    }
}

/// Pieces a template text is built from: the delimiters and reads the grammar knows, and the
/// characters that start a read it does not.
const FRAGMENTS: &[&str] = &[
    "{{",
    "}}",
    "{%",
    "%}",
    "{#",
    "#}",
    "{{-",
    "-}}",
    "{%-",
    "-%}",
    "config[",
    "]",
    "'",
    "\"",
    "|",
    ".get(",
    ")",
    "(",
    "{",
    "}",
    "[",
    "response",
    "stream_slice",
    "today_utc()",
    "0",
    "1",
    "9",
    " ",
    "%",
    "#",
    "-",
    ":",
    "if",
    "else",
    "endif",
    "\\",
    "config.get('k', 'd')",
    "stream_slice['p']",
];

/// Characters a generated read or text may hold: letters, digits and the separators a path uses.
const SAFE_CHARS: &[char] = &[
    'a', 'b', 'c', 'x', 'y', 'z', 'A', 'Q', '0', '1', '7', ' ', '/', '.', '_', ':', '-',
];

const READ_KEYS: &[&str] = &["a", "b", "k_1", "x-y", "country"];
const SLICE_KEYS: &[&str] = &["country", "region", "p"];

fn arb_printable() -> impl Strategy<Value = String> {
    collection::vec(
        prop_oneof![
            4 => (0x20u8..=0x7e).prop_map(char::from),
            1 => any::<char>(),
        ],
        0..=120,
    )
    .prop_map(|chars| chars.into_iter().collect())
}

fn arb_soup() -> impl Strategy<Value = String> {
    collection::vec(sample::select(FRAGMENTS), 0..=24).prop_map(|parts| parts.concat())
}

/// Arbitrary text, and text built from the grammar's fragments.
fn arb_template_text() -> impl Strategy<Value = String> {
    prop_oneof![
        1 => arb_printable(),
        2 => arb_soup(),
    ]
}

fn arb_word(max: usize) -> impl Strategy<Value = String> {
    collection::vec(sample::select(SAFE_CHARS), 0..=max)
        .prop_map(|chars| chars.into_iter().collect())
}

/// One part of a generated template: literal text, or a read the grammar admits.
#[derive(Clone, Debug)]
enum Piece {
    Text(String),
    Config(&'static str),
    ConfigOr(&'static str, String),
    Slice(&'static str),
}

fn arb_piece() -> impl Strategy<Value = Piece> {
    prop_oneof![
        3 => arb_word(8).prop_map(Piece::Text),
        2 => sample::select(READ_KEYS).prop_map(Piece::Config),
        2 => (sample::select(READ_KEYS), arb_word(8))
            .prop_map(|(key, default)| Piece::ConfigOr(key, default)),
        2 => sample::select(SLICE_KEYS).prop_map(Piece::Slice),
    ]
}

fn source_of(pieces: &[Piece]) -> String {
    pieces
        .iter()
        .map(|piece| match piece {
            Piece::Text(text) => text.clone(),
            Piece::Config(key) => format!("{{{{ config['{key}'] }}}}"),
            Piece::ConfigOr(key, default) => format!("{{{{ config.get('{key}', '{default}') }}}}"),
            Piece::Slice(key) => format!("{{{{ stream_slice['{key}'] }}}}"),
        })
        .collect()
}

fn arb_scalar_value() -> impl Strategy<Value = Value> {
    prop_oneof![
        3 => arb_word(6).prop_map(Value::String),
        1 => any::<i32>().prop_map(|number| Value::from(i64::from(number))),
        1 => any::<bool>().prop_map(Value::Bool),
    ]
}

fn arb_case() -> impl Strategy<Value = (Vec<Piece>, Map<String, Value>, Map<String, Value>)> {
    let config = collection::btree_map(
        sample::select(READ_KEYS),
        arb_scalar_value(),
        0..=READ_KEYS.len(),
    );
    let partition = collection::btree_map(
        sample::select(SLICE_KEYS),
        arb_word(6).prop_map(Value::String),
        0..=3,
    );
    (collection::vec(arb_piece(), 1..=6), config, partition).prop_map(
        |(pieces, config, partition)| {
            let owned = |map: std::collections::BTreeMap<&str, Value>| {
                map.into_iter()
                    .map(|(k, v)| (k.to_owned(), v))
                    .collect::<Map<String, Value>>()
            };
            (pieces, owned(config), owned(partition))
        },
    )
}

/// How a scalar renders as text: a string as itself, a boolean as Python writes it, a number as
/// its digits. Anything else cannot be rendered.
fn text_of(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Bool(true) => Some("True".to_owned()),
        Value::Bool(false) => Some("False".to_owned()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

/// The text the rules give for `pieces`. `None` where a read of a missing `config` key fails the
/// render; a missing `config.get` takes its default, and a missing `stream_slice` key is empty.
fn model(
    pieces: &[Piece],
    config: &Map<String, Value>,
    partition: &Map<String, Value>,
) -> Option<String> {
    let mut out = String::new();
    for piece in pieces {
        match piece {
            Piece::Text(text) => out.push_str(text),
            Piece::Config(key) => out.push_str(&text_of(config.get(*key)?)?),
            Piece::ConfigOr(key, default) => match config.get(*key) {
                Some(value) => out.push_str(&text_of(value)?),
                None => out.push_str(default),
            },
            Piece::Slice(key) => {
                if let Some(value) = partition.get(*key) {
                    out.push_str(&text_of(value)?);
                }
            }
        }
    }
    Some(out)
}

fn fixed_now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 9, 27, 12, 34, 56).unwrap()
}

/// A refusal the grammar may give: the template error, or the error of a template outside the
/// engine's supported set.
fn grammar_refusal(error: &ExecutionError) -> bool {
    matches!(
        error,
        ExecutionError::Template | ExecutionError::TemplateUnsupported
    )
}

/// Run `work` on a thread with the default 2 MiB stack and wait at most `limit` for its result.
fn run_within<T: Send + 'static>(limit: Duration, work: impl FnOnce() -> T + Send + 'static) -> T {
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

    /// Any text, and any text built from the grammar's fragments, parses or is refused with the
    /// grammar's own error, through every native entry point.
    #[test]
    fn native_parse_never_panics(text in arb_template_text()) {
        let refusals = [
            Template::parse(&text).err(),
            Template::parse_page(&text).err(),
            Template::parse_record_value(&text).err(),
            Template::parse_graphql_query(&text).err(),
        ];
        for error in refusals.iter().flatten() {
            prop_assert!(grammar_refusal(error), "{text:?} was refused with {error:?}");
        }
    }

    /// A template built from text and reads the grammar admits parses without the engine,
    /// and renders to the model's text; a read of a missing `config` key fails the render, while a
    /// `config.get` takes its default.
    #[test]
    fn native_render_matches_model((pieces, config, partition) in arb_case()) {
        let source = source_of(&pieces);
        let parsed = Template::parse(&source);
        prop_assert!(parsed.is_ok(), "the grammar refused {source:?}: {:?}", parsed.as_ref().err());
        let template = parsed.unwrap();
        prop_assert!(!template.uses_engine(), "{source:?} went to the engine");
        let empty = Map::new();
        let context = Context {
            config: &config,
            partition: &partition,
            interval: &empty,
            state: &empty,
            now: fixed_now(),
        };
        let got = template.render(&context);
        match model(&pieces, &config, &partition) {
            Some(text) => prop_assert_eq!(got, Ok(text), "{}", source),
            None => prop_assert_eq!(got, Err(ExecutionError::Template), "{}", source),
        }
    }
}

#[test]
fn missing_key_outcomes_follow_the_grammar() {
    let empty = Map::new();
    let context = Context {
        config: &empty,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: fixed_now(),
    };
    let strict = Template::parse("{{ config['k'] }}").unwrap();
    assert_eq!(strict.render(&context), Err(ExecutionError::Template));
    let defaulted = Template::parse("{{ config.get('k', 'd') }}").unwrap();
    assert_eq!(defaulted.render(&context), Ok("d".to_owned()));
    let slice = Template::parse("{{ stream_slice['p'] }}").unwrap();
    assert_eq!(slice.render(&context), Ok(String::new()));
}

/// Two-thousand-deep nesting, and a 100 KiB template, through every native entry point: each call
/// returns a grammar result within two seconds on a thread with the default stack.
#[test]
fn native_template_work_is_bounded() {
    let nested_parens = format!("{{{{ {}1{} }}}}", "(".repeat(2000), ")".repeat(2000));
    let nested_reads = format!("{}1{}", "{{ ".repeat(2000), " }}".repeat(2000));
    let long_text = "a".repeat(100 * 1024);
    let long_reads = "{{ 1 }}".repeat(100 * 1024 / 7);
    type Entry = fn(&str) -> Result<Template, ExecutionError>;
    let entries: [(&str, Entry); 4] = [
        ("parse", Template::parse),
        ("parse_page", Template::parse_page),
        ("parse_record_value", Template::parse_record_value),
        ("parse_graphql_query", Template::parse_graphql_query),
    ];
    for source in [nested_parens, nested_reads, long_text, long_reads] {
        for (name, entry) in entries {
            let owned = source.clone();
            let refusal = run_within(Duration::from_secs(2), move || entry(&owned).err());
            if let Some(error) = refusal {
                assert!(
                    grammar_refusal(&error),
                    "{name} refused a {}-byte template with {error:?}",
                    source.len()
                );
            }
        }
    }
}
