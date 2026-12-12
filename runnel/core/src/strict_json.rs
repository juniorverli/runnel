//! Strict JSON parsing: rejects duplicate object keys and keeps numbers exact.
//!
//! One parser serves every caller. A [`RetainedGuard`] bounds what the parse retains while it
//! builds the value, so an oversized document or record fails as soon as it crosses the bound
//! instead of after the whole tree exists. Three walks share the parser:
//!
//! * [`parse_strict_json`] / [`parse_strict_json_guarded`]: the whole value;
//! * [`stream_strict_json_items`]: the array a `JsonItemsDecoder` path names, item by item;
//! * [`stream_strict_json_selection_probed`]: what a static `DpathExtractor` path addresses in
//!   an ordinary JSON document, record by record, and the values at the probe paths beside it
//!   (see [`select`]).
//!
//! The streaming walks parse every other part of the document and throw it away, so syntax
//! errors, repeated keys and trailing input still fail the page.

mod guard;
#[cfg(test)]
#[path = "../tests/unit/strict_json/probe_tests.rs"]
mod probe_tests;
#[cfg(test)]
#[path = "../tests/unit/strict_json/property_tests.rs"]
mod property_tests;
mod select;

use crate::execution::{
    ExecutionError, OBJECT_MAP, VALUE_BYTES, allocated_bytes, number_text_bytes,
    response_probe::{ProbeCursor, ProbeSink},
};
pub(crate) use guard::RetainedGuard;
use select::{KeySet, SelectSeed};
use serde::Deserializer;
use serde::de::{DeserializeSeed, Error as _, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};
use std::{
    cell::{Cell, RefCell},
    io::Read,
};

/// Slots a value array's buffer starts with: `Vec`'s own first allocation for 32-byte elements.
const MIN_ARRAY_SLOTS: usize = 4;

pub fn parse_strict_json(bytes: &[u8]) -> Result<Value, serde_json::Error> {
    let guard = RetainedGuard::unlimited();
    if needs_owned_keys(bytes) {
        parse_with_reader(bytes, &guard)
    } else {
        let mut deserializer = serde_json::Deserializer::from_slice(bytes);
        let value = RootSeed { guard: &guard }.deserialize(&mut deserializer)?;
        deserializer.end()?;
        Ok(value)
    }
}

/// A literal private marker or any escape may represent a real object key that
/// resembles serde_json's synthetic number token. Use copied reader keys in that
/// case. Inputs without either cannot contain such a key, including escaped keys.
fn needs_owned_keys(bytes: &[u8]) -> bool {
    bytes.contains(&b'\\')
        || bytes
            .windows(ARBITRARY_PRECISION_NUMBER_TOKEN.len())
            .any(|window| window == ARBITRARY_PRECISION_NUMBER_TOKEN.as_bytes())
}

fn parse_with_reader(bytes: &[u8], guard: &RetainedGuard) -> Result<Value, serde_json::Error> {
    // `IoRead` supplies actual object keys as transient strings; serde_json's
    // synthetic arbitrary-precision number key is borrowed.
    let mut deserializer = serde_json::Deserializer::from_reader(std::io::Cursor::new(bytes));
    let value = RootSeed { guard }.deserialize(&mut deserializer)?;
    deserializer.end()?;
    Ok(value)
}

/// Why a guarded parse stopped.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ParseFailure {
    Invalid,
    Budget,
}

/// Parse `bytes` while charging what the value retains to `guard`. A document that would take
/// more than the guard allows fails with [`ParseFailure::Budget`] when it crosses the bound.
pub(crate) fn parse_strict_json_guarded(
    bytes: &[u8],
    guard: &RetainedGuard,
) -> Result<Value, ParseFailure> {
    let parsed = if needs_owned_keys(bytes) {
        parse_with_reader(bytes, guard)
    } else {
        let mut deserializer = serde_json::Deserializer::from_slice(bytes);
        RootSeed { guard }
            .deserialize(&mut deserializer)
            .and_then(|value| deserializer.end().map(|()| value))
    };
    parsed.map_err(|_| {
        if guard.exceeded() {
            ParseFailure::Budget
        } else {
            ParseFailure::Invalid
        }
    })
}

/// Why walking the items of a document stopped.
pub(crate) enum JsonItemsDecodeError {
    InvalidJson,
    RecordBudget,
    /// One record (or the document) retained more than its bound allows.
    Oversized,
    /// The consumer of the items refused one.
    Emit(ExecutionError),
}

#[cfg(test)]
pub(crate) fn extract_strict_json_items(
    bytes: &[u8],
    path: &[String],
    max_records: usize,
) -> Result<Vec<Value>, JsonItemsDecodeError> {
    extract_strict_json_items_guarded(bytes, path, max_records, &RetainedGuard::unlimited())
}

/// As [`extract_strict_json_items`], charging the collected items to one document-wide guard.
pub(crate) fn extract_strict_json_items_guarded(
    bytes: &[u8],
    path: &[String],
    max_records: usize,
    guard: &RetainedGuard,
) -> Result<Vec<Value>, JsonItemsDecodeError> {
    let mut items = Vec::new();
    stream_strict_json_items(bytes, path, max_records, guard, None, |value| {
        if !reserve_slot(&mut items, guard) {
            return Err(ExecutionError::Budget);
        }
        items.push(value);
        Ok(())
    })?;
    Ok(items)
}

/// Walk the selected JSON array and hand each item to `emit` as soon as it is parsed, while
/// still validating duplicate keys in the parts of the document it skips. `per_record_cap`
/// gives each item a fresh retention bound (the document is then not held whole); without
/// it `guard` bounds the whole walk.
pub(crate) fn stream_strict_json_items<F>(
    reader: impl Read,
    path: &[String],
    max_records: usize,
    guard: &RetainedGuard,
    per_record_cap: Option<usize>,
    emit: F,
) -> Result<(), JsonItemsDecodeError>
where
    F: FnMut(Value) -> Result<(), ExecutionError>,
{
    walk_document(
        reader,
        Target::Items(path),
        max_records,
        guard,
        per_record_cap,
        None,
        emit,
    )
}

/// Walk an ordinary JSON document to what the static `path` addresses and hand its records to
/// `emit` as soon as each is parsed (see [`select`] for what is a record). Skipped parts are
/// validated and discarded. Records are bounded as in [`stream_strict_json_items`]. The tests
/// use this form; the decoder calls [`stream_strict_json_selection_probed`].
#[cfg(test)]
pub(crate) fn stream_strict_json_selection<F>(
    reader: impl Read,
    path: &[String],
    max_records: usize,
    guard: &RetainedGuard,
    per_record_cap: Option<usize>,
    emit: F,
) -> Result<(), JsonItemsDecodeError>
where
    F: FnMut(Value) -> Result<(), ExecutionError>,
{
    stream_strict_json_selection_probed(
        reader,
        path,
        None,
        max_records,
        guard,
        per_record_cap,
        emit,
    )
}

/// As [`stream_strict_json_selection`], and keeping the value at each probe path of `probes`
/// (see [`ProbeSink`]). The probes must not overlap `path`: check with
/// [`ProbeSink::disjoint_from`] before walking.
pub(crate) fn stream_strict_json_selection_probed<F>(
    reader: impl Read,
    path: &[String],
    probes: Option<&ProbeSink>,
    max_records: usize,
    guard: &RetainedGuard,
    per_record_cap: Option<usize>,
    emit: F,
) -> Result<(), JsonItemsDecodeError>
where
    F: FnMut(Value) -> Result<(), ExecutionError>,
{
    walk_document(
        reader,
        Target::Select(path),
        max_records,
        guard,
        per_record_cap,
        probes,
        emit,
    )
}

enum Target<'a> {
    /// The array a `JsonItemsDecoder` names; absent or not an array is an error.
    Items(&'a [String]),
    /// What a `DpathExtractor` path addresses; absent is an empty page.
    Select(&'a [String]),
}

fn walk_document<F>(
    reader: impl Read,
    target: Target<'_>,
    max_records: usize,
    guard: &RetainedGuard,
    per_record_cap: Option<usize>,
    probes: Option<&ProbeSink>,
    emit: F,
) -> Result<(), JsonItemsDecodeError>
where
    F: FnMut(Value) -> Result<(), ExecutionError>,
{
    if let (Target::Select(path), Some(sink)) = (&target, probes) {
        debug_assert!(
            sink.disjoint_from(path),
            "a probe overlaps the selected path: check ProbeSet::disjoint_from before walking"
        );
    }
    let flags = Flags::default();
    let emit = RefCell::new(emit);
    let walk = Walk {
        max_records,
        guard,
        per_record_cap,
        flags: &flags,
        emit: &emit,
    };
    // The object keys from the root to the value being walked, held while a probe lies below.
    let mut location = Vec::new();
    let mut deserializer = serde_json::Deserializer::from_reader(reader);
    let parsed = match target {
        Target::Items(path) => ItemsPathSeed { path, walk }.deserialize(&mut deserializer),
        Target::Select(path) => SelectSeed {
            path,
            walk,
            at: probes.map(ProbeCursor::root),
            location: &mut location,
        }
        .deserialize(&mut deserializer),
    }
    .and_then(|()| deserializer.end());
    match parsed {
        Ok(()) => Ok(()),
        Err(_) => Err(if let Some(error) = flags.emit_error.take() {
            JsonItemsDecodeError::Emit(error)
        } else if flags.record_budget_exceeded.get() {
            JsonItemsDecodeError::RecordBudget
        } else if guard.exceeded() || probes.is_some_and(ProbeSink::exceeded) {
            JsonItemsDecodeError::Oversized
        } else {
            JsonItemsDecodeError::InvalidJson
        }),
    }
}

#[derive(Default)]
struct Flags {
    record_budget_exceeded: Cell<bool>,
    emit_error: RefCell<Option<ExecutionError>>,
}

struct Walk<'a, F> {
    max_records: usize,
    guard: &'a RetainedGuard,
    per_record_cap: Option<usize>,
    flags: &'a Flags,
    emit: &'a RefCell<F>,
}

impl<F> Clone for Walk<'_, F> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<F> Copy for Walk<'_, F> {}

impl<F: FnMut(Value) -> Result<(), ExecutionError>> Walk<'_, F> {
    /// Start a record that is handed on whole: under its own cap, with the slot it sits in
    /// charged. Without a per-record cap the whole walk shares one guard and the consumer's
    /// buffer (see [`reserve_slot`]) holds the slots.
    fn begin_record<E: serde::de::Error>(&self) -> Result<(), E> {
        if let Some(cap) = self.per_record_cap {
            self.guard.reset(cap);
            if !self.guard.charge(VALUE_BYTES) {
                return Err(E::custom("retained size exceeded"));
            }
        }
        Ok(())
    }

    /// Hand one record on. A refusal is kept for the caller and stops the walk.
    fn hand_on<E: serde::de::Error>(&self, value: Value) -> Result<(), E> {
        let refused = {
            let mut emit = self.emit.borrow_mut();
            (*emit)(value)
        };
        match refused {
            Ok(()) => Ok(()),
            Err(error) => {
                *self.flags.emit_error.borrow_mut() = Some(error);
                Err(E::custom("record refused"))
            }
        }
    }

    /// There is a record past the limit.
    fn over_record_limit<E: serde::de::Error>(&self) -> Result<(), E> {
        self.flags.record_budget_exceeded.set(true);
        Err(E::custom("record budget exceeded"))
    }
}

struct ItemsPathSeed<'a, F> {
    path: &'a [String],
    walk: Walk<'a, F>,
}

impl<'de, F: FnMut(Value) -> Result<(), ExecutionError>> DeserializeSeed<'de>
    for ItemsPathSeed<'_, F>
{
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_map(ItemsPathVisitor {
            path: self.path,
            walk: self.walk,
        })
    }
}

struct ItemsPathVisitor<'a, F> {
    path: &'a [String],
    walk: Walk<'a, F>,
}

impl<'de, F: FnMut(Value) -> Result<(), ExecutionError>> Visitor<'de> for ItemsPathVisitor<'_, F> {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("an object containing the configured JSON items path")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let Some((head, tail)) = self.path.split_first() else {
            return Err(serde::de::Error::custom("empty JSON items path"));
        };
        let mut keys = KeySet::new(self.walk.guard);
        let mut selected = false;
        while let Some(key) = map.next_key_seed(MapKeySeed)? {
            let MapKey::Object(key) = key else {
                return Err(serde::de::Error::custom("JSON items path is not an object"));
            };
            let wanted = key == *head;
            keys.insert(key)?;
            if wanted {
                if tail.is_empty() {
                    map.next_value_seed(ItemsArraySeed { walk: self.walk })?;
                } else {
                    map.next_value_seed(ItemsPathSeed {
                        path: tail,
                        walk: self.walk,
                    })?;
                }
                selected = true;
            } else {
                map.next_value_seed(StrictDiscardSeed {
                    guard: self.walk.guard,
                })?;
            }
        }
        if selected {
            Ok(())
        } else {
            Err(serde::de::Error::custom("JSON items path not found"))
        }
    }
}

struct ItemsArraySeed<'a, F> {
    walk: Walk<'a, F>,
}

impl<'de, F: FnMut(Value) -> Result<(), ExecutionError>> DeserializeSeed<'de>
    for ItemsArraySeed<'_, F>
{
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_seq(ItemsArrayVisitor { walk: self.walk })
    }
}

struct ItemsArrayVisitor<'a, F> {
    walk: Walk<'a, F>,
}

impl<'de, F: FnMut(Value) -> Result<(), ExecutionError>> Visitor<'de> for ItemsArrayVisitor<'_, F> {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("an array of JSON records within the configured budget")
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let walk = self.walk;
        let mut count = 0usize;
        while count < walk.max_records {
            let element = if let Some(cap) = walk.per_record_cap {
                walk.guard.reset(cap);
                sequence.next_element_seed(RootSeed { guard: walk.guard })?
            } else {
                sequence.next_element_seed(StrictSeed::json(walk.guard))?
            };
            let Some(value) = element else {
                return Ok(());
            };
            count += 1;
            walk.hand_on(value)?;
        }
        // Parse one over-budget item in discard mode so we can reject the
        // page without ever materializing that record as a JSON value.
        if sequence
            .next_element_seed(StrictDiscardSeed { guard: walk.guard })?
            .is_some()
        {
            return walk.over_record_limit();
        }
        Ok(())
    }
}

/// A value that is parsed and thrown away. It is still held to the strict rules, and the keys
/// each of its objects has seen are charged to the guard while that object is open.
struct StrictDiscardSeed<'g> {
    guard: &'g RetainedGuard,
}

impl<'de> DeserializeSeed<'de> for StrictDiscardSeed<'_> {
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(StrictDiscardVisitor { guard: self.guard })
    }
}

struct StrictDiscardVisitor<'g> {
    guard: &'g RetainedGuard,
}

impl<'de> Visitor<'de> for StrictDiscardVisitor<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("any strict JSON value")
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(())
    }

    fn visit_none<E>(self) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(())
    }

    fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(())
    }

    fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(())
    }

    fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(())
    }

    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(())
    }

    fn visit_str<E>(self, _: &str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(())
    }

    fn visit_string<E>(self, _: String) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(())
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        while sequence
            .next_element_seed(StrictDiscardSeed { guard: self.guard })?
            .is_some()
        {}
        Ok(())
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut keys = KeySet::new(self.guard);
        let mut first = true;
        while let Some(key) = map.next_key_seed(MapKeySeed)? {
            let key = match key {
                MapKey::NumberToken if first => {
                    let _: String = map.next_value()?;
                    return Ok(());
                }
                MapKey::NumberToken => {
                    return Err(serde::de::Error::custom("invalid number token"));
                }
                MapKey::Object(key) => key,
            };
            first = false;
            keys.insert(key)?;
            map.next_value_seed(StrictDiscardSeed { guard: self.guard })?;
        }
        Ok(())
    }
}

const ARBITRARY_PRECISION_NUMBER_TOKEN: &str = "$serde_json::private::Number";

enum MapKey {
    NumberToken,
    Object(String),
}

/// Only serde_json's synthetic number key is borrowed when parsing through
/// `IoRead`; real input keys, escaped or not, are copied from its scratch buffer.
struct MapKeySeed;
impl<'de> DeserializeSeed<'de> for MapKeySeed {
    type Value = MapKey;
    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<MapKey, D::Error> {
        deserializer.deserialize_str(MapKeyVisitor)
    }
}
struct MapKeyVisitor;
impl<'de> Visitor<'de> for MapKeyVisitor {
    type Value = MapKey;
    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON object key")
    }
    fn visit_borrowed_str<E: serde::de::Error>(self, value: &'de str) -> Result<MapKey, E> {
        if value == ARBITRARY_PRECISION_NUMBER_TOKEN {
            Ok(MapKey::NumberToken)
        } else {
            Ok(MapKey::Object(value.to_owned()))
        }
    }
    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<MapKey, E> {
        Ok(MapKey::Object(value.to_owned()))
    }
    fn visit_string<E: serde::de::Error>(self, value: String) -> Result<MapKey, E> {
        Ok(MapKey::Object(value))
    }
}

/// Make room for one more element in `values`, charging the buffer's growth before the buffer
/// exists. The buffer grows exactly as `Vec` would amortize, so the charge is what it takes.
fn reserve_slot(values: &mut Vec<Value>, guard: &RetainedGuard) -> bool {
    let capacity = values.capacity();
    if values.len() < capacity {
        return true;
    }
    let grown = capacity.saturating_mul(2).max(MIN_ARRAY_SLOTS);
    let growth = allocated_bytes(grown.saturating_mul(VALUE_BYTES))
        .saturating_sub(allocated_bytes(capacity.saturating_mul(VALUE_BYTES)));
    if !guard.charge(growth) {
        return false;
    }
    values.reserve_exact(grown - capacity);
    true
}

/// A value that sits in a slot of its own (a document, or a record handed on): the slot is
/// charged, then the value as [`StrictSeed`] builds it.
struct RootSeed<'g> {
    guard: &'g RetainedGuard,
}

impl<'de> DeserializeSeed<'de> for RootSeed<'_> {
    type Value = Value;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        if !self.guard.charge(VALUE_BYTES) {
            return Err(D::Error::custom("retained size exceeded"));
        }
        StrictSeed::json(self.guard).deserialize(deserializer)
    }
}

/// A JSON value with unique object keys and exact numbers, charged to a [`RetainedGuard`]. The
/// slot it sits in belongs to its container (an array buffer or a map node) or to
/// [`RootSeed`]; what it owns is charged here, so a finished parse has been charged what
/// [`retained_value_bytes`](crate::execution::retained_value_bytes) estimates for the value.
struct StrictSeed<'g> {
    guard: &'g RetainedGuard,
    yaml: bool,
}

impl<'g> StrictSeed<'g> {
    fn json(guard: &'g RetainedGuard) -> Self {
        Self { guard, yaml: false }
    }
}

/// Decode YAML values with literal map keys. Serde JSON's default Value visitor
/// interprets a reserved map key as its private arbitrary-precision number token.
pub(crate) struct YamlValue(pub Value);

impl<'de> serde::Deserialize<'de> for YamlValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        StrictSeed {
            guard: &RetainedGuard::unlimited(),
            yaml: true,
        }
        .deserialize(deserializer)
        .map(Self)
    }
}

impl<'de> DeserializeSeed<'de> for StrictSeed<'_> {
    type Value = Value;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(StrictVisitor { seed: self })
    }
}

struct StrictVisitor<'g> {
    seed: StrictSeed<'g>,
}

impl StrictVisitor<'_> {
    fn charge<E: serde::de::Error>(&self, bytes: usize) -> Result<(), E> {
        if self.seed.guard.charge(bytes) {
            Ok(())
        } else {
            Err(E::custom("retained size exceeded"))
        }
    }

    fn number<E: serde::de::Error>(&self, number: serde_json::Number) -> Result<Value, E> {
        self.charge::<E>(number_text_bytes(&number))?;
        Ok(Value::Number(number))
    }
}

impl<'de> Visitor<'de> for StrictVisitor<'_> {
    type Value = Value;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON value with unique object keys")
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(Value::Null)
    }

    fn visit_none<E>(self) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.visit_unit()
    }

    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(Value::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.number(value.into())
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.number(value.into())
    }

    fn visit_i128<E: serde::de::Error>(self, value: i128) -> Result<Value, E> {
        self.number(
            serde_json::Number::from_i128(value).ok_or_else(|| E::custom("invalid integer"))?,
        )
    }

    fn visit_u128<E: serde::de::Error>(self, value: u128) -> Result<Value, E> {
        self.number(
            serde_json::Number::from_u128(value).ok_or_else(|| E::custom("invalid integer"))?,
        )
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        self.seed.deserialize(deserializer)
    }

    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        match serde_json::Number::from_f64(value) {
            Some(number) => self.number(number),
            None if self.seed.yaml => Ok(Value::Null),
            None => Err(E::custom("non-finite JSON number")),
        }
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.charge::<E>(allocated_bytes(value.len()))?;
        Ok(Value::String(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.charge::<E>(allocated_bytes(value.capacity()))?;
        Ok(Value::String(value))
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut values = Vec::new();
        while let Some(value) = sequence.next_element_seed(StrictSeed { ..self.seed })? {
            if !reserve_slot(&mut values, self.seed.guard) {
                return Err(serde::de::Error::custom("retained size exceeded"));
            }
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut values = Map::new();
        if self.seed.yaml {
            // The YAML deserializer already applies its duplicate-key policy.
            while let Some(key) = map.next_key::<String>()? {
                let value = map.next_value_seed(StrictSeed { ..self.seed })?;
                values.insert(key, value);
            }
            return Ok(Value::Object(values));
        }
        while let Some(key) = map.next_key_seed(MapKeySeed)? {
            // serde_json's `arbitrary_precision` feature (enabled for exact
            // numbers) hands non-integer numbers to `visit_map` as this
            // one-entry token; rebuild the number instead of an object.
            let key = match key {
                MapKey::NumberToken if values.is_empty() => {
                    let text: String = map.next_value()?;
                    let number = text
                        .parse::<serde_json::Number>()
                        .map_err(serde::de::Error::custom)?;
                    return self.number(number);
                }
                MapKey::NumberToken => {
                    return Err(serde::de::Error::custom("invalid number token"));
                }
                MapKey::Object(key) => key,
            };
            if values.contains_key(&key) {
                return Err(serde::de::Error::custom("duplicate JSON object key"));
            }
            // The entry's share of the map's nodes and its key, before either exists.
            self.charge::<A::Error>(
                OBJECT_MAP.growth(values.len() + 1) + allocated_bytes(key.capacity()),
            )?;
            let value = map.next_value_seed(StrictSeed { ..self.seed })?;
            values.insert(key, value);
        }
        Ok(Value::Object(values))
    }
}

#[cfg(test)]
#[path = "../tests/unit/strict_json/tests.rs"]
mod tests;
