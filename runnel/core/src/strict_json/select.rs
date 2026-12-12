//! Reading the records a static path selects out of one ordinary JSON document, as the CDK's
//! `DpathExtractor` does, without holding the document.
//!
//! The walk follows `path` (object keys, and array indexes written as digits) and hands what
//! the path addresses on, one record at a time:
//!
//! | the path addresses            | the walk                                                    |
//! |-------------------------------|-------------------------------------------------------------|
//! | an array                      | each element is a record                                    |
//! | a non-empty object            | the object is one record                                    |
//! | nothing, `null`, `false`, `0`, `""`, `{}` | an empty page                                |
//! | any other scalar              | a failed page                                               |
//!
//! These are the rules [`RecordExtractor::extract`](crate::execution) applies to a whole
//! decoded document. Everything the path does not address is parsed and discarded under the
//! strict rules, so a repeated key or malformed syntax in a skipped branch still fails the
//! page; the keys an object has seen are held while it is checked and are charged to the
//! guard's budget ([`KeySet`]).
//!
//! A walk may also keep the values at probe paths beside the records (`ProbeSink`). The probe
//! trie is followed alongside the selection, and the caller keeps the probes apart from the
//! selection (`ProbeSet::disjoint_from`), so a kept value is never a record.

use super::{
    ItemsArrayVisitor, MapKey, MapKeySeed, RetainedGuard, RootSeed, StrictDiscardSeed,
    StrictDiscardVisitor, StrictVisitor, Walk,
};
use crate::execution::{
    ExecutionError, KEY_SET, allocated_bytes,
    response_probe::{ProbeCursor, ProbeNode},
};
use serde::Deserializer;
use serde::de::{DeserializeSeed, Error, MapAccess, SeqAccess, Visitor};
use serde_json::Value;
use std::collections::BTreeSet;

/// The keys of one object seen so far, charged to the guard's scratch budget as they are held and
/// returned when the object ends.
pub(super) struct KeySet<'g> {
    keys: BTreeSet<String>,
    charged: usize,
    guard: &'g RetainedGuard,
}

impl<'g> KeySet<'g> {
    pub(super) fn new(guard: &'g RetainedGuard) -> Self {
        Self {
            keys: BTreeSet::new(),
            charged: 0,
            guard,
        }
    }

    /// Remember `key`. A key seen before is an error, and so is one the budget has no room for.
    pub(super) fn insert<E: Error>(&mut self, key: String) -> Result<(), E> {
        let bytes = KEY_SET.growth(self.keys.len() + 1) + allocated_bytes(key.capacity());
        self.charged += bytes;
        if !self.guard.charge_scratch(bytes) {
            return Err(E::custom("retained size exceeded"));
        }
        if self.keys.insert(key) {
            Ok(())
        } else {
            Err(E::custom("duplicate JSON object key"))
        }
    }
}

impl Drop for KeySet<'_> {
    fn drop(&mut self) {
        self.guard.release_scratch(self.charged);
    }
}

/// The value at `path`, however far down: either the records themselves or a step on the way.
/// `at` holds the probes at the value, and `location` the object keys from the root down to it
/// while a probe lies below it.
pub(super) struct SelectSeed<'a, F> {
    pub(super) path: &'a [String],
    pub(super) walk: Walk<'a, F>,
    pub(super) at: Option<ProbeCursor<'a>>,
    pub(super) location: &'a mut Vec<String>,
}

impl<'de, F: FnMut(Value) -> Result<(), ExecutionError>> DeserializeSeed<'de>
    for SelectSeed<'_, F>
{
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(SelectVisitor {
            path: self.path,
            walk: self.walk,
            at: self.at,
            location: self.location,
        })
    }
}

struct SelectVisitor<'a, F> {
    path: &'a [String],
    walk: Walk<'a, F>,
    at: Option<ProbeCursor<'a>>,
    location: &'a mut Vec<String>,
}

impl<F: FnMut(Value) -> Result<(), ExecutionError>> SelectVisitor<'_, F> {
    /// A scalar: nothing on the way to a deeper path, and at the target an empty page when it
    /// is falsy, a failed page otherwise.
    fn scalar<E: Error>(&self, truthy: bool) -> Result<(), E> {
        if self.path.is_empty() && truthy {
            Err(E::custom(
                "the selected JSON value is not a record or an array of records",
            ))
        } else {
            Ok(())
        }
    }

    /// The addressed object: one record, unless it is empty.
    fn record<'de, A: MapAccess<'de>>(&self, map: A) -> Result<(), A::Error> {
        self.walk.begin_record()?;
        let value = StrictVisitor {
            seed: super::StrictSeed::json(self.walk.guard),
        }
        .visit_map(map)?;
        match &value {
            Value::Number(number) => self.scalar(number.as_f64() != Some(0.0)),
            Value::Object(fields) if fields.is_empty() => Ok(()),
            _ if self.walk.max_records == 0 => self.walk.over_record_limit(),
            _ => self.walk.hand_on(value),
        }
    }
}

impl<'de, F: FnMut(Value) -> Result<(), ExecutionError>> Visitor<'de> for SelectVisitor<'_, F> {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_unit<E: Error>(self) -> Result<Self::Value, E> {
        self.scalar(false)
    }

    fn visit_none<E: Error>(self) -> Result<Self::Value, E> {
        self.scalar(false)
    }

    fn visit_bool<E: Error>(self, value: bool) -> Result<Self::Value, E> {
        self.scalar(value)
    }

    fn visit_i64<E: Error>(self, value: i64) -> Result<Self::Value, E> {
        self.scalar(value != 0)
    }

    fn visit_u64<E: Error>(self, value: u64) -> Result<Self::Value, E> {
        self.scalar(value != 0)
    }

    fn visit_f64<E: Error>(self, value: f64) -> Result<Self::Value, E> {
        self.scalar(value != 0.0)
    }

    fn visit_str<E: Error>(self, value: &str) -> Result<Self::Value, E> {
        self.scalar(!value.is_empty())
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let Some((head, tail)) = self.path.split_first() else {
            return ItemsArrayVisitor { walk: self.walk }.visit_seq(sequence);
        };
        // `value_at_path` reads a key as an index into an array, and nothing else. Probes do not
        // reach into arrays, so the selected element is walked without any.
        let wanted = head.parse::<usize>().ok();
        let mut index = 0usize;
        loop {
            let more = if Some(index) == wanted {
                sequence
                    .next_element_seed(SelectSeed {
                        path: tail,
                        walk: self.walk,
                        at: None,
                        location: &mut *self.location,
                    })?
                    .is_some()
            } else {
                sequence
                    .next_element_seed(StrictDiscardSeed {
                        guard: self.walk.guard,
                    })?
                    .is_some()
            };
            if !more {
                return Ok(());
            }
            index += 1;
        }
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let Some((head, tail)) = self.path.split_first() else {
            return self.record(map);
        };
        let mut keys = KeySet::new(self.walk.guard);
        let mut first = true;
        while let Some(key) = map.next_key_seed(MapKeySeed)? {
            let key = match key {
                MapKey::NumberToken if first => {
                    // A number, not an object: nothing lies below it.
                    let _: String = map.next_value()?;
                    return Ok(());
                }
                MapKey::NumberToken => return Err(Error::custom("invalid number token")),
                MapKey::Object(key) => key,
            };
            first = false;
            let wanted = key == *head;
            let below = self.at.and_then(|at| at.below(&key));
            if below.is_some() {
                self.location.push(key.clone());
            }
            keys.insert(key)?;
            if wanted {
                map.next_value_seed(SelectSeed {
                    path: tail,
                    walk: self.walk,
                    at: below,
                    location: &mut *self.location,
                })?;
            } else if let Some(probes) = below {
                map.next_value_seed(ProbeSeed {
                    probes,
                    guard: self.walk.guard,
                    location: &mut *self.location,
                })?;
            } else {
                map.next_value_seed(StrictDiscardSeed {
                    guard: self.walk.guard,
                })?;
            }
            if below.is_some() {
                self.location.pop();
            }
        }
        Ok(())
    }
}

/// A value at a probe that the walk does not select. A probe that ends at the value keeps it
/// whole; a probe that continues through it keeps what its keys reach. The rest is discarded
/// under the strict rules.
struct ProbeSeed<'a> {
    probes: ProbeCursor<'a>,
    guard: &'a RetainedGuard,
    location: &'a mut Vec<String>,
}

impl<'de> DeserializeSeed<'de> for ProbeSeed<'_> {
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        let node = self.probes.node;
        match node {
            ProbeNode::Capture => {
                // The captured value sits in a slot of its own, charged to the probe guard.
                let value = RootSeed {
                    guard: self.probes.sink.guard(),
                }
                .deserialize(deserializer)?;
                self.probes.sink.store(self.location.as_slice(), value);
                Ok(())
            }
            ProbeNode::Branch(_) => deserializer.deserialize_any(ProbeVisitor {
                probes: self.probes,
                guard: self.guard,
                location: self.location,
            }),
        }
    }
}

/// A value under a probe that continues through it. An object is walked with the probes below its
/// keys; every other value is discarded exactly as [`StrictDiscardVisitor`] discards it.
struct ProbeVisitor<'a> {
    probes: ProbeCursor<'a>,
    guard: &'a RetainedGuard,
    location: &'a mut Vec<String>,
}

impl<'de> Visitor<'de> for ProbeVisitor<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_unit<E: Error>(self) -> Result<Self::Value, E> {
        StrictDiscardVisitor { guard: self.guard }.visit_unit()
    }

    fn visit_none<E: Error>(self) -> Result<Self::Value, E> {
        StrictDiscardVisitor { guard: self.guard }.visit_none()
    }

    fn visit_bool<E: Error>(self, value: bool) -> Result<Self::Value, E> {
        StrictDiscardVisitor { guard: self.guard }.visit_bool(value)
    }

    fn visit_i64<E: Error>(self, value: i64) -> Result<Self::Value, E> {
        StrictDiscardVisitor { guard: self.guard }.visit_i64(value)
    }

    fn visit_u64<E: Error>(self, value: u64) -> Result<Self::Value, E> {
        StrictDiscardVisitor { guard: self.guard }.visit_u64(value)
    }

    fn visit_f64<E: Error>(self, value: f64) -> Result<Self::Value, E> {
        StrictDiscardVisitor { guard: self.guard }.visit_f64(value)
    }

    fn visit_str<E: Error>(self, value: &str) -> Result<Self::Value, E> {
        StrictDiscardVisitor { guard: self.guard }.visit_str(value)
    }

    fn visit_string<E: Error>(self, value: String) -> Result<Self::Value, E> {
        StrictDiscardVisitor { guard: self.guard }.visit_string(value)
    }

    fn visit_seq<A>(self, sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        StrictDiscardVisitor { guard: self.guard }.visit_seq(sequence)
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
                    // A number, not an object: nothing lies below it.
                    let _: String = map.next_value()?;
                    return Ok(());
                }
                MapKey::NumberToken => return Err(Error::custom("invalid number token")),
                MapKey::Object(key) => key,
            };
            first = false;
            let below = self.probes.below(&key);
            if below.is_some() {
                self.location.push(key.clone());
            }
            keys.insert(key)?;
            match below {
                Some(probes) => map.next_value_seed(ProbeSeed {
                    probes,
                    guard: self.guard,
                    location: &mut *self.location,
                })?,
                None => map.next_value_seed(StrictDiscardSeed { guard: self.guard })?,
            }
            if below.is_some() {
                self.location.pop();
            }
        }
        Ok(())
    }
}
