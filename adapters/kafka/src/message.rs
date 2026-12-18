//! One record becomes one message: its key, its value (the full output-contract row as JSON), its
//! headers, and the partition and batch it is sent in.
//!
//! Nothing here touches a broker, so the mapping is tested without one.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use runnel_core::execution::ExecutionError;
use runnel_core::mapping::RecordContext;
use runnel_core::output_contract::{Cell, ControlValues, PAYLOAD_COLUMN, RowInput, canonical_json};
use serde_json::Value;

/// The header that names the stream of a message.
pub const STREAM_HEADER: &str = "runnel_stream";
/// The header that names the run that produced a message.
pub const RUN_HEADER: &str = "runnel_run_id";

/// One message, as it is handed to the producer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutgoingMessage {
    /// The key: the primary key of the record, when the stream has one and the document asks.
    pub key: Option<Vec<u8>>,
    /// The JSON text of the output-contract row of the record.
    pub value: Vec<u8>,
    /// `runnel_stream` and `runnel_run_id`.
    pub headers: Vec<(String, Vec<u8>)>,
    /// The instant the run extracted the record, so a retry of the run stamps the same time.
    pub timestamp: DateTime<Utc>,
}

impl OutgoingMessage {
    /// The bytes of the message as the batch limits count them: key, value and headers.
    pub fn encoded_bytes(&self) -> usize {
        self.key.as_ref().map_or(0, Vec::len)
            + self.value.len()
            + self
                .headers
                .iter()
                .map(|(name, value)| name.len() + value.len())
                .sum::<usize>()
    }
}

fn json_text(text: &str) -> String {
    Value::String(text.to_owned()).to_string()
}

/// The key of a record: the value of its primary key fields. A single field that is a string is the
/// key as it is; any other single value is its JSON text; several fields are a JSON array of their
/// values. A record with a missing or null key field, or an empty key, has no key.
pub fn message_key(record: &Value, primary_key: &[Vec<String>]) -> Option<Vec<u8>> {
    if primary_key.is_empty() {
        return None;
    }
    let mut parts = Vec::with_capacity(primary_key.len());
    for path in primary_key {
        let mut cursor = record;
        for step in path {
            cursor = cursor.get(step.as_str())?;
        }
        if cursor.is_null() {
            return None;
        }
        parts.push(cursor);
    }
    let key = match parts.as_slice() {
        [Value::String(text)] => text.clone().into_bytes(),
        [single] => single.to_string().into_bytes(),
        many => Value::Array(many.iter().map(|part| (*part).clone()).collect())
            .to_string()
            .into_bytes(),
    };
    (!key.is_empty()).then_some(key)
}

/// The JSON text of the row of one record: the control columns of the output contract, each by the
/// name and the value the contract derives, and the whole record in `_runnel_record_json`. The
/// payload and the metadata are written into the row as the JSON text they already are, so a
/// number keeps the token the source sent.
fn row_text(control: &ControlValues) -> Result<String, ExecutionError> {
    let mut text = String::with_capacity(control.payload.len() + 512);
    text.push('{');
    for (index, (column, cell)) in control.cells().into_iter().enumerate() {
        if index > 0 {
            text.push(',');
        }
        text.push_str(&json_text(column.name));
        text.push(':');
        match cell {
            Cell::Text(value) => text.push_str(&json_text(&value)),
            Cell::Timestamp(instant) => text.push_str(&json_text(
                &instant.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            )),
            Cell::Integer(Some(number)) => text.push_str(&number.to_string()),
            // A row without a generation is refused, as the other destinations that keep no state
            // of a stream refuse it, rather than sent without the column.
            Cell::Integer(None) => return Err(ExecutionError::Response),
            Cell::Json(raw) => text.push_str(&raw),
        }
    }
    text.push(',');
    text.push_str(&json_text(PAYLOAD_COLUMN));
    text.push(':');
    text.push_str(&control.payload);
    text.push('}');
    Ok(text)
}

/// Encode one record. The control values come from `context` (see
/// [`runnel_core::output_contract::RunLoad`]); `record_index` is the position of the record in the
/// extraction of its stream, which the record ID is derived from.
///
/// # Errors
/// `Response` when the record cannot be written as JSON or has no generation, and `Sink` when the
/// message is larger than `max_message_bytes`.
pub fn encode_message(
    record: &Value,
    context: &RecordContext,
    stream_index: usize,
    record_index: usize,
    primary_key: &[Vec<String>],
    max_message_bytes: usize,
) -> Result<OutgoingMessage, ExecutionError> {
    let canonical = canonical_json(record).map_err(|_| ExecutionError::Response)?;
    let input = RowInput {
        stream_index,
        record_index,
        canonical: &canonical,
        extracted_at: context.extracted_at,
        context: Some(context),
        content_identity: false,
        changes: &[],
    };
    let control = ControlValues::derive(&input).map_err(|_| ExecutionError::Response)?;
    let message = OutgoingMessage {
        key: message_key(record, primary_key),
        value: row_text(&control)?.into_bytes(),
        headers: vec![
            (
                STREAM_HEADER.to_owned(),
                context.stream_key.clone().into_bytes(),
            ),
            (RUN_HEADER.to_owned(), context.run_id.clone().into_bytes()),
        ],
        timestamp: control.extracted_at,
    };
    if message.encoded_bytes() > max_message_bytes {
        return Err(ExecutionError::Sink);
    }
    Ok(message)
}

/// The 32-bit Murmur2 hash that Kafka's own producer takes the partition of a key from, so a key
/// lands in the partition it would land in from a Java producer.
pub fn murmur2(data: &[u8]) -> u32 {
    const M: u32 = 0x5bd1_e995;
    const R: u32 = 24;
    let length = u32::try_from(data.len()).unwrap_or(u32::MAX);
    let mut hash: u32 = 0x9747_b28c ^ length;
    let (blocks, tail) = data.as_chunks::<4>();
    for block in blocks {
        let mut word = u32::from_le_bytes(*block);
        word = word.wrapping_mul(M);
        word ^= word >> R;
        word = word.wrapping_mul(M);
        hash = hash.wrapping_mul(M);
        hash ^= word;
    }
    if !tail.is_empty() {
        if tail.len() >= 3 {
            hash ^= u32::from(tail[2]) << 16;
        }
        if tail.len() >= 2 {
            hash ^= u32::from(tail[1]) << 8;
        }
        hash ^= u32::from(tail[0]);
        hash = hash.wrapping_mul(M);
    }
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(M);
    hash ^= hash >> 15;
    hash
}

/// The partition of a keyed message: the hash of the key, made positive, modulo the number of
/// partitions, as the Java producer chooses it. `partitions` is sorted and not empty.
pub fn partition_for_key(key: &[u8], partitions: &[i32]) -> i32 {
    let index = (murmur2(key) & 0x7fff_ffff) as usize % partitions.len();
    partitions[index]
}

/// The bounds of one batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchLimits {
    pub max_records: usize,
    pub max_bytes: usize,
}

/// The messages of one request: one partition, and the positions of the messages in the list the
/// plan was made from, in the order they were encoded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannedBatch {
    pub partition: i32,
    pub positions: Vec<usize>,
}

/// Split `messages` into the batches a run sends. A keyed message goes to the partition of its key.
/// A message without a key goes to the next partition in turn, so a stream without a primary key
/// spreads over the topic. The messages of one partition keep their order, and a batch ends at
/// `max_records` messages or before the message that would take it past `max_bytes`. A batch holds
/// at least one message. The batches come out by partition, lowest first.
///
/// `partitions` must be sorted and not empty; an empty list gives no batch.
pub fn plan_batches(
    messages: &[OutgoingMessage],
    partitions: &[i32],
    limits: BatchLimits,
) -> Vec<PlannedBatch> {
    if partitions.is_empty() {
        return Vec::new();
    }
    let mut by_partition: BTreeMap<i32, Vec<usize>> = BTreeMap::new();
    let mut turn = 0_usize;
    for (position, message) in messages.iter().enumerate() {
        let partition = match &message.key {
            Some(key) => partition_for_key(key, partitions),
            None => {
                let partition = partitions[turn % partitions.len()];
                turn += 1;
                partition
            }
        };
        by_partition.entry(partition).or_default().push(position);
    }
    let mut batches = Vec::new();
    for (partition, positions) in by_partition {
        let mut current = Vec::new();
        let mut bytes = 0_usize;
        for position in positions {
            let size = messages[position].encoded_bytes();
            let full = current.len() >= limits.max_records
                || (!current.is_empty() && bytes.saturating_add(size) > limits.max_bytes);
            if full {
                batches.push(PlannedBatch {
                    partition,
                    positions: std::mem::take(&mut current),
                });
                bytes = 0;
            }
            bytes = bytes.saturating_add(size);
            current.push(position);
        }
        if !current.is_empty() {
            batches.push(PlannedBatch {
                partition,
                positions: current,
            });
        }
    }
    batches
}
