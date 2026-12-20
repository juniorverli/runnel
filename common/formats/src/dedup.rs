//! GCS compaction of deduplicated views. The winner for each primary key is
//! chosen by the core rule ([`runnel_core::dedup::WinnerRank`]), the same rule
//! the BigQuery planner emits as SQL.
use super::retained::RetainedMeter;
use runnel_core::dedup::{CursorColumn, WinnerRank};
use runnel_core::execution::retained_value_bytes;
use runnel_core::execution::{DeduplicationProgress, DestinationFormat, ExecutionError};
use serde_json::Value;
use std::collections::BTreeMap;

/// Deduplicate mapped current-run rows in response order, for a stream
/// without a cursor: the later row for a primary key wins. Output is sorted
/// by canonical key bytes, making the compacted file deterministic.
pub fn deduplicate_records(
    records: impl IntoIterator<Item = Value>,
    primary_key: &[Vec<String>],
    max_records: usize,
    max_bytes: usize,
) -> Result<Vec<Value>, ExecutionError> {
    deduplicate_ranked(
        records.into_iter().map(|record| (record, true)),
        primary_key,
        None,
        max_records,
        max_bytes,
    )
}

/// Deduplicate `(row, current_run)` candidates supplied in extraction order:
/// committed rows oldest-to-newest, then current-run rows in response order.
/// The core winner rule picks each key's row: highest typed `cursor` value,
/// then current-run over committed, then the later position.
pub fn deduplicate_ranked(
    records: impl IntoIterator<Item = (Value, bool)>,
    primary_key: &[Vec<String>],
    cursor: Option<&CursorColumn>,
    max_records: usize,
    max_bytes: usize,
) -> Result<Vec<Value>, ExecutionError> {
    deduplicate_ranked_with_progress(
        records,
        primary_key,
        cursor,
        max_records,
        max_bytes,
        &mut super::NoopDeduplicationProgress,
        &mut RetainedMeter::unbounded(),
    )
    .map(|deduplicated| deduplicated.rows)
}

/// The winners of a deduplication and the estimated heap they retain, which the caller's
/// meter still holds until the caller releases it.
pub(crate) struct Deduplicated {
    pub(crate) rows: Vec<Value>,
    pub(crate) retained_bytes: usize,
}

/// Per-key bookkeeping a winner costs beyond its row: the key bytes, a map node and the rank.
const WINNER_ENTRY_OVERHEAD: usize =
    2 * std::mem::size_of::<usize>() + std::mem::size_of::<WinnerRank>();

/// `records` arrive already charged to `meter` (when the caller retained them); each row that
/// loses is released, and each key a winner adds is charged, so the meter holds exactly what the
/// winner map holds. A key that does not fit fails with a budget error, losing no row silently.
fn deduplicate_ranked_with_progress(
    records: impl IntoIterator<Item = (Value, bool)>,
    primary_key: &[Vec<String>],
    cursor: Option<&CursorColumn>,
    max_records: usize,
    max_bytes: usize,
    progress: &mut dyn DeduplicationProgress,
    meter: &mut RetainedMeter,
) -> Result<Deduplicated, ExecutionError> {
    if primary_key.is_empty() || max_records == 0 || max_bytes == 0 {
        return Err(ExecutionError::Configuration);
    }
    if primary_key.iter().any(Vec::is_empty) {
        return Err(ExecutionError::Configuration);
    }
    let mut rows = BTreeMap::<Vec<u8>, (WinnerRank, Value, usize)>::new();
    let mut encoded_bytes = 0_usize;
    let mut key_bytes = 0_usize;
    for (position, (record, current_run)) in records.into_iter().enumerate() {
        if position.is_multiple_of(256) {
            progress.checkpoint()?;
        }
        if position >= max_records {
            return Err(ExecutionError::Budget);
        }
        let row_bytes = serde_json::to_vec(&record)
            .map_err(|_| ExecutionError::Sink)?
            .len();
        encoded_bytes = encoded_bytes.saturating_add(row_bytes);
        if encoded_bytes > max_bytes {
            return Err(ExecutionError::Budget);
        }

        let key = primary_key_bytes(&record, primary_key)?;
        // Every row is ranked, so an unparseable cursor fails the run even
        // when its key never competes.
        let rank = WinnerRank::of(&record, cursor, current_run, position)?;
        let retained = retained_value_bytes(&record);
        match rows.get(&key) {
            Some((winner, _, _)) if *winner >= rank => meter.release(retained),
            Some(_) => {
                let replaced = rows.insert(key, (rank, record, retained));
                meter.release(replaced.map_or(0, |(_, _, bytes)| bytes));
            }
            None => {
                let entry = key.len().saturating_add(WINNER_ENTRY_OVERHEAD);
                meter.charge(entry)?;
                key_bytes = key_bytes.saturating_add(entry);
                rows.insert(key, (rank, record, retained));
            }
        }
    }
    meter.release(key_bytes);
    let retained_bytes = rows.values().map(|(_, _, bytes)| *bytes).sum();
    Ok(Deduplicated {
        rows: rows.into_values().map(|(_, record, _)| record).collect(),
        retained_bytes,
    })
}

/// The canonical bytes of `record`'s primary key, which order the compacted output. A key part
/// that is absent or null fails with a response error.
pub(crate) fn primary_key_bytes(
    record: &Value,
    primary_key: &[Vec<String>],
) -> Result<Vec<u8>, ExecutionError> {
    let key = primary_key
        .iter()
        .map(|path| {
            value_at_output_path(record, path)
                .filter(|value| !value.is_null())
                .map(normalize_key_value)
                .ok_or(ExecutionError::Response)
        })
        .collect::<Result<Vec<_>, _>>()?;
    serde_json::to_vec(&key).map_err(|_| ExecutionError::Sink)
}

/// Largest magnitude at which every integer is exactly representable as f64.
const MAX_EXACT_FLOAT_INTEGER: u64 = 1 << 53;

/// Canonicalize key values so numerically equal integral keys (`1`, `1.0`,
/// `1e0`) share one identity. Only integral non-integer numbers within ±2^53
/// are rewritten, and the check is decimal-exact on the number's text, so
/// large integers and non-integral values keep their exact encoding.
fn normalize_key_value(value: Value) -> Value {
    match value {
        Value::Number(number) => integral_key_number(&number).unwrap_or(Value::Number(number)),
        Value::Array(values) => Value::Array(values.into_iter().map(normalize_key_value).collect()),
        Value::Object(fields) => Value::Object(
            fields
                .into_iter()
                .map(|(name, value)| (name, normalize_key_value(value)))
                .collect(),
        ),
        other => other,
    }
}

pub(crate) fn integral_key_number(number: &serde_json::Number) -> Option<Value> {
    // Re-encode integers so spellings such as `-0` share the identity of `0`.
    if let Some(value) = number.as_i64() {
        return Some(Value::from(value));
    }
    if let Some(value) = number.as_u64() {
        return Some(Value::from(value));
    }
    let text = number.to_string();
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.as_str()),
    };
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(position) => (
            &unsigned[..position],
            unsigned[position + 1..].parse::<i64>().ok()?,
        ),
        None => (unsigned, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if !whole
        .bytes()
        .chain(fraction.bytes())
        .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{whole}{fraction}");
    let digits = digits.trim_start_matches('0');
    let scale = exponent.checked_sub(i64::try_from(fraction.len()).ok()?)?;
    let magnitude = if digits.is_empty() {
        0
    } else if scale < 0 {
        let dropped = usize::try_from(scale.unsigned_abs()).ok()?;
        let kept = digits.len().checked_sub(dropped)?;
        if !digits[kept..].bytes().all(|b| b == b'0') {
            return None;
        }
        let kept = &digits[..kept];
        if kept.is_empty() || kept.len() > 16 {
            return None;
        }
        kept.parse::<u64>().ok()?
    } else {
        let scale = u32::try_from(scale).ok().filter(|scale| *scale <= 16)?;
        if digits.len() > 16 {
            return None;
        }
        digits
            .parse::<u64>()
            .ok()?
            .checked_mul(10_u64.checked_pow(scale)?)?
    };
    if magnitude > MAX_EXACT_FLOAT_INTEGER {
        return None;
    }
    Some(if negative {
        Value::from(-i64::try_from(magnitude).ok()?)
    } else {
        Value::from(magnitude)
    })
}

/// Decode committed Runnel outputs, append current-run rows, and deduplicate the
/// combined logical table with the core winner rule, ranking by `cursor` when
/// the stream declares one. Object bytes and decoded/output rows have
/// independent caps so corrupt or highly expanded inputs fail before a
/// replacement is staged. The committed objects' bytes, every decoded row and every
/// winner are charged to `meter` while they are held (`new_records` arrive charged),
/// so a view that does not fit its limit fails with a budget error before a replacement
/// is staged.
// The arguments mirror `merge_output_records_with_progress`, which this entry point forwards
// to; a parameter struct would change every caller without removing a real coupling.
#[allow(clippy::too_many_arguments)]
pub fn merge_output_records(
    format: DestinationFormat,
    schema: &Value,
    committed_objects: &[Vec<u8>],
    new_records: Vec<Value>,
    primary_key: &[Vec<String>],
    cursor: Option<&CursorColumn>,
    max_records: usize,
    max_bytes: usize,
) -> Result<Vec<Value>, ExecutionError> {
    merge_output_records_with_progress(
        format,
        schema,
        committed_objects,
        new_records,
        primary_key,
        cursor,
        max_records,
        max_bytes,
        &mut super::NoopDeduplicationProgress,
        &mut RetainedMeter::unbounded(),
    )
    .map(|deduplicated| deduplicated.rows)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn merge_output_records_with_progress(
    format: DestinationFormat,
    schema: &Value,
    committed_objects: &[Vec<u8>],
    new_records: Vec<Value>,
    primary_key: &[Vec<String>],
    cursor: Option<&CursorColumn>,
    max_records: usize,
    max_bytes: usize,
    progress: &mut dyn DeduplicationProgress,
    meter: &mut RetainedMeter,
) -> Result<Deduplicated, ExecutionError> {
    if max_records == 0 || max_bytes == 0 {
        return Err(ExecutionError::Configuration);
    }
    let mut total_object_bytes = 0_usize;
    let mut records = Vec::new();
    for bytes in committed_objects {
        progress.checkpoint()?;
        total_object_bytes = total_object_bytes.saturating_add(bytes.len());
        if total_object_bytes > max_bytes || records.len() >= max_records {
            return Err(ExecutionError::Budget);
        }
        // The object's bytes stay live, held by the caller, until the merge ends.
        meter.charge(bytes.len())?;
        let remaining_rows = max_records - records.len();
        let decoded = match format {
            DestinationFormat::Avro => super::decode_avro_records_with_progress(
                bytes,
                max_bytes,
                remaining_rows,
                progress,
                meter,
            )?,
            DestinationFormat::Parquet => super::decode_parquet_records_with_progress(
                bytes,
                max_bytes,
                remaining_rows,
                progress,
                meter,
            )?,
            DestinationFormat::Orc => super::orc_read::decode_orc_records_with_progress(
                bytes,
                schema,
                max_bytes,
                remaining_rows,
                progress,
                meter,
            )?,
            DestinationFormat::Csv => super::csv_read::decode_csv_records_with_progress(
                bytes,
                schema,
                max_bytes,
                remaining_rows,
                progress,
                meter,
            )?,
            DestinationFormat::Jsonl => super::jsonl_read::decode_jsonl_records_with_progress(
                bytes,
                schema,
                max_bytes,
                remaining_rows,
                progress,
                meter,
            )?,
        };
        records.extend(decoded);
    }
    let committed = records.into_iter().map(|record| (record, false));
    let current = new_records.into_iter().map(|record| (record, true));
    let deduplicated = deduplicate_ranked_with_progress(
        committed.chain(current),
        primary_key,
        cursor,
        max_records,
        max_bytes,
        progress,
        meter,
    )?;
    meter.release(total_object_bytes);
    Ok(deduplicated)
}

/// What an incremental merge stages: the committed objects it rewrites, and the rows that replace them.
pub(crate) struct IncrementalMerge {
    /// Indexes of the committed objects that hold a changed key, ascending. Each is rewritten; every
    /// other committed object stays in the view by reference.
    pub(crate) replaced: Vec<usize>,
    /// The rows to stage: each row of a rewritten object with its winner, then each new key's winner,
    /// in primary-key order.
    pub(crate) rows: Vec<Value>,
    /// The bytes `rows` retain. The caller releases them once it has staged them.
    pub(crate) retained_bytes: usize,
}

/// What [`merge_incremental_with_progress`] decided for one stream.
pub(crate) enum IncrementalOutcome {
    Merged(IncrementalMerge),
    /// The view is not deduplicated, so the run's rows come back for a whole merge.
    Whole(Vec<Value>),
}

/// Merge a run's rows into a deduplicated view without rewriting the committed objects that hold no
/// changed key.
///
/// The winner of each key is the one [`merge_output_records_with_progress`] picks, under the same
/// rank and the same budgets. A key is *changed* when its winner is a current-run row that differs
/// from the key's committed row, or when no committed row holds it. Each committed object that holds
/// a changed key is rewritten with the winners of all its keys. An object without one stays as it is.
///
/// Returns [`IncrementalOutcome::Whole`] when a key appears in two committed objects: that view is not
/// deduplicated, and the caller must merge it whole. Every row the merge drops releases the bytes it charged to `meter`;
/// the rows it returns stay charged until the caller releases `retained_bytes`. On `Whole` or an
/// error the charges of this call stay on `meter`, so the caller restores its meter before it merges
/// the view whole.
#[allow(clippy::too_many_arguments)]
pub(crate) fn merge_incremental_with_progress(
    format: DestinationFormat,
    schema: &Value,
    committed_objects: &[Vec<u8>],
    new_records: Vec<Value>,
    primary_key: &[Vec<String>],
    cursor: Option<&CursorColumn>,
    max_records: usize,
    max_bytes: usize,
    progress: &mut dyn DeduplicationProgress,
    meter: &mut RetainedMeter,
) -> Result<IncrementalOutcome, ExecutionError> {
    if primary_key.is_empty() || max_records == 0 || max_bytes == 0 {
        return Err(ExecutionError::Configuration);
    }
    if primary_key.iter().any(Vec::is_empty) {
        return Err(ExecutionError::Configuration);
    }
    // Committed rows, in object order: the object each came from, its key and the row itself.
    let mut committed = Vec::<(usize, Vec<u8>, Value)>::new();
    let mut committed_by_key = BTreeMap::<Vec<u8>, usize>::new();
    let mut total_object_bytes = 0_usize;
    let mut encoded_bytes = 0_usize;
    for (object, bytes) in committed_objects.iter().enumerate() {
        progress.checkpoint()?;
        total_object_bytes = total_object_bytes.saturating_add(bytes.len());
        if total_object_bytes > max_bytes || committed.len() >= max_records {
            return Err(ExecutionError::Budget);
        }
        // The object's bytes stay live, held by the caller, until the merge ends.
        meter.charge(bytes.len())?;
        let remaining_rows = max_records - committed.len();
        let decoded = match format {
            DestinationFormat::Avro => super::decode_avro_records_with_progress(
                bytes,
                max_bytes,
                remaining_rows,
                progress,
                meter,
            )?,
            DestinationFormat::Parquet => super::decode_parquet_records_with_progress(
                bytes,
                max_bytes,
                remaining_rows,
                progress,
                meter,
            )?,
            DestinationFormat::Orc => super::orc_read::decode_orc_records_with_progress(
                bytes,
                schema,
                max_bytes,
                remaining_rows,
                progress,
                meter,
            )?,
            DestinationFormat::Csv => super::csv_read::decode_csv_records_with_progress(
                bytes,
                schema,
                max_bytes,
                remaining_rows,
                progress,
                meter,
            )?,
            DestinationFormat::Jsonl => super::jsonl_read::decode_jsonl_records_with_progress(
                bytes,
                schema,
                max_bytes,
                remaining_rows,
                progress,
                meter,
            )?,
        };
        for record in decoded {
            encoded_bytes = encoded_bytes.saturating_add(
                serde_json::to_vec(&record)
                    .map_err(|_| ExecutionError::Sink)?
                    .len(),
            );
            if encoded_bytes > max_bytes {
                return Err(ExecutionError::Budget);
            }
            let key = primary_key_bytes(&record, primary_key)?;
            if committed_by_key
                .insert(key.clone(), committed.len())
                .is_some()
            {
                return Ok(IncrementalOutcome::Whole(new_records));
            }
            committed.push((object, key, record));
        }
    }
    // The winners, ranked exactly as the full merge ranks them: committed rows first, in order,
    // then the run's rows in response order.
    let mut winners = BTreeMap::<Vec<u8>, (WinnerRank, Option<Value>)>::new();
    let mut key_bytes = 0_usize;
    for (position, (_, key, record)) in committed.iter().enumerate() {
        if position.is_multiple_of(256) {
            progress.checkpoint()?;
        }
        let rank = WinnerRank::of(record, cursor, false, position)?;
        let entry = key.len().saturating_add(WINNER_ENTRY_OVERHEAD);
        meter.charge(entry)?;
        key_bytes = key_bytes.saturating_add(entry);
        winners.insert(key.clone(), (rank, None));
    }
    for (offset, record) in new_records.into_iter().enumerate() {
        let position = committed.len() + offset;
        if position.is_multiple_of(256) {
            progress.checkpoint()?;
        }
        if position >= max_records {
            return Err(ExecutionError::Budget);
        }
        let encoded = serde_json::to_vec(&record)
            .map_err(|_| ExecutionError::Sink)?
            .len();
        encoded_bytes = encoded_bytes.saturating_add(encoded);
        if encoded_bytes > max_bytes {
            return Err(ExecutionError::Budget);
        }
        let key = primary_key_bytes(&record, primary_key)?;
        let rank = WinnerRank::of(&record, cursor, true, position)?;
        let retained = retained_value_bytes(&record);
        let beaten = matches!(winners.get(&key), Some((winner, _)) if *winner >= rank);
        if beaten {
            meter.release(retained);
            continue;
        }
        match winners.insert(key.clone(), (rank, Some(record))) {
            Some((_, Some(previous))) => meter.release(retained_value_bytes(&previous)),
            Some((_, None)) => {}
            None => {
                let entry = key.len().saturating_add(WINNER_ENTRY_OVERHEAD);
                meter.charge(entry)?;
                key_bytes = key_bytes.saturating_add(entry);
            }
        }
    }
    meter.release(key_bytes);
    meter.release(total_object_bytes);
    // A key is changed when its current-run winner differs from its committed row, or has none.
    let mut replaced = std::collections::BTreeSet::<usize>::new();
    let mut rows = BTreeMap::<Vec<u8>, Value>::new();
    for (key, (_, winner)) in winners {
        let Some(record) = winner else {
            continue;
        };
        match committed_by_key.get(&key) {
            None => {
                rows.insert(key, record);
            }
            Some(&index) if committed[index].2 != record => {
                replaced.insert(committed[index].0);
                rows.insert(key, record);
            }
            Some(_) => meter.release(retained_value_bytes(&record)),
        }
    }
    // The rows of a rewritten object that no winner replaces are written as they are. The rest of
    // the committed rows are dropped.
    for (object, key, record) in committed.iter_mut() {
        let taken = replaced.contains(&*object) && !rows.contains_key(&*key);
        if taken {
            rows.insert(key.clone(), std::mem::take(record));
        } else {
            meter.release(retained_value_bytes(record));
        }
    }
    let retained_bytes = rows.values().map(retained_value_bytes).sum();
    Ok(IncrementalOutcome::Merged(IncrementalMerge {
        replaced: replaced.into_iter().collect(),
        rows: rows.into_values().collect(),
        retained_bytes,
    }))
}

fn value_at_output_path(record: &Value, path: &[String]) -> Option<Value> {
    let first = path.first()?;
    let mut value = match record.get(first) {
        Some(value) => value.clone(),
        // The payload field is private to the core mapper, so its text stays here.
        None => record
            .get(runnel_core::output_contract::PAYLOAD_COLUMN)
            .and_then(Value::as_str)
            .and_then(|envelope| serde_json::from_str::<Value>(envelope).ok())
            .and_then(|parsed| parsed.get(first).cloned())?,
    };
    for field in &path[1..] {
        if let Some(json) = value.as_str() {
            value = serde_json::from_str(json).ok()?;
        }
        value = value.get(field)?.clone();
    }
    Some(value)
}
