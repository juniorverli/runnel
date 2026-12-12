//! Restarting a stream window: a pagination reset (from the first page, or past the greatest
//! cursor read with `SPLIT_USING_CURSOR`), and a request window split in two.
use super::super as execution;
use execution::cursor::{CursorKind, parse_cursor_datetime};
use execution::pagination::PageState;
use execution::{ExecutionError, Result, Stream};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

pub(super) type SplitWindows = (Map<String, Value>, Map<String, Value>);

/// Where a `SPLIT_USING_CURSOR` reset restarts a window. As the CDK's
/// `reduce_slice_range` does, the window restarts at the greatest cursor value
/// read, inclusive, so the records at that value are requested again. Unlike
/// the CDK, which emits them twice, Runnel drops each re-sent record whose
/// content it already emitted at that value, once per copy emitted: a record at
/// the floor that was not read before the reset is kept.
#[derive(Default, Clone)]
pub(super) struct SplitCursor {
    /// The cursor value of the last record kept in this window.
    pub(super) last: Option<Value>,
    /// The cursor value the window restarted at.
    pub(super) floor: Option<Value>,
    /// Digests of the records already emitted at `floor`, with their copies.
    pub(super) floor_records: BTreeMap<[u8; 32], usize>,
    /// Digests of the records emitted at `last`; they become `floor_records`.
    pub(super) last_records: BTreeMap<[u8; 32], usize>,
}

pub(super) fn restart_pagination(
    stream: &Stream,
    interval: &mut Map<String, Value>,
    page_state: &mut PageState,
    split: &mut SplitCursor,
    reset_attempts: &mut usize,
    emitted_rows: bool,
) -> Result<()> {
    let reset = stream
        .pagination_reset
        .as_ref()
        .ok_or(ExecutionError::Unsupported)?;
    if !reset.split_using_cursor {
        // A sink cannot roll back individual pages within a window. A continued paginator
        // can also carry rows from a previous attempt.
        if *reset_attempts >= 1 || emitted_rows || page_state.is_followup() {
            return Err(ExecutionError::PaginationResetNoProgress);
        }
        *reset_attempts += 1;
        page_state.reset();
        return Ok(());
    }

    let cursor = stream
        .cursor
        .as_ref()
        .filter(|cursor| cursor.kind == CursorKind::Datetime)
        .ok_or(ExecutionError::Unsupported)?;
    let next_floor = split
        .last
        .clone()
        .ok_or(ExecutionError::PaginationResetNoProgress)?;
    let next_time = parse_cursor_datetime(cursor, &next_floor)?;
    let start = interval
        .get("start_time")
        .and_then(Value::as_str)
        .ok_or(ExecutionError::PaginationResetNoProgress)?;
    // The interval was written in the cursor's own format (`%ms` included).
    let start_time = parse_cursor_datetime(cursor, &Value::String(start.to_owned()))?;
    if next_time <= start_time
        || split
            .floor
            .as_ref()
            .map(|floor| parse_cursor_datetime(cursor, floor))
            .transpose()?
            .is_some_and(|floor| next_time <= floor)
    {
        return Err(ExecutionError::PaginationResetNoProgress);
    }
    interval.insert(
        "start_time".into(),
        execution::cursor::write_cursor_datetime(cursor, next_time).into(),
    );
    split.floor = Some(next_floor);
    split.last = None;
    split.floor_records = std::mem::take(&mut split.last_records);
    *reset_attempts += 1;
    page_state.reset();
    Ok(())
}

pub(super) fn split_request_window(
    stream: &Stream,
    interval: &Map<String, Value>,
) -> Result<Option<SplitWindows>> {
    let policy = stream
        .request_window_splitting
        .as_ref()
        .ok_or(ExecutionError::Unsupported)?;
    let cursor = stream
        .cursor
        .as_ref()
        .filter(|cursor| cursor.kind == CursorKind::Datetime && cursor.step.is_some())
        .ok_or(ExecutionError::Unsupported)?;
    let start = interval
        .get("start_time")
        .ok_or(ExecutionError::RequestWindowSplitNoProgress(
            policy.failure_message.clone(),
        ))?;
    let end = interval
        .get("end_time")
        .ok_or(ExecutionError::RequestWindowSplitNoProgress(
            policy.failure_message.clone(),
        ))?;
    let start_time = parse_cursor_datetime(cursor, start)?;
    let end_time = parse_cursor_datetime(cursor, end)?;
    let span_micros = end_time
        .signed_duration_since(start_time)
        .num_microseconds()
        .filter(|span| *span >= 0)
        .ok_or(ExecutionError::RequestWindowSplitNoProgress(
            policy.failure_message.clone(),
        ))?;
    let granularity_micros = cursor
        .granularity
        .num_microseconds()
        .filter(|granularity| *granularity > 0)
        .ok_or(ExecutionError::Configuration)?;
    if policy
        .min_split_window
        .is_some_and(|minimum| end_time.signed_duration_since(start_time) <= minimum)
    {
        return Ok(None);
    }
    let units = span_micros / granularity_micros + 1;
    if units < 2 {
        return Ok(None);
    }
    let first_units = units / 2;
    let first_end = start_time
        .checked_add_signed(chrono::Duration::microseconds(
            first_units
                .checked_mul(granularity_micros)
                .and_then(|value| value.checked_sub(granularity_micros))
                .ok_or(ExecutionError::Configuration)?,
        ))
        .ok_or(ExecutionError::Configuration)?;
    let second_start = first_end
        .checked_add_signed(cursor.granularity)
        .ok_or(ExecutionError::Configuration)?;
    if first_end < start_time || second_start <= first_end || second_start > end_time {
        return Ok(None);
    }
    let mut first = interval.clone();
    first.insert(
        "end_time".into(),
        execution::cursor::write_cursor_datetime(cursor, first_end).into(),
    );
    let mut second = interval.clone();
    second.insert(
        "start_time".into(),
        execution::cursor::write_cursor_datetime(cursor, second_start).into(),
    );
    Ok(Some((first, second)))
}
