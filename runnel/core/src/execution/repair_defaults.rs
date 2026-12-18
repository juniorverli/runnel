//! What `repair plan` fills in for the arguments a person left out: the stream's start date, the
//! live cursor, the manifest's step and the primary key. Offline, like the resolution itself: it
//! reads the compiled plan, the resolved configuration and the commit pointer, and makes no request.
use super::cursor::{CursorKind, CursorStep, parse_cursor_datetime};
use super::repair_range::{RepairRefusal, RepairRefusalCode, cut, parse_step};
use super::{ExecutionPlan, SyncMode};
use crate::commit::{CommitPointer, WriteMode, stream_key_of_label};
use crate::expression::Context;
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};

/// The default step of a stream whose manifest declares none.
pub const DEFAULT_REPAIR_STEP: &str = "P1D";

/// The values a repair takes from the documents and the pointer when its arguments name none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairDefaults {
    /// The stream key as the pointer stores it.
    pub stream: String,
    /// The cursor's field, as the records name it.
    pub cursor_field: String,
    /// The cursor's start bound as the configuration resolves it, or `None` when it does not resolve.
    pub start_date: Option<DateTime<Utc>>,
    /// The live cursor's committed value, as an instant and as stored, or `None` without a
    /// committed cursor the cursor's format can read.
    pub live_cursor: Option<(DateTime<Utc>, String)>,
    /// The manifest's `incremental.step` as an ISO 8601 duration, or `None` when it declares none.
    pub manifest_step: Option<String>,
    /// The stream's primary key, one path per column; empty when it declares none.
    pub primary_key: Vec<Vec<String>>,
    /// The destination's write mode for the stream: `append_deduped` takes no row filter in a
    /// repair, so it takes no `--dedup` value (the request carries `merge`).
    pub write_mode: WriteMode,
    /// The source path the stream's date partitioning reads its day from, or `None` for a stream
    /// that is not date-partitioned.
    pub partition_source_path: Option<Vec<String>>,
}

impl ExecutionPlan {
    /// The defaults of a repair of `stream` (`name`, or `namespace/name`).
    ///
    /// # Errors
    /// `StreamNotSelected` when the pipeline does not select the stream, and `CursorUnsupported`
    /// when it has no datetime cursor in incremental mode: a range needs both.
    pub fn repair_defaults(
        &self,
        stream: &str,
        now: DateTime<Utc>,
        pointer: Option<&CommitPointer>,
    ) -> Result<RepairDefaults, RepairRefusal> {
        let key = stream_key_of_label(stream);
        let position = self
            .selected_stream_keys
            .iter()
            .position(|selected| *selected == key)
            .ok_or_else(|| {
                RepairRefusal::new(
                    RepairRefusalCode::StreamNotSelected,
                    "the pipeline does not select this stream",
                )
            })?;
        let index = self.selected[position];
        let cursor = self
            .streams
            .get(index)
            .and_then(|compiled| compiled.cursor.as_ref())
            .filter(|cursor| {
                cursor.kind == CursorKind::Datetime
                    && self.selected_modes[position] == SyncMode::Incremental
            })
            .ok_or_else(|| {
                RepairRefusal::new(
                    RepairRefusalCode::CursorUnsupported,
                    "the stream has no datetime cursor in incremental mode, so it has no range to repair; run the pipeline",
                )
            })?;
        let empty = Map::new();
        let start_date = cursor
            .start
            .resolve(&Context {
                config: &self.config,
                partition: &empty,
                interval: &empty,
                state: &empty,
                now,
            })
            .ok();
        let live_cursor = pointer
            .and_then(|pointer| pointer.cursor_states.get(&key))
            .and_then(|checkpoint| {
                let at = parse_cursor_datetime(cursor, &checkpoint.value).ok()?;
                let text = match &checkpoint.value {
                    Value::String(text) => text.clone(),
                    other => other.to_string(),
                };
                Some((at, text))
            });
        Ok(RepairDefaults {
            stream: key,
            cursor_field: cursor.field.clone(),
            start_date,
            live_cursor,
            manifest_step: cursor.step.map(step_text),
            primary_key: self.streams[index].primary_key.clone(),
            write_mode: self
                .destination_write_modes
                .get(position)
                .copied()
                .unwrap_or(WriteMode::Append),
            partition_source_path: self
                .date_partitioning_of(index)
                .map(|policy| policy.source_path().to_vec()),
        })
    }

    /// How many windows `[from, to)` has at `step` on the cursor of `stream` (a stream key), or
    /// `None` when the plan does not select the stream with a datetime cursor or the step does not
    /// fit it. It reads nothing but the plan.
    pub fn repair_window_count(
        &self,
        stream: &str,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        step: &str,
    ) -> Option<u64> {
        let position = self
            .selected_stream_keys
            .iter()
            .position(|key| key == stream)?;
        let cursor = self
            .streams
            .get(*self.selected.get(position)?)?
            .cursor
            .as_ref()
            .filter(|cursor| cursor.kind == CursorKind::Datetime)?;
        let span = parse_step(cursor, step).ok()?;
        let (mut count, mut begin) = (0u64, from);
        while let Some(window) = cut(cursor, span, begin, to).ok()? {
            begin = window.end;
            count += 1;
            if count > crate::commit::MAX_REPAIR_WINDOWS {
                return None;
            }
        }
        Some(count)
    }

    /// The repair this plan runs, when it was given one.
    pub fn repair(&self) -> Option<&super::RepairResolution> {
        self.repair.as_ref()
    }
}

/// A step as the ISO 8601 duration that parses back to it.
fn step_text(step: CursorStep) -> String {
    match step {
        CursorStep::Months(months) if months % 12 == 0 => format!("P{}Y", months / 12),
        CursorStep::Months(months) => format!("P{months}M"),
        CursorStep::Fixed(span) => {
            let seconds = span.num_seconds();
            let micros = span.subsec_nanos() / 1_000;
            if micros != 0 {
                let fraction = format!("{micros:06}");
                format!("PT{seconds}.{}S", fraction.trim_end_matches('0'))
            } else if seconds % 86_400 == 0 {
                format!("P{}D", seconds / 86_400)
            } else if seconds % 3_600 == 0 {
                format!("PT{}H", seconds / 3_600)
            } else if seconds % 60 == 0 {
                format!("PT{}M", seconds / 60)
            } else {
                format!("PT{seconds}S")
            }
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/repair_defaults/tests.rs"]
mod tests;
