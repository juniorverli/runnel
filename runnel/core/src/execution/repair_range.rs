//! Repair, offline: the range, its windows and the refusals that come before the first request.
//!
//! A repair extracts `[from, to)` on a stream's datetime cursor and appends it behind the live
//! cursor. Everything here reads the compiled plan, the documents' resolved configuration and the
//! commit pointer. It makes no request and writes nothing, so every refusal happens before the
//! first request (design C and D).
//!
//! The bounds never go through `config`. The runner receives them as the explicit interval of each
//! window, so the stream keeps the output identity of the live stream.
use super::cursor::{
    Cursor, CursorKind, CursorStep, FormatUnit, format_unit, parse_cursor_datetime,
    write_cursor_datetime,
};
use super::{ExecutionPlan, SyncMode};
use crate::commit::{
    CommitPointer, CursorIdentity, MAX_REPAIR_WINDOWS, RepairDedup, RepairKey, RepairStatus,
    WriteMode, stream_key_of_label,
};
use crate::expression::Context;
use crate::mapping::OutputIdentity;
use chrono::{DateTime, Duration, Months, NaiveDate, Utc};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration as StdDuration;

/// The code of a refusal. Each one is a registered diagnostic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairRefusalCode {
    WindowInvalid,
    WindowUnaligned,
    StepInvalid,
    StreamNotSelected,
    StreamUnsupported,
    CursorUnsupported,
    NoEndBound,
    NoStartBound,
    BoundFromConfig,
    WriteModeUnsupported,
    DestinationUnsupported,
    DedupRequiresKey,
    DedupFormatUnsupported,
    DedupNotApplicable,
    /// A stream with an `append` write mode was asked to repair without a `--dedup` value.
    DedupRequired,
    NoLiveCursor,
    ToAheadOfCursor,
    BeforeStartDate,
    IdentityMismatch,
    Overlap,
    BoundUnrepresentable,
    CursorFormatCoarser,
}

impl RepairRefusalCode {
    /// The registered diagnostic code.
    pub const fn code(self) -> &'static str {
        match self {
            Self::WindowInvalid => "RNL-REPAIR-WINDOW-INVALID",
            Self::WindowUnaligned => "RNL-REPAIR-WINDOW-UNALIGNED",
            Self::StepInvalid => "RNL-REPAIR-STEP-INVALID",
            Self::StreamNotSelected => "RNL-REPAIR-STREAM-NOT-SELECTED",
            Self::StreamUnsupported => "RNL-REPAIR-STREAM-UNSUPPORTED",
            Self::CursorUnsupported => "RNL-REPAIR-CURSOR-UNSUPPORTED",
            Self::NoEndBound => "RNL-REPAIR-NO-END-BOUND",
            Self::NoStartBound => "RNL-REPAIR-NO-START-BOUND",
            Self::BoundFromConfig => "RNL-REPAIR-BOUND-FROM-CONFIG",
            Self::WriteModeUnsupported => "RNL-REPAIR-WRITE-MODE-UNSUPPORTED",
            Self::DestinationUnsupported => "RNL-REPAIR-DESTINATION-UNSUPPORTED",
            Self::DedupRequiresKey => "RNL-REPAIR-DEDUP-REQUIRES-KEY",
            Self::DedupFormatUnsupported => "RNL-REPAIR-DEDUP-FORMAT-UNSUPPORTED",
            Self::DedupNotApplicable => "RNL-REPAIR-DEDUP-NOT-APPLICABLE",
            Self::DedupRequired => "RNL-REPAIR-DEDUP-REQUIRED",
            Self::NoLiveCursor => "RNL-REPAIR-NO-LIVE-CURSOR",
            Self::ToAheadOfCursor => "RNL-REPAIR-TO-AHEAD-OF-CURSOR",
            Self::BeforeStartDate => "RNL-REPAIR-BEFORE-START-DATE",
            Self::IdentityMismatch => "RNL-REPAIR-IDENTITY-MISMATCH",
            Self::Overlap => "RNL-REPAIR-OVERLAP",
            Self::BoundUnrepresentable => "RNL-REPAIR-BOUND-UNREPRESENTABLE",
            Self::CursorFormatCoarser => "RNL-REPAIR-CURSOR-FORMAT-COARSER",
        }
    }
}

/// A repair the plan, the documents or the pointer do not allow. It prints as the code, then the
/// detail that says what to change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairRefusal {
    pub code: RepairRefusalCode,
    pub detail: String,
}

impl RepairRefusal {
    /// A refusal with `code` and the sentence that says what to change.
    pub fn new(code: RepairRefusalCode, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: detail.into(),
        }
    }
}

impl std::fmt::Display for RepairRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.detail.is_empty() {
            f.write_str(self.code.code())
        } else {
            write!(f, "{}: {}", self.code.code(), self.detail)
        }
    }
}

impl std::error::Error for RepairRefusal {}

type Refusal<T> = std::result::Result<T, RepairRefusal>;

/// What a caller asks for. Every field is explicit: defaults belong to `repair plan`.
#[derive(Clone, Debug)]
pub struct RepairRequest<'a> {
    pub pipeline_id: &'a str,
    /// The stream as a person types it: `items`, or `namespace/items`.
    pub stream: &'a str,
    /// RFC 3339 or a date.
    pub from: &'a str,
    pub to: &'a str,
    /// An ISO 8601 duration.
    pub step: &'a str,
    pub dedup: RepairDedup,
    pub allow_before_start_date: bool,
    /// Whether the pipeline's destination takes part in a repair: an object destination whose
    /// layout a repair can extend. The caller knows the destination; the plan does not.
    pub destination_supported: bool,
    /// The clock the stream's start bound is resolved with.
    pub now: DateTime<Utc>,
}

/// Choices a repair makes besides its request. Each is explicit: nothing here is a default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RepairOptions {
    /// The API sends no window end, no window start, or neither, so a window cannot bound what the
    /// API returns. The repair then reads the stream to the present, in one window for the whole
    /// range, and keeps the rows whose cursor lies in `[from, to)`; the rest are counted and
    /// dropped. Without this choice such a stream is refused, because the request count of a read
    /// to the present cannot be bounded in advance.
    pub client_side_range: bool,
}

/// What the pointer says about the repair the request names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RepairDisposition {
    /// No entry has this key: a claim creates one.
    New,
    /// An open entry has this key: the next window starts at `done_through`.
    Continue {
        id: String,
        done_through: DateTime<Utc>,
    },
    /// A complete entry has this key: answer `complete` and make no request.
    Complete { id: String },
}

/// One request window `[begin, end)` of a repair.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairWindow {
    /// Included.
    pub begin: DateTime<Utc>,
    /// Excluded: the next window's `begin`, or the range's `to`.
    pub end: DateTime<Utc>,
    /// The interval's `start_time`, in the cursor's format, as the live code sends it.
    pub request_start: String,
    /// The interval's `end_time`: one granularity before `end`.
    pub request_end: String,
}

/// A repair resolved offline: what the entry will hold and how its windows are cut.
#[derive(Clone)]
pub struct RepairResolution {
    /// The stream's position in the source document.
    pub stream_index: usize,
    /// The stream key as the pointer stores it.
    pub stream: String,
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    /// The cursor's start bound as the configuration resolves it.
    pub start_date: DateTime<Utc>,
    /// The live cursor's committed value.
    pub live_cursor: DateTime<Utc>,
    /// The live cursor as the checkpoint stores it.
    pub live_cursor_text: String,
    pub dedup: RepairDedup,
    /// The stream's write mode: `append`, or `append_deduped`, where each window is merged into the
    /// view under the stream's own dedup rule and `dedup` is `merge`.
    pub write_mode: WriteMode,
    /// The `--step` of this invocation.
    pub step: String,
    pub key: String,
    pub cursor_identity: CursorIdentity,
    pub output_identity: OutputIdentity,
    pub disposition: RepairDisposition,
    /// The stream has partitions (a child of a parent stream, a list, partition routers): the
    /// repair reads each window through every partition the live run would read.
    pub partitioned: bool,
    /// The range is read in one window per partition, whatever the step: the stream was resolved
    /// with [`RepairOptions::client_side_range`].
    pub whole_range: bool,
    /// The ID the next run of this repair takes (`repair-<id>-<n>`), as the pointer read for the
    /// resolution derives it; `None` for a complete repair, which takes no run. The caller names its
    /// staging area with it before the claim, and the claim refuses a pointer that derives another.
    pub run_id: Option<String>,
    cursor: Cursor,
    span: CursorStep,
}

impl RepairResolution {
    /// The window that starts at `done_through`, or `None` when the range is done.
    ///
    /// # Errors
    /// `StepInvalid` when the window cannot be written in the cursor's format.
    pub fn window_from(&self, done_through: DateTime<Utc>) -> Refusal<Option<RepairWindow>> {
        cut(&self.cursor, self.span, done_through, self.to)
    }

    /// The window that starts at `begin`, cut where the range ends or at `limit` if that comes
    /// first, or `None` when nothing is left before it. A partition whose live cursor lies inside
    /// the range is read up to where [`Self::read_limit`] says: the live run reads everything after. A last
    /// window shorter than the cursor's granularity holds nothing the cursor could name, so it is
    /// not read.
    ///
    /// # Errors
    /// `StepInvalid` when a window cannot be written in the cursor's format.
    pub fn window_before(
        &self,
        begin: DateTime<Utc>,
        limit: DateTime<Utc>,
    ) -> Refusal<Option<RepairWindow>> {
        let end = limit.min(self.to);
        match cut(&self.cursor, self.span, begin, end) {
            Err(_) if end < self.to => Ok(None),
            result => result,
        }
    }

    /// Where the reads of a partition whose live cursor stands at `live` end: one granularity after
    /// it, so that the rows dated at the cursor, which the live run reads again, are read too, or
    /// the range's end when that comes first. A partition read to here holds every row the live
    /// run committed for it inside the range, so a window that replaces its period replaces them
    /// all.
    pub fn read_limit(&self, live: DateTime<Utc>) -> DateTime<Utc> {
        live.checked_add_months(Months::new(self.cursor.granularity_months))
            .and_then(|at| at.checked_add_signed(self.cursor.granularity))
            .map_or(self.to, |at| at.min(self.to))
    }

    /// Every window from `done_through` to the end of the range, in order.
    ///
    /// # Errors
    /// As [`Self::window_from`].
    pub fn windows_from(&self, done_through: DateTime<Utc>) -> Refusal<Vec<RepairWindow>> {
        let mut windows = Vec::new();
        let mut begin = done_through;
        while let Some(window) = cut(&self.cursor, self.span, begin, self.to)? {
            begin = window.end;
            windows.push(window);
            if windows.len() as u64 > MAX_REPAIR_WINDOWS {
                return Err(too_many_windows());
            }
        }
        Ok(windows)
    }

    /// Where a record's cursor value stands against the range.
    ///
    /// # Errors
    /// `None` when the value is not a date in the cursor's formats.
    pub fn locate(&self, value: &Value) -> Option<RangePosition> {
        let at = parse_cursor_datetime(&self.cursor, value).ok()?;
        Some(if at < self.from {
            RangePosition::Before
        } else if at >= self.to {
            RangePosition::After
        } else {
            RangePosition::Inside
        })
    }
}

impl RepairResolution {
    /// Every bound of the range's windows is one the destination's cursor column holds.
    ///
    /// # Errors
    /// `BoundUnrepresentable`, naming the column's type and the first bound it cannot hold.
    pub fn check_bounds_representable(
        &self,
        column: &crate::destinations::RepairCursorColumn,
    ) -> Refusal<()> {
        let holds = |at: DateTime<Utc>| {
            column.unit_micros > 0
                && at.timestamp_subsec_nanos().is_multiple_of(1_000)
                && at.timestamp_micros().rem_euclid(column.unit_micros) == 0
        };
        let mut bounds = vec![self.from];
        bounds.extend(self.windows_from(self.from)?.into_iter().map(|w| w.end));
        let Some(bound) = bounds.into_iter().find(|at| !holds(*at)) else {
            return Ok(());
        };
        Err(RepairRefusal::new(
            RepairRefusalCode::BoundUnrepresentable,
            format!(
                "the destination holds the cursor column {} as {}, which holds {}, and the window bound {} is not one: replacing the rows of a window would use another bound and delete rows outside it; use bounds and a --step that are {}",
                self.cursor.field,
                column.sql_type,
                unit_name(column.unit_micros),
                bound.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
                unit_name(column.unit_micros),
            ),
        ))
    }

    /// The stream's cursor field name.
    pub fn cursor_field(&self) -> &str {
        &self.cursor.field
    }

    /// The UTC day of a cursor value in the cursor's formats, or `None` if it cannot be parsed.
    pub fn parse_cursor_day(&self, value: &Value) -> Option<NaiveDate> {
        parse_cursor_datetime(&self.cursor, value)
            .ok()
            .map(|at| at.date_naive())
    }

    /// What a window does with a record whose cursor value is `value`: keep it when it lies in
    /// `[begin, end)`, leave it to another window when it lies elsewhere in `[from, to)` (a source
    /// whose end bound is inclusive returns the next window's first record), and count it as
    /// outside the range otherwise. `None` when the value is not a date in the cursor's formats.
    pub fn judge(
        &self,
        value: &Value,
        begin: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Option<RecordVerdict> {
        let at = parse_cursor_datetime(&self.cursor, value).ok()?;
        Some(if begin <= at && at < end {
            RecordVerdict::Keep
        } else if self.from <= at && at < self.to {
            RecordVerdict::Elsewhere
        } else {
            RecordVerdict::Outside
        })
    }
}

/// Counts returned by the source for one UTC day in `repair plan --count source`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RepairSourceDayCount {
    pub source_rows: u64,
    pub would_write: u64,
    pub would_skip: u64,
}

/// The result of `repair plan --count source`: per-day source and dedup counts, and whether a
/// limit stopped the read early.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RepairSourceCount {
    pub days: BTreeMap<NaiveDate, RepairSourceDayCount>,
    pub partial: bool,
    pub counted_through: Option<DateTime<Utc>>,
}

/// Failure while counting a stream's view by decoding committed objects (`--count data`).
#[derive(Debug)]
pub enum RepairDataCountError {
    Commit(crate::commit::CommitError),
    Decode(super::ExecutionError),
}

/// Count committed rows of `resolution.stream` per UTC day of its cursor field by reading and
/// decoding every committed object in the stream's view (`repair plan --count data`).
///
/// Makes no HTTP request and writes nothing. Works whether or not the stream is date-partitioned.
///
/// # Errors
/// Returns [`RepairDataCountError::Commit`] if the view segments, schema document or objects
/// cannot be read, or [`RepairDataCountError::Decode`] if an object cannot be decoded.
pub fn count_view_by_data(
    store: &mut (impl crate::commit::CommitControlPort + ?Sized),
    pipeline_id: &str,
    resolution: &RepairResolution,
    pointer: &CommitPointer,
    format: super::DestinationFormat,
    timeout: StdDuration,
    decode: &mut super::CommittedRowsVisitor<'_>,
) -> std::result::Result<Option<crate::commit::ViewCounts>, RepairDataCountError> {
    let Some(view) = pointer.streams.get(&resolution.stream) else {
        return Ok(None);
    };
    let objects =
        crate::commit::view_objects(store, pipeline_id, &resolution.stream, view, timeout)
            .map_err(RepairDataCountError::Commit)?;
    if objects.is_empty() {
        return Ok(Some(crate::commit::ViewCounts::default()));
    }
    let document =
        crate::commit::read_schema_document(store, pipeline_id, &view.identity.schema, timeout)
            .map_err(RepairDataCountError::Commit)?
            .ok_or(RepairDataCountError::Commit(
                crate::commit::CommitError::InvalidPointer,
            ))?;
    let cursor_path = vec![resolution.cursor_field().to_owned()];
    let mut counts = crate::commit::ViewCounts::default();
    for object in &objects {
        let bytes = store
            .read_output(
                object,
                super::runner::repair_dedup::MAX_DEDUP_OBJECT_BYTES,
                timeout,
            )
            .map_err(RepairDataCountError::Commit)?;
        let committed = super::CommittedObject {
            format,
            bytes: &bytes,
            records: object.records,
            schema_document: &document,
            identity: &view.identity,
        };
        let mut touched = BTreeSet::new();
        let mut saw_undated = false;
        decode(&committed, &mut |rows: &[Value]| {
            for row in rows {
                let day = super::runner::repair_dedup::value_at_output_path(row, &cursor_path)
                    .and_then(|value| resolution.parse_cursor_day(&value));
                match day {
                    Some(day) => {
                        let entry = counts.days.entry(day).or_default();
                        entry.rows = entry.rows.saturating_add(1);
                        touched.insert(day);
                    }
                    None => {
                        counts.undated.rows = counts.undated.rows.saturating_add(1);
                        saw_undated = true;
                    }
                }
            }
            Ok(())
        })
        .map_err(RepairDataCountError::Decode)?;
        for day in touched {
            let entry = counts.days.entry(day).or_default();
            entry.objects = entry.objects.saturating_add(1);
        }
        if saw_undated {
            counts.undated.objects = counts.undated.objects.saturating_add(1);
        }
    }
    Ok(Some(counts))
}

/// What a window does with one record of its response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordVerdict {
    /// The record is in the window: it is written.
    Keep,
    /// The record is in the range but another window reads it.
    Elsewhere,
    /// The record is outside the whole range: it is dropped and counted.
    Outside,
}

/// Where a record stands against `[from, to)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RangePosition {
    Before,
    Inside,
    After,
}

/// What a column that holds instants `unit_micros` apart holds, as a plural noun.
fn unit_name(unit_micros: i64) -> String {
    match unit_micros {
        86_400_000_000 => "whole days".to_owned(),
        3_600_000_000 => "whole hours".to_owned(),
        60_000_000 => "whole minutes".to_owned(),
        1_000_000 => "whole seconds".to_owned(),
        1_000 => "whole milliseconds".to_owned(),
        1 => "whole microseconds".to_owned(),
        other => format!("multiples of {other} microseconds"),
    }
}

/// An instant: RFC 3339, or a date meaning midnight UTC.
pub fn parse_instant(text: &str) -> Option<DateTime<Utc>> {
    if let Ok(at) = DateTime::parse_from_rfc3339(text) {
        return Some(at.with_timezone(&Utc));
    }
    NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .ok()?
        .and_hms_opt(0, 0, 0)
        .map(|at| at.and_utc())
}

fn too_many_windows() -> RepairRefusal {
    RepairRefusal::new(
        RepairRefusalCode::StepInvalid,
        format!(
            "the range would need more than {MAX_REPAIR_WINDOWS} windows; use a longer --step or a shorter range"
        ),
    )
}

fn add_step(at: DateTime<Utc>, step: CursorStep) -> Option<DateTime<Utc>> {
    match step {
        CursorStep::Fixed(span) => at.checked_add_signed(span),
        CursorStep::Months(months) => at.checked_add_months(Months::new(months)),
    }
}

/// One granularity before `at`, as the live windows end.
fn before_granularity(cursor: &Cursor, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
    at.checked_sub_months(Months::new(cursor.granularity_months))
        .and_then(|at| at.checked_sub_signed(cursor.granularity))
}

/// The window `[begin, min(begin + step, to))`, sent as the live code sends a window: start `begin`,
/// end one granularity before the window's end.
pub(super) fn cut(
    cursor: &Cursor,
    step: CursorStep,
    begin: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Refusal<Option<RepairWindow>> {
    if begin >= to {
        return Ok(None);
    }
    let invalid = |detail: &str| RepairRefusal::new(RepairRefusalCode::StepInvalid, detail);
    let end = add_step(begin, step)
        .ok_or_else(|| invalid("a window ends beyond the dates that can be written"))?
        .min(to);
    let upper = before_granularity(cursor, end)
        .ok_or_else(|| invalid("a window ends beyond the dates that can be written"))?;
    if upper < begin {
        return Err(invalid(
            "a window is shorter than the cursor's granularity; use a longer --step",
        ));
    }
    Ok(Some(RepairWindow {
        begin,
        end,
        request_start: write_cursor_datetime(cursor, begin),
        request_end: write_cursor_datetime(cursor, upper),
    }))
}

/// Writing the instant in the cursor's format and reading it back gives the instant.
fn is_exact(cursor: &Cursor, at: DateTime<Utc>) -> bool {
    round_trip(cursor, at) == Some(at)
}

fn round_trip(cursor: &Cursor, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let text = write_cursor_datetime(cursor, at);
    parse_cursor_datetime(cursor, &Value::String(text)).ok()
}

/// The exact instants around an instant the cursor's format cannot write: the one the format keeps
/// and the first exact one after it.
fn nearest_exact(cursor: &Cursor, at: DateTime<Utc>) -> String {
    let Some(below) = round_trip(cursor, at).filter(|below| *below <= at) else {
        return String::new();
    };
    type Unit = fn(DateTime<Utc>) -> Option<DateTime<Utc>>;
    let units: [Unit; 7] = [
        |at| at.checked_add_signed(Duration::milliseconds(1)),
        |at| at.checked_add_signed(Duration::seconds(1)),
        |at| at.checked_add_signed(Duration::minutes(1)),
        |at| at.checked_add_signed(Duration::hours(1)),
        |at| at.checked_add_signed(Duration::days(1)),
        |at| at.checked_add_months(Months::new(1)),
        |at| at.checked_add_months(Months::new(12)),
    ];
    let above = units
        .iter()
        .filter_map(|unit| unit(below))
        .find(|candidate| is_exact(cursor, *candidate));
    match above {
        Some(above) => format!(
            "the nearest exact instants are {} and {}",
            below.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            above.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
        ),
        None => format!(
            "the nearest exact instant is {}",
            below.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
        ),
    }
}

/// An ISO 8601 duration of a whole number of the cursor's granularity, at most the manifest's step.
pub(super) fn parse_step(cursor: &Cursor, text: &str) -> Refusal<CursorStep> {
    let invalid = |detail: String| RepairRefusal::new(RepairRefusalCode::StepInvalid, detail);
    let span = crate::time::parse_iso_duration(text)
        .map_err(|_| invalid(format!("`{text}` is not an ISO 8601 duration")))?;
    let step = if span.months > 0 {
        if span.micros != 0 {
            return Err(invalid(format!(
                "`{text}` mixes calendar months with an exact span; use months alone"
            )));
        }
        CursorStep::Months(
            u32::try_from(span.months)
                .ok()
                .filter(|months| *months <= 1_200)
                .ok_or_else(|| invalid(format!("`{text}` is too long")))?,
        )
    } else if span.micros > 0 {
        CursorStep::Fixed(Duration::microseconds(span.micros))
    } else {
        return Err(invalid(format!("`{text}` is not a positive duration")));
    };
    let micros = |span: Duration| span.num_microseconds().unwrap_or(i64::MAX);
    let whole = match step {
        CursorStep::Months(months) => {
            // A granularity of months divides a step of months; a granularity of days divides a month.
            cursor.granularity_months == 0 || months.is_multiple_of(cursor.granularity_months)
        }
        CursorStep::Fixed(span) => {
            cursor.granularity_months == 0
                && (cursor.granularity.is_zero() || micros(span) % micros(cursor.granularity) == 0)
        }
    };
    if !whole {
        return Err(invalid(format!(
            "`{text}` is not a whole number of the cursor's granularity"
        )));
    }
    if let Some(manifest) = cursor.step {
        // A month is at least 28 days and at most 31.
        let longer = match (step, manifest) {
            (CursorStep::Fixed(step), CursorStep::Fixed(manifest)) => step > manifest,
            (CursorStep::Months(step), CursorStep::Months(manifest)) => step > manifest,
            (CursorStep::Fixed(step), CursorStep::Months(manifest)) => {
                step > Duration::days(28 * i64::from(manifest))
            }
            (CursorStep::Months(step), CursorStep::Fixed(manifest)) => {
                Duration::days(31 * i64::from(step)) > manifest
            }
        };
        if longer {
            return Err(invalid(format!(
                "`{text}` is longer than the manifest's step, which may be the API's limit on one request; use the manifest's step or a divisor of it"
            )));
        }
    }
    Ok(step)
}

/// No format the stream reads is finer than the span a window leaves between the end it sends and
/// the end it covers.
///
/// A window `[begin, end)` is sent with the end one granularity before `end`, written in the request
/// format. A record the stream reads in a finer format can lie between that end and `end`: the
/// window's filter would keep it, but a source that compares instants exactly never returns it, so
/// the repair would mark the tail done without having requested it. The request cannot name the
/// tail, so the repair is refused rather than guessed.
fn check_formats(cursor: &Cursor) -> Refusal<()> {
    // A zero granularity sends the end itself: nothing lies between it and the window's end.
    if cursor.granularity_months == 0 && cursor.granularity.is_zero() {
        return Ok(());
    }
    let tail = |unit: Option<FormatUnit>| -> Option<FormatUnit> {
        let granularity = if cursor.granularity_months > 0 {
            FormatUnit::Months(cursor.granularity_months)
        } else {
            FormatUnit::Micros(cursor.granularity.num_microseconds().unwrap_or(i64::MAX))
        };
        match (unit, granularity) {
            (Some(FormatUnit::Micros(unit)), FormatUnit::Micros(span)) => {
                Some(FormatUnit::Micros(unit.max(span)))
            }
            (Some(FormatUnit::Months(unit)), FormatUnit::Months(span)) => {
                Some(FormatUnit::Months(unit.max(span)))
            }
            // A span of months is longer than any span of days or hours a format keeps.
            (_, granularity) => Some(granularity),
        }
    };
    let Some(span) = tail(format_unit(&cursor.format)) else {
        return Ok(());
    };
    let finer = |read: FormatUnit| match (read, span) {
        (FormatUnit::Micros(read), FormatUnit::Micros(span)) => read < span,
        (FormatUnit::Micros(_), FormatUnit::Months(_)) => true,
        (FormatUnit::Months(read), FormatUnit::Months(span)) => read < span,
        (FormatUnit::Months(_), FormatUnit::Micros(_)) => false,
    };
    if let Some(read) = cursor
        .input_formats
        .iter()
        .find(|format| format_unit(format).is_some_and(finer))
    {
        return Err(RepairRefusal::new(
            RepairRefusalCode::CursorFormatCoarser,
            format!(
                "the stream sends window ends in {} but also reads {read}, which is finer: a record between the end that is sent and the end of the window would be marked repaired without being requested; the repair cannot name that tail, so it is refused",
                cursor.format
            ),
        ));
    }
    Ok(())
}

/// Every boundary of the range's windows is exact in the cursor's format, and there are not too many.
fn check_windows(
    cursor: &Cursor,
    step: CursorStep,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Refusal<()> {
    let mut begin = from;
    let mut count = 0_u64;
    while let Some(window) = cut(cursor, step, begin, to)? {
        count += 1;
        if count > MAX_REPAIR_WINDOWS {
            return Err(too_many_windows());
        }
        if !is_exact(cursor, window.end) && window.end != to {
            return Err(RepairRefusal::new(
                RepairRefusalCode::StepInvalid,
                format!(
                    "a window would begin at {}, which the cursor's format cannot write exactly; use a step that is a whole number of the format's unit",
                    window
                        .end
                        .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
                ),
            ));
        }
        begin = window.end;
    }
    Ok(())
}

fn config_keys_of_bounds(cursor: &Cursor) -> BTreeSet<String> {
    cursor
        .start
        .templates()
        .chain(cursor.end.iter().flat_map(|end| end.templates()))
        .flat_map(|template| template.config_keys())
        .collect()
}

impl ExecutionPlan {
    /// Resolve a repair against the compiled plan and the commit pointer, offline.
    ///
    /// The checks run in the order of the user page and stop at the first refusal; none makes a
    /// request or writes. A complete repair resolves to [`RepairDisposition::Complete`] before the
    /// checks that read the live cursor, so it answers whatever the cursor has done since.
    ///
    /// # Errors
    /// A [`RepairRefusal`] whose code names the first rule the request breaks.
    pub fn resolve_repair(
        &self,
        request: &RepairRequest<'_>,
        pointer: Option<&CommitPointer>,
    ) -> Refusal<RepairResolution> {
        self.resolve_repair_with(request, pointer, RepairOptions::default())
    }

    /// [`Self::resolve_repair`] with the choices of [`RepairOptions`].
    ///
    /// # Errors
    /// As [`Self::resolve_repair`].
    pub fn resolve_repair_with(
        &self,
        request: &RepairRequest<'_>,
        pointer: Option<&CommitPointer>,
        options: RepairOptions,
    ) -> Refusal<RepairResolution> {
        use RepairRefusalCode as Code;
        let refuse = |code: Code, detail: &str| Err(RepairRefusal::new(code, detail));

        let (Some(from), Some(to)) = (parse_instant(request.from), parse_instant(request.to))
        else {
            return refuse(
                Code::WindowInvalid,
                "give --from and --to as RFC 3339 instants or dates",
            );
        };
        if from >= to {
            return refuse(Code::WindowInvalid, "--from must be before --to");
        }

        let stream = stream_key_of_label(request.stream);
        let Some(position) = self
            .selected_stream_keys
            .iter()
            .position(|key| *key == stream)
        else {
            return refuse(
                Code::StreamNotSelected,
                "the pipeline does not select this stream",
            );
        };
        let index = self.selected[position];
        if self.source_document_plan.is_some() {
            return refuse(
                Code::StreamUnsupported,
                "only streams of an API source can be repaired in this release",
            );
        }
        let Some(compiled) = self.streams.get(index) else {
            return refuse(Code::StreamUnsupported, "the stream is not compiled");
        };
        if self.file_landing.of(index).is_some() {
            return refuse(
                Code::StreamUnsupported,
                "a stream with a files block cannot be repaired in this release",
            );
        }
        if self.delegated_incremental.contains_key(&index) {
            return refuse(
                Code::StreamUnsupported,
                "a stream that switches between a full and an incremental branch cannot be repaired in this release",
            );
        }
        let cursor = match &compiled.cursor {
            Some(cursor)
                if cursor.kind == CursorKind::Datetime
                    && self.selected_modes[position] == SyncMode::Incremental =>
            {
                cursor
            }
            _ => {
                return refuse(
                    Code::CursorUnsupported,
                    "the stream has no datetime cursor in incremental mode, so it has no range to repair; run the pipeline",
                );
            }
        };

        for (name, at) in [("--from", from), ("--to", to)] {
            if !is_exact(cursor, at) {
                return Err(RepairRefusal::new(
                    Code::WindowUnaligned,
                    format!(
                        "{name} {} cannot be written exactly in the cursor's format: {}",
                        at.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
                        nearest_exact(cursor, at)
                    ),
                ));
            }
        }
        let span = parse_step(cursor, request.step)?;
        // A stream that sends both bounds is read window by window. One that sends fewer cannot
        // bound what the API returns: with the explicit choice it is read to the present in one
        // window and keeps the range's rows; without it the repair is refused.
        let bounded =
            compiled.repair_requests_interval_start() && compiled.repair_requests_interval_end();
        if !bounded && !options.client_side_range {
            return if compiled.repair_requests_interval_end() {
                refuse(
                    Code::NoStartBound,
                    "the stream sends no window start to the API; declare the start option on the incremental block, or add --client-side-range to read each partition to the present and keep only the rows of the range",
                )
            } else {
                refuse(
                    Code::NoEndBound,
                    "the stream sends no window end to the API; declare the end option on the incremental block if the API takes one, or add --client-side-range to read to the present and keep only the rows of the range",
                )
            };
        }
        let span = if bounded {
            check_windows(cursor, span, from, to)?;
            check_formats(cursor)?;
            span
        } else {
            whole_range_step()
        };
        let bound_keys = config_keys_of_bounds(cursor);
        if let Some(shared) = compiled
            .repair_request_config_keys()
            .into_iter()
            .find(|key| bound_keys.contains(key))
        {
            return Err(RepairRefusal::new(
                Code::BoundFromConfig,
                format!(
                    "a request reads the configuration key `{shared}`, which the cursor's start or end also reads; send the window through the start and end options"
                ),
            ));
        }

        // An object destination carries its layout in `self.destination`; a table destination is
        // an external one and carries its contract through the output identity and write modes.
        let Some(output_identity) = self.output_identity_of(index) else {
            return refuse(
                Code::DestinationUnsupported,
                "the pipeline has no destination a repair can write to",
            );
        };
        if !request.destination_supported {
            return refuse(
                Code::DestinationUnsupported,
                "the destination cannot take part in a repair in this release",
            );
        }
        match self.destination_write_modes.get(position) {
            Some(WriteMode::Append) => {
                if request.dedup == RepairDedup::Merge {
                    return refuse(
                        Code::DedupRequired,
                        "write_mode append needs --dedup replace, skip_existing or when_changed",
                    );
                }
            }
            Some(WriteMode::AppendDeduped) => {
                if compiled.primary_key.is_empty() {
                    return refuse(
                        Code::DedupRequiresKey,
                        "the stream declares no primary key, which write_mode append_deduped needs",
                    );
                }
                if request.dedup != RepairDedup::Merge {
                    return refuse(
                        Code::DedupNotApplicable,
                        "write_mode append_deduped merges each window by the stream's own rule, so it takes no --dedup value; leave --dedup out",
                    );
                }
            }
            _ => {
                return refuse(
                    Code::WriteModeUnsupported,
                    "the folder of an overwrite stream holds one complete view, which the next run replaces; run the pipeline",
                );
            }
        }
        if request.dedup.compares_keys() {
            if compiled.primary_key.is_empty() {
                return refuse(
                    Code::DedupRequiresKey,
                    "the stream declares no primary key; use --dedup replace or declare the key in the manifest",
                );
            }
            if let Some(destination) = &self.destination
                && destination.format != super::DestinationFormat::Parquet
            {
                return refuse(
                    Code::DedupFormatUnsupported,
                    "the deduplication read needs Parquet output; use --dedup replace",
                );
            }
        }

        let empty = Map::new();
        let start_date = cursor
            .start
            .resolve(&Context {
                config: &self.config,
                partition: &empty,
                interval: &empty,
                state: &empty,
                now: request.now,
            })
            .map_err(|_| {
                RepairRefusal::new(
                    Code::BeforeStartDate,
                    "the stream's start date does not resolve with this configuration",
                )
            })?;
        if from < start_date && !request.allow_before_start_date {
            return Err(RepairRefusal::new(
                Code::BeforeStartDate,
                format!(
                    "--from is before the stream's start date {}; move the start date earlier, or add --allow-before-start-date",
                    start_date.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
                ),
            ));
        }

        let cursor_identity = self
            .cursor_identity_of(index)
            .ok_or_else(|| {
                RepairRefusal::new(Code::IdentityMismatch, "the stream has no cursor identity")
            })?
            .clone();
        let output_identity = output_identity.clone();
        let wanted = RepairKey {
            pipeline_id: request.pipeline_id,
            stream: &stream,
            from,
            to,
            dedup: request.dedup,
            cursor_identity: &cursor_identity,
            output_identity: &output_identity,
        };
        let key = wanted.digest().map_err(|_| {
            RepairRefusal::new(
                Code::IdentityMismatch,
                "the identities cannot be written as canonical JSON",
            )
        })?;

        let repairs = pointer.and_then(|pointer| pointer.repairs.as_ref());
        let current = repairs.and_then(|repairs| repairs.entry_by_key(&key));
        let existing = current;
        let checkpoint = pointer.and_then(|pointer| pointer.cursor_states.get(&stream));
        // A stream whose cursor is kept per partition has one value for each: its live cursor is the
        // greatest of them, and a partition is repaired only behind its own (see `read_repair`).
        let live = checkpoint.and_then(|checkpoint| {
            self.live_cursor_instant(index, cursor, &checkpoint.value)
                .map(|at| (at, checkpoint))
        });
        let live_text = |checkpoint: &crate::commit::CursorCheckpoint| {
            crate::commit::live_cursor_text(&checkpoint.value)
        };

        if let Some(entry) = existing
            && entry.status == RepairStatus::Complete
        {
            let (live_cursor, live_cursor_text) = live
                .map(|(at, checkpoint)| (at, live_text(checkpoint)))
                .unwrap_or_else(|| (entry.to, entry.live_cursor_at_creation.clone()));
            let resolution = self.resolution(
                request,
                index,
                stream,
                (from, to, start_date, live_cursor, live_cursor_text),
                key,
                (cursor_identity, output_identity),
                RepairDisposition::Complete {
                    id: entry.id.clone(),
                },
                (cursor.clone(), span),
                (compiled.partition.is_some(), !bounded),
            );
            return Ok(resolution);
        }

        let Some((live_cursor, checkpoint)) = live else {
            return refuse(
                Code::NoLiveCursor,
                "the stream has no committed cursor; run the pipeline first, a repair only fills behind the live cursor",
            );
        };
        if to > live_cursor {
            return Err(RepairRefusal::new(
                Code::ToAheadOfCursor,
                format!(
                    "--to is after the live cursor {}{}; use the live cursor as --to, or abandon the repair",
                    live_cursor.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
                    if compiled.partitioned_state() {
                        " (the greatest of the partitions' cursors)"
                    } else {
                        ""
                    }
                ),
            ));
        }
        if checkpoint.identity != cursor_identity
            || pointer
                .and_then(|pointer| pointer.streams.get(&stream))
                .is_some_and(|view| view.identity != output_identity)
        {
            return refuse(
                Code::IdentityMismatch,
                "the documents give another cursor or output identity than the committed view; restore the documents the view was written with",
            );
        }

        let disposition = if let Some(entry) = existing {
            RepairDisposition::Continue {
                id: entry.id.clone(),
                done_through: entry.done_through,
            }
        } else {
            if let Some(open) = repairs.and_then(|repairs| {
                repairs.entries.values().find(|entry| {
                    entry.status == RepairStatus::Open
                        && entry.stream == stream
                        && entry.overlaps(from, to)
                })
            }) {
                return Err(RepairRefusal::new(
                    Code::Overlap,
                    format!(
                        "the range overlaps the open repair {}; continue that repair, or abandon it",
                        open.id
                    ),
                ));
            }
            RepairDisposition::New
        };
        let live_cursor_text = live_text(checkpoint);
        let run_id = Some(match existing {
            Some(entry) => crate::commit::repair_run_id(&entry.id, entry.runs.saturating_add(1)),
            None => crate::commit::repair_run_id(
                &crate::commit::repair_id(repairs.map_or(1, |repairs| repairs.next_sequence)),
                1,
            ),
        });
        let mut resolution = self.resolution(
            request,
            index,
            stream,
            (from, to, start_date, live_cursor, live_cursor_text),
            key,
            (cursor_identity, output_identity),
            disposition,
            (cursor.clone(), span),
            (compiled.partition.is_some(), !bounded),
        );
        resolution.run_id = run_id;
        Ok(resolution)
    }

    #[allow(clippy::too_many_arguments)]
    fn resolution(
        &self,
        request: &RepairRequest<'_>,
        stream_index: usize,
        stream: String,
        (from, to, start_date, live_cursor, live_cursor_text): (
            DateTime<Utc>,
            DateTime<Utc>,
            DateTime<Utc>,
            DateTime<Utc>,
            String,
        ),
        key: String,
        (cursor_identity, output_identity): (CursorIdentity, OutputIdentity),
        disposition: RepairDisposition,
        (cursor, span): (Cursor, CursorStep),
        (partitioned, whole_range): (bool, bool),
    ) -> RepairResolution {
        let write_mode = self
            .selected
            .iter()
            .position(|item| *item == stream_index)
            .and_then(|position| self.destination_write_modes.get(position))
            .copied()
            .unwrap_or(WriteMode::Append);
        RepairResolution {
            stream_index,
            stream,
            from,
            to,
            start_date,
            live_cursor,
            live_cursor_text,
            dedup: request.dedup,
            write_mode,
            step: request.step.to_owned(),
            key,
            cursor_identity,
            output_identity,
            disposition,
            partitioned,
            whole_range,
            run_id: None,
            cursor,
            span,
        }
    }

    /// The stream's live cursor as one instant. A stream whose cursor is kept per partition holds
    /// an object of values keyed by partition, with the cursor of each parent and the owed set among
    /// them: its live cursor is the greatest value of a partition. `None` when no value reads.
    pub(super) fn live_cursor_instant(
        &self,
        index: usize,
        cursor: &Cursor,
        value: &Value,
    ) -> Option<DateTime<Utc>> {
        let compiled = self.streams.get(index)?;
        if !compiled.partitioned_state() {
            return parse_cursor_datetime(cursor, value).ok();
        }
        value
            .as_object()?
            .iter()
            .filter(|(key, _)| {
                key.len() == 64
                    && !super::cursor::is_parent_state_key(
                        compiled.partition.as_ref(),
                        key,
                        &self.available_stream_keys,
                    )
                    && !self.is_owed_state_key(index, key)
            })
            .filter_map(|(_, value)| parse_cursor_datetime(cursor, value).ok())
            .max()
    }
}

/// The step of a stream read in one window per partition: longer than any range a repair names.
fn whole_range_step() -> CursorStep {
    CursorStep::Fixed(Duration::days(3_650_000))
}

#[cfg(test)]
#[path = "../../tests/unit/execution/repair_range/tests.rs"]
mod tests;
