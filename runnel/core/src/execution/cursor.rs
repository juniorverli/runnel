//! Incremental cursors and partition routers: their compiled settings,
//! cursor value parsing, and the per-page cursor candidate.
use super::compile::{fields_of, optional_option, static_name, string};
use super::request::OptionField;
use super::runner::Runner;
use super::{
    Clock, ExecutionError, HttpPort, Mode, PartitionEvictions, RecordSink, Result, Stream, SyncMode,
};
use crate::expression::{Context, Template, parse_datetime};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use serde_json::{Map, Value};

#[derive(Clone)]
pub(super) enum Partition {
    List {
        values: Vec<Value>,
        field: String,
        option: Option<OptionField>,
    },
    /// The records of one or more parent streams, in order; each yields one partition
    /// from its `key`. Every parent fills the same `field` and `option`.
    Parent {
        index: usize,
        key: String,
        field: String,
        option: Option<OptionField>,
        /// The second parent onward, as `(stream index, parent key)`.
        others: Vec<(usize, String)>,
        /// Per parent, in the same order, the parent-record paths its `extra_fields` copy
        /// into the slice.
        extras: Vec<Vec<Vec<String>>>,
        /// `incremental_dependency` on the (single) parent: read it only from the cursor it
        /// reached when the child last committed (see [`parent_state_key`]).
        incremental_dependency: bool,
    },
    ParentGrouped {
        index: usize,
        key: String,
        field: String,
        option: Option<OptionField>,
        group_size: usize,
        deduplicate: bool,
        /// The second parent onward, as `(stream index, parent key)`.
        others: Vec<(usize, String)>,
        /// As for `Parent`; each path reads as the list of its values over the group, as the
        /// grouped slice carries them.
        extras: Vec<Vec<Vec<String>>>,
    },
    /// A list of routers: the cross product of their partitions, the first router
    /// outermost. Each part is a `List` or a `Parent`, and no two fill the same field.
    Product(Vec<Self>),
}

impl Partition {
    /// The single routers behind this partition: itself, or each part of a product.
    pub(super) fn routers(&self) -> Vec<&Self> {
        match self {
            Self::Product(parts) => parts.iter().collect(),
            single => vec![single],
        }
    }

    /// The config field a single router fills; `None` for a product.
    pub(super) fn field(&self) -> Option<&str> {
        match self {
            Self::List { field, .. }
            | Self::Parent { field, .. }
            | Self::ParentGrouped { field, .. } => Some(field),
            Self::Product(_) => None,
        }
    }

    /// Whether any router reads another stream.
    pub(super) fn has_parent(&self) -> bool {
        !self.parent_indices().is_empty()
    }

    /// The streams this partition reads from, in order; empty for a list.
    pub(super) fn parent_indices(&self) -> Vec<usize> {
        match self {
            Self::Product(parts) => parts.iter().flat_map(Self::parent_indices).collect(),
            Self::List { .. } => Vec::new(),
            Self::Parent { index, others, .. } => std::iter::once(*index)
                .chain(others.iter().map(|(index, _)| *index))
                .collect(),
            Self::ParentGrouped { index, others, .. } => std::iter::once(*index)
                .chain(others.iter().map(|(index, _)| *index))
                .collect(),
        }
    }
}

/// The key, in a child's per-partition cursor state, holding the cursor its parent stream (by
/// stream key) was read up to (`incremental_dependency`): a digest like a partition key, never
/// one (a partition key digests a partition object).
pub(super) fn parent_state_key(parent_stream_key: &str) -> String {
    hex::encode(<sha2::Sha256 as sha2::Digest>::digest(
        format!("runnel-parent-state:{parent_stream_key}").as_bytes(),
    ))
}

/// Whether `key`, in a child's per-partition state, holds one of its parents' cursors
/// (`stream_keys`: the plan's stream keys by index).
pub(super) fn is_parent_state_key(
    partition: Option<&Partition>,
    key: &str,
    stream_keys: &[String],
) -> bool {
    partition.is_some_and(|partition| {
        partition.parent_indices().iter().any(|parent| {
            stream_keys
                .get(*parent)
                .is_some_and(|name| key == parent_state_key(name))
        })
    })
}

/// Stable, non-reversible identity for one source partition. Partition values
/// can contain customer identifiers, so persisted cursor maps use only this
/// digest as their key.
pub(super) fn partition_state_key(partition: &Map<String, Value>) -> Result<String> {
    partition_key(partition, true)
}

/// Inventory keys do not select a persisted cursor. Preserve ordinary
/// full-refresh partition traversal, including numeric IDs, without migrating
/// the inventory representation.
pub(super) fn partition_inventory_key(partition: &Map<String, Value>) -> Result<String> {
    partition_key(partition, false)
}

fn partition_key(partition: &Map<String, Value>, persistent: bool) -> Result<String> {
    // A parent's extra fields ride in the slice but do not identify the partition: the same
    // key with other extra values is the same partition.
    let mut identity = partition.clone();
    identity.remove(crate::expression::EXTRA_FIELDS);
    let identity = Value::Object(identity);
    let bytes = if persistent {
        super::numeric_identity::exact_identity_bytes(&identity)?
    } else {
        serde_json_canonicalizer::to_vec(&identity).map_err(|_| ExecutionError::Configuration)?
    };
    use sha2::Digest;
    Ok(hex::encode(sha2::Sha256::digest(bytes)))
}
/// Datetime formats a cursor may read from records and write to requests.
/// `%f` is Python's six-digit microseconds.
const CURSOR_DATETIME_FORMATS: &[&str] = &[
    "%Y-%m-%d",
    // Dates without a zone, written day first or month first, and their minute forms.
    "%d/%m/%Y",
    "%m/%d/%Y",
    "%m-%d-%Y",
    "%d-%m-%Y",
    "%Y%m%d",
    "%Y%m%d%H",
    // An hour with a literal tail (`%Y-%m-%dT%H:00:00Z`, reddit-ads) is that hour.
    "%Y-%m-%dT%H",
    "%Y-%m",
    // A year alone is its first January 1st.
    "%Y",
    "%d/%m/%Y %H:%M",
    "%Y-%m-%d %H:%M",
    // Epoch milliseconds: read from a record, written into a request.
    "%ms",
    "%Y-%m-%dT%H:%M:%SZ",
    "%s",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S.%fZ",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M:%S+0000",
    // A literal `+00:00` after the seconds: the date is UTC, as the format says.
    "%Y-%m-%dT%H:%M:%S+00:00",
    "%Y-%m-%d %H:%M:%S+00:00",
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S.%f+00:00",
    "%Y-%m-%dT%H:%M:%S%z",
    "%Y-%m-%dT%H:%M:%S.%f%z",
    // snapchat-marketing's hourly stats: the hour, fixed zeros, and the offset.
    "%Y-%m-%dT%H:00:00.0000000%z",
];
/// A cursor format written as plain text around one of the formats above (`created_on:gte:` before
/// `%Y-%m-%dT%H:%M:%S%z`, a literal `0` after `%f`): Python's `strftime` and `strptime` keep the
/// text as it is. Returns the text before, the format, and the text after.
fn split_literal(format: &str) -> Option<(&str, &str, &str)> {
    let plain = |text: &str| {
        text.len() <= 32
            && text
                .chars()
                .all(|c| c.is_ascii_graphic() && !matches!(c, '%' | '{' | '}'))
    };
    CURSOR_DATETIME_FORMATS
        .iter()
        .filter(|base| !matches!(**base, "%s" | "%ms"))
        .filter_map(|base| {
            let at = format.find(base)?;
            let (before, after) = (&format[..at], &format[at + base.len()..]);
            (plain(before) && plain(after)).then_some((before, *base, after))
        })
        .max_by_key(|(_, base, _)| base.len())
}

/// Whether a cursor may write, and read, dates in this format.
fn cursor_format_ok(format: &str) -> bool {
    // `%_ms` is three-digit milliseconds: read as `%f`, written as `%3f`.
    let format = format.replace("%_ms", "%f");
    !CURSOR_READ_ONLY_FORMATS.contains(&format.as_str())
        && (CURSOR_DATETIME_FORMATS.contains(&format.as_str()) || split_literal(&format).is_some())
}

/// Formats a cursor may only read from records: a request never writes them.
const CURSOR_READ_ONLY_FORMATS: &[&str] = &["%Y-%m-%d %H:%M:%S.%f+00:00", "%Y-%m-%dT%H:%MZ"];

#[derive(Clone)]
pub(super) struct Cursor {
    pub(super) kind: CursorKind,
    pub(super) sync_token: Option<super::sync_token::TokenCursor>,
    pub(super) field: String,
    pub(super) input_formats: Vec<String>,
    pub(super) start: Bound,
    pub(super) end: Option<Bound>,
    pub(super) format: String,
    pub(super) step: Option<CursorStep>,
    pub(super) granularity: chrono::Duration,
    /// The calendar months of the granularity (`P1M`, `P1Y`), kept apart from the span as the
    /// lookback's are.
    pub(super) granularity_months: u32,
    pub(super) lookback: chrono::Duration,
    /// The calendar months of the lookback (`P1M`), which `isodate` keeps apart from the span.
    pub(super) lookback_months: u32,
    /// What a record dated after the ceiling does; only a datetime cursor reads it.
    pub(super) beyond: Beyond,
    pub(super) start_option: Option<OptionField>,
    pub(super) end_option: Option<OptionField>,
    pub(super) start_value: Option<Value>,
    /// `is_client_side_incremental`: the API returns everything, so the client keeps the
    /// records from the committed cursor minus lookback (floored at the configured start)
    /// to the end date (or now), as the client-side incremental filter does.
    pub(super) client_side: bool,
    /// `is_data_feed`: the API lists the newest records first, so the client drops the records
    /// before the lookback boundary (the same window) and stops paging at the first page
    /// that ends before it, as the stop-condition decorator does.
    pub(super) data_feed: bool,
    /// `is_compare_strictly`: a window whose start equals the end is not requested.
    pub(super) compare_strictly: bool,
    /// `global_substream_cursor`: one cursor value for every partition of a substream, read as the
    /// start of each and moved to the newest record of any.
    pub(super) global: bool,
    /// `start_offset` of an incrementing cursor: what the committed value grows by before the
    /// request sends it (1 for an API whose filter excludes the value sent).
    pub(super) start_offset: i128,
}
/// What a record dated after the cursor's ceiling does (`incremental.beyond`). The ceiling is the
/// earlier of the window end (`end`) and the run's clock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Beyond {
    /// The record is delivered; the cursor stops at the ceiling.
    #[default]
    Clamp,
    /// The record is discarded and counted.
    Drop,
    /// The run fails with `RNL-EXECUTION-CURSOR-BEYOND-CEILING`.
    Fail,
    /// The cursor follows the record, as it did before the ceiling existed.
    Allow,
}

impl Beyond {
    /// The closed name the events and the counter carry.
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Clamp => "clamp",
            Self::Drop => "drop",
            Self::Fail => "fail",
            Self::Allow => "allow",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CursorKind {
    Datetime,
    Incrementing,
    SyncToken,
}
#[derive(Clone, Copy)]
pub(super) enum CursorStep {
    Fixed(chrono::Duration),
    /// A whole number of calendar months (`P1M`, `P3M`, `P1Y` is twelve), as `isodate` adds them.
    Months(u32),
}

/// A fixed span, read by [`crate::time::fixed_span`]: calendar spans are unsupported.
pub(crate) fn duration(s: &str, allow_zero: bool) -> Result<chrono::Duration> {
    crate::time::fixed_span(s, allow_zero).map_err(|error| match error {
        crate::time::FixedSpanError::Unsupported => ExecutionError::Unsupported,
        crate::time::FixedSpanError::Configuration => ExecutionError::Configuration,
    })
}

/// A lookback window: calendar months, as `isodate` keeps them (`P1M`), and an exact span.
fn lookback_window(s: &str) -> Result<(u32, chrono::Duration)> {
    let span = crate::time::parse_iso_duration(s).map_err(|_| ExecutionError::Unsupported)?;
    if span.months == 0 {
        return duration(s, true).map(|span| (0, span));
    }
    let months = u32::try_from(span.months)
        .ok()
        .filter(|months| *months <= 1_200)
        .ok_or(ExecutionError::Configuration)?;
    // Months beside a fraction would round silently; the span is a whole number of microseconds.
    if s.contains('.') || !(0..=3660 * 86_400 * 1_000_000).contains(&span.micros) {
        return Err(ExecutionError::Configuration);
    }
    Ok((months, chrono::Duration::microseconds(span.micros)))
}

/// A start or end date: a `datetime` template, clamped to `min_datetime` and `max_datetime`
/// when a `DatetimeLimits` declares them (the lower bound first).
#[derive(Clone)]
pub(super) struct Bound {
    value: Template,
    min: Option<Template>,
    max: Option<Template>,
    /// The `datetime_format`, `min_datetime_format` and `max_datetime_format` the dates are read in;
    /// none reads the date or epoch forms the run clock reads.
    formats: [Option<String>; 3],
}

impl Bound {
    fn of(value: Template) -> Self {
        Self {
            value,
            min: None,
            max: None,
            formats: [None, None, None],
        }
    }

    /// Every template the bound renders, for the offline checks.
    pub(super) fn templates(&self) -> impl Iterator<Item = &Template> {
        std::iter::once(&self.value)
            .chain(self.min.iter())
            .chain(self.max.iter())
    }

    pub(super) fn resolve(&self, context: &Context<'_>) -> Result<DateTime<Utc>> {
        let read = |template: &Template, format: &Option<String>| -> Result<DateTime<Utc>> {
            let text = template.render(context)?;
            match format {
                // The declared format first; a date in one of the forms the clock reads (an
                // epoch, an ISO date) still reads, as it did before formats were honored.
                Some(format) => parse_one(format, &Value::String(text.clone()))
                    .map_or_else(|| parse_datetime(&text), Ok),
                None => parse_datetime(&text),
            }
        };
        let mut date = read(&self.value, &self.formats[0])?;
        if let Some(min) = &self.min {
            date = date.max(read(min, &self.formats[1])?);
        }
        if let Some(max) = &self.max {
            date = date.min(read(max, &self.formats[2])?);
        }
        Ok(date)
    }
}

fn date_template(v: &Value) -> Result<Bound> {
    if let Some(s) = v.as_str() {
        return Ok(Bound::of(Template::parse(s)?));
    }
    fields_of(v, "DatetimeLimits")?;
    // Start and end dates are read as dates or epoch seconds, so `%ms` here would put the
    // window thousands of years out: only a cursor reads and writes milliseconds.
    for field in [
        "datetime_format",
        "min_datetime_format",
        "max_datetime_format",
    ] {
        if let Some(format) = v.get(field).and_then(Value::as_str)
            && (format == "%ms"
                || !(format.is_empty()
                    || cursor_format_ok(format)
                    || CURSOR_READ_ONLY_FORMATS.contains(&format)))
        {
            return Err(ExecutionError::Unsupported);
        }
    }
    let optional = |field: &str| {
        v.get(field)
            .map(|_| string(v, field).and_then(|text| Template::parse(&text)))
            .transpose()
    };
    let format = |field: &str| {
        v.get(field)
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
            .map(str::to_owned)
    };
    Ok(Bound {
        value: Template::parse(&string(v, "datetime")?)?,
        min: optional("min_datetime")?,
        max: optional("max_datetime")?,
        formats: [
            format("datetime_format"),
            format("min_datetime_format"),
            format("max_datetime_format"),
        ],
    })
}

pub(super) fn cursor(v: &Value, context: &Context<'_>) -> Result<Cursor> {
    if v.get("type").and_then(Value::as_str) == Some("CountCursor") {
        return incrementing_cursor(v, context);
    }
    fields_of(v, "DatetimeCursor")?;
    let client_side = match v.get("is_client_side_incremental") {
        None | Some(Value::Bool(false)) => false,
        Some(Value::Bool(true)) => true,
        Some(_) => return Err(ExecutionError::Configuration),
    };
    let data_feed = match v.get("is_data_feed") {
        None | Some(Value::Bool(false)) => false,
        Some(Value::Bool(true)) => true,
        Some(_) => return Err(ExecutionError::Configuration),
    };
    // The slice's bounds are named `partition_field_start or "start_time"`: an empty text or the
    // default name changes nothing, and any other name would rename what a template reads.
    for (key, default) in [
        ("partition_field_start", "start_time"),
        ("partition_field_end", "end_time"),
    ] {
        match v.get(key) {
            None => {}
            Some(Value::String(name)) if name.is_empty() || name == default => {}
            Some(Value::String(_)) => return Err(ExecutionError::Unsupported),
            Some(_) => return Err(ExecutionError::Configuration),
        }
    }
    let field = static_name(v, "cursor_field")?;
    let format = string(v, "datetime_format")?;
    if !cursor_format_ok(&format) {
        return Err(ExecutionError::Unsupported);
    }
    if let Some(formats) = v.get("cursor_datetime_formats")
        && !formats.as_array().is_some_and(|a| {
            a.iter().all(|f| {
                f.as_str()
                    .is_some_and(|f| cursor_format_ok(f) || CURSOR_READ_ONLY_FORMATS.contains(&f))
            })
        })
    {
        return Err(ExecutionError::Unsupported);
    }
    let step = v
        .get("step")
        .map(|s| {
            let rendered = Template::parse(s.as_str().unwrap_or(""))?.render(context)?;
            match crate::time::parse_iso_duration(&rendered) {
                Ok(span) if span.months > 0 && span.micros == 0 => u32::try_from(span.months)
                    .ok()
                    .filter(|months| *months <= 1200)
                    .map(CursorStep::Months)
                    .ok_or(ExecutionError::Configuration),
                _ => duration(&rendered, false).map(CursorStep::Fixed),
            }
        })
        .transpose()?;
    // A zero granularity (`PT0S`) makes adjacent windows share a boundary.
    let granularity = v
        .get("cursor_granularity")
        .map(|s| {
            let text = s.as_str().unwrap_or("");
            match crate::time::parse_iso_duration(text) {
                Ok(span) if span.months > 0 && span.micros == 0 => u32::try_from(span.months)
                    .ok()
                    .filter(|months| *months <= 1200)
                    .map(|months| (months, chrono::Duration::zero()))
                    .ok_or(ExecutionError::Configuration),
                _ => duration(text, true).map(|span| (0, span)),
            }
        })
        .transpose()?;
    // A step with no request option would request the same unfiltered data once per window; a
    // run with more than one such window is refused when the windows are known (see
    // `intervals`), since the filter compares against one window.
    if step.is_some() != granularity.is_some()
        || step
            .zip(granularity)
            .is_some_and(|(step, (granularity_months, granularity))| match step {
                CursorStep::Fixed(step) => granularity_months != 0 || step < granularity,
                CursorStep::Months(months) => {
                    granularity_months > months
                        || granularity
                            > chrono::Duration::days(28 * i64::from(months - granularity_months))
                }
            })
    {
        return Err(ExecutionError::Configuration);
    }
    let lookback = v
        .get("lookback_window")
        .map(|s| {
            Template::parse(s.as_str().unwrap_or(""))?
                .render(context)
                .and_then(|s| lookback_window(&s))
        })
        .transpose()?
        .unwrap_or_default();
    let beyond = match v.get("beyond") {
        None => Beyond::default(),
        Some(Value::String(name)) => match name.as_str() {
            "clamp" => Beyond::Clamp,
            "drop" => Beyond::Drop,
            "fail" => Beyond::Fail,
            "allow" => Beyond::Allow,
            _ => return Err(ExecutionError::Configuration),
        },
        Some(_) => return Err(ExecutionError::Configuration),
    };
    Ok(Cursor {
        kind: CursorKind::Datetime,
        sync_token: None,
        field,
        input_formats: {
            let mut formats: Vec<String> = v
                .get("cursor_datetime_formats")
                .and_then(Value::as_array)
                .map(|formats| {
                    formats
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default();
            // The state converter appends `datetime_format` to the formats it reads,
            // so a state it wrote reads back whatever the records look like.
            if !formats.contains(&format) {
                formats.push(format.clone());
            }
            formats
        },
        start: date_template(&v["start_datetime"])?,
        end: v.get("end_datetime").map(date_template).transpose()?,
        // Python's `%f` is six digits of microseconds; chrono's is nine.
        // `%_ms` is three digits of milliseconds.
        format: format.replace("%_ms", "%3f").replace("%f", "%6f"),
        step,
        granularity: granularity.map_or(chrono::Duration::seconds(1), |(_, span)| span),
        granularity_months: granularity.map_or(0, |(months, _)| months),
        lookback: lookback.1,
        lookback_months: lookback.0,
        beyond,
        start_option: optional_option(v, "start_time_option")?,
        end_option: optional_option(v, "end_time_option")?,
        start_value: None,
        client_side,
        data_feed,
        compare_strictly: matches!(v.get("is_compare_strictly"), Some(Value::Bool(true))),
        global: matches!(v.get("global_substream_cursor"), Some(Value::Bool(true))),
        start_offset: 0,
    })
}

fn incrementing_cursor(v: &Value, context: &Context<'_>) -> Result<Cursor> {
    fields_of(v, "CountCursor")?;
    match v.get("allow_catalog_defined_cursor_field") {
        None | Some(Value::Bool(false)) => {}
        Some(Value::Bool(true)) => return Err(ExecutionError::Unsupported),
        Some(_) => return Err(ExecutionError::Configuration),
    }
    let configured_field = string(v, "cursor_field")?;
    let field = Template::parse(&configured_field)?.value(context)?;
    let field = field.as_str().ok_or(ExecutionError::Configuration)?;
    if field.is_empty() || field.contains(['{', '}']) {
        return Err(ExecutionError::Configuration);
    }
    let start_value = match v.get("start_value") {
        None => Value::from(0),
        Some(Value::Number(_) | Value::String(_)) => {
            let input = v["start_value"].as_str().unwrap_or("");
            if input.is_empty() {
                v["start_value"].clone()
            } else {
                Template::parse(input)?.value(context)?
            }
        }
        Some(_) => return Err(ExecutionError::Configuration),
    };
    integer_cursor_value(&start_value)?;
    let start_offset = match v.get("start_offset") {
        None => 0,
        Some(offset) => match offset.as_i64() {
            Some(offset @ (0 | 1)) => i128::from(offset),
            _ => return Err(ExecutionError::Configuration),
        },
    };
    Ok(Cursor {
        kind: CursorKind::Incrementing,
        sync_token: None,
        field: field.to_owned(),
        input_formats: Vec::new(),
        start: Bound::of(Template::parse("")?),
        end: None,
        format: "%s".into(),
        step: None,
        granularity: chrono::Duration::zero(),
        granularity_months: 0,
        lookback: chrono::Duration::zero(),
        lookback_months: 0,
        beyond: Beyond::Allow,
        start_option: optional_option(v, "start_value_option")?,
        end_option: None,
        start_value: Some(start_value),
        client_side: false,
        data_feed: false,
        compare_strictly: false,
        global: false,
        start_offset,
    })
}

/// Wrap the response-driven cursor in the common stream cursor contract. Its optional
/// record field is destination metadata only; it is never observed for source state.
pub(super) fn sync_token_cursor(token: super::sync_token::TokenCursor) -> Result<Cursor> {
    Ok(Cursor {
        kind: CursorKind::SyncToken,
        field: token.cursor_field.clone().unwrap_or_default(),
        sync_token: Some(token),
        input_formats: Vec::new(),
        start: Bound::of(Template::parse("")?),
        end: None,
        format: String::new(),
        step: None,
        granularity: chrono::Duration::zero(),
        granularity_months: 0,
        lookback: chrono::Duration::zero(),
        lookback_months: 0,
        beyond: Beyond::Allow,
        start_option: None,
        end_option: None,
        start_value: None,
        client_side: false,
        data_feed: false,
        compare_strictly: false,
        global: false,
        start_offset: 0,
    })
}

pub(super) fn integer_cursor_value(value: &Value) -> Result<i128> {
    match value {
        Value::Number(number) => number
            .to_string()
            .parse::<i128>()
            .map_err(|_| ExecutionError::Response),
        Value::String(text) => text.parse::<i128>().map_err(|_| ExecutionError::Response),
        _ => Err(ExecutionError::Response),
    }
}

/// A date written in the cursor's format: `%ms` is epoch milliseconds, which chrono has no
/// specifier for.
pub(super) fn write_cursor_datetime(cursor: &Cursor, at: DateTime<Utc>) -> String {
    if cursor.format == "%ms" {
        at.timestamp_millis().to_string()
    } else {
        at.format(&cursor.format).to_string()
    }
}

/// The finest step of time a cursor format keeps: what a date written in it and read back still
/// tells apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FormatUnit {
    /// A fixed span, in microseconds.
    Micros(i64),
    /// Calendar months: a month is 1, a year 12.
    Months(u32),
}

/// A date written in `format`, as the cursor writes it into a request.
fn write_with(format: &str, at: DateTime<Utc>) -> Option<String> {
    use std::fmt::Write;
    if format == "%ms" {
        return Some(at.timestamp_millis().to_string());
    }
    let chrono_format = format.replace("%_ms", "%3f").replace("%f", "%6f");
    let mut text = String::new();
    write!(text, "{}", at.format(&chrono_format)).ok()?;
    Some(text)
}

/// The finest unit `format` holds, found by writing instants that differ in one unit only and
/// reading them back: the first one the format returns exactly names the unit. `None` when no
/// instant survives the round trip.
pub(super) fn format_unit(format: &str) -> Option<FormatUnit> {
    let at = |year, month, day, hour, minute, second, micro| {
        NaiveDate::from_ymd_opt(year, month, day)?
            .and_hms_micro_opt(hour, minute, second, micro)
            .map(|at| at.and_utc())
    };
    let probes = [
        (FormatUnit::Micros(1), at(2026, 2, 3, 4, 5, 6, 1)),
        (FormatUnit::Micros(1_000), at(2026, 2, 3, 4, 5, 6, 1_000)),
        (FormatUnit::Micros(1_000_000), at(2026, 2, 3, 4, 5, 7, 0)),
        (FormatUnit::Micros(60_000_000), at(2026, 2, 3, 4, 6, 0, 0)),
        (
            FormatUnit::Micros(3_600_000_000),
            at(2026, 2, 3, 5, 0, 0, 0),
        ),
        (
            FormatUnit::Micros(86_400_000_000),
            at(2026, 2, 4, 0, 0, 0, 0),
        ),
        (FormatUnit::Months(1), at(2026, 3, 1, 0, 0, 0, 0)),
        (FormatUnit::Months(12), at(2027, 1, 1, 0, 0, 0, 0)),
    ];
    probes.into_iter().find_map(|(unit, probe)| {
        let probe = probe?;
        let text = write_with(format, probe)?;
        (parse_one(format, &Value::String(text)) == Some(probe)).then_some(unit)
    })
}

/// A date read in one of the cursor formats; `None` when it is not in that format.
pub(super) fn parse_one(format: &str, value: &Value) -> Option<DateTime<Utc>> {
    if format.contains("%_ms") {
        return parse_one(&format.replace("%_ms", "%f"), value);
    }
    {
        if !CURSOR_DATETIME_FORMATS.contains(&format)
            && !CURSOR_READ_ONLY_FORMATS.contains(&format)
            && let Some((before, base, after)) = split_literal(format)
        {
            let inner = value.as_str()?.strip_prefix(before)?.strip_suffix(after)?;
            return parse_one(base, &Value::String(inner.to_owned()));
        }
        match format {
            // A date alone is midnight UTC.
            "%Y-%m-%d" | "%d/%m/%Y" | "%m/%d/%Y" | "%m-%d-%Y" | "%d-%m-%Y" | "%Y%m%d" => value
                .as_str()
                .and_then(|raw| NaiveDate::parse_from_str(raw, format).ok())
                .and_then(|date| date.and_hms_opt(0, 0, 0))
                .map(|value| value.and_utc()),
            // A month alone is its first day; a date with an hour is that hour.
            "%Y" => value
                .as_str()
                .filter(|raw| raw.len() == 4 && raw.bytes().all(|byte| byte.is_ascii_digit()))
                .and_then(|raw| NaiveDate::parse_from_str(&format!("{raw}-01-01"), "%Y-%m-%d").ok())
                .and_then(|date| date.and_hms_opt(0, 0, 0))
                .map(|value| value.and_utc()),
            "%Y-%m" => value
                .as_str()
                .and_then(|raw| NaiveDate::parse_from_str(&format!("{raw}-01"), "%Y-%m-%d").ok())
                .and_then(|date| date.and_hms_opt(0, 0, 0))
                .map(|value| value.and_utc()),
            "%Y-%m-%dT%H" => value
                .as_str()
                .filter(|raw| raw.len() == 13)
                .and_then(|raw| {
                    NaiveDate::parse_from_str(&raw[..10], "%Y-%m-%d")
                        .ok()?
                        .and_hms_opt(raw.get(11..)?.parse().ok()?, 0, 0)
                })
                .filter(|_| value.as_str().is_some_and(|raw| raw.as_bytes()[10] == b'T'))
                .map(|value| value.and_utc()),
            "%Y%m%d%H" => value
                .as_str()
                .filter(|raw| raw.len() == 10 && raw.bytes().all(|byte| byte.is_ascii_digit()))
                .and_then(|raw| {
                    NaiveDate::parse_from_str(&raw[..8], "%Y%m%d")
                        .ok()?
                        .and_hms_opt(raw[8..].parse().ok()?, 0, 0)
                })
                .map(|value| value.and_utc()),
            "%Y-%m-%dT%H:%M:%S%z" | "%Y-%m-%dT%H:%M:%S.%f%z" | "%Y-%m-%dT%H:00:00.0000000%z" => {
                value
                    .as_str()
                    .and_then(|raw| {
                        // Python's `%z` also reads a trailing `Z`; chrono's does not.
                        let raw = raw
                            .strip_suffix('Z')
                            .map_or_else(|| raw.to_owned(), |rest| format!("{rest}+0000"));
                        DateTime::parse_from_str(&raw, &format.replace(".%f", "%.f")).ok()
                    })
                    .map(|value| value.with_timezone(&Utc))
            }
            "%Y-%m-%dT%H:%M:%SZ"
            | "%Y-%m-%d %H:%M:%S"
            | "%d/%m/%Y %H:%M"
            | "%Y-%m-%d %H:%M"
            | "%Y-%m-%dT%H:%M:%S.%fZ"
            | "%Y-%m-%dT%H:%M:%S"
            | "%Y-%m-%dT%H:%M:%S+0000"
            | "%Y-%m-%dT%H:%M:%S+00:00"
            | "%Y-%m-%d %H:%M:%S+00:00"
            | "%Y-%m-%dT%H:%M:%S.%f"
            | "%Y-%m-%d %H:%M:%S.%f"
            | "%Y-%m-%dT%H:%M:%S.%f+00:00"
            | "%Y-%m-%d %H:%M:%S.%f+00:00"
            | "%Y-%m-%dT%H:%MZ" => value
                .as_str()
                // Reading `.%f` as a fraction of a second needs chrono's `%.f`.
                .and_then(|raw| {
                    NaiveDateTime::parse_from_str(raw, &format.replace(".%f", "%.f")).ok()
                })
                .map(|value| value.and_utc()),
            "%ms" => {
                let millis = value
                    .as_i64()
                    .or_else(|| {
                        value
                            .as_f64()
                            .filter(|millis| millis.is_finite() && millis.abs() < 1e18)
                            .map(|millis| millis.trunc() as i64)
                    })
                    .or_else(|| value.as_str().and_then(|raw| raw.parse::<i64>().ok()));
                millis.and_then(DateTime::from_timestamp_millis)
            }
            "%s" => {
                // Python's `int()` truncates a float epoch such as `1700000000.5`.
                let seconds = value
                    .as_i64()
                    .or_else(|| {
                        value
                            .as_f64()
                            .filter(|seconds| seconds.is_finite() && seconds.abs() < 1e15)
                            .map(|seconds| seconds.trunc() as i64)
                    })
                    .or_else(|| value.as_str().and_then(|raw| raw.parse::<i64>().ok()));
                seconds.and_then(|seconds| DateTime::from_timestamp(seconds, 0))
            }
            _ => None,
        }
    }
}

pub(super) fn parse_cursor_datetime(cursor: &Cursor, value: &Value) -> Result<DateTime<Utc>> {
    cursor
        .input_formats
        .iter()
        .find_map(|format| parse_one(format, value))
        .ok_or(ExecutionError::Response)
}

/// Why a stream's cursor state could not be produced.
#[derive(Debug, PartialEq)]
pub(super) enum PartitionStateError {
    /// The state does not fit [`crate::commit::MAX_CURSOR_STATE_BYTES`]: one cursor value is
    /// larger than it, or nothing was left to evict. `state_bytes` is the size that did not fit.
    Budget {
        state_bytes: usize,
    },
    Failed(ExecutionError),
}

impl From<ExecutionError> for PartitionStateError {
    fn from(error: ExecutionError) -> Self {
        Self::Failed(error)
    }
}

impl PartitionStateError {
    /// The error the run fails with. A state that did not fit is first reported to the sink,
    /// which says so (`runnel_partition_state_budget_exceeded`); the run's own error stays
    /// [`ExecutionError::Budget`].
    pub(super) fn into_execution_error<S: RecordSink + ?Sized>(
        self,
        sink: &mut S,
        stream_index: usize,
    ) -> ExecutionError {
        match self {
            Self::Budget { state_bytes } => {
                sink.partition_state_budget_exceeded(
                    stream_index,
                    state_bytes,
                    crate::commit::MAX_CURSOR_STATE_BYTES,
                );
                ExecutionError::Budget
            }
            Self::Failed(error) => error,
        }
    }
}

/// The error of a cursor value that is itself larger than the state bound, or `None` when it fits.
fn oversized_cursor_value(
    value: &Value,
) -> std::result::Result<Option<PartitionStateError>, ExecutionError> {
    let state_bytes = serde_json::to_vec(value)
        .map_err(|_| ExecutionError::Response)?
        .len();
    Ok((state_bytes > crate::commit::MAX_CURSOR_STATE_BYTES)
        .then_some(PartitionStateError::Budget { state_bytes }))
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn page_cursor_candidate(
        &self,
        index: usize,
        parent: bool,
        stream: &Stream,
        partition: &Map<String, Value>,
        records: &[Value],
        carried: Option<&Value>,
        ceiling: Option<DateTime<Utc>>,
    ) -> std::result::Result<(Option<Value>, PartitionEvictions), PartitionStateError> {
        if parent || !matches!(self.mode, Mode::Extract | Mode::Read) || records.is_empty() {
            return Ok((None, PartitionEvictions::default()));
        }
        let Some(selected_position) = self.plan.selected.iter().position(|i| *i == index) else {
            return Ok((None, PartitionEvictions::default()));
        };
        if !self.sample_compute_cursor
            && self.plan.selected_modes[selected_position] != SyncMode::Incremental
        {
            return Ok((None, PartitionEvictions::default()));
        }
        let cursor = stream
            .cursor
            .as_ref()
            .ok_or(ExecutionError::Configuration)?;
        if cursor.kind == CursorKind::SyncToken {
            return Ok((None, PartitionEvictions::default()));
        }
        if stream.partitioned_state() {
            let key = partition_state_key(partition)?;
            let existing = carried
                .or_else(|| self.cursor_candidates.get(&index))
                .or_else(|| self.cursor_states.get(&index));
            let mut values = existing
                .map(|values| {
                    values
                        .as_object()
                        .cloned()
                        .ok_or(ExecutionError::Configuration)
                })
                .transpose()?
                .unwrap_or_default();
            let mut best = values.get(&key).cloned();
            if cursor.kind == CursorKind::Incrementing {
                let mut best_value = best.as_ref().map(integer_cursor_value).transpose()?;
                for record in records {
                    // A record without a readable cursor value is
                    // still emitted, but does not move the state.
                    let Some(value) = record.get(&cursor.field).filter(|value| !value.is_null())
                    else {
                        continue;
                    };
                    let Ok(candidate) = integer_cursor_value(value) else {
                        continue;
                    };
                    if best_value.is_none_or(|current| candidate > current) {
                        best = Some(value.clone());
                        best_value = Some(candidate);
                    }
                }
            } else {
                let mut best_time = best
                    .as_ref()
                    .map(|value| parse_cursor_datetime(cursor, value))
                    .transpose()?;
                for record in records {
                    // A record without a readable cursor value is
                    // still emitted, but does not move the state.
                    let Some(value) = record.get(&cursor.field).filter(|value| !value.is_null())
                    else {
                        continue;
                    };
                    let Ok(parsed) = parse_cursor_datetime(cursor, value) else {
                        continue;
                    };
                    let (parsed, capped) = under_ceiling(cursor, parsed, ceiling);
                    if best_time.is_none_or(|current| parsed > current) {
                        best = Some(capped.unwrap_or_else(|| value.clone()));
                        best_time = Some(parsed);
                    }
                }
            }
            if let Some(best) = best {
                values.insert(key.clone(), best);
            }
            let parent_key = self.incremental_parent_key(stream);
            let owed_key = self.owed_state_key_of(index);
            let window_key = self.window_state_key_of(index);
            let (values, evictions) = fit_partition_states_keeping(
                values,
                self.resolved_partition_keys.get(&index),
                &[
                    Some(key.as_str()),
                    parent_key.as_deref(),
                    Some(owed_key.as_str()),
                    Some(window_key.as_str()),
                ],
                cursor,
            )?;
            return Ok((Some(Value::Object(values)), evictions));
        }
        let mut best = carried
            .or_else(|| self.cursor_candidates.get(&index))
            .or_else(|| self.cursor_states.get(&index))
            .cloned();
        if cursor.kind == CursorKind::Incrementing {
            let mut best_value = best.as_ref().map(integer_cursor_value).transpose()?;
            for record in records {
                // A record without a readable cursor value is
                // still emitted, but does not move the state.
                let Some(value) = record.get(&cursor.field).filter(|value| !value.is_null()) else {
                    continue;
                };
                let Ok(candidate) = integer_cursor_value(value) else {
                    continue;
                };
                if best_value.is_none_or(|current| candidate > current) {
                    best = Some(value.clone());
                    best_value = Some(candidate);
                }
            }
            if let Some(value) = &best
                && let Some(error) = oversized_cursor_value(value)?
            {
                return Err(error);
            }
            return Ok((best, PartitionEvictions::default()));
        }
        let mut best_time = best
            .as_ref()
            .map(|value| parse_cursor_datetime(cursor, value))
            .transpose()?;
        for record in records {
            // A record without a readable cursor value is
            // still emitted, but does not move the state.
            let Some(value) = record.get(&cursor.field).filter(|value| !value.is_null()) else {
                continue;
            };
            let Ok(parsed) = parse_cursor_datetime(cursor, value) else {
                continue;
            };
            let (parsed, capped) = under_ceiling(cursor, parsed, ceiling);
            if best_time.is_none_or(|current| parsed > current) {
                best = Some(capped.unwrap_or_else(|| value.clone()));
                best_time = Some(parsed);
            }
        }
        if let Some(value) = &best
            && let Some(error) = oversized_cursor_value(value)?
        {
            return Err(error);
        }
        Ok((best, PartitionEvictions::default()))
    }
}

/// The date a record offers the cursor, held to the ceiling: a record dated after it offers the
/// ceiling, written in the cursor's format (the second value), and one at or before it offers
/// its own value (`None`). No ceiling holds nothing.
fn under_ceiling(
    cursor: &Cursor,
    parsed: DateTime<Utc>,
    ceiling: Option<DateTime<Utc>>,
) -> (DateTime<Utc>, Option<Value>) {
    match ceiling {
        Some(ceiling) if parsed > ceiling => (
            ceiling,
            Some(Value::String(write_cursor_datetime(cursor, ceiling))),
        ),
        _ => (parsed, None),
    }
}

/// Keep a per-partition cursor map within [`crate::commit::MAX_CURSOR_STATE_BYTES`]. Past the
/// bound it first drops the partitions this run did not resolve (gone from the parent), then
/// the ones whose cursor is oldest, never the partition being read. A dropped partition is read
/// again from the start date when it next appears: records may repeat (an `append_deduped`
/// destination keeps one per key), but none is skipped, where a map past the bound used to fail
/// every run.
///
/// Returns what it dropped by reason (see [`PartitionEvictions`]), and fails with
/// [`PartitionStateError::Budget`] when what must be kept does not fit by itself.
#[cfg(test)]
pub(super) fn fit_partition_states(
    values: Map<String, Value>,
    resolved: Option<&std::collections::BTreeSet<String>>,
    keep: &str,
    cursor: &Cursor,
) -> std::result::Result<(Map<String, Value>, PartitionEvictions), PartitionStateError> {
    fit_partition_states_keeping(values, resolved, &[Some(keep)], cursor)
}

/// [`fit_partition_states`] keeping every key of `keep` (the current partition, and a
/// parent's cursor for `incremental_dependency`), which are never evicted.
pub(super) fn fit_partition_states_keeping(
    mut values: Map<String, Value>,
    resolved: Option<&std::collections::BTreeSet<String>>,
    keep: &[Option<&str>],
    cursor: &Cursor,
) -> std::result::Result<(Map<String, Value>, PartitionEvictions), PartitionStateError> {
    let kept = |key: &str| keep.iter().flatten().any(|kept| *kept == key);
    let size = |values: &Map<String, Value>| -> Result<usize> {
        serde_json::to_vec(values)
            .map(|bytes| bytes.len())
            .map_err(|_| ExecutionError::Response)
    };
    if size(&values)? <= crate::commit::MAX_CURSOR_STATE_BYTES {
        return Ok((values, PartitionEvictions::default()));
    }
    let mut evictions = PartitionEvictions::default();
    if let Some(resolved) = resolved {
        let before = values.len();
        values.retain(|key, _| kept(key) || resolved.contains(key));
        evictions.unresolved = before.saturating_sub(values.len());
    }
    // Oldest cursor first; a value that cannot be read sorts as the oldest.
    let mut by_age: Vec<(Option<i128>, String)> = values
        .iter()
        .filter(|(key, _)| !kept(key))
        .map(|(key, value)| {
            let age = match cursor.kind {
                CursorKind::Incrementing => integer_cursor_value(value).ok(),
                CursorKind::Datetime => parse_cursor_datetime(cursor, value)
                    .ok()
                    .map(|at| i128::from(at.timestamp_micros())),
                CursorKind::SyncToken => None,
            };
            (age, key.clone())
        })
        .collect();
    by_age.sort();
    // One serialization, then each dropped entry's own bytes (`"key":value,`) off the total.
    let mut total = size(&values)?;
    let mut evicting = by_age.into_iter();
    while total > crate::commit::MAX_CURSOR_STATE_BYTES {
        let Some((_, key)) = evicting.next() else {
            return Err(PartitionStateError::Budget { state_bytes: total });
        };
        if let Some(value) = values.remove(&key) {
            evictions.oldest = evictions.oldest.saturating_add(1);
            let entry = serde_json::to_vec(&key)
                .map_err(|_| ExecutionError::Response)?
                .len()
                + serde_json::to_vec(&value)
                    .map_err(|_| ExecutionError::Response)?
                    .len()
                + 2;
            total = total.saturating_sub(entry);
        }
    }
    evictions.state_bytes = total;
    Ok((values, evictions))
}

#[cfg(test)]
#[path = "../../tests/unit/execution/cursor/duration_golden_tests.rs"]
mod duration_golden_tests;

#[cfg(test)]
#[path = "../../tests/unit/execution/cursor/millisecond_format_tests.rs"]
mod millisecond_format_tests;

#[cfg(test)]
#[path = "../../tests/unit/execution/cursor/partition_state_bound_tests.rs"]
mod partition_state_bound_tests;

#[cfg(test)]
#[path = "../../tests/unit/execution/cursor/boundary_point_tests.rs"]
mod boundary_point_tests;
