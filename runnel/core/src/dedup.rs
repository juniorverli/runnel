//! The one deduplication winner rule every destination applies.
//!
//! For each primary key the winning row is chosen by, in order:
//! 1. the highest typed cursor value, when the stream declares a cursor
//!    (a null or missing cursor ranks below any present value);
//! 2. then a current-run row over a committed row;
//! 3. then the later extraction position.
//!
//! Streams without a cursor start at rule 2. GCS compaction calls
//! [`WinnerRank`] directly; adapters that plan SQL emit the same order.
//! Cursor values are never compared as raw strings: the cursor field must be a
//! typed destination column (see [`SourceCursor::typing_diagnostic`]).
use crate::Diagnostic;
use crate::execution::{ExecutionError, SelectedStreamDescriptor};
use chrono::Datelike;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// Stable diagnostic for a dedup stream whose cursor is not a typed column.
/// The most data a GCS deduplication holds in memory: the committed view it reads back and the
/// run's new records, each. A run may read more than this in total; its merge may not.
pub const MAX_DEDUP_BYTES: usize = 256 * 1024 * 1024;

pub const CURSOR_UNTYPED_CODE: &str = "RNL-DEDUP-CURSOR-UNTYPED";
/// Stable diagnostic for a cursor whose source formats cannot fill its column.
pub const CURSOR_FORMAT_CODE: &str = "RNL-DEDUP-CURSOR-FORMAT-INCOMPATIBLE";
/// Stable diagnostic for a templated (non-static) cursor field.
pub const CURSOR_TEMPLATED_CODE: &str = "RNL-DEDUP-CURSOR-TEMPLATED";
/// Stable diagnostic for a cursor field missing from the source stream schema.
pub const CURSOR_SCHEMA_CODE: &str = "RNL-DEDUP-CURSOR-SCHEMA-MISMATCH";

/// Stable diagnostic for a record whose primary-key value is missing or null
/// in a deduplicated mode.
pub const PRIMARY_KEY_MISSING_CODE: &str = "RNL-DEDUP-PRIMARY-KEY-MISSING";

/// The first primary-key path whose value is absent or JSON null in `record`.
///
/// Such a record has no key to compete on, so a destination in a deduplicated
/// mode must reject it instead of merging it with every other keyless row.
pub fn missing_primary_key_path<'a>(
    record: &Value,
    paths: &'a [Vec<String>],
) -> Option<&'a [String]> {
    paths.iter().map(Vec::as_slice).find(|path| {
        path.iter()
            .try_fold(record, |value, part| value.get(part.as_str()))
            .is_none_or(Value::is_null)
    })
}

/// The diagnostic for a record rejected by [`missing_primary_key_path`]. It
/// names the stream, the record's position, and the key path, never a value.
pub fn primary_key_missing_error(
    stream_index: usize,
    record_index: usize,
    path: &[String],
) -> crate::mapping::MappingError {
    let pointer = path
        .iter()
        .map(|part| crate::mapping::json_pointer_escape(part))
        .collect::<Vec<_>>()
        .join("/");
    crate::mapping::MappingError::new(
        PRIMARY_KEY_MISSING_CODE,
        stream_index,
        record_index,
        format!("/{pointer}"),
    )
}

/// A required cursor is absent, null, or incompatible with its typed column.
/// Includes only its field path and extraction position, never the record value.
pub fn required_cursor_error(
    stream_index: usize,
    record_index: usize,
    field: &str,
) -> crate::mapping::MappingError {
    crate::mapping::MappingError::new(
        "RNL-DEDUP-CURSOR-INVALID",
        stream_index,
        record_index,
        format!("/{}", crate::mapping::json_pointer_escape(field)),
    )
}

/// The typed destination column kinds a cursor may be compared as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorType {
    /// `integer`: compared numerically.
    Integer,
    /// `string` with `format: date` (`YYYY-MM-DD`): compared by calendar day.
    Date,
    /// `string` with `format: date-time` (RFC 3339): compared as a UTC instant
    /// at microsecond precision, the precision both destinations store.
    DateTime,
}

impl CursorType {
    /// Source cursor formats that can feed this typed column. Zoned datetime
    /// formats match the RFC3339 values the mapper and winner comparison read;
    /// naive datetimes, dates and epoch values are different column contracts.
    fn accepts_source_format(self, format: &str) -> bool {
        match self {
            Self::Integer => format == "%s",
            Self::Date => format == "%Y-%m-%d",
            Self::DateTime => matches!(
                format,
                "%Y-%m-%dT%H:%M:%SZ"
                    | "%Y-%m-%dT%H:%M:%S.%fZ"
                    | "%Y-%m-%dT%H:%M:%S.%_msZ"
                    | "%Y-%m-%dT%H:%M:%S%z"
                    | "%Y-%m-%dT%H:%M:%S.%f%z"
                    | "%Y-%m-%dT%H:%M:%S.%_ms%z"
                    | "%Y-%m-%dT%H:%M:%S+00:00"
                    | "%Y-%m-%dT%H:%M:%S.%f+00:00"
            ),
        }
    }
}

/// A stream's cursor field with the type its destination column declares.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorColumn {
    pub field: String,
    pub kind: CursorType,
}

/// Canonical winner-order criteria consumed by row and SQL destinations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WinnerCriterion {
    /// A larger typed cursor wins; null or missing values rank last.
    CursorDescendingNullsLast,
    /// A row from the current run wins over an older committed row on a tie.
    CurrentRunFirst,
    /// Later extraction positions win after cursor and origin tie.
    ExtractionPositionDescending,
}

/// Return the one supported deduplication order for the selected mode.
pub fn winner_order(has_cursor: bool, includes_committed_rows: bool) -> Vec<WinnerCriterion> {
    let mut order = Vec::with_capacity(3);
    if has_cursor {
        order.push(WinnerCriterion::CursorDescendingNullsLast);
    }
    if includes_committed_rows {
        order.push(WinnerCriterion::CurrentRunFirst);
    }
    order.push(WinnerCriterion::ExtractionPositionDescending);
    order
}

/// Inputs a destination needs to compact its deduplicated output.
pub struct DeduplicationInput {
    pub committed_objects: BTreeMap<usize, Vec<Vec<u8>>>,
    pub primary_keys: BTreeMap<usize, Vec<Vec<String>>>,
    /// Typed cursor column of every stream that declares a cursor.
    pub cursors: BTreeMap<usize, CursorColumn>,
    pub max_records: usize,
    pub max_bytes: usize,
}

/// The cursor a selected source stream declares through `incremental_sync`,
/// parsed once during dedup validation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceCursor {
    pub field: String,
    /// The formats record cursor values are parsed with:
    /// `cursor_datetime_formats` when non-empty, otherwise `datetime_format`.
    pub input_formats: Vec<String>,
    /// JSON pointer of `cursor_field` in the source manifest.
    pub path: String,
}

impl SourceCursor {
    /// Diagnostic when the destination column type `declared` (`None` when
    /// the column is missing or untyped) cannot rank this cursor: the column
    /// must be typed, and every source format must produce values of its type.
    pub fn typing_diagnostic(&self, declared: Option<CursorType>) -> Option<Diagnostic> {
        let Some(kind) = declared else {
            return Some(self.diagnostic(
                CURSOR_UNTYPED_CODE,
                "Deduplicated modes on a stream with a cursor require the cursor field as a typed destination column: integer, or string with format date or date-time.",
            ));
        };
        let formats_match = self
            .input_formats
            .iter()
            .all(|format| kind.accepts_source_format(format));
        (!formats_match).then(|| {
            self.diagnostic(
                CURSOR_FORMAT_CODE,
                "The cursor's datetime formats must match its destination column: %Y-%m-%d for date, zoned RFC3339 datetime formats for date-time, %s for integer.",
            )
        })
    }

    fn diagnostic(&self, code: &'static str, message: &'static str) -> Diagnostic {
        crate::diagnostic(code, "source", self.path.clone(), message)
    }
}

/// Rank of one candidate row; the greatest rank wins its primary key.
/// Field order is the rule order, so the derived ordering is the rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct WinnerRank {
    cursor: Option<i64>,
    current_run: bool,
    position: usize,
}

impl WinnerRank {
    /// Rank `record`, a mapped output row. `position` is its extraction
    /// position: committed rows oldest-to-newest, then current-run rows in
    /// response order.
    ///
    /// # Errors
    /// [`ExecutionError::Response`] when a present cursor value does not
    /// parse under its declared type, so the run fails before publication.
    pub fn of(
        record: &Value,
        cursor: Option<&CursorColumn>,
        current_run: bool,
        position: usize,
    ) -> Result<Self, ExecutionError> {
        let cursor = match cursor {
            Some(column) => cursor_value(column.kind, record.get(&column.field))?,
            None => None,
        };
        Ok(Self {
            cursor,
            current_run,
            position,
        })
    }

    /// The rank's typed cursor, origin and extraction position, for a merge that stores ranks
    /// outside memory and rebuilds them with [`WinnerRank::from_parts`]. The order is unchanged.
    pub fn parts(&self) -> (Option<i64>, bool, usize) {
        (self.cursor, self.current_run, self.position)
    }

    /// The rank [`WinnerRank::parts`] returned. Only a rank built by [`WinnerRank::of`] and taken
    /// apart may be rebuilt: the parts carry no new rule.
    pub fn from_parts(cursor: Option<i64>, current_run: bool, position: usize) -> Self {
        Self {
            cursor,
            current_run,
            position,
        }
    }
}

/// Typed, totally ordered value of one cursor cell. `None` is a null or
/// missing cursor, which ranks below every present value.
///
/// # Errors
/// [`ExecutionError::Response`] when the value does not parse as `kind`.
pub fn cursor_value(
    kind: CursorType,
    value: Option<&Value>,
) -> Result<Option<i64>, ExecutionError> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let parsed = match kind {
        CursorType::Integer => value.as_i64(),
        CursorType::Date => value
            .as_str()
            .and_then(|text| chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").ok())
            .map(|date| i64::from(date.num_days_from_ce())),
        CursorType::DateTime => value
            .as_str()
            .and_then(|text| chrono::DateTime::parse_from_rfc3339(text).ok())
            .map(|instant| instant.timestamp_micros()),
    };
    parsed.map(Some).ok_or(ExecutionError::Response)
}

/// The type `schema` declares for the top-level column `field`: `integer`, or
/// `string` with `format: date` or `date-time`, optionally nullable
/// (`[null, T]`). Local `$ref`s are followed; composed schemas (`oneOf`,
/// `anyOf`, `allOf`) and every other type are not typed cursor columns.
pub fn declared_cursor(schema: &Value, field: &str) -> Option<CursorType> {
    let mut current = schema.get("properties")?.get(field)?;
    let mut references = BTreeSet::new();
    let (mut kind, mut format) = (None, None);
    loop {
        let object = current.as_object()?;
        if ["oneOf", "anyOf", "allOf"]
            .iter()
            .any(|key| object.contains_key(*key))
        {
            return None;
        }
        format = format.or_else(|| object.get("format").and_then(Value::as_str));
        if kind.is_none() {
            kind = match object.get("type") {
                None => None,
                Some(Value::String(kind)) => Some(kind.as_str()),
                // As the mapper reads it: one kind besides `null` is that kind, nullable.
                Some(Value::Array(types)) => {
                    if types.iter().any(|kind| !kind.is_string()) {
                        return None;
                    }
                    let mut non_null = crate::mapping::non_null_types(types);
                    let only = non_null.next();
                    if non_null.next().is_some() {
                        return None;
                    }
                    only
                }
                Some(_) => return None,
            };
        }
        let Some(reference) = object.get("$ref").and_then(Value::as_str) else {
            break;
        };
        if !reference.starts_with("#/") || !references.insert(reference) {
            return None;
        }
        current = schema.pointer(&reference[1..])?;
    }
    match (kind?, format) {
        ("integer", _) => Some(CursorType::Integer),
        ("string", Some("date")) => Some(CursorType::Date),
        ("string", Some("date-time")) => Some(CursorType::DateTime),
        _ => None,
    }
}

/// Whether a declared cursor column explicitly permits JSON null.
/// Follows local schema references using the same policy as the output mapper.
pub fn cursor_allows_null(schema: &Value, field: &str) -> bool {
    schema
        .get("properties")
        .and_then(|properties| properties.get(field))
        .is_some_and(|property| crate::mapping::allows_null(schema, property))
}

/// Object-column typing: the column must be typed and stored natively. A nullable
/// `[null, T]` column is stored as a nullable `T`, so it ranks like `T`.
fn object_cursor_diagnostic(schema: Option<&Value>, cursor: &SourceCursor) -> Option<Diagnostic> {
    cursor.typing_diagnostic(schema.and_then(|schema| declared_cursor(schema, &cursor.field)))
}

/// Primary keys and typed cursor columns of the selected streams, by index.
pub(crate) type DeduplicationKeys = (
    BTreeMap<usize, Vec<Vec<String>>>,
    BTreeMap<usize, CursorColumn>,
);

/// Primary keys and typed cursor columns of the selected streams, for the
/// deduplicating destinations that compact through this core rule. `output`
/// gives a stream's writer format schema and record mapper, which says
/// whether a column is stored as JSON text rather than as its typed value.
pub(crate) fn deduplication_keys<'a>(
    streams: &[SelectedStreamDescriptor],
    output: impl Fn(usize) -> (&'a Value, Option<&'a crate::mapping::Mapper>),
) -> Result<DeduplicationKeys, ExecutionError> {
    let mut primary_keys = BTreeMap::new();
    let mut cursors = BTreeMap::new();
    for stream in streams {
        primary_keys.insert(stream.source_index, stream.primary_key_paths.clone());
        if let Some(field) = &stream.cursor_field {
            let (schema, mapper) = output(stream.source_index);
            let kind = declared_cursor(schema, field)
                .filter(|_| mapper.is_some_and(|mapper| !mapper.json_encoded(field)))
                .ok_or(ExecutionError::Configuration)?;
            cursors.insert(
                stream.source_index,
                CursorColumn {
                    field: field.clone(),
                    kind,
                },
            );
        }
    }
    Ok((primary_keys, cursors))
}

/// The cursor a source stream declares, or the diagnostic for a templated
/// cursor field. Streams without a static string `cursor_field` have none.
fn source_cursor(
    source: &Value,
    stream: &Value,
    index: usize,
) -> Result<Option<SourceCursor>, Diagnostic> {
    let Some(cursor) = stream.get("incremental_sync") else {
        return Ok(None);
    };
    let cursor = crate::resolve_local_ref(source, cursor).unwrap_or(cursor);
    let Some(field) = cursor.get("cursor_field").and_then(Value::as_str) else {
        return Ok(None);
    };
    let path = format!("/streams/{index}/incremental_sync/cursor_field");
    if field.contains(['{', '}']) {
        return Err(crate::diagnostic(
            CURSOR_TEMPLATED_CODE,
            "source",
            path,
            "Deduplicated modes rank rows by the cursor column, so cursor_field must be a static field name, not a template.",
        ));
    }
    let strings = |value: Option<&Value>| -> Vec<String> {
        value
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    };
    let mut input_formats = strings(cursor.get("cursor_datetime_formats"));
    if input_formats.is_empty() {
        input_formats.extend(
            cursor
                .get("datetime_format")
                .and_then(Value::as_str)
                .map(str::to_owned),
        );
    }
    Ok(Some(SourceCursor {
        field: field.to_owned(),
        input_formats,
        path,
    }))
}

/// Dedup modes need a validated primary key on every selected stream, and a
/// selected stream's cursor must be a static field of its source schema. On
/// an object destination the cursor must also be a typed column; other
/// destinations check typing in their contract. Returns the parsed cursor of
/// each selected stream. Other streams keep Airbyte source compatibility even
/// when they declare an unused or unsupported key form.
pub(crate) fn validate_dedup_streams(
    source: &Value,
    connection: &Value,
    destination: &Value,
    errors: &mut Vec<Diagnostic>,
) -> BTreeMap<crate::StreamDescriptor, SourceCursor> {
    let mut cursors = BTreeMap::new();
    let selected_streams = connection
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|selection| {
            let name = selection.get("name").and_then(Value::as_str);
            crate::destinations::effective_destination(destination, name)
                .get("write_mode")
                .and_then(Value::as_str)
                .and_then(crate::destinations::parse_write_mode)
                .is_some_and(crate::destinations::is_deduplicated)
        })
        .filter_map(crate::stream_descriptor)
        .collect::<BTreeSet<_>>();
    let Some(streams) = source.get("streams").and_then(Value::as_array) else {
        return cursors;
    };
    let object_storage = destination
        .get("type")
        .and_then(Value::as_str)
        .is_some_and(crate::destinations::uses_object_storage);
    for (index, entry) in streams.iter().enumerate() {
        let resolved = crate::resolve_local_ref(source, entry).unwrap_or(entry);
        let stream = resolved.get("stream").unwrap_or(resolved);
        let Some(descriptor) = crate::stream_descriptor(stream)
            .filter(|descriptor| selected_streams.contains(descriptor))
        else {
            continue;
        };
        let schema = stream
            .get("schema_loader")
            .and_then(|loader| loader.get("schema"));
        match source_cursor(source, stream, index) {
            Err(error) => errors.push(error),
            Ok(None) => {}
            Ok(Some(cursor)) => {
                if schema.is_none_or(|schema| {
                    !crate::mapping::primary_key_paths_exist(schema, &[vec![cursor.field.clone()]])
                }) {
                    errors.push(cursor.diagnostic(
                        CURSOR_SCHEMA_CODE,
                        "The cursor field must resolve to a declared field in the stream's local schema.",
                    ));
                } else if object_storage {
                    let schema = destination
                        .get("stream_schemas")
                        .and_then(|schemas| schemas.get(&descriptor.name))
                        .or_else(|| destination.get("schema"));
                    errors.extend(object_cursor_diagnostic(schema, &cursor));
                }
                cursors.insert(descriptor, cursor);
            }
        }
        if object_storage {
            let key = stream
                .get("primary_key")
                .map(crate::mapping::parse_primary_key)
                .transpose();
            errors.extend(object_primary_key_diagnostic(&key, index));
        }
        // Source schema existence needs the source document and is checked once here.
        if object_storage
            && let Some(Ok(paths)) = stream
                .get("primary_key")
                .map(crate::mapping::parse_primary_key)
            && !paths.is_empty()
            && schema.is_none_or(|schema| !crate::mapping::primary_key_paths_exist(schema, &paths))
        {
            errors.push(crate::diagnostic(
                "RNL-PRIMARY-KEY-SCHEMA-MISMATCH", "source", format!("/streams/{index}/primary_key"),
                "Every primary-key path must resolve to a declared field in the stream's local schema.",
            ));
        }
    }
    cursors
}

/// One key-presence/parsing rule for declarative and native object source plans.
pub(crate) fn object_primary_key_diagnostic(
    key: &Result<Option<Vec<Vec<String>>>, crate::mapping::MappingConfigError>,
    index: usize,
) -> Option<Diagnostic> {
    let path = format!("/streams/{index}/primary_key");
    match key {
        Err(error) => Some(crate::diagnostic(
            error.code(),
            "source",
            path,
            error.message(),
        )),
        Ok(paths) if paths.as_ref().is_none_or(Vec::is_empty) => Some(crate::diagnostic(
            "RNL-PRIMARY-KEY-REQUIRED",
            "source",
            path,
            "Deduplicated destination modes require a non-empty source primary_key.",
        )),
        Ok(_) => None,
    }
}

#[cfg(test)]
#[path = "../tests/unit/dedup/tests.rs"]
mod tests;
