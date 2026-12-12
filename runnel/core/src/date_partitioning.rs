//! Shared daily object-partition selection, configuration and stored-date rules.
use crate::{dedup, mapping};
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use serde_json::{Value, json};

pub const PARTITION_COLUMN: &str = "_runnel_partition_date";
pub const PARTITION_POLICY: &str = "runnel-date-partition-v2:lossless-schema-identity";
pub const MAX_PARTITION_DAYS: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
pub enum DateFieldKind {
    #[serde(rename = "date")]
    Date,
    #[serde(rename = "date-time")]
    DateTime,
}

/// Errors carry no source values. Null and invalid leaves permit fallback only when opted in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DatePartitionError {
    Configuration,
    Context,
    Container,
    ColumnCollision,
    Null,
    InvalidDate,
    Identity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PartitionDate(NaiveDate);

impl PartitionDate {
    /// Read an already computed output DATE without applying ingestion fallback.
    pub fn from_column(value: Option<&Value>) -> Result<Self, DatePartitionError> {
        let parsed = dedup::cursor_value(dedup::CursorType::Date, value)
            .map_err(|_| DatePartitionError::InvalidDate)?
            .ok_or(DatePartitionError::InvalidDate)?;
        let day = i32::try_from(parsed)
            .ok()
            .and_then(NaiveDate::from_num_days_from_ce_opt)
            .ok_or(DatePartitionError::InvalidDate)?;
        Self::checked(day)
    }

    fn checked(day: NaiveDate) -> Result<Self, DatePartitionError> {
        if !(1..=9999).contains(&day.year()) {
            return Err(DatePartitionError::InvalidDate);
        }
        Ok(Self(day))
    }

    /// Calendar column value, encoded by existing writers as a logical DATE.
    pub fn column_value(self) -> String {
        self.0.format("%Y-%m-%d").to_string()
    }

    /// Exactly one safe path segment, independent of provider or source names.
    pub fn path_segment(self) -> String {
        format!("partition_date={}", self.column_value())
    }

    /// The date of one `partition_date=YYYY-MM-DD` segment, the inverse of `path_segment`. Text
    /// other than the canonical segment, including trailing characters, is refused.
    pub fn parse_path_segment(segment: &str) -> Option<Self> {
        let column = segment.strip_prefix("partition_date=")?;
        let day = NaiveDate::parse_from_str(column, "%Y-%m-%d").ok()?;
        let date = Self::checked(day).ok()?;
        (date.column_value() == column).then_some(date)
    }
}

#[cfg(test)]
#[path = "../tests/unit/date_partitioning/path_segment_tests.rs"]
mod path_segment_tests;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatePartitionPolicy {
    source_path: Vec<String>,
    kind: DateFieldKind,
    fallback_invalid: bool,
}

impl DatePartitionPolicy {
    pub fn from_configuration(value: &Value) -> Result<Self, DatePartitionError> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Configuration {
            source_path: Vec<String>,
            source_type: DateFieldKind,
            #[serde(default)]
            fallback_invalid: bool,
        }
        let policy: Configuration =
            serde_json::from_value(value.clone()).map_err(|_| DatePartitionError::Configuration)?;
        let mut result = Self::new(policy.source_path, policy.source_type)?;
        result.fallback_invalid = policy.fallback_invalid;
        Ok(result)
    }

    /// Add the computed column only to an explicitly partitioned effective schema.
    pub fn output_schema(&self, schema: &Value) -> Result<Value, DatePartitionError> {
        let mut schema = schema.clone();
        let object = schema
            .as_object_mut()
            .ok_or(DatePartitionError::Configuration)?;
        let properties = object
            .entry("properties")
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .ok_or(DatePartitionError::Configuration)?;
        if properties.contains_key(PARTITION_COLUMN) {
            return Err(DatePartitionError::ColumnCollision);
        }
        properties.insert(
            PARTITION_COLUMN.into(),
            json!({"type":"string","format":"date"}),
        );
        object
            .entry("required")
            .or_insert_with(|| json!([]))
            .as_array_mut()
            .ok_or(DatePartitionError::Configuration)?
            .push(json!(PARTITION_COLUMN));
        Ok(schema)
    }

    /// Select once on original source input, before the physical mapper.
    pub fn prepare_record(
        &self,
        record: &Value,
        context: &mapping::RecordContext,
    ) -> Result<Value, DatePartitionError> {
        let day = self.partition(record, context)?;
        let mut prepared = record.clone();
        prepared[PARTITION_COLUMN] = json!(day.column_value());
        Ok(prepared)
    }

    pub(crate) fn prepare_mapped_record(
        &self,
        record: &Value,
        context: &mapping::RecordContext,
        stream: usize,
        ordinal: usize,
    ) -> Result<Value, mapping::MappingError> {
        self.prepare_record(record, context)
            .map_err(|_| self.mapping_error(stream, ordinal))
    }

    /// Select from the immutable source, except for the window label supplied by a
    /// transformation, then attach to the surviving mapped input.
    /// Neither a source collision nor one introduced by a transformation is overwritten.
    pub(crate) fn prepare_mapped_record_in_place(
        &self,
        original: &Value,
        output: &mut Value,
        context: &mapping::RecordContext,
        stream: usize,
        ordinal: usize,
    ) -> Result<(), mapping::MappingError> {
        let mut prepare = || -> Result<(), DatePartitionError> {
            // The window label is attached by the stream transformation and is absent from the
            // API row. Other configured fields retain their original source-field semantics.
            if original
                .as_object()
                .ok_or(DatePartitionError::Container)?
                .contains_key(PARTITION_COLUMN)
            {
                return Err(DatePartitionError::ColumnCollision);
            }
            let window_label = self.source_path.len() == 1
                && matches!(
                    self.source_path[0].as_str(),
                    "_runnel_scope_interval_start" | "_runnel_scope_interval_end"
                );
            let day = self.partition(if window_label { output } else { original }, context)?;
            let object = output
                .as_object_mut()
                .ok_or(DatePartitionError::Container)?;
            if object.contains_key(PARTITION_COLUMN) {
                return Err(DatePartitionError::ColumnCollision);
            }
            object.insert(PARTITION_COLUMN.into(), json!(day.column_value()));
            Ok(())
        };
        prepare().map_err(|_| self.mapping_error(stream, ordinal))
    }

    fn mapping_error(&self, stream: usize, ordinal: usize) -> mapping::MappingError {
        mapping::MappingError::new(
            "RNL-PARTITION-DATE-INVALID",
            stream,
            ordinal,
            format!(
                "/{}",
                self.source_path
                    .iter()
                    .map(|part| mapping::json_pointer_escape(part))
                    .collect::<Vec<_>>()
                    .join("/")
            ),
        )
    }

    /// The path of the source field the day is read from.
    pub fn source_path(&self) -> &[String] {
        &self.source_path
    }

    pub fn new(source_path: Vec<String>, kind: DateFieldKind) -> Result<Self, DatePartitionError> {
        if source_path.is_empty() || source_path.iter().any(String::is_empty) {
            return Err(DatePartitionError::Configuration);
        }
        Ok(Self {
            source_path,
            kind,
            fallback_invalid: false,
        })
    }

    /// Evaluate the source record before mapping, dropping or renaming fields.
    /// The caller must obtain `context` from the durable metadata allocator;
    /// there is deliberately no wall-clock/default-clock entry point.
    pub fn partition(
        &self,
        record: &Value,
        context: &mapping::RecordContext,
    ) -> Result<PartitionDate, DatePartitionError> {
        mapping::record_metadata::validate_context(context)
            .map_err(|_| DatePartitionError::Context)?;
        self.partition_with_extracted_at(record, context.extracted_at)
    }

    /// Apply the same selector to a recovered original record using its stored extraction
    /// timestamp. The caller must establish that the timestamp is durable row metadata.
    pub fn partition_with_extracted_at(
        &self,
        record: &Value,
        extracted_at: DateTime<Utc>,
    ) -> Result<PartitionDate, DatePartitionError> {
        let object = record.as_object().ok_or(DatePartitionError::Container)?;
        if object.contains_key(PARTITION_COLUMN) {
            return Err(DatePartitionError::ColumnCollision);
        }
        let mut value = record;
        for field in &self.source_path {
            let object = value.as_object().ok_or(DatePartitionError::Container)?;
            let Some(next) = object.get(field) else {
                return PartitionDate::checked(extracted_at.date_naive());
            };
            value = next;
        }
        if value.is_null() {
            return if self.fallback_invalid {
                PartitionDate::checked(extracted_at.date_naive())
            } else {
                Err(DatePartitionError::Null)
            };
        }
        let kind = match self.kind {
            DateFieldKind::Date => dedup::CursorType::Date,
            DateFieldKind::DateTime => dedup::CursorType::DateTime,
        };
        let parsed = match dedup::cursor_value(kind, Some(value)) {
            Ok(Some(value)) => value,
            _ if self.fallback_invalid => return PartitionDate::checked(extracted_at.date_naive()),
            _ => return Err(DatePartitionError::InvalidDate),
        };
        let date = match self.kind {
            DateFieldKind::Date => i32::try_from(parsed)
                .ok()
                .and_then(NaiveDate::from_num_days_from_ce_opt),
            DateFieldKind::DateTime => {
                DateTime::<Utc>::from_timestamp_micros(parsed).map(|at| at.date_naive())
            }
        }
        .or_else(|| self.fallback_invalid.then(|| extracted_at.date_naive()))
        .ok_or(DatePartitionError::InvalidDate)?;
        match PartitionDate::checked(date) {
            Ok(day) => Ok(day),
            Err(_) if self.fallback_invalid => PartitionDate::checked(extracted_at.date_naive()),
            Err(error) => Err(error),
        }
    }

    /// Version every physical rule that can change a row's date or file set.
    /// This is a new identity document; never replace a default mapper document
    /// unless partitioning is explicitly enabled.
    pub fn identity_document(&self, mapper: &mapping::Mapper) -> Value {
        json!({
            // Preserve the base mapper's exact-number serializer marker at the
            // root; wrapping it must never select the legacy f64 canonicalizer.
            "mapping_policy": mapper.identity_document()["mapping_policy"],
            "base_output": mapper.identity_document(),
            "date_partitioning": {
                "policy": PARTITION_POLICY,
                "source_path": self.source_path,
                "source_kind": match self.kind {
                    DateFieldKind::Date => "date",
                    DateFieldKind::DateTime => "date-time"
                },
                "absent": "durable_record_context_extracted_at_utc_day",
                "null_invalid": if self.fallback_invalid { "durable_record_context_extracted_at_utc_day" } else { "reject" },
                "timezone": "UTC",
                "year_range": [1, 9999],
                "column": PARTITION_COLUMN,
                "column_type": "required_logical_date",
                "directory": "stream/partition_date=YYYY-MM-DD/part",
                "dedup": "whole_visible_stream_before_partition_routing"
            }
        })
    }

    pub fn output_identity(
        &self,
        mapper: &mapping::Mapper,
    ) -> Result<mapping::OutputIdentity, DatePartitionError> {
        Ok(mapping::OutputIdentity {
            schema: mapping::schema_document_identity(&self.identity_document(mapper))
                .ok_or(DatePartitionError::Identity)?,
            format: mapper.identity().format,
        })
    }
}

#[cfg(test)]
#[path = "../tests/unit/date_partitioning/fallback_invalid_tests.rs"]
mod fallback_invalid_tests;
