//! Versioned destination control columns and durable record context projection.
use super::{Mapper, MappingError, PAYLOAD_FIELD, lossless_json};
use serde_json::{Map, Value};

use crate::output_contract::{ControlValues, RowInput};

/// Durable extraction context, allocated under the pipeline's fenced lease.
/// A retry retains generation and extraction time; attempt_id identifies its current holder.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RecordContext {
    pub pipeline_id: String,
    pub stream_key: String,
    /// Number of records already published by this invocation at checkpoints.
    pub record_offset: u64,
    pub generation_id: i64,
    pub extracted_at: chrono::DateTime<chrono::Utc>,
    /// The load instant of the row; see `output_contract::LOADED_AT_COLUMN`.
    pub loaded_at: chrono::DateTime<chrono::Utc>,
    pub run_id: String,
    pub attempt_id: String,
}

pub(super) const METADATA_POLICY: &str = "runnel-control-columns-v2:durable-generation;uuid-v5-invocation-stream-ordinal;source-meta;nullable-observed-write-time";

impl Mapper {
    /// Map a record with its generated metadata columns. With a meta column, a top-level
    /// value of the wrong JSON type in an optional column that is not one of `key_fields`
    /// (the stream's primary key and cursor, which rank deduplicated rows) is written as null
    /// and recorded in the meta; see
    /// [`null_mistyped_values`](Self::null_mistyped_values).
    pub fn map_record_with_metadata(
        &self,
        stream_index: usize,
        record_index: usize,
        record: &Value,
        extracted_at: chrono::DateTime<chrono::Utc>,
        key_fields: &[&str],
    ) -> Result<Value, MappingError> {
        self.map_record_with_metadata_counted(
            stream_index,
            record_index,
            record,
            extracted_at,
            key_fields,
        )
        .map(|(mapped, _)| mapped)
    }

    /// [`map_record_with_metadata`](Self::map_record_with_metadata), and the names of the
    /// declared fields whose value was written as null (never a value).
    pub fn map_record_with_metadata_counted(
        &self,
        stream_index: usize,
        record_index: usize,
        record: &Value,
        extracted_at: chrono::DateTime<chrono::Utc>,
        key_fields: &[&str],
    ) -> Result<(Value, Vec<String>), MappingError> {
        self.map_record_metadata(
            stream_index,
            record_index,
            record,
            extracted_at,
            None,
            key_fields,
            None,
        )
    }

    /// [`map_record_with_metadata_counted`](Self::map_record_with_metadata_counted) for a record
    /// whose raw payload is `as_sent`: the text of the record before a normalization converted its
    /// values. The control values still derive from `record`, as without it.
    pub fn map_record_with_metadata_as_sent(
        &self,
        stream_index: usize,
        record_index: usize,
        record: &Value,
        extracted_at: chrono::DateTime<chrono::Utc>,
        key_fields: &[&str],
        as_sent: Option<&str>,
    ) -> Result<(Value, Vec<String>), MappingError> {
        self.map_record_metadata(
            stream_index,
            record_index,
            record,
            extracted_at,
            None,
            key_fields,
            as_sent,
        )
    }

    /// [`map_record_with_context_counted`](Self::map_record_with_context_counted) for a record
    /// whose raw payload is `as_sent`; see
    /// [`map_record_with_metadata_as_sent`](Self::map_record_with_metadata_as_sent).
    pub fn map_record_with_context_as_sent(
        &self,
        stream_index: usize,
        record_index: usize,
        record: &Value,
        context: &RecordContext,
        key_fields: &[&str],
        as_sent: Option<&str>,
    ) -> Result<(Value, Vec<String>), MappingError> {
        self.map_record_metadata(
            stream_index,
            record_index,
            record,
            context.extracted_at,
            Some(context),
            key_fields,
            as_sent,
        )
    }

    pub fn has_metadata(&self) -> bool {
        self.metadata_names.is_some()
    }

    /// Map a record with the control columns of the durable `context`.
    ///
    /// `record_index` is the absolute invocation ordinal, including any checkpoint
    /// offset already applied by the caller.
    pub fn map_record_with_context(
        &self,
        stream_index: usize,
        record_index: usize,
        record: &Value,
        context: &RecordContext,
        key_fields: &[&str],
    ) -> Result<Value, MappingError> {
        self.map_record_with_context_counted(
            stream_index,
            record_index,
            record,
            context,
            key_fields,
        )
        .map(|(mapped, _)| mapped)
    }

    /// [`map_record_with_context`](Self::map_record_with_context), and the names of the declared
    /// fields whose value was written as null (never a value).
    pub fn map_record_with_context_counted(
        &self,
        stream_index: usize,
        record_index: usize,
        record: &Value,
        context: &RecordContext,
        key_fields: &[&str],
    ) -> Result<(Value, Vec<String>), MappingError> {
        self.map_record_metadata(
            stream_index,
            record_index,
            record,
            context.extracted_at,
            Some(context),
            key_fields,
            None,
        )
    }

    /// `as_sent` is the text the raw payload holds in place of the record's own, when a
    /// normalization converted the record's values.
    #[allow(clippy::too_many_arguments)]
    fn map_record_metadata(
        &self,
        stream_index: usize,
        record_index: usize,
        record: &Value,
        extracted_at: chrono::DateTime<chrono::Utc>,
        context: Option<&RecordContext>,
        key_fields: &[&str],
        as_sent: Option<&str>,
    ) -> Result<(Value, Vec<String>), MappingError> {
        let Some(names) = &self.metadata_names else {
            return self
                .map_record(stream_index, record_index, record)
                .map(|mapped| (mapped, Vec::new()));
        };
        let canonical = lossless_json(record).map_err(|_| {
            MappingError::new(
                "RNL-MAPPING-PAYLOAD-INVALID",
                stream_index,
                record_index,
                "/",
            )
        })?;
        // The one derivation of the control values: the same function writes them for every
        // destination type.
        let values = ControlValues::derive(&RowInput {
            context,
            stream_index,
            record_index,
            canonical: &canonical,
            content_identity: self.content_identity,
            extracted_at,
            changes: &[],
        })?;
        let mut generated = Map::new();
        generated.insert(
            names.raw_id.clone(),
            Value::String(values.raw_id.to_string()),
        );
        generated.insert(
            names.generation_id.clone(),
            values.generation_id.map_or(Value::Null, Value::from),
        );
        generated.insert(
            names.extracted_at.clone(),
            Value::String(values.extracted_at_text()),
        );
        generated.insert(
            names.loaded_at.clone(),
            Value::String(values.loaded_at_text()),
        );
        generated.insert(names.meta.clone(), Value::String(values.meta));
        // Retain the original declared values too: lenient conversion may null them.
        generated.insert(
            PAYLOAD_FIELD.into(),
            Value::String(as_sent.map_or(canonical, str::to_owned)),
        );
        self.map_record_leniently(
            stream_index,
            record_index,
            record,
            generated,
            Some(key_fields),
        )
    }
}

/// The names of the control columns a pipeline's output carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetadataNames {
    pub raw_id: String,
    pub generation_id: String,
    pub extracted_at: String,
    pub loaded_at: String,
    pub meta: String,
}

pub use crate::output_contract::{
    COLUMN_PREFIX as RUNNEL_COLUMN_PREFIX, EXTRACTED_AT_COLUMN as RUNNEL_EXTRACTED_AT_COLUMN,
    GENERATION_ID_COLUMN as RUNNEL_GENERATION_ID_COLUMN,
    LOADED_AT_COLUMN as RUNNEL_LOADED_AT_COLUMN, META_COLUMN as RUNNEL_META_COLUMN,
    RAW_ID_COLUMN as RUNNEL_RAW_ID_COLUMN,
};

/// The mapping policy text of an output with control columns: the shared policy, then the
/// control-column policy. The control-column policy stays last, because `schema_document_bytes`
/// recognizes a document by that suffix.
pub(super) fn identity_policy(mapping_policy: &str) -> String {
    format!("{mapping_policy};{METADATA_POLICY}")
}

impl Default for MetadataNames {
    fn default() -> Self {
        Self::new()
    }
}

impl MetadataNames {
    pub fn new() -> Self {
        Self {
            raw_id: RUNNEL_RAW_ID_COLUMN.to_owned(),
            generation_id: RUNNEL_GENERATION_ID_COLUMN.to_owned(),
            extracted_at: RUNNEL_EXTRACTED_AT_COLUMN.to_owned(),
            loaded_at: RUNNEL_LOADED_AT_COLUMN.to_owned(),
            meta: RUNNEL_META_COLUMN.to_owned(),
        }
    }

    pub fn all(&self) -> Vec<&str> {
        [
            Some(self.raw_id.as_str()),
            Some(self.generation_id.as_str()),
            Some(self.extracted_at.as_str()),
            Some(self.loaded_at.as_str()),
            Some(self.meta.as_str()),
        ]
        .into_iter()
        .flatten()
        .collect()
    }

    pub fn required(&self) -> Vec<&str> {
        [
            Some(self.raw_id.as_str()),
            Some(self.extracted_at.as_str()),
            Some(self.loaded_at.as_str()),
            Some(self.meta.as_str()),
        ]
        .into_iter()
        .flatten()
        .collect()
    }

    pub fn properties(&self) -> Vec<(String, Value)> {
        vec![
            (self.raw_id.clone(), serde_json::json!({"type":"string"})),
            (
                self.generation_id.clone(),
                serde_json::json!({"type":["integer","null"]}),
            ),
            (
                self.extracted_at.clone(),
                serde_json::json!({"type":"string","format":"date-time"}),
            ),
            (
                self.loaded_at.clone(),
                serde_json::json!({"type":"string","format":"date-time"}),
            ),
            (self.meta.clone(), serde_json::json!({"type":"string"})),
        ]
    }

    pub fn format_properties(&self) -> Vec<(String, Value)> {
        self.properties()
            .into_iter()
            .map(|(name, property)| {
                let format_property = if name == self.generation_id {
                    serde_json::json!({"type":"integer","nullable":true})
                } else {
                    property
                };
                (name, format_property)
            })
            .collect()
    }
}

#[cfg(test)]
#[path = "../../tests/unit/mapping/metadata/tests.rs"]
mod tests;
