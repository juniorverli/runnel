use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, RecordBatch,
    Time64MicrosecondArray, TimestampMicrosecondArray, builder::StringBuilder,
};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use runnel_core::execution::ExecutionError;
use serde_json::Value;
use std::sync::Arc;

use super::decimal;
use super::iceberg::IcebergFieldIds;
use super::{exact_number_as_f64, parse_date, parse_time, parse_timestamp, required_fields};

#[derive(Clone, Copy)]
enum ParquetType {
    Boolean,
    Integer,
    Number,
    /// An exact `number` column: its precision and scale.
    Decimal {
        precision: u8,
        scale: u8,
    },
    String,
    Date,
    Time,
    Timestamp,
}

#[derive(Clone)]
pub(super) struct ParquetField {
    name: String,
    kind: ParquetType,
    required: bool,
}

/// The Arrow schema of a Parquet part and the typed fields its records fill.
#[derive(Clone)]
pub(super) struct ParquetColumns {
    pub(super) schema: Arc<ArrowSchema>,
    pub(super) fields: Vec<ParquetField>,
}

pub(super) fn parquet_columns(json_schema: &Value) -> Result<ParquetColumns, ExecutionError> {
    columns(json_schema, false)
}

/// The same columns with Iceberg field IDs. Only an Iceberg destination writes them: the IDs grow
/// the footer, and the committed-object reader bounds footers by their size.
pub(super) fn iceberg_parquet_columns(
    json_schema: &Value,
) -> Result<ParquetColumns, ExecutionError> {
    columns(json_schema, true)
}

fn columns(json_schema: &Value, field_ids: bool) -> Result<ParquetColumns, ExecutionError> {
    let fields = parquet_fields(json_schema)?;
    let with_id = |field: Field, index: usize| {
        if field_ids {
            with_field_id(field, (index as i64) + 1)
        } else {
            field
        }
    };
    let schema = Arc::new(ArrowSchema::new(
        fields
            .iter()
            .enumerate()
            .map(|(index, field)| {
                with_id(
                    Field::new(&field.name, parquet_data_type(field.kind), !field.required),
                    index,
                )
            })
            .chain(std::iter::once(with_id(
                Field::new(
                    runnel_core::output_contract::PAYLOAD_COLUMN,
                    DataType::Utf8,
                    false,
                ),
                fields.len(),
            )))
            .collect::<Vec<_>>(),
    ));
    Ok(ParquetColumns { schema, fields })
}

/// Field IDs are positional: column `index` is field `index + 1`, and `_runnel_record_json` follows the
/// schema's properties. Iceberg matches Parquet columns to table fields by these IDs.
fn with_field_id(field: Field, id: i64) -> Field {
    field.with_metadata(std::collections::HashMap::from([(
        "PARQUET:field_id".to_string(),
        id.to_string(),
    )]))
}

/// Give an existing column set its Iceberg field IDs by column name, in column order. A column the
/// table already has keeps its ID; a new column gets the next unused one.
pub(super) fn add_field_ids(columns: &mut ParquetColumns, ids: &mut IcebergFieldIds) {
    let fields: Vec<Field> = columns
        .schema
        .fields()
        .iter()
        .map(|field| with_field_id(field.as_ref().clone(), ids.assign(field.name())))
        .collect();
    columns.schema = Arc::new(ArrowSchema::new(fields));
}

/// The Iceberg type and nullability of every column of the Parquet schema, in field-ID order.
pub(super) fn iceberg_columns(
    json_schema: &Value,
) -> Result<Vec<(String, bool, String)>, ExecutionError> {
    let fields = parquet_fields(json_schema)?;
    let mut columns: Vec<(String, bool, String)> = fields
        .iter()
        .map(|field| (iceberg_type(field.kind), field.required, field.name.clone()))
        .collect();
    columns.push((
        "string".to_string(),
        true,
        runnel_core::output_contract::PAYLOAD_COLUMN.to_string(),
    ));
    Ok(columns)
}

/// The Iceberg spelling of a type: `decimal(p,s)` takes no space after the comma.
fn iceberg_type(kind: ParquetType) -> String {
    match kind {
        ParquetType::Boolean => "boolean".into(),
        ParquetType::Integer => "long".into(),
        ParquetType::Number => "double".into(),
        ParquetType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
        ParquetType::String => "string".into(),
        ParquetType::Date => "date".into(),
        ParquetType::Time => "time".into(),
        ParquetType::Timestamp => "timestamptz".into(),
    }
}

fn parquet_fields(schema: &Value) -> Result<Vec<ParquetField>, ExecutionError> {
    let object = schema.as_object().ok_or(ExecutionError::Configuration)?;
    if object.get("type").and_then(Value::as_str) != Some("object") {
        return Err(ExecutionError::Configuration);
    }
    let empty = serde_json::Map::new();
    let properties = match object.get("properties") {
        None => &empty,
        Some(Value::Object(properties)) => properties,
        Some(_) => return Err(ExecutionError::Configuration),
    };
    let required = required_fields(object, properties)?;
    properties
        .iter()
        .map(|(name, property)| {
            if name == runnel_core::output_contract::PAYLOAD_COLUMN {
                return Err(ExecutionError::Configuration);
            }
            // The mapper's rule for a scalar and for null, so that the schema a pipeline
            // declares and the format schema the mapper compiles give the same columns.
            let (scalar, nullable) = runnel_core::mapping::declared_scalar(schema, property)
                .ok_or(ExecutionError::Configuration)?;
            let kind = match scalar.as_str() {
                "boolean" => ParquetType::Boolean,
                "integer" => ParquetType::Integer,
                "number" => match decimal::property_shape(property)? {
                    Some((precision, scale)) => ParquetType::Decimal { precision, scale },
                    None => ParquetType::Number,
                },
                "string" => match property.get("format").and_then(Value::as_str) {
                    Some("date") => ParquetType::Date,
                    Some("time") => ParquetType::Time,
                    Some("date-time") => ParquetType::Timestamp,
                    _ => ParquetType::String,
                },
                _ => return Err(ExecutionError::Configuration),
            };
            Ok(ParquetField {
                name: name.clone(),
                kind,
                required: required.contains(name) && !nullable,
            })
        })
        .collect()
}

fn parquet_data_type(kind: ParquetType) -> DataType {
    match kind {
        ParquetType::Boolean => DataType::Boolean,
        ParquetType::Integer => DataType::Int64,
        ParquetType::Number => DataType::Float64,
        // The shape was validated when the field was read: its scale is at most 38.
        ParquetType::Decimal { precision, scale } => DataType::Decimal128(precision, scale as i8),
        ParquetType::String => DataType::Utf8,
        ParquetType::Date => DataType::Date32,
        ParquetType::Time => DataType::Time64(arrow_schema::TimeUnit::Microsecond),
        ParquetType::Timestamp => {
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into()))
        }
    }
}

/// The columns a pipeline declares for one table, as Arrow fields: the scalar columns of its
/// JSON schema in declared order, without the `_runnel_record_json` column the writer adds. With
/// `iceberg`, each field carries the positional Iceberg field ID the Iceberg writer starts from.
pub fn declared_table_schema(
    json_schema: &Value,
    iceberg: bool,
) -> Result<Arc<ArrowSchema>, ExecutionError> {
    let columns = columns(json_schema, iceberg)?;
    let fields: Vec<_> = columns
        .schema
        .fields()
        .iter()
        .filter(|field| field.name() != runnel_core::output_contract::PAYLOAD_COLUMN)
        .cloned()
        .collect();
    Ok(Arc::new(ArrowSchema::new(fields)))
}

/// Arrow columns for rows decoded from a committed view. `format_schema` is the physical schema
/// of the view's objects (the mapper's), which every decoded row fills, `_runnel_record_json` included.
pub fn physical_records_batch(
    format_schema: &Value,
    records: &[Value],
) -> Result<RecordBatch, ExecutionError> {
    let columns = parquet_columns(format_schema)?;
    parquet_batch(&columns.schema, &columns.fields, records)
}

/// Encode a zero-row Parquet file with the physical schema `format_schema` and `compression`,
/// carrying deterministic pipeline and stream metadata.
pub fn encode_empty_parquet(
    format_schema: &Value,
    compression: runnel_core::execution::Compression,
    pipeline_id: &str,
    stream_index: usize,
) -> Result<Vec<u8>, ExecutionError> {
    let columns = parquet_columns(format_schema)?;
    let codec = super::format_sink::parquet_codec(compression)?;
    let mut builder = parquet::file::properties::WriterProperties::builder()
        .set_compression(codec)
        .set_key_value_metadata(Some(vec![
            parquet::file::metadata::KeyValue::new(
                "runnel.pipeline_id".into(),
                pipeline_id.to_owned(),
            ),
            parquet::file::metadata::KeyValue::new(
                "runnel.stream_index".into(),
                stream_index.to_string(),
            ),
            parquet::file::metadata::KeyValue::new("runnel.empty_part".into(), "true".to_owned()),
            parquet::file::metadata::KeyValue::new(
                runnel_core::output_contract::VERSION_METADATA_KEY.into(),
                runnel_core::output_contract::CONTRACT_VERSION.to_string(),
            ),
        ]));
    for column in super::format_sink::PARQUET_NO_DICTIONARY_COLUMNS {
        builder = builder
            .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from(column), false);
    }
    let writer = parquet::arrow::arrow_writer::ArrowWriter::try_new(
        Vec::new(),
        Arc::clone(&columns.schema),
        Some(builder.build()),
    )
    .map_err(|_| ExecutionError::Sink)?;
    writer.into_inner().map_err(|_| ExecutionError::Sink)
}

pub(super) fn parquet_batch(
    schema: &Arc<ArrowSchema>,
    fields: &[ParquetField],
    records: &[Value],
) -> Result<RecordBatch, ExecutionError> {
    let mut columns: Vec<ArrayRef> = fields
        .iter()
        .map(|field| parquet_column(field, records))
        .collect::<Result<_, _>>()?;
    let mut payloads = StringBuilder::with_capacity(records.len(), 0);
    for record in records {
        let payload = record
            .get(runnel_core::output_contract::PAYLOAD_COLUMN)
            .and_then(Value::as_str)
            .ok_or(ExecutionError::Sink)?;
        payloads.append_value(payload);
    }
    columns.push(Arc::new(payloads.finish()));
    RecordBatch::try_new(Arc::clone(schema), columns).map_err(|_| ExecutionError::Sink)
}

fn parquet_column(field: &ParquetField, records: &[Value]) -> Result<ArrayRef, ExecutionError> {
    match field.kind {
        ParquetType::Boolean => Ok(Arc::new(BooleanArray::from(
            records
                .iter()
                .map(|record| {
                    parquet_value(record, field).and_then(|value| match value {
                        Some(value) => value.as_bool().map(Some).ok_or(ExecutionError::Sink),
                        None => Ok(None),
                    })
                })
                .collect::<Result<Vec<_>, _>>()?,
        ))),
        ParquetType::Integer => Ok(Arc::new(Int64Array::from(
            records
                .iter()
                .map(|record| {
                    parquet_value(record, field).and_then(|value| match value {
                        Some(value) => value.as_i64().map(Some).ok_or(ExecutionError::Sink),
                        None => Ok(None),
                    })
                })
                .collect::<Result<Vec<_>, _>>()?,
        ))),
        ParquetType::Number => Ok(Arc::new(Float64Array::from(
            records
                .iter()
                .map(|record| {
                    parquet_value(record, field).and_then(|value| match value {
                        Some(Value::Number(value)) => exact_number_as_f64(value)
                            .map(Some)
                            .ok_or(ExecutionError::Sink),
                        Some(_) => Err(ExecutionError::Sink),
                        None => Ok(None),
                    })
                })
                .collect::<Result<Vec<_>, _>>()?,
        ))),
        ParquetType::Decimal { precision, scale } => {
            let values = records
                .iter()
                .map(|record| {
                    parquet_value(record, field).and_then(|value| match value {
                        Some(Value::Number(value)) => {
                            decimal::to_unscaled(&value.to_string(), precision, scale)
                                .map(Some)
                                .map_err(|_| ExecutionError::Sink)
                        }
                        Some(_) => Err(ExecutionError::Sink),
                        None => Ok(None),
                    })
                })
                .collect::<Result<Vec<Option<i128>>, _>>()?;
            let array = Decimal128Array::from(values)
                .with_precision_and_scale(precision, scale as i8)
                .map_err(|_| ExecutionError::Sink)?;
            Ok(Arc::new(array))
        }
        ParquetType::String => {
            let mut strings = StringBuilder::with_capacity(records.len(), 0);
            for record in records {
                match parquet_value(record, field)? {
                    Some(value) => {
                        strings.append_value(value.as_str().ok_or(ExecutionError::Sink)?)
                    }
                    None => strings.append_null(),
                }
            }
            Ok(Arc::new(strings.finish()))
        }
        ParquetType::Date => Ok(Arc::new(Date32Array::from(
            records
                .iter()
                .map(|record| {
                    parquet_value(record, field).and_then(|value| match value {
                        Some(Value::String(value)) => {
                            parse_date(value).map(Some).ok_or(ExecutionError::Sink)
                        }
                        Some(_) => Err(ExecutionError::Sink),
                        None => Ok(None),
                    })
                })
                .collect::<Result<Vec<_>, _>>()?,
        ))),
        ParquetType::Time => Ok(Arc::new(Time64MicrosecondArray::from(
            records
                .iter()
                .map(|record| {
                    parquet_value(record, field).and_then(|value| match value {
                        Some(Value::String(value)) => {
                            parse_time(value).map(Some).ok_or(ExecutionError::Sink)
                        }
                        Some(_) => Err(ExecutionError::Sink),
                        None => Ok(None),
                    })
                })
                .collect::<Result<Vec<_>, _>>()?,
        ))),
        ParquetType::Timestamp => Ok(Arc::new(
            TimestampMicrosecondArray::from(
                records
                    .iter()
                    .map(|record| {
                        parquet_value(record, field).and_then(|value| match value {
                            Some(Value::String(value)) => {
                                parse_timestamp(value).map(Some).ok_or(ExecutionError::Sink)
                            }
                            Some(_) => Err(ExecutionError::Sink),
                            None => Ok(None),
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            )
            .with_timezone("UTC"),
        )),
    }
}

fn parquet_value<'a>(
    record: &'a Value,
    field: &ParquetField,
) -> Result<Option<&'a Value>, ExecutionError> {
    let object = record.as_object().ok_or(ExecutionError::Sink)?;
    match object.get(&field.name) {
        Some(Value::Null) if !field.required => Ok(None),
        Some(value) => Ok(Some(value)),
        None if !field.required => Ok(None),
        None => Err(ExecutionError::Sink),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::StringArray;
    use serde_json::json;

    #[test]
    fn string_columns_preserve_nulls_and_payload_bytes() {
        let columns = parquet_columns(&json!({
            "type": "object",
            "properties": {"name": {"type": "string"}}
        }))
        .unwrap();
        let rows = [
            json!({"name": "é", "_runnel_record_json": "{\"id\":1}"}),
            json!({"name": null, "_runnel_record_json": "{}"}),
            json!({"_runnel_record_json": ""}),
        ];
        let batch = parquet_batch(&columns.schema, &columns.fields, &rows).unwrap();
        let names = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let payloads = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        assert_eq!(names.iter().collect::<Vec<_>>(), [Some("é"), None, None]);
        assert_eq!(
            payloads.iter().collect::<Vec<_>>(),
            [Some("{\"id\":1}"), Some("{}"), Some("")]
        );
    }

    #[test]
    fn string_columns_refuse_invalid_values_and_missing_required_fields() {
        let columns = parquet_columns(&json!({
            "type": "object",
            "properties": {"name": {"type": "string"}},
            "required": ["name"]
        }))
        .unwrap();
        for row in [
            json!({"name": 1, "_runnel_record_json": "{}"}),
            json!({"_runnel_record_json": "{}"}),
            json!({"name": "valid", "_runnel_record_json": null}),
            json!({"name": "valid"}),
        ] {
            assert!(matches!(
                parquet_batch(&columns.schema, &columns.fields, &[row]),
                Err(ExecutionError::Sink)
            ));
        }
    }
}
