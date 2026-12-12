//! The Arrow types a result leaves Runnel Transform with.
//!
//! DataFusion may compute a string function (`substr`, `trim`, `lower`, a CASE over strings) as a
//! string view, and a cast may give a large string. A destination column that is declared `string`
//! is `Utf8`, and one that is declared binary is `Binary`, so a view or a large variant would fail the
//! caller's schema check on a type the SQL author cannot see. Every result is therefore handed back
//! with `Utf8View` and `LargeUtf8` as `Utf8`, and `BinaryView` and `LargeBinary` as `Binary`, also
//! inside lists and structs. Nothing else changes, and the values are the same.

use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};

fn normal_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
        DataType::BinaryView | DataType::LargeBinary => DataType::Binary,
        DataType::List(field) => DataType::List(normal_field(field)),
        DataType::LargeList(field) => DataType::LargeList(normal_field(field)),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(normal_field(field), *size),
        DataType::Struct(fields) => DataType::Struct(normal_fields(fields)),
        other => other.clone(),
    }
}

fn normal_field(field: &Arc<Field>) -> Arc<Field> {
    let data_type = normal_type(field.data_type());
    if &data_type == field.data_type() {
        return Arc::clone(field);
    }
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}

fn normal_fields(fields: &Fields) -> Fields {
    fields.iter().map(normal_field).collect()
}

/// The schema with every view and large string or binary type made plain.
pub(crate) fn normal_schema(schema: &SchemaRef) -> SchemaRef {
    let fields = normal_fields(schema.fields());
    if &fields == schema.fields() {
        return Arc::clone(schema);
    }
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// The batch with its columns cast to [`normal_schema`]. A batch that has no such type is returned as
/// it is.
pub(crate) fn normal_batch(batch: RecordBatch) -> Result<RecordBatch, arrow::error::ArrowError> {
    let schema = normal_schema(&batch.schema());
    if schema == batch.schema() {
        return Ok(batch);
    }
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| {
            if column.data_type() == field.data_type() {
                Ok(Arc::clone(column))
            } else {
                cast(column, field.data_type())
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(schema, columns)
}
