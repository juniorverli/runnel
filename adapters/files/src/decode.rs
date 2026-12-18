//! One Parquet object to Arrow batches, under the run's budget, with one schema per stream.
//!
//! Writers of the same table spell the same column in several physical ways: a dictionary or plain
//! strings, `Utf8` or `LargeUtf8` or a string view, field IDs or none, required or optional. The
//! relation the SQL reads has one schema, so each column is normalized to its plain type (a dictionary
//! to its values, any string to `Utf8`, any binary to `Binary`) and field metadata is dropped. Objects of
//! one stream in one run must then have the same column names with the same normalized types, in any
//! order; the first object read sets them, and whether each column may be null. A later object may
//! declare a column optional that the first declared required, as long as it holds no null in it.
//!
//! A stream that declares its columns skips that discovery: [`decode_declared`] checks each object
//! against the declaration, whatever the other objects hold, and gives the projection onto it.

use std::sync::Arc;

use arrow::array::{ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveArray, RecordBatch};
use arrow::compute::CastOptions;
use arrow::datatypes::{
    DataType, Field, Int8Type, Int16Type, Int32Type, Int64Type, Schema, SchemaRef, TimeUnit,
    TimestampMicrosecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::columns::Declared;

/// Rows decoded in one batch.
const BATCH_ROWS: usize = 8_192;

/// What decoding one object may take: its bytes, its rows and the memory of its batches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodeBudget {
    pub max_bytes: usize,
    pub max_records: usize,
    pub memory_bytes: usize,
}

/// Why an object did not decode.
#[derive(Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// Over the object's byte, row or memory budget.
    Budget,
    /// Not a Parquet object this reader can decode.
    Unreadable,
    /// Its columns are not the stream's.
    Mismatch(String),
}

/// The plain type of a column: a dictionary is its values, any string is `Utf8`, any binary is
/// `Binary`. Nested types keep their own children.
fn plain_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Dictionary(_, values) => plain_type(values),
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::LargeBinary | DataType::BinaryView => DataType::Binary,
        other => other.clone(),
    }
}

/// The normalized schema of an object's schema.
pub fn normalized(schema: &Schema) -> SchemaRef {
    Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|field| {
                Field::new(
                    field.name(),
                    plain_type(field.data_type()),
                    field.is_nullable(),
                )
            })
            .collect::<Vec<_>>(),
    ))
}

/// The first difference between an object's normalized schema and the stream's, named by column.
pub(crate) fn difference(object: &Schema, stream: &Schema) -> Option<String> {
    for field in stream.fields() {
        match object.field_with_name(field.name()) {
            Err(_) => return Some(format!("column {} is missing", field.name())),
            Ok(found) if found.data_type() != field.data_type() => {
                return Some(format!(
                    "column {} is {} where the stream has {}",
                    field.name(),
                    found.data_type(),
                    field.data_type()
                ));
            }
            Ok(_) => {}
        }
    }
    object
        .fields()
        .iter()
        .find(|field| stream.field_with_name(field.name()).is_err())
        .map(|field| format!("column {} is not in the stream", field.name()))
}

/// The first difference between an object's normalized schema and the declared columns, named by
/// column, with the declared type and the type found (or that the column is missing).
pub(crate) fn declared_difference(object: &Schema, declared: &Declared) -> Option<String> {
    declared.columns.iter().find_map(|column| {
        let wanted = column.column_type;
        match object.field_with_name(&column.name) {
            Err(_) => Some(format!(
                "column {} is missing where the declared type is {}",
                column.name,
                wanted.name()
            )),
            Ok(found) if !wanted.accepts(found.data_type()) => Some(format!(
                "column {} is {} where the declared type is {}",
                column.name,
                found.data_type(),
                wanted.name()
            )),
            Ok(_) => None,
        }
    })
}

/// The reader of one object's bytes (a [`Reader`]), the rows its footer counts and the bytes held,
/// under the object's budget.
type Opened = (Reader, usize, usize);

/// The reader of one Parquet object held in memory.
type Reader = ParquetRecordBatchReaderBuilder<bytes::Bytes>;

fn open(bytes: Vec<u8>, budget: DecodeBudget) -> Result<Opened, DecodeError> {
    if bytes.len() > budget.max_bytes {
        return Err(DecodeError::Budget);
    }
    let held = bytes.len();
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .map_err(|_| DecodeError::Unreadable)?;
    let rows = usize::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| DecodeError::Unreadable)?;
    if rows > budget.max_records {
        return Err(DecodeError::Budget);
    }
    Ok((builder, rows, held))
}

/// The batches of one Parquet object, each normalized to `stream` (the stream's schema, when an
/// earlier object set it) or to the object's own normalized schema, which is returned.
pub fn decode(
    bytes: Vec<u8>,
    stream: Option<&SchemaRef>,
    budget: DecodeBudget,
) -> Result<(SchemaRef, Vec<RecordBatch>), DecodeError> {
    let (builder, rows, held) = open(bytes, budget)?;
    let object = normalized(builder.schema());
    let schema = match stream {
        Some(stream) => {
            if let Some(difference) = difference(&object, stream) {
                return Err(DecodeError::Mismatch(difference));
            }
            stream.clone()
        }
        None => object,
    };
    let required = "the stream's first object declares it required";
    let batches = read(
        builder,
        rows,
        held,
        &schema,
        &CastOptions::default(),
        required,
        budget,
    )?;
    Ok((schema, batches))
}

/// The batches of one Parquet object projected onto the declared columns: each declared column cast
/// to its declared type, in the declared order, and no other column. The object must hold every
/// declared column with a type the declaration accepts, and no null in a column declared required.
pub fn decode_declared(
    bytes: Vec<u8>,
    declared: &Declared,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    let (builder, rows, held) = open(bytes, budget)?;
    let object = builder.schema().clone();
    if let Some(difference) = declared_difference(&normalized(&object), declared) {
        return Err(DecodeError::Mismatch(difference));
    }
    // Only the declared columns are decoded: the others cost neither time nor memory.
    let roots = declared
        .columns
        .iter()
        .filter_map(|column| object.index_of(&column.name).ok());
    let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
    let builder = builder.with_projection(mask);
    // A widening is exact, so a value that does not convert (a timestamp past the range of
    // microseconds) fails the object and is never turned into a null.
    let exact = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let required = "the document declares it nullable: false";
    read(
        builder,
        rows,
        held,
        &declared.schema,
        &exact,
        required,
        budget,
    )
}

/// Reads the batches of `builder`, each conformed to `schema`, within the budget.
fn read(
    builder: Reader,
    rows: usize,
    held: usize,
    schema: &SchemaRef,
    cast: &CastOptions,
    required: &str,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    let reader = builder
        .with_batch_size(BATCH_ROWS)
        .build()
        .map_err(|_| DecodeError::Unreadable)?;
    let mut batches = Vec::new();
    let mut memory = held;
    let mut decoded = 0_usize;
    for batch in reader {
        let batch = conform(
            &batch.map_err(|_| DecodeError::Unreadable)?,
            schema,
            cast,
            required,
        )?;
        decoded = decoded.saturating_add(batch.num_rows());
        memory = memory.saturating_add(batch.get_array_memory_size());
        if decoded > budget.max_records || memory > budget.memory_bytes {
            return Err(DecodeError::Budget);
        }
        batches.push(batch);
    }
    if decoded != rows {
        return Err(DecodeError::Unreadable);
    }
    Ok(batches)
}

/// `column` as `to`. A timestamp without a zone becomes a UTC microsecond timestamp by changing its
/// unit and then its label, as the declaration reads it as UTC: Arrow's own cast from a zoneless
/// timestamp to a named zone needs the time zone database, which this build does not carry.
fn cast_column(
    column: &ArrayRef,
    to: &DataType,
    options: &CastOptions,
) -> Result<ArrayRef, arrow::error::ArrowError> {
    if let (DataType::Timestamp(_, None), DataType::Timestamp(TimeUnit::Microsecond, Some(zone))) =
        (column.data_type(), to)
    {
        let naive = arrow::compute::cast_with_options(
            column,
            &DataType::Timestamp(TimeUnit::Microsecond, None),
            options,
        )?;
        let labelled = naive
            .as_primitive::<TimestampMicrosecondType>()
            .clone()
            .with_timezone(zone.clone());
        return Ok(Arc::new(labelled));
    }
    arrow::compute::cast_with_options(column, to, options)
}

/// The integers a binary64 holds exactly: those of magnitude 2^53 and below.
const EXACT_INTEGER_LIMIT: i128 = 1 << 53;

/// Whether `column` is an integer column with a value a binary64 cannot hold exactly. A widening
/// to `number` must not round, so a value past the limit stops the object, as a timestamp past the
/// range of microseconds does; it is never turned into a nearby number.
fn integer_beyond_exact(column: &ArrayRef) -> bool {
    fn beyond<T: ArrowPrimitiveType>(array: &PrimitiveArray<T>) -> bool
    where
        T::Native: Into<i128>,
    {
        array.iter().flatten().any(|value| {
            let value: i128 = value.into();
            !(-EXACT_INTEGER_LIMIT..=EXACT_INTEGER_LIMIT).contains(&value)
        })
    }
    match column.data_type() {
        DataType::Int8 => beyond(column.as_primitive::<Int8Type>()),
        DataType::Int16 => beyond(column.as_primitive::<Int16Type>()),
        DataType::Int32 => beyond(column.as_primitive::<Int32Type>()),
        DataType::Int64 => beyond(column.as_primitive::<Int64Type>()),
        DataType::UInt8 => beyond(column.as_primitive::<UInt8Type>()),
        DataType::UInt16 => beyond(column.as_primitive::<UInt16Type>()),
        DataType::UInt32 => beyond(column.as_primitive::<UInt32Type>()),
        DataType::UInt64 => beyond(column.as_primitive::<UInt64Type>()),
        _ => false,
    }
}

/// `batch` with the columns of `schema`, in its order, each cast to its plain type. A null in a
/// column `schema` requires is a mismatch that says `required` is why.
fn conform(
    batch: &RecordBatch,
    schema: &SchemaRef,
    cast: &CastOptions,
    required: &str,
) -> Result<RecordBatch, DecodeError> {
    let columns = schema
        .fields()
        .iter()
        .map(|field| {
            let column = batch.column_by_name(field.name()).ok_or_else(|| {
                DecodeError::Mismatch(format!("column {} is missing", field.name()))
            })?;
            if !field.is_nullable() && column.null_count() > 0 {
                return Err(DecodeError::Mismatch(format!(
                    "column {} holds a null where {required}",
                    field.name()
                )));
            }
            if field.data_type() == &DataType::Float64 && integer_beyond_exact(column) {
                return Err(DecodeError::Mismatch(format!(
                    "column {} holds an integer beyond 2^53 where the declared type is number, \
                     which a number cannot hold without rounding",
                    field.name()
                )));
            }
            if column.data_type() == field.data_type() {
                Ok(column.clone())
            } else {
                cast_column(column, field.data_type(), cast).map_err(|_| DecodeError::Unreadable)
            }
        })
        .collect::<Result<Vec<ArrayRef>, _>>()?;
    RecordBatch::try_new_with_options(
        schema.clone(),
        columns,
        &arrow::array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|_| DecodeError::Unreadable)
}

/// `batch` with the columns of `schema`, in its order, each cast to its plain type. A null in a
/// column `schema` requires is a mismatch that says `required` is why.
pub(crate) fn conform_batch(
    batch: &RecordBatch,
    schema: &SchemaRef,
    cast: &CastOptions,
    required: &str,
) -> Result<RecordBatch, DecodeError> {
    conform(batch, schema, cast, required)
}

/// Decodes one object of `format` into normalized Arrow batches.
pub fn decode_format(
    format: crate::format::Format,
    bytes: Vec<u8>,
    stream: Option<&SchemaRef>,
    options: &crate::format::FormatOptions,
    budget: DecodeBudget,
) -> Result<(SchemaRef, Vec<RecordBatch>), DecodeError> {
    match format {
        crate::format::Format::Parquet => decode(bytes, stream, budget),
        crate::format::Format::Csv => crate::decode_csv::decode_csv(bytes, stream, options, budget),
        crate::format::Format::Json | crate::format::Format::Jsonl => {
            crate::decode_json::decode_json(bytes, stream, budget)
        }
        crate::format::Format::Avro => crate::decode_avro::decode_avro(bytes, stream, budget),
        crate::format::Format::Orc => crate::decode_orc::decode_orc(bytes, stream, budget),
        crate::format::Format::Xlsx => {
            crate::decode_xlsx::decode_xlsx(bytes, stream, options, budget)
        }
    }
}

/// Decodes one object of `format` projected onto the stream's declared columns.
pub fn decode_declared_format(
    format: crate::format::Format,
    bytes: Vec<u8>,
    declared: &Declared,
    options: &crate::format::FormatOptions,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    match format {
        crate::format::Format::Parquet => decode_declared(bytes, declared, budget),
        crate::format::Format::Csv => {
            crate::decode_csv::decode_csv_declared(bytes, declared, options, budget)
        }
        crate::format::Format::Json | crate::format::Format::Jsonl => {
            crate::decode_json::decode_json_declared(bytes, declared, budget)
        }
        crate::format::Format::Avro => {
            crate::decode_avro::decode_avro_declared(bytes, declared, budget)
        }
        crate::format::Format::Orc => {
            crate::decode_orc::decode_orc_declared(bytes, declared, budget)
        }
        crate::format::Format::Xlsx => {
            crate::decode_xlsx::decode_xlsx_declared(bytes, declared, options, budget)
        }
    }
}

/// The schema as bytes a later run reads back: an Arrow IPC stream with no batch.
pub fn schema_bytes(schema: &SchemaRef) -> Option<Vec<u8>> {
    let mut writer = arrow::ipc::writer::StreamWriter::try_new(Vec::new(), schema).ok()?;
    writer.finish().ok()?;
    writer.into_inner().ok()
}

/// The schema [`schema_bytes`] wrote.
pub fn schema_from_bytes(bytes: &[u8]) -> Option<SchemaRef> {
    arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
        .ok()
        .map(|reader| reader.schema())
}
