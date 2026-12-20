//! One string column of a committed part, read by projection: the values of `_runnel_file_path`
//! that the files collectors compare against what is stored. Only that column is decoded; the
//! other columns of a Parquet file are never read, and an Avro file is resolved against a reader
//! schema that holds the one field, so the others are skipped without being built.
use apache_avro::Schema;
use arrow_array::{Array, LargeStringArray, StringArray};
use arrow_schema::DataType;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::json;

/// Rows per decoded batch; bounds what one read holds beside the file itself.
const BATCH_ROWS: usize = 4_096;
const AVRO_EXTENSION: &str = ".avro";
const PARQUET_EXTENSION: &str = ".parquet";
const CSV_EXTENSION: &str = ".csv";
const ORC_EXTENSION: &str = ".orc";
const JSONL_EXTENSION: &str = ".jsonl";

/// Why a column could not be read. No variant carries a value of the data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnError {
    /// The object's name ends in none of `.avro`, `.parquet`, `.csv`, `.orc` and `.jsonl`.
    UnknownFormat,
    /// The bytes are not a readable file of that format.
    Unreadable,
    /// The column exists with a type other than a string.
    NotText,
}

/// The non-null values of the string column `column` of one Avro, Parquet, CSV, ORC or JSON Lines
/// part, chosen by the ending of `name`, in row order. A file without the column holds no values:
/// it returns an empty list. A column of another type is an error, never skipped, because a caller
/// that deletes what no value names must not treat an unreadable column as empty. A CSV part has no
/// types, so its column is read as text (see [`csv_values`]); a JSON Lines part has the types of
/// JSON, so a string is a value, `null` is none and any other value is not text (see
/// [`jsonl_values`]).
pub fn string_column_values(
    name: &str,
    bytes: &[u8],
    column: &str,
) -> Result<Vec<String>, ColumnError> {
    if name.ends_with(PARQUET_EXTENSION) {
        parquet_values(bytes, column)
    } else if name.ends_with(AVRO_EXTENSION) {
        avro_values(bytes, column)
    } else if name.ends_with(CSV_EXTENSION) {
        csv_values(bytes, column)
    } else if name.ends_with(ORC_EXTENSION) {
        orc_values(bytes, column)
    } else if name.ends_with(JSONL_EXTENSION) {
        jsonl_values(bytes, column)
    } else {
        Err(ColumnError::UnknownFormat)
    }
}

/// The object names one committed part's file columns reference, in row order: each
/// `_runnel_file_path` value, then the `path` of each element of each `_runnel_files` list. A list
/// that is not a JSON array of objects is an error, never empty, for the same reason as a column of
/// another type.
pub fn file_reference_values(name: &str, bytes: &[u8]) -> Result<Vec<String>, ColumnError> {
    use runnel_core::mapping::file_columns::{FILE_LIST_COLUMN, FILE_PATH_COLUMN};
    let mut paths = string_column_values(name, bytes, FILE_PATH_COLUMN)?;
    for text in string_column_values(name, bytes, FILE_LIST_COLUMN)? {
        let serde_json::Value::Array(elements) =
            serde_json::from_str(&text).map_err(|_| ColumnError::Unreadable)?
        else {
            return Err(ColumnError::Unreadable);
        };
        for element in elements {
            let serde_json::Value::Object(object) = element else {
                return Err(ColumnError::Unreadable);
            };
            if let Some(path) = object.get("path").and_then(serde_json::Value::as_str) {
                paths.push(path.to_owned());
            }
        }
    }
    Ok(paths)
}

/// The values of the string column `column` of one ORC part, in row order. Every batch is read, so
/// a damaged file is an error even when the column is absent; an absent column holds no values.
fn orc_values(bytes: &[u8], column: &str) -> Result<Vec<String>, ColumnError> {
    let builder =
        orc_rust::arrow_reader::ArrowReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .map_err(|_| ColumnError::Unreadable)?;
    let present = match builder
        .schema()
        .fields()
        .iter()
        .find(|field| field.name() == column)
    {
        Some(field) if field.data_type() == &DataType::Utf8 => true,
        Some(_) => return Err(ColumnError::NotText),
        None => false,
    };
    let mut values = Vec::new();
    for batch in builder.with_batch_size(BATCH_ROWS).build() {
        let batch = batch.map_err(|_| ColumnError::Unreadable)?;
        if !present {
            continue;
        }
        let index = batch
            .schema()
            .index_of(column)
            .map_err(|_| ColumnError::Unreadable)?;
        let text = batch
            .column(index)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or(ColumnError::NotText)?;
        values.extend(text.iter().flatten().map(str::to_owned));
    }
    Ok(values)
}

/// The values of `column` in a CSV part, in row order. CSV has no types of its own, so the column
/// is read as text: an unquoted empty field is null, and every other field, even a quoted empty
/// one, is a value. Every record is read, so a damaged file is an error even when the column is
/// absent, and a column named twice is an error because no single column can then be read.
fn csv_values(bytes: &[u8], column: &str) -> Result<Vec<String>, ColumnError> {
    let mut reader = super::csv_read::Reader::new(bytes);
    let mut fields = Vec::new();
    if !reader
        .next_record(&mut fields)
        .map_err(|_| ColumnError::Unreadable)?
    {
        return Err(ColumnError::Unreadable);
    }
    let names: Vec<String> = fields.iter().map(|field| field.text.clone()).collect();
    let mut positions = names
        .iter()
        .enumerate()
        .filter(|(_, name)| name.as_str() == column)
        .map(|(position, _)| position);
    let position = positions.next();
    if positions.next().is_some() {
        return Err(ColumnError::Unreadable);
    }
    let mut values = Vec::new();
    while reader
        .next_record(&mut fields)
        .map_err(|_| ColumnError::Unreadable)?
    {
        if fields.len() != names.len() {
            return Err(ColumnError::Unreadable);
        }
        if let Some(position) = position {
            let field = &fields[position];
            if field.quoted || !field.text.is_empty() {
                values.push(field.text.clone());
            }
        }
    }
    Ok(values)
}

/// The values of `column` in a JSON Lines part, in row order: each string, and none for a `null`.
/// Every line is read, so a damaged file is an error even when the column is absent, and a line
/// that names the column twice is an error because no single value can then be read. A value that
/// is neither a string nor `null` is not text.
fn jsonl_values(bytes: &[u8], column: &str) -> Result<Vec<String>, ColumnError> {
    let mut lines = super::jsonl_read::Lines::new(bytes);
    let mut entries = Vec::new();
    let mut values = Vec::new();
    let mut any = false;
    while let Some(line) = lines.next_line().map_err(|_| ColumnError::Unreadable)? {
        any = true;
        entries.clear();
        super::jsonl_read::parse_line(line, &mut entries).map_err(|_| ColumnError::Unreadable)?;
        let mut named = entries.iter().filter(|entry| entry.key == column);
        let Some(entry) = named.next() else {
            continue;
        };
        if named.next().is_some() {
            return Err(ColumnError::Unreadable);
        }
        if entry.value == b"null" {
            continue;
        }
        if entry.value.first() != Some(&b'"') {
            return Err(ColumnError::NotText);
        }
        values.push(
            serde_json::from_slice::<String>(entry.value).map_err(|_| ColumnError::Unreadable)?,
        );
    }
    if any {
        Ok(values)
    } else {
        Err(ColumnError::Unreadable)
    }
}

fn parquet_values(bytes: &[u8], column: &str) -> Result<Vec<String>, ColumnError> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
        .map_err(|_| ColumnError::Unreadable)?;
    let Some(index) = builder
        .schema()
        .fields()
        .iter()
        .position(|field| field.name() == column)
    else {
        return Ok(Vec::new());
    };
    if !matches!(
        builder.schema().field(index).data_type(),
        DataType::Utf8 | DataType::LargeUtf8
    ) {
        return Err(ColumnError::NotText);
    }
    let mask = ProjectionMask::columns(builder.parquet_schema(), [column]);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(BATCH_ROWS)
        .build()
        .map_err(|_| ColumnError::Unreadable)?;
    let mut values = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|_| ColumnError::Unreadable)?;
        let array = batch.column(0);
        if let Some(text) = array.as_any().downcast_ref::<StringArray>() {
            values.extend(text.iter().flatten().map(str::to_owned));
        } else if let Some(text) = array.as_any().downcast_ref::<LargeStringArray>() {
            values.extend(text.iter().flatten().map(str::to_owned));
        } else {
            return Err(ColumnError::NotText);
        }
    }
    Ok(values)
}

fn avro_values(bytes: &[u8], column: &str) -> Result<Vec<String>, ColumnError> {
    let writer = apache_avro::Reader::new(bytes).map_err(|_| ColumnError::Unreadable)?;
    let Schema::Record(record) = writer.writer_schema() else {
        return Err(ColumnError::Unreadable);
    };
    let Some(field) = record.fields.iter().find(|field| field.name == column) else {
        return Ok(Vec::new());
    };
    if !is_text(&field.schema) {
        return Err(ColumnError::NotText);
    }
    let projected = json!({
        "type": "record",
        "name": record.name.fullname(None),
        "fields": [{"name": column, "type": ["null", "string"], "default": null}],
    });
    let projected =
        Schema::parse_str(&projected.to_string()).map_err(|_| ColumnError::Unreadable)?;
    let reader = apache_avro::Reader::builder(bytes)
        .reader_schema(&projected)
        .build()
        .map_err(|_| ColumnError::Unreadable)?;
    let mut values = Vec::new();
    for row in reader {
        let apache_avro::types::Value::Record(fields) = row.map_err(|_| ColumnError::Unreadable)?
        else {
            return Err(ColumnError::Unreadable);
        };
        for (name, value) in fields {
            if name != column {
                continue;
            }
            match value {
                apache_avro::types::Value::Union(_, inner) => match *inner {
                    apache_avro::types::Value::String(text) => values.push(text),
                    apache_avro::types::Value::Null => {}
                    _ => return Err(ColumnError::NotText),
                },
                apache_avro::types::Value::String(text) => values.push(text),
                apache_avro::types::Value::Null => {}
                _ => return Err(ColumnError::NotText),
            }
        }
    }
    Ok(values)
}

/// Whether an Avro schema is a string or a union of string and null.
fn is_text(schema: &Schema) -> bool {
    match schema {
        Schema::String => true,
        Schema::Union(union) => union
            .variants()
            .iter()
            .all(|variant| matches!(variant, Schema::String | Schema::Null)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BatchLimits, OrcRecordSink};
    use arrow_array::{Int64Array, RecordBatch};
    use parquet::arrow::ArrowWriter;
    use runnel_core::execution::{ExecutionError, ObjectPort, RecordSink};
    use serde_json::Value;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    const COLUMN: &str = "_runnel_file_path";

    fn parquet_file(paths: Vec<Option<&str>>, with_column: bool) -> Vec<u8> {
        let ids = Int64Array::from_iter_values(0..paths.len() as i64);
        let mut fields = vec![arrow_schema::Field::new("id", DataType::Int64, false)];
        let mut columns: Vec<Arc<dyn Array>> = vec![Arc::new(ids)];
        if with_column {
            fields.push(arrow_schema::Field::new(COLUMN, DataType::Utf8, true));
            columns.push(Arc::new(StringArray::from(paths)));
        }
        let schema = Arc::new(arrow_schema::Schema::new(fields));
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        out
    }

    fn avro_file(field_type: serde_json::Value, rows: Vec<apache_avro::types::Value>) -> Vec<u8> {
        let schema = Schema::parse_str(
            &json!({"type": "record", "name": "row", "fields": [
                {"name": "id", "type": "long"},
                {"name": COLUMN, "type": field_type},
            ]})
            .to_string(),
        )
        .unwrap();
        let mut writer = apache_avro::Writer::new(&schema, Vec::new()).unwrap();
        for (id, row) in rows.into_iter().enumerate() {
            let value = apache_avro::types::Value::Record(vec![
                ("id".to_owned(), apache_avro::types::Value::Long(id as i64)),
                (COLUMN.to_owned(), row),
            ]);
            writer.append_value_ref(&value).unwrap();
        }
        writer.into_inner().unwrap()
    }

    fn text(value: &str) -> apache_avro::types::Value {
        apache_avro::types::Value::String(value.to_owned())
    }

    fn some(value: &str) -> apache_avro::types::Value {
        apache_avro::types::Value::Union(1, Box::new(text(value)))
    }

    fn none() -> apache_avro::types::Value {
        apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null))
    }

    #[test]
    fn a_parquet_column_is_read_without_the_other_columns_and_nulls_are_skipped() {
        let file = parquet_file(vec![Some("gs://b/a"), None, Some("gs://b/c")], true);
        assert_eq!(
            string_column_values("p/part-00000.parquet", &file, COLUMN).unwrap(),
            ["gs://b/a", "gs://b/c"]
        );
        let without = parquet_file(vec![Some("x")], false);
        assert_eq!(
            string_column_values("part-00001.parquet", &without, COLUMN).unwrap(),
            Vec::<String>::new()
        );
    }

    #[test]
    fn an_avro_column_is_resolved_through_a_one_field_reader_schema() {
        let nullable = avro_file(
            json!(["null", "string"]),
            vec![some("gs://b/a"), none(), some("gs://b/c")],
        );
        assert_eq!(
            string_column_values("part-00000.avro", &nullable, COLUMN).unwrap(),
            ["gs://b/a", "gs://b/c"]
        );
        let plain = avro_file(json!("string"), vec![text("gs://b/x")]);
        assert_eq!(
            string_column_values("part-00000.avro", &plain, COLUMN).unwrap(),
            ["gs://b/x"]
        );
        assert_eq!(
            string_column_values("part-00000.avro", &plain, "absent").unwrap(),
            Vec::<String>::new()
        );
    }

    #[test]
    fn a_column_of_another_type_or_a_broken_file_is_an_error_never_empty() {
        let numbers = avro_file(json!("long"), vec![apache_avro::types::Value::Long(1)]);
        assert_eq!(
            string_column_values("part-00000.avro", &numbers, COLUMN),
            Err(ColumnError::NotText)
        );
        assert_eq!(
            string_column_values("part-00000.parquet", b"not parquet", COLUMN),
            Err(ColumnError::Unreadable)
        );
        assert_eq!(
            string_column_values("part-00000.avro", b"not avro", COLUMN),
            Err(ColumnError::Unreadable)
        );
        assert_eq!(
            string_column_values("part-00000.txt", b"", COLUMN),
            Err(ColumnError::UnknownFormat)
        );
        assert_eq!(
            string_column_values("part-00000.csv", b"", COLUMN),
            Err(ColumnError::Unreadable)
        );
    }

    #[test]
    fn a_csv_column_is_read_as_text_and_only_an_unquoted_empty_field_is_null() {
        let file = b"id,_runnel_file_path,_runnel_record_json\r\n\
            1,gs://b/a,{}\r\n\
            2,,{}\r\n\
            3,\"\",{}\r\n\
            4,\"gs://b/quoted, with comma\",{}\r\n";
        assert_eq!(
            string_column_values("part-00000.csv", file, COLUMN).unwrap(),
            ["gs://b/a", "", "gs://b/quoted, with comma"]
        );
        assert_eq!(
            string_column_values("part-00000.csv", file, "absent").unwrap(),
            Vec::<String>::new()
        );
    }

    #[test]
    fn a_jsonl_column_is_read_as_a_string_and_a_null_is_skipped() {
        let file = b"{\"id\":1,\"_runnel_file_path\":\"gs://b/a\",\"_runnel_record_json\":\"{}\"}\n\
            {\"id\":2,\"_runnel_file_path\":null,\"_runnel_record_json\":\"{}\"}\n\
            {\"id\":3,\"_runnel_file_path\":\"\",\"_runnel_record_json\":\"{}\"}\n\
            {\"id\":4,\"_runnel_file_path\":\"gs://b/q\\\"uote, \\u00e9\",\"_runnel_record_json\":\"{}\"}\n";
        assert_eq!(
            string_column_values("part-00000.jsonl", file, COLUMN).unwrap(),
            ["gs://b/a", "", "gs://b/q\"uote, \u{e9}"]
        );
        assert_eq!(
            string_column_values("part-00000.jsonl", file, "absent").unwrap(),
            Vec::<String>::new()
        );
    }

    #[test]
    fn a_jsonl_column_that_is_not_a_string_is_not_text() {
        for file in [
            &b"{\"_runnel_file_path\":7}\n"[..],
            b"{\"_runnel_file_path\":true}\n",
            b"{\"_runnel_file_path\":[\"a\"]}\n",
        ] {
            assert_eq!(
                string_column_values("part-00000.jsonl", file, COLUMN),
                Err(ColumnError::NotText),
                "{}",
                String::from_utf8_lossy(file)
            );
        }
    }

    #[test]
    fn a_damaged_jsonl_part_is_an_error_even_when_the_column_is_absent() {
        let missing_line_feed = b"{\"id\":1,\"_runnel_file_path\":\"gs://b/a\"}";
        let open_string = b"{\"id\":1,\"_runnel_file_path\":\"gs://b/a}\n";
        let blank_line = b"{\"id\":1}\n\n{\"id\":2}\n";
        let carriage_return = b"{\"id\":1}\r\n";
        let byte_order_mark = b"\xEF\xBB\xBF{\"id\":1}\n";
        let repeated_key = b"{\"_runnel_file_path\":\"a\",\"_runnel_file_path\":\"b\"}\n";
        let not_an_object = b"[1]\n";
        let damaged_without_the_column = b"{\"id\":1}\n{\"id\":2\n";
        for (name, file) in [
            ("missing line feed", &missing_line_feed[..]),
            ("open string", &open_string[..]),
            ("blank line", &blank_line[..]),
            ("carriage return", &carriage_return[..]),
            ("byte order mark", &byte_order_mark[..]),
            ("repeated key", &repeated_key[..]),
            ("not an object", &not_an_object[..]),
            (
                "damaged without the column",
                &damaged_without_the_column[..],
            ),
            ("empty file", b""),
        ] {
            assert_eq!(
                string_column_values("part-00000.jsonl", file, COLUMN),
                Err(ColumnError::Unreadable),
                "{name}"
            );
        }
    }

    /// An ORC part written by the format itself: an integer `id`, the string `COLUMN` when
    /// `with_column` is set, and the payload column every Runnel part carries.
    fn orc_file(paths: Vec<Option<&str>>, with_column: bool) -> Vec<u8> {
        #[derive(Clone, Default)]
        struct Store(Arc<Mutex<Vec<Vec<u8>>>>);

        impl ObjectPort for Store {
            fn put(&mut self, _: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
                let mut objects = self.0.lock().unwrap();
                objects.push(data);
                Ok(objects.len() as u64)
            }
        }

        let mut properties = json!({"id": {"type": "integer"}});
        if with_column {
            properties[COLUMN] = json!({"type": "string"});
        }
        let schema = json!({"type": "object", "properties": properties, "required": ["id"]});
        let rows: Vec<Value> = paths
            .iter()
            .enumerate()
            .map(|(id, path)| {
                let mut row = json!({"id": id, "_runnel_record_json": "{}"});
                if with_column {
                    row[COLUMN] = json!(path);
                }
                row
            })
            .collect();
        let store = Store::default();
        let limits = BatchLimits {
            records: 10,
            bytes: 1 << 20,
            upload_timeout: Duration::from_secs(1),
        };
        let mut sink = OrcRecordSink::new(
            store.clone(),
            "base".into(),
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            &schema,
            limits,
        )
        .unwrap();
        sink.page(0, &rows).unwrap();
        sink.finish().unwrap();
        let objects = store.0.lock().unwrap();
        assert_eq!(objects.len(), 1, "one object for one page");
        objects[0].clone()
    }

    #[test]
    fn an_orc_column_is_read_without_the_other_columns_and_nulls_are_skipped() {
        let file = orc_file(vec![Some("gs://b/a"), None, Some("gs://b/c")], true);
        assert_eq!(
            string_column_values("p/part-00000.orc", &file, COLUMN).unwrap(),
            ["gs://b/a", "gs://b/c"]
        );
        let without = orc_file(vec![Some("x")], false);
        assert_eq!(
            string_column_values("part-00001.orc", &without, COLUMN).unwrap(),
            Vec::<String>::new()
        );
        assert_eq!(
            string_column_values("part-00000.orc", b"not orc", COLUMN),
            Err(ColumnError::Unreadable)
        );
    }

    #[test]
    fn a_damaged_csv_part_is_an_error_even_when_the_column_is_absent() {
        let bare_line_feed = b"id,_runnel_file_path\r\n1,gs://b/a\n";
        let open_quote = b"id,_runnel_file_path\r\n1,\"gs://b/a\r\n";
        let short_record = b"id,_runnel_file_path\r\n1\r\n";
        let byte_order_mark = b"\xEF\xBB\xBFid,_runnel_file_path\r\n1,gs://b/a\r\n";
        let repeated_column = b"_runnel_file_path,_runnel_file_path\r\ngs://b/a,gs://b/c\r\n";
        let damaged_without_the_column = b"id\r\n1\r\n2,\"open\r\n";
        for (name, file) in [
            ("bare line feed", &bare_line_feed[..]),
            ("open quote", &open_quote[..]),
            ("short record", &short_record[..]),
            ("byte order mark", &byte_order_mark[..]),
            ("repeated column", &repeated_column[..]),
        ] {
            assert_eq!(
                string_column_values("part-00000.csv", file, COLUMN),
                Err(ColumnError::Unreadable),
                "{name}"
            );
        }
        assert_eq!(
            string_column_values("part-00000.csv", damaged_without_the_column, COLUMN),
            Err(ColumnError::Unreadable)
        );
    }

    #[test]
    fn a_listed_part_references_the_path_of_each_element_and_a_broken_list_is_an_error() {
        let files = concat!(
            r#"[{"status":"stored","path":"gs://b/a"},"#,
            r#"{"status":"missing","path":null},"#,
            r#"{"status":"stored","path":"gs://b/c"}]"#
        );
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "_runnel_files",
            DataType::Utf8,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![Some(files), None]))],
        )
        .unwrap();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        assert_eq!(
            file_reference_values("part-00000.parquet", &out).unwrap(),
            ["gs://b/a", "gs://b/c"]
        );

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "_runnel_files",
            DataType::Utf8,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![Some("not json")]))],
        )
        .unwrap();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        assert_eq!(
            file_reference_values("part-00000.parquet", &out),
            Err(ColumnError::Unreadable)
        );
    }
}
