use super::*;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};

fn file(ids: &[i64], run: &str) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let properties = WriterProperties::builder()
        .set_compression(parquet::basic::Compression::SNAPPY)
        .set_key_value_metadata(Some(vec![KeyValue::new(
            "runnel.run_id".into(),
            run.to_owned(),
        )]))
        .build();
    let mut writer =
        ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), Some(properties)).unwrap();
    let names = ids.iter().map(|id| format!("n{id}")).collect::<Vec<_>>();
    writer
        .write(
            &RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(ids.to_vec())),
                    Arc::new(StringArray::from(names)),
                ],
            )
            .unwrap(),
        )
        .unwrap();
    writer.into_inner().unwrap()
}

fn ids(file: &[u8]) -> Vec<i64> {
    ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(file))
        .unwrap()
        .build()
        .unwrap()
        .flat_map(|batch| {
            let batch = batch.unwrap();
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}

#[test]
fn files_of_one_schema_concatenate_in_order_with_every_row_and_the_same_codec() {
    let inputs = vec![file(&[1, 2], "a"), file(&[3], "b"), file(&[4, 5, 6], "c")];
    let (out, rows) = concatenate_parquet(&inputs).unwrap();
    assert_eq!(rows, 6);
    assert_eq!(parquet_rows(&out), Ok(6));
    assert_eq!(ids(&out), [1, 2, 3, 4, 5, 6]);
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(out.clone())).unwrap();
    assert_eq!(
        builder.metadata().row_group(0).column(0).compression(),
        parquet::basic::Compression::SNAPPY
    );
    // The same inputs give the same bytes, so a rerun can recognise its own output.
    assert_eq!(concatenate_parquet(&inputs).unwrap().0, out);
}

#[test]
fn other_columns_and_unreadable_inputs_are_refused() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
    let mut writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), None).unwrap();
    writer
        .write(&RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["x"]))]).unwrap())
        .unwrap();
    let other = writer.into_inner().unwrap();
    assert_eq!(
        concatenate_parquet(&[file(&[1], "a"), other]).err(),
        Some(ConcatError::SchemaMismatch)
    );
    assert_eq!(
        concatenate_parquet(&[b"not parquet".to_vec()]).err(),
        Some(ConcatError::Unreadable)
    );
    assert_eq!(concatenate_parquet(&[]).err(), Some(ConcatError::Empty));
}
