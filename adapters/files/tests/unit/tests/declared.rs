//! A stream that declares `columns`: its relation is the declared projection, each object is checked
//! against the declaration, and the stored column schema is the declared one.

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Float32Array, Float64Array, LargeBinaryArray,
    StringArray,
};
use arrow::compute::cast;
use arrow::datatypes::TimeUnit;

use super::*;
use crate::columns::Declared;

/// The stream `orders` with the declared `columns`.
fn declaring(columns: Value) -> SourceDocumentPlan {
    compile_document(
        &json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": [
            {"name": "orders", "path": "gs://raw-bucket/exports/", "columns": columns}]}),
        GS,
    )
    .unwrap()
}

fn order_columns() -> Value {
    json!([
        {"name": "order_id", "type": "integer", "nullable": false},
        {"name": "customer", "type": "string"},
    ])
}

/// One object whose columns are `columns`, each with its array and nullability.
fn object(columns: Vec<(&str, ArrayRef, bool)>) -> RecordBatch {
    let fields: Vec<_> = columns
        .iter()
        .map(|(name, array, nullable)| Field::new(*name, array.data_type().clone(), *nullable))
        .collect();
    RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns.into_iter().map(|(_, array, _)| array).collect(),
    )
    .unwrap()
}

fn ints(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn strings(values: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

/// `array` read as `to`, which gives the physical type a writer would have used.
fn as_type(array: ArrayRef, to: DataType) -> ArrayRef {
    cast(&array, &to).unwrap()
}

fn declared_of(column_type: &str) -> Declared {
    let plan = declaring(json!([{"name": "c", "type": column_type}]));
    stream_plans(&plan.adapter_plan).unwrap()[0]
        .columns
        .clone()
        .unwrap()
}

/// The one column `c` of `array`, decoded under the declaration of `column_type`.
fn decoded(column_type: &str, array: ArrayRef) -> Result<ArrayRef, DecodeError> {
    let declared = declared_of(column_type);
    let batches = decode::decode_declared(
        parquet(&object(vec![("c", array, true)])),
        &declared,
        budget(),
    )?;
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].schema(), declared.schema);
    Ok(batches[0].column(0).clone())
}

#[test]
fn extra_columns_are_hidden_and_the_declared_order_is_the_relations_order() {
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    // The file has the declared columns in the other order, with two more in between.
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&object(vec![
            ("customer", strings(&["a", "b"]), true),
            ("secret", strings(&["x", "y"]), true),
            ("order_id", ints(&[1, 2]), false),
            ("amount", ints(&[10, 20]), true),
        ])),
    );
    let (ids, _, sink) = run_plan(
        &declaring(order_columns()),
        &bucket,
        &mut lease,
        None,
        &limits(),
    )
    .unwrap();
    assert_eq!(ids, [1, 2]);
    let batch = &sink.0[&0][0];
    let names: Vec<_> = batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    assert_eq!(names, ["order_id", "customer"]);
    assert!(batch.column_by_name("secret").is_none());
    assert!(batch.column_by_name("amount").is_none());
    let customers = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(customers.value(0), "a");
    assert_eq!(customers.value(1), "b");
}

#[test]
fn a_stream_without_columns_still_reads_every_column_of_its_objects() {
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&object(vec![
            ("customer", strings(&["a"]), true),
            ("order_id", ints(&[1]), false),
        ])),
    );
    let (_, _, sink) = run(&bucket, &mut lease, None, &limits()).unwrap();
    let names: Vec<_> = sink.0[&0][0]
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    assert_eq!(
        names,
        ["customer", "order_id"],
        "the file's own order and columns"
    );
}

#[test]
fn undeclared_columns_may_differ_between_objects_and_are_never_compared() {
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&object(vec![
            ("order_id", ints(&[1]), false),
            ("customer", strings(&["a"]), true),
            ("extra", ints(&[7]), true),
        ])),
    );
    bucket.put(
        "exports/b.parquet",
        "2026-11-20T02:00:00Z",
        parquet(&object(vec![
            ("extra", strings(&["now text"]), true),
            ("customer", strings(&["b"]), true),
            ("order_id", ints(&[2]), false),
        ])),
    );
    let (ids, _, _) = run_plan(
        &declaring(order_columns()),
        &bucket,
        &mut lease,
        None,
        &limits(),
    )
    .unwrap();
    assert_eq!(ids, [1, 2]);
}

/// The refusal of the run that read `object` under `columns`, and that it wrote nothing.
fn refused(columns: Value, objects: Vec<RecordBatch>) -> Refusal {
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    for (index, batch) in objects.iter().enumerate() {
        bucket.put(
            &format!("exports/{index}.parquet"),
            &format!("2026-11-20T0{}:00:00Z", index + 1),
            parquet(batch),
        );
    }
    let error = run_plan(&declaring(columns), &bucket, &mut lease, None, &limits()).err();
    assert_eq!(error, Some(ExecutionError::SourceOriginMismatch));
    assert_eq!(lease.writes, 0, "nothing of the cursor was written");
    take_refusal().expect("a refusal")
}

#[test]
fn a_missing_column_stops_the_run_naming_the_object_the_column_and_the_declared_type() {
    let refusal = refused(
        order_columns(),
        vec![object(vec![("order_id", ints(&[1]), false)])],
    );
    assert_eq!(refusal.code, "RNL-FILES-SCHEMA-MISMATCH");
    assert_eq!(refusal.path, "/streams/0");
    let detail = refusal.detail.unwrap();
    assert!(detail.contains("exports/0.parquet"), "{detail}");
    assert!(detail.contains("column customer is missing"), "{detail}");
    assert!(detail.contains("declared type is string"), "{detail}");
}

#[test]
fn an_incompatible_type_stops_the_run_naming_the_column_and_both_types() {
    let refusal = refused(
        order_columns(),
        vec![object(vec![
            ("order_id", strings(&["1"]), false),
            ("customer", strings(&["a"]), true),
        ])],
    );
    assert_eq!(refusal.code, "RNL-FILES-SCHEMA-MISMATCH");
    let detail = refusal.detail.unwrap();
    assert!(detail.contains("exports/0.parquet"), "{detail}");
    assert!(
        detail.contains("column order_id is Utf8 where the declared type is integer"),
        "{detail}"
    );
}

#[test]
fn every_object_of_the_run_is_checked_against_the_declaration_not_against_the_first() {
    // The first object is fine; the second lacks a declared column.
    let refusal = refused(
        order_columns(),
        vec![
            object(vec![
                ("order_id", ints(&[1]), false),
                ("customer", strings(&["a"]), true),
            ]),
            object(vec![("order_id", ints(&[2]), false)]),
        ],
    );
    let detail = refusal.detail.unwrap();
    assert!(detail.contains("exports/1.parquet"), "{detail}");
    assert!(detail.contains("customer"), "{detail}");
}

#[test]
fn each_type_the_declaration_does_not_widen_to_is_a_mismatch_with_both_types_named() {
    let micro_utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let cases: Vec<(&str, ArrayRef, &str)> = vec![
        ("integer", strings(&["1"]), "Utf8"),
        ("integer", as_type(ints(&[1]), DataType::UInt64), "UInt64"),
        ("integer", as_type(ints(&[1]), DataType::UInt32), "UInt32"),
        ("integer", as_type(ints(&[1]), DataType::Int16), "Int16"),
        ("integer", as_type(ints(&[1]), DataType::Int8), "Int8"),
        (
            "number",
            as_type(Arc::new(Float32Array::from(vec![1.5])), DataType::Float16),
            "Float16",
        ),
        ("integer", as_type(ints(&[1]), DataType::Float64), "Float64"),
        (
            "integer",
            Arc::new(BooleanArray::from(vec![true])),
            "Boolean",
        ),
        ("number", strings(&["1.5"]), "Utf8"),
        (
            "number",
            Arc::new(BooleanArray::from(vec![true])),
            "Boolean",
        ),
        ("string", ints(&[1]), "Int64"),
        (
            "string",
            Arc::new(BinaryArray::from_vec(vec![b"a"])),
            "Binary",
        ),
        ("boolean", ints(&[1]), "Int64"),
        ("boolean", strings(&["true"]), "Utf8"),
        ("timestamp", ints(&[1]), "Int64"),
        ("timestamp", strings(&["2026-11-20T00:00:00Z"]), "Utf8"),
        ("timestamp", Arc::new(Date32Array::from(vec![1])), "Date32"),
        (
            "date",
            as_type(ints(&[1]), micro_utc.clone()),
            "Timestamp(µs, \"UTC\")",
        ),
        ("date", strings(&["2026-11-20"]), "Utf8"),
        ("date", as_type(ints(&[1]), DataType::Date64), "Date64"),
        ("binary", strings(&["a"]), "Utf8"),
        ("binary", ints(&[1]), "Int64"),
    ];
    for (declared, array, found) in cases {
        let error = decoded(declared, array).expect_err(declared);
        let DecodeError::Mismatch(difference) = error else {
            panic!("{declared} over {found}: {error:?}");
        };
        assert_eq!(
            difference,
            format!("column c is {found} where the declared type is {declared}")
        );
    }
}

#[test]
fn an_integer_a_number_cannot_hold_exactly_is_refused_by_name_and_the_rest_are_read() {
    let limit = 1_i64 << 53;
    let exact = decoded("number", ints(&[limit, -limit])).expect("the exact range");
    assert_eq!(
        exact.as_ref(),
        &Float64Array::from(vec![limit as f64, -(limit as f64)]) as &dyn Array
    );
    for value in [limit + 1, -limit - 1, i64::MAX] {
        let error = decoded("number", ints(&[1, value])).expect_err("past the exact range");
        let DecodeError::Mismatch(difference) = error else {
            panic!("{value}: {error:?}");
        };
        assert!(
            difference.contains("column c holds an integer beyond 2^53"),
            "{difference}"
        );
    }
    let unsigned = as_type(ints(&[1]), DataType::UInt64);
    assert!(decoded("number", unsigned).is_ok());
    let past = Arc::new(arrow::array::UInt64Array::from(vec![u64::MAX])) as ArrayRef;
    assert!(matches!(
        decoded("number", past),
        Err(DecodeError::Mismatch(_))
    ));
}

#[test]
fn each_widening_is_accepted_and_reads_as_the_declared_type() {
    let integers: Vec<ArrayRef> = vec![as_type(ints(&[-5, 7]), DataType::Int32), ints(&[-5, 7])];
    for array in integers {
        let found = decoded("integer", array.clone()).expect("an integer");
        assert_eq!(
            found.as_ref(),
            ints(&[-5, 7]).as_ref(),
            "{}",
            array.data_type()
        );
    }

    // An integer of any width reads as a number.
    let numbers = Float64Array::from(vec![-5.0, 7.0]);
    for to in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
    ] {
        let found = decoded("number", as_type(ints(&[-5, 7]), to.clone())).expect("a number");
        assert_eq!(found.as_ref(), &numbers as &dyn Array, "{to}");
    }
    let unsigned = Float64Array::from(vec![5.0, 7.0]);
    for to in [
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
    ] {
        let found = decoded("number", as_type(ints(&[5, 7]), to.clone())).expect("a number");
        assert_eq!(found.as_ref(), &unsigned as &dyn Array, "{to}");
    }

    let floats = Float64Array::from(vec![1.5, -2.25]);
    for array in [
        Arc::new(Float32Array::from(vec![1.5, -2.25])) as ArrayRef,
        Arc::new(floats.clone()),
    ] {
        let found = decoded("number", array.clone()).expect("a number");
        assert_eq!(
            found.as_ref(),
            &floats as &dyn Array,
            "{}",
            array.data_type()
        );
    }

    // The same instant, whatever the unit and the zone the writer chose; no zone is read as UTC.
    let micros = 1_700_000_000_123_000_i64;
    let expected = as_type(
        ints(&[micros]),
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
    );
    for (unit, value) in [
        (TimeUnit::Millisecond, micros / 1_000),
        (TimeUnit::Microsecond, micros),
        (TimeUnit::Nanosecond, micros * 1_000),
    ] {
        for zone in [None, Some("UTC"), Some("+02:00")] {
            let array = as_type(
                ints(&[value]),
                DataType::Timestamp(unit, zone.map(Into::into)),
            );
            let found = decoded("timestamp", array)
                .unwrap_or_else(|error| panic!("{unit:?} {zone:?}: {error:?}"));
            assert_eq!(found.as_ref(), expected.as_ref(), "{unit:?} {zone:?}");
        }
    }
    // A nanosecond timestamp loses what a microsecond cannot hold, and nothing else.
    let fine = as_type(
        ints(&[1_700_000_000_123_456_789]),
        DataType::Timestamp(TimeUnit::Nanosecond, None),
    );
    let found = decoded("timestamp", fine).expect("nanoseconds");
    assert_eq!(
        found.as_ref(),
        as_type(
            ints(&[1_700_000_000_123_456]),
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        )
        .as_ref()
    );
    let seconds = as_type(
        ints(&[1_700_000_000]),
        DataType::Timestamp(TimeUnit::Second, None),
    );
    let found = decoded("timestamp", seconds).expect("seconds");
    assert_eq!(
        found.as_ref(),
        as_type(
            ints(&[1_700_000_000_000_000]),
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        )
        .as_ref()
    );

    let days: ArrayRef = Arc::new(Date32Array::from(vec![19_000, -1]));
    assert_eq!(
        decoded("date", days.clone()).unwrap().as_ref(),
        days.as_ref()
    );

    // A string or a binary of any width, and a dictionary of either.
    let text = strings(&["a", "b"]);
    for array in [
        text.clone(),
        as_type(text.clone(), DataType::LargeUtf8),
        as_type(
            text.clone(),
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        ),
    ] {
        let found = decoded("string", array.clone()).expect("a string");
        assert_eq!(found.as_ref(), text.as_ref(), "{}", array.data_type());
    }
    let bytes: ArrayRef = Arc::new(BinaryArray::from_vec(vec![b"ab", b"c"]));
    for array in [
        bytes.clone(),
        Arc::new(LargeBinaryArray::from_vec(vec![b"ab", b"c"])) as ArrayRef,
    ] {
        let found = decoded("binary", array.clone()).expect("a binary");
        assert_eq!(found.as_ref(), bytes.as_ref(), "{}", array.data_type());
    }
    let flags: ArrayRef = Arc::new(BooleanArray::from(vec![true, false]));
    assert_eq!(
        decoded("boolean", flags.clone()).unwrap().as_ref(),
        flags.as_ref()
    );
}

#[test]
fn a_null_in_a_column_declared_not_nullable_is_a_mismatch_and_nullable_is_the_default() {
    let nulls = || {
        object(vec![
            (
                "order_id",
                Arc::new(Int64Array::from(vec![Some(1), None])),
                true,
            ),
            (
                "customer",
                Arc::new(StringArray::from(vec![Some("a"), None])),
                true,
            ),
        ])
    };
    let refusal = refused(order_columns(), vec![nulls()]);
    assert_eq!(refusal.code, "RNL-FILES-SCHEMA-MISMATCH");
    let detail = refusal.detail.unwrap();
    assert!(detail.contains("column order_id holds a null"), "{detail}");
    assert!(!detail.contains("customer"), "{detail}");

    // Declared nullable, or left to the default, the nulls are read.
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&nulls()),
    );
    let columns =
        json!([{"name": "order_id", "type": "integer"}, {"name": "customer", "type": "string"}]);
    let (_, _, sink) = run_plan(&declaring(columns), &bucket, &mut lease, None, &limits()).unwrap();
    assert_eq!(sink.0[&0][0].column(1).null_count(), 1);
    assert!(
        sink.0[&0][0]
            .schema()
            .fields()
            .iter()
            .all(|field| field.is_nullable())
    );
}

#[test]
fn an_idle_run_announces_the_declared_columns_even_when_no_object_was_ever_read() {
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    let plan = declaring(order_columns());
    let (ids, state, sink) = run_plan(&plan, &bucket, &mut lease, None, &limits()).unwrap();
    assert!(ids.is_empty());
    assert!(state.is_none());
    assert_eq!(sink.0[&0].len(), 1);
    assert_eq!(sink.0[&0][0].num_rows(), 0);
    let expected = stream_plans(&plan.adapter_plan).unwrap()[0]
        .columns
        .clone()
        .unwrap()
        .schema;
    assert_eq!(sink.0[&0][0].schema(), expected);
}

/// The column-schema digest a run's cursor candidate carries.
fn schema_digest(state: &Option<Value>) -> Option<String> {
    Token::parse(state.as_ref().expect("a cursor"))
        .unwrap()
        .schema
}

#[test]
fn the_cursor_schema_digest_is_the_digest_of_the_declared_projection() {
    let plan = declaring(order_columns());
    let declared = stream_plans(&plan.adapter_plan).unwrap()[0]
        .columns
        .clone()
        .unwrap();
    let expected = runnel_core::digest::sha256_hex(decode::schema_bytes(&declared.schema).unwrap());

    // Two buckets whose files have other extra columns, another column order, other widths.
    let wide = Bucket::default();
    wide.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&object(vec![
            ("customer", strings(&["a"]), true),
            ("noise", ints(&[1]), true),
            ("order_id", as_type(ints(&[1]), DataType::Int32), false),
        ])),
    );
    let narrow = Bucket::default();
    narrow.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&object(vec![
            ("order_id", ints(&[1]), false),
            ("customer", strings(&["a"]), true),
        ])),
    );
    for bucket in [wide, narrow] {
        let (_, state, _) =
            run_plan(&plan, &bucket, &mut Lease::default(), None, &limits()).unwrap();
        assert_eq!(schema_digest(&state), Some(expected.clone()));
    }

    // Without `columns` the digest is that of the file's own columns, which are other ones.
    let bucket = Bucket::default();
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&object(vec![
            ("order_id", ints(&[1]), false),
            ("customer", strings(&["a"]), true),
            ("noise", ints(&[1]), true),
        ])),
    );
    let (_, state, _) = run(&bucket, &mut Lease::default(), None, &limits()).unwrap();
    assert_ne!(schema_digest(&state), Some(expected));
}

#[test]
fn an_idle_run_of_a_declared_stream_types_its_empty_relation_with_the_declared_columns() {
    let plan = declaring(order_columns());
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&object(vec![
            ("order_id", ints(&[1]), false),
            ("customer", strings(&["a"]), true),
            ("noise", ints(&[1]), true),
        ])),
    );
    let (_, state, _) = run_plan(&plan, &bucket, &mut lease, None, &limits()).unwrap();
    let (_, none, sink) = run_plan(&plan, &bucket, &mut lease, state.as_ref(), &limits()).unwrap();
    assert!(none.is_none());
    let schema = sink.0[&0][0].schema();
    let names: Vec<_> = schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    assert_eq!(names, ["order_id", "customer"]);
}
