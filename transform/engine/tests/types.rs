//! The Arrow types an output SQL gives, and the time a query may take.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Decimal128Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use runnel_transform::{LimitKind, Limits, TransformError};

fn limits() -> Limits {
    Limits {
        max_memory_bytes: 256 << 20,
        max_input_rows: 1_000_000,
        max_input_bytes: 1 << 30,
    }
}

fn numbers(rows: i64) -> BTreeMap<String, Vec<RecordBatch>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
        Field::new("price", DataType::Decimal128(10, 2), true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from((0..rows).collect::<Vec<_>>())),
            Arc::new(StringArray::from(
                (0..rows).map(|n| Some(format!("n{n}"))).collect::<Vec<_>>(),
            )),
            Arc::new(
                Decimal128Array::from((0..rows).map(|n| Some(n as i128 * 100)).collect::<Vec<_>>())
                    .with_precision_and_scale(10, 2)
                    .expect("decimal"),
            ),
        ],
    )
    .expect("batch");
    BTreeMap::from([("numbers".to_owned(), vec![batch])])
}

fn type_of(sql: &str, column: &str) -> DataType {
    let outputs =
        runnel_transform::run(&numbers(3), &[("out", sql)], &limits()).expect("the query runs");
    let batch = &outputs["out"][0];
    batch
        .schema()
        .field_with_name(column)
        .expect("column")
        .data_type()
        .clone()
}

#[test]
fn a_cast_to_varchar_gives_plain_utf8_not_a_string_view() {
    assert_eq!(
        type_of(
            "SELECT CAST(id AS VARCHAR) AS id_text FROM numbers",
            "id_text"
        ),
        DataType::Utf8
    );
    assert_eq!(
        type_of("SELECT upper(label) AS shout FROM numbers", "shout"),
        DataType::Utf8
    );
    assert_eq!(
        type_of("SELECT concat(label, 'x') AS joined FROM numbers", "joined"),
        DataType::Utf8
    );
}

#[test]
fn the_spelling_that_keeps_a_declared_decimal_and_timestamp_type() {
    // A sum widens a decimal; a cast gives the declared precision back.
    assert_eq!(
        type_of(
            "SELECT CAST(SUM(price) AS DECIMAL(10, 2)) AS total FROM numbers",
            "total"
        ),
        DataType::Decimal128(10, 2)
    );
    // A bare CAST to TIMESTAMP is nanoseconds without a zone; arrow_cast names the stored type.
    assert_eq!(
        type_of("SELECT CAST(id AS TIMESTAMP) AS at FROM numbers", "at"),
        DataType::Timestamp(TimeUnit::Nanosecond, None)
    );
    assert_eq!(
        type_of(
            "SELECT arrow_cast(id, 'Timestamp(Microsecond, Some(\"UTC\"))') AS at FROM numbers",
            "at"
        ),
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
}

#[test]
fn a_query_that_outruns_its_deadline_is_stopped_with_its_own_error() {
    // Nine million concatenations: far over the 50 ms, and not a count the planner can read off statistics.
    let sql = "SELECT max(upper(a.label || b.label)) AS h FROM numbers a CROSS JOIN numbers b";
    let result = runnel_transform::run_with_deadline(
        &numbers(3_000),
        &[("out", sql)],
        &limits(),
        Some(Duration::from_millis(50)),
    );
    match result {
        Err(TransformError::LimitExceeded {
            kind,
            output,
            actual,
            ..
        }) => {
            assert_eq!(kind, LimitKind::Duration);
            assert_eq!(output.as_deref(), Some("out"));
            assert_eq!(actual, None);
        }
        other => panic!("expected a deadline error, got {other:?}"),
    }
}

#[test]
fn a_query_inside_its_deadline_runs() {
    let outputs = runnel_transform::run_with_deadline(
        &numbers(3),
        &[("out", "SELECT count(*) AS n FROM numbers")],
        &limits(),
        Some(Duration::from_secs(30)),
    )
    .expect("the query runs");
    assert_eq!(outputs["out"][0].num_rows(), 1);
}

/// The standard SQL spellings of SUBSTRING and EXTRACT are planned by DataFusion's expression
/// planners, which a build without the unicode and datetime features does not register. The first
/// live run of the engine found both refused ("could not be planned by registered expr planner").
#[test]
fn standard_substring_and_extract_are_planned() {
    let outputs = runnel_transform::run(
        &numbers(12),
        &[(
            "out",
            "SELECT substr(label, 1, 2) AS head, \
                    substring(label FROM 2 FOR 1) AS digit, \
                    CAST(extract(year FROM arrow_cast(1800000000, 'Timestamp(Second, None)')) AS BIGINT) AS year \
             FROM numbers WHERE id = 11",
        )],
        &limits(),
    )
    .expect("the query runs");
    let batch = &outputs["out"][0];
    let head = batch.column_by_name("head").expect("head");
    let head = head
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("text")
        .value(0);
    assert_eq!(head, "n1");
    let year = batch.column_by_name("year").expect("year");
    assert_eq!(
        year.as_any()
            .downcast_ref::<Int64Array>()
            .expect("int")
            .value(0),
        2027
    );
}

/// A string function may give a string view or a large string inside DataFusion. A declared `string`
/// column is `Utf8`, so Runnel Transform hands back plain `Utf8` and `Binary` whatever the engine used.
#[test]
fn string_and_binary_results_are_plain_utf8_and_binary() {
    for sql in [
        "SELECT substr(label, 1, 2) AS x FROM numbers",
        "SELECT substring(label FROM 2 FOR 1) AS x FROM numbers",
        "SELECT trim(label) AS x FROM numbers",
        "SELECT lower(label) AS x FROM numbers",
        "SELECT CASE WHEN id > 1 THEN label ELSE 'small' END AS x FROM numbers",
        "SELECT arrow_cast(label, 'Utf8View') AS x FROM numbers",
        "SELECT arrow_cast(label, 'LargeUtf8') AS x FROM numbers",
    ] {
        assert_eq!(type_of(sql, "x"), DataType::Utf8, "{sql}");
    }
    for sql in [
        "SELECT arrow_cast(label, 'BinaryView') AS x FROM numbers",
        "SELECT arrow_cast(label, 'LargeBinary') AS x FROM numbers",
    ] {
        assert_eq!(type_of(sql, "x"), DataType::Binary, "{sql}");
    }
}

#[test]
fn views_inside_a_list_are_plain_utf8_too() {
    match type_of(
        "SELECT make_array(substr(label, 1, 1)) AS x FROM numbers",
        "x",
    ) {
        DataType::List(field) => assert_eq!(field.data_type(), &DataType::Utf8),
        other => panic!("not a list: {other:?}"),
    }
}

#[test]
fn the_values_survive_the_normalisation() {
    let outputs = runnel_transform::run(
        &numbers(3),
        &[(
            "out",
            "SELECT substr(label, 2, 5) AS x FROM numbers ORDER BY id",
        )],
        &limits(),
    )
    .expect("the query runs");
    let column = outputs["out"][0].column(0);
    let text = column.as_any().downcast_ref::<StringArray>().expect("Utf8");
    assert_eq!(
        (0..3).map(|row| text.value(row)).collect::<Vec<_>>(),
        ["0", "1", "2"]
    );
}

/// The hashing functions need DataFusion's `crypto_expressions` feature. The dbt models build
/// surrogate keys with `md5`, so a transform SQL needs it. The digests are the standard ones for "abc".
#[test]
fn the_hashing_functions_are_available() {
    let outputs = runnel_transform::run(
        &numbers(1),
        &[(
            "out",
            "SELECT md5('abc') AS md5, \
                    encode(sha224('abc'), 'hex') AS sha224, \
                    encode(sha256('abc'), 'hex') AS sha256, \
                    encode(sha384('abc'), 'hex') AS sha384, \
                    encode(sha512('abc'), 'hex') AS sha512, \
                    encode(digest('abc', 'sha256'), 'hex') AS digest \
             FROM numbers",
        )],
        &limits(),
    )
    .expect("the query runs");
    let batch = &outputs["out"][0];
    let text = |column: &str| {
        batch
            .column_by_name(column)
            .expect("column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("Utf8")
            .value(0)
            .to_owned()
    };
    assert_eq!(text("md5"), "900150983cd24fb0d6963f7d28e17f72");
    assert_eq!(
        text("sha224"),
        "23097d223405d8228642a477bda255b32aadbce4bda0b3f7e36c9da7"
    );
    assert_eq!(
        text("sha256"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(
        text("sha384"),
        "cb00753f45a35e8bb5a03d699ac65007272c32ab0eded1631a8b605a43ff5bed8086072ba1e7cc2358baeca134c825a7"
    );
    assert_eq!(
        text("sha512"),
        "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f"
    );
    assert_eq!(
        text("digest"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}
