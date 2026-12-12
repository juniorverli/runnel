use arrow::datatypes::TimeUnit;
use serde_json::json;

use super::*;
use crate::{compile_document, declared_schemas, stream_plans};

const GS: &[&str] = &["gs"];

/// A document with one stream, `orders`, that declares `columns`.
fn with_columns(columns: Value) -> Value {
    json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": [
        {"name": "orders", "path": "gs://raw-bucket/exports/orders/", "columns": columns},
    ]})
}

/// The code and path of the refusal of a document that declares `columns`.
fn refusal(columns: Value) -> (&'static str, String) {
    let error = compile_document(&with_columns(columns), GS).expect_err("refused");
    (error.code, error.path)
}

#[test]
fn a_stream_declares_its_columns_in_order_with_nullable_true_by_default() {
    let plan = compile_document(
        &with_columns(json!([
            {"name": "order_id", "type": "integer", "nullable": false},
            {"name": "customer", "type": "string"},
            {"name": "amount", "type": "number", "nullable": true},
            {"name": "paid", "type": "boolean"},
            {"name": "updated_at", "type": "timestamp"},
            {"name": "day", "type": "date"},
            {"name": "receipt", "type": "binary"},
        ])),
        GS,
    )
    .expect("valid");
    let declared = stream_plans(&plan.adapter_plan).expect("plan")[0]
        .columns
        .clone()
        .expect("declared");
    let fields: Vec<_> = declared
        .schema
        .fields()
        .iter()
        .map(|field| {
            (
                field.name().as_str(),
                field.data_type(),
                field.is_nullable(),
            )
        })
        .collect();
    assert_eq!(
        fields,
        [
            ("order_id", &DataType::Int64, false),
            ("customer", &DataType::Utf8, true),
            ("amount", &DataType::Float64, true),
            ("paid", &DataType::Boolean, true),
            (
                "updated_at",
                &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true
            ),
            ("day", &DataType::Date32, true),
            ("receipt", &DataType::Binary, true),
        ]
    );
}

#[test]
fn a_stream_without_columns_declares_none() {
    let plan = compile_document(
        &json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": [
            {"name": "orders", "path": "gs://raw-bucket/exports/orders/"}]}),
        GS,
    )
    .expect("valid");
    assert!(
        stream_plans(&plan.adapter_plan).unwrap()[0]
            .columns
            .is_none()
    );
    assert!(plan.adapter_plan["streams"][0].get("columns").is_none());
    assert!(declared_schemas(&plan.adapter_plan).is_empty());
}

#[test]
fn only_the_streams_that_declare_columns_have_a_declared_schema() {
    let plan = compile_document(
        &json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": [
            {"name": "orders", "path": "gs://raw-bucket/exports/orders/",
             "columns": [{"name": "order_id", "type": "integer"}]},
            {"name": "customers", "path": "gs://raw-bucket/exports/customers/"},
        ]}),
        GS,
    )
    .expect("valid");
    let schemas = declared_schemas(&plan.adapter_plan);
    assert_eq!(schemas.keys().collect::<Vec<_>>(), ["orders"]);
    assert_eq!(schemas["orders"].field(0).name(), "order_id");
}

#[test]
fn the_columns_survive_the_adapter_plan() {
    let declared = Declared::new(vec![
        Column {
            name: "a".into(),
            column_type: ColumnType::Date,
            nullable: false,
        },
        Column {
            name: "b".into(),
            column_type: ColumnType::Binary,
            nullable: true,
        },
    ]);
    assert_eq!(Declared::from_plan(&declared.plan()), Some(declared));
    assert_eq!(Declared::from_plan(&json!([{"name": "a"}])), None);
    assert_eq!(Declared::from_plan(&json!("a")), None);
}

#[test]
fn columns_that_are_not_a_list_of_1_to_1024_entries_are_refused() {
    let too_many: Vec<_> = (0..=1_024)
        .map(|n| json!({"name": format!("c{n}"), "type": "string"}))
        .collect();
    for columns in [
        json!([]),
        json!({"name": "a", "type": "string"}),
        json!("a"),
        json!(null),
        Value::Array(too_many),
    ] {
        assert_eq!(
            refusal(columns.clone()),
            ("RNL-FILES-COLUMNS-INVALID", "/streams/0/columns".to_owned()),
            "{columns}"
        );
    }
    let largest: Vec<_> = (0..1_024)
        .map(|n| json!({"name": format!("c{n}"), "type": "string"}))
        .collect();
    assert!(compile_document(&with_columns(Value::Array(largest)), GS).is_ok());
}

#[test]
fn an_entry_that_is_not_an_object_or_has_a_bad_nullable_is_refused() {
    assert_eq!(
        refusal(json!(["a"])),
        (
            "RNL-FILES-COLUMNS-INVALID",
            "/streams/0/columns/0".to_owned()
        )
    );
    for nullable in [json!("no"), json!(0), json!(null)] {
        assert_eq!(
            refusal(json!([
                {"name": "a", "type": "string"},
                {"name": "b", "type": "string", "nullable": nullable},
            ])),
            (
                "RNL-FILES-COLUMNS-INVALID",
                "/streams/0/columns/1/nullable".to_owned()
            ),
            "{nullable}"
        );
    }
}

#[test]
fn an_entry_with_another_field_is_refused_as_an_unknown_field() {
    assert_eq!(
        refusal(json!([{"name": "a", "type": "string", "default": "x"}])),
        (
            "RNL-FILES-FIELD-UNKNOWN",
            "/streams/0/columns/0/default".to_owned()
        )
    );
}

#[test]
fn an_empty_or_unusable_name_is_refused() {
    let long = "n".repeat(257);
    for name in [
        json!(""),
        json!(null),
        json!(1),
        json!("tab\there"),
        json!(long),
    ] {
        assert_eq!(
            refusal(json!([{"name": name, "type": "string"}])),
            (
                "RNL-FILES-COLUMN-NAME-INVALID",
                "/streams/0/columns/0/name".to_owned()
            ),
            "{name}"
        );
    }
    let missing = refusal(json!([{"type": "string"}]));
    assert_eq!(missing.0, "RNL-FILES-COLUMN-NAME-INVALID");
    let longest = "n".repeat(256);
    assert!(
        compile_document(
            &with_columns(json!([{"name": longest, "type": "string"}])),
            GS
        )
        .is_ok()
    );
}

#[test]
fn a_duplicate_name_is_refused_at_the_second_entry() {
    assert_eq!(
        refusal(json!([
            {"name": "a", "type": "string"},
            {"name": "b", "type": "string"},
            {"name": "a", "type": "integer"},
        ])),
        (
            "RNL-FILES-COLUMN-DUPLICATE",
            "/streams/0/columns/2/name".to_owned()
        )
    );
    // Names are exact: another letter case is another column.
    assert!(
        compile_document(
            &with_columns(json!([
                {"name": "a", "type": "string"},
                {"name": "A", "type": "string"},
            ])),
            GS
        )
        .is_ok()
    );
}

#[test]
fn an_unknown_type_is_refused() {
    for column_type in [
        json!("int"),
        json!("Integer"),
        json!("float"),
        json!("decimal"),
        json!("array"),
        json!(""),
        json!(null),
        json!(5),
    ] {
        assert_eq!(
            refusal(json!([{"name": "a", "type": column_type}])),
            (
                "RNL-FILES-COLUMN-TYPE-UNKNOWN",
                "/streams/0/columns/0/type".to_owned()
            ),
            "{column_type}"
        );
    }
    assert_eq!(
        refusal(json!([{"name": "a"}])).0,
        "RNL-FILES-COLUMN-TYPE-UNKNOWN"
    );
}

#[test]
fn a_refusal_names_the_stream_it_is_in() {
    let document = json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": [
        {"name": "orders", "path": "gs://raw-bucket/exports/orders/"},
        {"name": "customers", "path": "gs://raw-bucket/exports/customers/",
         "columns": [{"name": "id", "type": "uuid"}]},
    ]});
    let error = compile_document(&document, GS).expect_err("refused");
    assert_eq!(error.path, "/streams/1/columns/0/type");
}

#[test]
fn each_type_accepts_its_natural_type_and_its_safe_widenings_only() {
    use DataType::*;
    let micro_utc = Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let cases: [(ColumnType, Vec<DataType>, Vec<DataType>); 7] = [
        (
            ColumnType::String,
            vec![Utf8],
            vec![Binary, Int32, Boolean, Date32],
        ),
        (
            ColumnType::Integer,
            vec![Int32, Int64],
            vec![
                Int8,
                Int16,
                UInt8,
                UInt16,
                UInt32,
                UInt64,
                Float32,
                Float64,
                Utf8,
                Boolean,
                Date32,
                micro_utc.clone(),
            ],
        ),
        (
            ColumnType::Number,
            vec![Float32, Float64],
            vec![Float16, Int8, Int32, Int64, UInt32, Utf8, Decimal128(10, 2)],
        ),
        (ColumnType::Boolean, vec![Boolean], vec![Int8, Utf8, UInt8]),
        (
            ColumnType::Timestamp,
            vec![
                micro_utc.clone(),
                Timestamp(TimeUnit::Second, None),
                Timestamp(TimeUnit::Millisecond, Some("+02:00".into())),
                Timestamp(TimeUnit::Microsecond, None),
                Timestamp(TimeUnit::Nanosecond, Some("Europe/Paris".into())),
            ],
            vec![Date32, Date64, Int64, Utf8, Time64(TimeUnit::Microsecond)],
        ),
        (
            ColumnType::Date,
            vec![Date32],
            vec![Date64, micro_utc.clone(), Int32, Utf8],
        ),
        (
            ColumnType::Binary,
            vec![Binary],
            vec![Utf8, FixedSizeBinary(16), Int8],
        ),
    ];
    for (column_type, accepted, refused) in cases {
        for found in accepted {
            assert!(column_type.accepts(&found), "{column_type:?} takes {found}");
        }
        for found in refused {
            assert!(
                !column_type.accepts(&found),
                "{column_type:?} refuses {found}"
            );
        }
    }
}
