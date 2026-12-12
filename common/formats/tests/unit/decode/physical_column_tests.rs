use super::{missing_optional_columns, same_physical_columns};
use arrow_schema::{DataType, Field, Schema};
use std::sync::Arc;

fn schema(with_ids: bool) -> Arc<Schema> {
    let id = |field: Field, index: i32| {
        if with_ids {
            field.with_metadata([("PARQUET:field_id".to_string(), index.to_string())].into())
        } else {
            field
        }
    };
    Arc::new(Schema::new(vec![
        id(Field::new("id", DataType::Int64, false), 1),
        id(Field::new("name", DataType::Utf8, true), 2),
    ]))
}

#[test]
fn field_ids_do_not_change_the_physical_columns() {
    assert!(same_physical_columns(&schema(true), &schema(false)));
    assert!(same_physical_columns(&schema(false), &schema(true)));
}

#[test]
fn a_different_type_or_nullability_is_a_different_schema() {
    let other = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    assert!(!same_physical_columns(&schema(false), &other));
}

fn view(columns: Vec<Field>) -> Arc<Schema> {
    Arc::new(Schema::new(columns))
}

#[test]
fn an_object_that_lacks_only_optional_columns_the_view_added_is_read_with_them_missing() {
    let old = view(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]);
    let now = view(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("region", DataType::Utf8, true),
    ]);
    assert_eq!(
        missing_optional_columns(&old, &now),
        Some(vec!["region".to_owned()])
    );
    assert_eq!(missing_optional_columns(&now, &now), Some(Vec::new()));
    // An added column in the middle is missing too, and the others still match in order.
    let middle = view(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, true),
    ]);
    assert_eq!(
        missing_optional_columns(&old, &middle),
        Some(vec!["region".to_owned()])
    );
}

#[test]
fn any_other_difference_between_an_object_and_its_view_is_still_refused() {
    let old = view(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]);
    // The view added a required column: the object cannot read it as null.
    let required = view(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("region", DataType::Utf8, false),
    ]);
    assert_eq!(missing_optional_columns(&old, &required), None);
    // The object holds a column the view no longer declares.
    let dropped = view(vec![Field::new("id", DataType::Int64, false)]);
    assert_eq!(missing_optional_columns(&old, &dropped), None);
    // A column whose type or nullability changed is not the same column.
    let retyped = view(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, true),
    ]);
    assert_eq!(missing_optional_columns(&old, &retyped), None);
    let renullable = view(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]);
    assert_eq!(missing_optional_columns(&old, &renullable), None);
    // The same columns in another order.
    let reordered = view(vec![
        Field::new("name", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
    ]);
    assert_eq!(missing_optional_columns(&old, &reordered), None);
}
