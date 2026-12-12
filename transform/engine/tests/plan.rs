//! `plan` and `check_sql`: the SQL checked over relations that have a schema and no row.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use runnel_transform::PlanError;

fn orders() -> BTreeMap<String, SchemaRef> {
    BTreeMap::from([(
        "orders".to_string(),
        Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("customer", DataType::Utf8, true),
            Field::new(
                "updated_at",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ])),
    )])
}

fn plan_one(sql: &str) -> Result<SchemaRef, PlanError> {
    runnel_transform::plan(&orders(), &[("out", sql)])
        .map(|mut planned| planned.remove("out").unwrap())
}

#[test]
fn a_valid_query_plans_and_gives_its_output_columns() {
    let schema = plan_one("SELECT order_id, upper(customer) AS name FROM orders").unwrap();
    let columns: Vec<String> = schema
        .fields()
        .iter()
        .map(|field| format!("{}:{}", field.name(), field.data_type()))
        .collect();
    assert_eq!(columns, ["order_id:Int64", "name:Utf8"]);
    assert!(!schema.field(0).is_nullable());
    assert!(schema.field(1).is_nullable());
}

#[test]
fn bad_syntax_is_a_syntax_error_that_names_the_output() {
    let error = plan_one("SELEC order_id FROM orders").unwrap_err();
    assert!(
        matches!(&error, PlanError::Syntax { output, .. } if output == "out"),
        "{error:?}"
    );
}

#[test]
fn a_statement_that_is_not_one_select_is_a_syntax_error() {
    for sql in [
        "SELECT 1; SELECT 2",
        "DROP TABLE orders",
        "COPY orders TO 'x.csv'",
    ] {
        let error = plan_one(sql).unwrap_err();
        assert!(
            matches!(error, PlanError::Syntax { .. }),
            "{sql}: {error:?}"
        );
    }
}

#[test]
fn an_unknown_column_is_a_plan_error_with_the_engine_message() {
    let error = plan_one("SELECT order_idd FROM orders").unwrap_err();
    match error {
        PlanError::Plan { output, message } => {
            assert_eq!(output, "out");
            assert!(message.contains("order_idd"), "{message}");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn an_unknown_function_and_a_type_error_are_plan_errors() {
    for sql in [
        "SELECT no_such_function(order_id) FROM orders",
        "SELECT order_id + customer FROM orders",
        "SELECT date_trunc('day', order_id, customer) FROM orders",
    ] {
        let error = plan_one(sql).unwrap_err();
        assert!(matches!(error, PlanError::Plan { .. }), "{sql}: {error:?}");
    }
}

#[test]
fn an_unknown_table_is_a_missing_relation() {
    let error = plan_one("SELECT order_id FROM order_lines").unwrap_err();
    assert_eq!(
        error,
        PlanError::MissingRelation {
            output: "out".to_string(),
            relation: "order_lines".to_string()
        }
    );
}

#[test]
fn a_plan_message_is_bounded_and_has_no_control_character() {
    let columns = (0..400)
        .map(|n| format!("missing_column_number_{n}"))
        .collect::<Vec<_>>()
        .join(", ");
    let error = plan_one(&format!("SELECT {columns} FROM orders")).unwrap_err();
    let PlanError::Plan { message, .. } = error else {
        panic!("{error:?}");
    };
    assert!(message.len() <= 512, "{}", message.len());
    assert!(!message.chars().any(char::is_control));
}

#[test]
fn check_sql_finds_syntax_and_unknown_tables_but_not_unknown_columns() {
    let relations = BTreeSet::from(["orders"]);
    assert!(
        runnel_transform::check_sql(&[("out", "SELECT nothing FROM orders")], &relations).is_ok()
    );
    assert!(matches!(
        runnel_transform::check_sql(&[("out", "SELEC 1")], &relations),
        Err(PlanError::Syntax { .. })
    ));
    assert!(matches!(
        runnel_transform::check_sql(&[("out", "SELECT 1 FROM other")], &relations),
        Err(PlanError::MissingRelation { .. })
    ));
}

#[test]
fn a_malformed_request_is_refused() {
    assert!(matches!(
        runnel_transform::plan(&orders(), &[]),
        Err(PlanError::Engine { .. })
    ));
    assert!(matches!(
        runnel_transform::plan(&orders(), &[("a", "SELECT 1"), ("a", "SELECT 2")]),
        Err(PlanError::Engine { .. })
    ));
}

#[test]
fn planning_uses_the_json_functions_a_run_has() {
    let schema = plan_one("SELECT json_get_str(customer, 'a') AS a FROM orders").unwrap();
    assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
}
