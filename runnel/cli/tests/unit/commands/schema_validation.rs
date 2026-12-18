use super::*;
use runnel_core::execution::{NulledValues, SourceSchemaObservation};

fn validation(examined: usize, mismatching: usize, nulled_rows: usize) -> SchemaValidation {
    let mut nulled = NulledValues::default();
    for _ in 0..nulled_rows {
        nulled.note_row(&["amount".to_owned()]);
    }
    SchemaValidation::of(
        Some(SourceSchemaObservation {
            examined,
            matching: examined - mismatching,
            mismatching,
        }),
        Some(&nulled),
    )
}

#[test]
fn the_event_holds_counts_and_declared_field_names_and_warns_on_a_problem() {
    let warned = event("run-1", "orders", "[null,\"items\"]", &validation(10, 2, 2));
    assert_eq!(warned["message"], "runnel_schema_validation");
    assert_eq!(warned["severity"], "WARNING");
    assert_eq!(warned["run_id"], "run-1");
    assert_eq!(warned["pipeline_id"], "orders");
    assert_eq!(warned["stream"], "[null,\"items\"]");
    assert_eq!(warned["examined"], 10);
    assert_eq!(warned["matching"], 8);
    assert_eq!(warned["mismatching"], 2);
    assert_eq!(warned["rows_with_nulled_values"], 2);
    assert_eq!(warned["nulled_values"], 2);
    assert_eq!(warned["nulled_by_field"], json!({"amount": 2}));
    let clean = event("run-1", "orders", "items", &validation(10, 0, 0));
    assert_eq!(clean["severity"], "INFO");
}

#[test]
fn a_run_writes_one_event_per_stream_that_examined_a_record_or_nulled_a_value() {
    let validations = BTreeMap::from([
        ("a".to_owned(), validation(3, 0, 0)),
        ("b".to_owned(), validation(0, 0, 0)),
        ("c".to_owned(), validation(0, 0, 0)),
        ("d".to_owned(), validation(5, 1, 1)),
    ]);
    let names = events("run-1", "orders", &validations)
        .iter()
        .map(|event| event["stream"].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(names, ["a", "d"]);
    assert!(events("run-1", "orders", &BTreeMap::new()).is_empty());
}

#[test]
fn the_result_names_each_stream_and_an_empty_run_adds_nothing() {
    let mut value = json!({"status": "succeeded"});
    mark_result(&mut value, &BTreeMap::new());
    assert!(value.get("schema_validation").is_none());
    mark_result(
        &mut value,
        &BTreeMap::from([("[null,\"items\"]".to_owned(), validation(4, 1, 1))]),
    );
    let stream = &value["schema_validation"]["[null,\"items\"]"];
    assert_eq!(stream["examined"], 4);
    assert_eq!(stream["mismatching"], 1);
    assert_eq!(stream["rows_with_nulled_values"], 1);
    assert_eq!(stream["nulled_by_field"], json!({"amount": 1}));
    assert!(stream.get("nulled_in_other_fields").is_none());
}
