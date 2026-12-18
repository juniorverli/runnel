use super::*;
use serde_json::json;

fn landed(id: u64) -> Value {
    json!({
        "id": id,
        (crate::mapping::LANDED_FILES_FIELD): {"_runnel_file_status": "stored", "_runnel_file_bytes": id},
    })
}

#[test]
fn the_columns_a_worker_landed_are_taken_off_the_records_in_order() {
    let mut records = vec![landed(1), landed(2), landed(3)];
    let columns = take_landed_files(&mut records)
        .unwrap()
        .expect("every record carries its columns");
    assert_eq!(
        columns
            .iter()
            .map(|map| map["_runnel_file_bytes"].clone())
            .collect::<Vec<_>>(),
        [json!(1), json!(2), json!(3)]
    );
    // The records are the source's again: nothing of the landing stays on them.
    assert_eq!(
        records,
        [json!({"id": 1}), json!({"id": 2}), json!({"id": 3})]
    );
}

#[test]
fn records_no_worker_landed_are_left_for_the_run_to_land() {
    let mut records = vec![json!({"id": 1}), json!({"id": 2})];
    assert_eq!(take_landed_files(&mut records).unwrap(), None);
    assert_eq!(records, [json!({"id": 1}), json!({"id": 2})]);
    assert_eq!(take_landed_files(&mut []).unwrap(), None);
}

#[test]
fn a_page_landed_in_part_or_with_columns_that_are_no_object_is_refused() {
    let mut partly = vec![landed(1), json!({"id": 2})];
    assert!(matches!(
        take_landed_files(&mut partly),
        Err(ExecutionError::Configuration)
    ));
    let mut malformed = vec![json!({"id": 1, (crate::mapping::LANDED_FILES_FIELD): "stored"})];
    assert!(matches!(
        take_landed_files(&mut malformed),
        Err(ExecutionError::Configuration)
    ));
}
