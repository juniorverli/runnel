use super::*;

#[test]
fn rejects_an_over_budget_page_without_storing_any_part_of_it() {
    let mut sink = ReadSink::new(1);
    let result = sink.page(3, &[serde_json::json!(1), serde_json::json!(2)]);
    assert_eq!(result, Err(ExecutionError::Budget));
    assert!(sink.pages.is_empty());
    assert_eq!(sink.records, 0);
    assert_eq!(sink.serialized_bytes, 0);

    let mut byte_limited = ReadSink::new(10);
    byte_limited.serialized_bytes = MAX_READ_OUTPUT_BYTES - 1;
    let result = byte_limited.page(3, &[serde_json::json!("oversized")]);
    assert_eq!(result, Err(ExecutionError::Budget));
    assert!(byte_limited.pages.is_empty());
    assert_eq!(byte_limited.records, 0);
}

#[test]
fn enforces_json_size_limit_while_serializing() {
    assert_eq!(
        serialized_json_size_bounded(&serde_json::json!("é"), 4),
        Ok(4)
    );
    assert_eq!(
        serialized_json_size_bounded(&serde_json::json!("é"), 3),
        Err(ExecutionError::Budget)
    );

    let large_value = Value::String("x".repeat(1024 * 1024));
    assert_eq!(
        serialized_json_size_bounded(&large_value, 32),
        Err(ExecutionError::Budget)
    );
}
