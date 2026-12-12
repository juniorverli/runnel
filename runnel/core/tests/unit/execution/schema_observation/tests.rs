use super::*;
#[test]
fn source_schema_observations_reject_invalid_persisted_counters() {
    for value in [
        serde_json::json!({"examined":1,"matching":2,"mismatching":0}),
        serde_json::json!({"examined":0,"matching":usize::MAX,"mismatching":1}),
    ] {
        assert!(serde_json::from_value::<SourceSchemaObservation>(value).is_err());
    }
    let value = SourceSchemaObservation {
        examined: 3,
        matching: 2,
        mismatching: 1,
    };
    assert_eq!(
        serde_json::from_value::<SourceSchemaObservation>(serde_json::to_value(value).unwrap())
            .unwrap(),
        value
    );
}
