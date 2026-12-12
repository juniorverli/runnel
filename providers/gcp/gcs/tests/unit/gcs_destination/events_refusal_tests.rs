use super::*;
use serde_json::json;

#[test]
fn a_build_without_the_events_feature_refuses_the_block_with_its_own_code() {
    let destination = json!({"type":"gcs","bucket":"fixture-bucket","format":"parquet",
        "write_mode":"append","schema":{"type":"object"},
        "events":{"topic":"projects/example-project/topics/call-events","source":"urn:runnel:example-org:connections:example-connection","key":"{{ record['id'] }}"}});
    let codes: Vec<&str> = GcsDestinationContract
        .validate(&destination, &[])
        .iter()
        .map(|error| error.code)
        .collect();
    assert!(
        codes.contains(&"RNL-DESTINATION-EVENTS-NOT-COMPILED"),
        "{codes:?}"
    );
    assert!(GcsDestinationContract.allowed_fields().contains(&"events"));
}
