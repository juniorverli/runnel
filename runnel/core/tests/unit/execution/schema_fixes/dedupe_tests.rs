use super::dedupe_required;
use serde_json::json;

#[test]
fn a_required_property_listed_twice_is_kept_once() {
    let mut schema = json!({"type":"object","required":["a","a","b"],
        "properties":{"o":{"type":"object","required":["x","x"]}}});
    dedupe_required(&mut schema);
    assert_eq!(schema["required"], json!(["a", "b"]));
    assert_eq!(schema["properties"]["o"]["required"], json!(["x"]));
    assert!(jsonschema::validator_for(&schema).is_ok());
}
