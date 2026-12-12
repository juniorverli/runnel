use super::*;
use serde_json::json;

#[test]
fn a_client_certificate_is_refused_with_http_resolved_dynamic_streams() {
    let source =
        json!({"dynamic_streams":[{"components_resolver":{"type":"HttpComponentsResolver"}}]});
    let with = json!({"network": {"client_certificate": "key"}});
    let failure = validate_dynamic_http_manifest(
        &source,
        &with,
        &BTreeSet::from(["key".to_owned()]),
        &Map::new(),
    )
    .unwrap_err();
    assert_eq!(
        failure.0[0].code,
        "RNL-CLIENT-CERTIFICATE-DYNAMIC-UNSUPPORTED"
    );
    assert_eq!(failure.0[0].path, "/network/client_certificate");
}
