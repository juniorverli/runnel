use super::*;
use serde_json::json;

fn located(document: &'static str, path: &str) -> (&'static str, String) {
    let written = Written::of(&json!({
        "streams": [{"name": "orders"}, "customers", {"name": "a/b"}]
    }));
    let failure = written.locate(ValidationFailure(vec![diagnostic(
        "RNL-SECRET-REFERENCE-INVALID",
        document,
        path,
        "message",
    )]));
    (failure.0[0].document, failure.0[0].path.clone())
}

#[test]
fn source_fields_of_the_merged_connection_belong_to_the_source() {
    for path in [
        "/config/api_token",
        "/secrets",
        "/network/allow_hosts/0",
        "/budget_group",
    ] {
        assert_eq!(located("connection", path), ("source", path.to_owned()));
    }
    for path in ["", "/streams/0", "/schedule", "/configuration"] {
        assert_eq!(located("connection", path), ("connection", path.to_owned()));
    }
    assert_eq!(
        located("source", "/config"),
        ("source", "/config".to_owned())
    );
}

#[test]
fn stream_settings_of_the_merged_destination_belong_to_the_connection() {
    for (merged, written) in [
        ("/stream_schemas", "/streams"),
        ("/stream_schemas/orders", "/streams/0/schema"),
        (
            "/stream_schemas/customers/properties/id",
            "/streams/1/schema/properties/id",
        ),
        ("/stream_overrides", "/streams"),
        ("/stream_overrides/orders", "/streams/0"),
        ("/stream_overrides/a~1b/write_mode", "/streams/2/write_mode"),
        ("/stream_overrides/unknown", "/streams"),
    ] {
        assert_eq!(
            located("destination", merged),
            ("connection", written.to_owned())
        );
    }
    assert_eq!(
        located("destination", "/format"),
        ("destination", "/format".to_owned())
    );
}
