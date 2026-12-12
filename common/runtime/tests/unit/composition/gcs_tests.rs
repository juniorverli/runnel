use super::*;

#[test]
fn gcs_client_without_the_variable_is_the_default_client() {
    assert!(gcs_client_from(None).is_ok());
}

#[test]
fn gcs_client_with_a_loopback_endpoint_is_bound_to_it() {
    assert!(gcs_client_from(Some("http://127.0.0.1:1")).is_ok());
}

#[test]
fn gcs_client_refuses_a_non_loopback_endpoint_and_never_falls_back() {
    for text in [
        "https://storage.googleapis.com",
        "http://10.0.0.5:8080",
        "",
        "http://127.0.0.1",
    ] {
        assert_eq!(
            gcs_client_from(Some(text)).err(),
            Some("gcs_endpoint_invalid"),
            "{text:?}"
        );
    }
}
