use super::*;

#[test]
fn the_public_endpoint_is_host_style_over_https() {
    let endpoint = BlobEndpoint::public("exampleacct").unwrap();
    assert_eq!(
        endpoint.url(&endpoint.resource_path("data", Some("a b/c.txt"))),
        "https://exampleacct.blob.core.windows.net/data/a%20b/c.txt"
    );
    assert!(!endpoint.is_plain_http());
}

#[test]
fn account_names_are_three_to_twenty_four_lowercase_letters_or_digits() {
    assert!(valid_account_name("abc"));
    assert!(!valid_account_name("ab"));
    assert!(!valid_account_name("Example"));
    assert!(!valid_account_name(&"a".repeat(25)));
    assert!(BlobEndpoint::public("bad_name").is_err());
}

#[test]
fn a_custom_endpoint_is_path_style_and_keeps_its_port() {
    let endpoint =
        BlobEndpoint::custom("https://emulator.example.net:8443", "devacct", false).unwrap();
    assert_eq!(endpoint.resource_path("cont", Some("x")), "/devacct/cont/x");
    assert_eq!(
        endpoint.url("/devacct/cont"),
        "https://emulator.example.net:8443/devacct/cont"
    );
}

#[test]
fn plain_http_is_refused_unless_allowed_and_the_host_is_loopback() {
    assert!(BlobEndpoint::custom("http://127.0.0.1:4577", "devacct", false).is_err());
    assert!(BlobEndpoint::custom("http://example.net:4577", "devacct", true).is_err());
    let loopback = BlobEndpoint::custom("http://127.0.0.1:4577", "devacct", true).unwrap();
    assert!(loopback.is_plain_http());
    assert!(BlobEndpoint::custom("http://[::1]:4577", "devacct", true).is_ok());
    assert!(BlobEndpoint::custom("http://localhost:4577", "devacct", true).is_ok());
}

#[test]
fn a_custom_endpoint_must_be_an_origin() {
    assert!(BlobEndpoint::custom("https://example.net/some/path", "devacct", false).is_err());
    assert!(BlobEndpoint::custom("https://example.net/?x=1", "devacct", false).is_err());
    assert!(BlobEndpoint::custom("https://user:secret@example.net", "devacct", false).is_err());
    assert!(BlobEndpoint::custom("https://example.net/", "devacct", false).is_ok());
}

#[test]
fn loopback_hosts_are_recognised() {
    assert!(is_loopback_host("127.0.0.1"));
    assert!(is_loopback_host("127.255.0.9"));
    assert!(is_loopback_host("[::1]"));
    assert!(is_loopback_host("localhost"));
    assert!(!is_loopback_host("10.0.0.1"));
    assert!(!is_loopback_host("169.254.169.254"));
    assert!(!is_loopback_host("example.net"));
}

#[test]
fn percent_encoding_keeps_unreserved_characters_and_optionally_slashes() {
    assert_eq!(percent_encode("a-b_c.d~e", false), "a-b_c.d~e");
    assert_eq!(percent_encode("x/y z", false), "x%2Fy%20z");
    assert_eq!(percent_encode("x/y z", true), "x/y%20z");
    assert_eq!(percent_encode("+/=", true), "%2B/%3D");
}
