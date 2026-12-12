use super::*;

#[test]
fn a_documentation_url_carries_no_query_fragment_or_user_information() {
    for reference in [
        "https://docs.example.test/a",
        "https://docs.example.test:8443/a/b.yaml",
        "https://[::1]:8443/a",
        "docs/orders.md",
    ] {
        assert_eq!(documentation_reference(reference), Ok(()), "{reference}");
    }
    for reference in [
        "https://docs.example.test/a?k=v",
        "https://docs.example.test/a#k",
        "https://docs.example.test?k=v",
        "https://u:p@docs.example.test/a",
        "https://u@docs.example.test/a",
        "https://docs.example.test:abc/a",
        "https://[a]/a",
        "http://docs.example.test/a",
        "docs/a?k=v",
        "docs/a#k",
        "docs/a:b",
        "/abs/path",
    ] {
        assert_eq!(
            documentation_reference(reference),
            Err(DOCUMENTATION_MESSAGE),
            "{reference}"
        );
    }
}

#[test]
fn a_stream_path_is_joined_the_way_a_request_is() {
    let base = "https://api.example.test/v1/";
    for path in ["orders", "/orders", "orders/open", "a%20b", "orders.json"] {
        assert!(stream_path(base, path), "{path}");
    }
    for path in [
        "",
        "/",
        "%2e%2e/orders",
        "%2E./orders",
        "a/%2e/b",
        "orders/..",
        "orders:archive",
        "orders?x=1",
        "orders#x",
        "orders/{{ id }}",
        "a b",
    ] {
        assert!(!stream_path(base, path), "{path}");
    }
    assert!(stream_path("https://api.example.test", "orders"));
}

#[test]
fn a_base_url_is_one_the_runtime_parser_reads_as_https_with_a_host() {
    assert_eq!(
        base_url("https://api.example.test/v1").as_deref(),
        Ok("https://api.example.test/v1/")
    );
    for url in [
        "https://[a]/",
        "https://[:]/",
        "https://",
        "https://a@b.test/",
    ] {
        assert_eq!(base_url(url), Err(BASE_URL_MESSAGE), "{url}");
    }
}
